"""
6.1 – Chunking and Metadata
===========================
Splits a file into 64 KiB logical chunks, computes SHA-256 hashes for every
chunk and for the whole file, and builds a JSON manifest that carries all
metadata needed by the distributed store.

Spec (from project document §6.1):
  • Chunk size  : 64 KiB = 65 536 bytes (logical chunk)
  • Datagram MTU: ~1 000 bytes (chunks are segmented further for UDP transport)
  • file_id     : SHA-256 of the whole file (hex string)
  • Manifest fields per file:
        filename, total_bytes, file_id (full-file hash), chunk_size,
        chunk_count, chunk_hashes (list of hex strings),
        replicas (list of lists – filled in later by replica_placement.py)

Public API
----------
  split_file(path, chunk_size=CHUNK_SIZE)
      -> FileManifest (dataclass)

  save_manifest(manifest, storage_dir)
  load_manifest(file_id, storage_dir)
      -> FileManifest

  fragment_chunk(chunk_data, file_id, chunk_index, mtu=DATAGRAM_MTU)
      -> list[ChunkFragment]  (ready to send over UDP)

  reassemble_fragments(fragments)
      -> bytes  (the original chunk_data)
"""

from __future__ import annotations

import hashlib
import json
import math
import os
import struct
from dataclasses import dataclass, field, asdict
from pathlib import Path
from typing import List, Optional

# ── Constants ────────────────────────────────────────────────────────────────
CHUNK_SIZE   = 65_536       # 64 KiB logical chunk
DATAGRAM_MTU = 1_000        # bytes – keeps UDP datagrams under IP-fragment size

# Fragment header layout (binary, big-endian):
#   file_id_prefix  : 8 bytes  (first 8 bytes of file_id hex, for quick lookup)
#   chunk_index     : 4 bytes  unsigned int
#   frag_index      : 2 bytes  unsigned short
#   frag_count      : 2 bytes  unsigned short
# Total header = 16 bytes  →  payload per fragment = MTU - 16 = 984 bytes
_FRAG_HEADER_FMT    = "!8sIHH"
_FRAG_HEADER_SIZE   = struct.calcsize(_FRAG_HEADER_FMT)   # 16 bytes
_FRAG_PAYLOAD_SIZE  = DATAGRAM_MTU - _FRAG_HEADER_SIZE    # 984 bytes


# ── Data classes ─────────────────────────────────────────────────────────────
@dataclass
class FileManifest:
    """All metadata needed to distribute and reconstruct a file."""
    filename:     str
    total_bytes:  int
    file_id:      str                   # SHA-256 hex of whole file
    chunk_size:   int
    chunk_count:  int
    chunk_hashes: List[str]             # SHA-256 hex per chunk
    replicas:     List[List[dict]]      # [[{peer_id, addr, port}, …], …] per chunk


@dataclass
class ChunkFragment:
    """One UDP datagram's worth of data for a logical chunk."""
    file_id:     str
    chunk_index: int
    frag_index:  int
    frag_count:  int
    payload:     bytes

    def to_bytes(self) -> bytes:
        """Serialise to wire format: 16-byte header + payload."""
        prefix = self.file_id[:8].encode("ascii")   # first 8 hex chars
        header = struct.pack(
            _FRAG_HEADER_FMT,
            prefix,
            self.chunk_index,
            self.frag_index,
            self.frag_count,
        )
        return header + self.payload

    @classmethod
    def from_bytes(cls, file_id: str, data: bytes) -> "ChunkFragment":
        """Deserialise from wire bytes (file_id must be provided externally)."""
        if len(data) < _FRAG_HEADER_SIZE:
            raise ValueError("Datagram too short to contain a fragment header")
        prefix, chunk_index, frag_index, frag_count = struct.unpack_from(
            _FRAG_HEADER_FMT, data, 0
        )

        if prefix != file_id[:8].encode("ascii"):
            raise ValueError("Fragment file ID does not match manifest")

        payload = data[_FRAG_HEADER_SIZE:]
        return cls(
            file_id=file_id,
            chunk_index=chunk_index,
            frag_index=frag_index,
            frag_count=frag_count,
            payload=payload,
        )


# ── Core helpers ─────────────────────────────────────────────────────────────
def _sha256_bytes(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def _sha256_file(path: Path, buf_size: int = 1 << 20) -> str:
    """Stream a file through SHA-256 without loading it all into RAM."""
    h = hashlib.sha256()
    with open(path, "rb") as fh:
        while True:
            block = fh.read(buf_size)
            if not block:
                break
            h.update(block)
    return h.hexdigest()


# ── Public API ────────────────────────────────────────────────────────────────
def split_file(path: str | Path, chunk_size: int = CHUNK_SIZE) -> FileManifest:
    """
    Read *path*, split it into *chunk_size*-byte logical chunks, and return a
    FileManifest.  The raw chunk bytes are **not** stored here; call
    store_chunk() in 6.2/file_storage.py to persist them.

    Parameters
    ----------
    path       : path to the source file (must exist and be readable)
    chunk_size : logical chunk size in bytes (default 64 KiB)

    Returns
    -------
    FileManifest with chunk_hashes filled and replicas initialised to [].
    """
    path = Path(path)
    if not path.is_file():
        raise FileNotFoundError(f"File not found: {path}")

    total_bytes = path.stat().st_size
    file_id     = _sha256_file(path)
    chunk_count = max(1, math.ceil(total_bytes / chunk_size))
    chunk_hashes: List[str] = []

    with open(path, "rb") as fh:
        for _ in range(chunk_count):
            data = fh.read(chunk_size)
            if not data:
                break
            chunk_hashes.append(_sha256_bytes(data))

    return FileManifest(
        filename     = path.name,
        total_bytes  = total_bytes,
        file_id      = file_id,
        chunk_size   = chunk_size,
        chunk_count  = len(chunk_hashes),
        chunk_hashes = chunk_hashes,
        replicas     = [[] for _ in chunk_hashes],  # filled by placement
    )


def save_manifest(manifest: FileManifest, storage_dir: str | Path) -> Path:
    """
    Persist *manifest* as JSON to <storage_dir>/<file_id>.manifest.json.

    Returns the path of the saved file.
    """
    storage_dir = Path(storage_dir)
    storage_dir.mkdir(parents=True, exist_ok=True)
    manifest_path = storage_dir / f"{manifest.file_id}.manifest.json"
    with open(manifest_path, "w", encoding="utf-8") as fh:
        json.dump(asdict(manifest), fh, indent=2)
    return manifest_path


def load_manifest(file_id: str, storage_dir: str | Path) -> FileManifest:
    """
    Load a previously saved manifest by its file_id.

    Raises FileNotFoundError if the manifest does not exist.
    """
    storage_dir   = Path(storage_dir)
    manifest_path = storage_dir / f"{file_id}.manifest.json"
    if not manifest_path.is_file():
        raise FileNotFoundError(f"Manifest not found: {manifest_path}")
    with open(manifest_path, "r", encoding="utf-8") as fh:
        data = json.load(fh)
    return FileManifest(**data)


def fragment_chunk(
    chunk_data:  bytes,
    file_id:     str,
    chunk_index: int,
    mtu:         int = DATAGRAM_MTU,
) -> List[ChunkFragment]:
    """
    Split one logical chunk into wire-ready ChunkFragment datagrams, each at
    most *mtu* bytes (header + payload).

    Parameters
    ----------
    chunk_data  : raw bytes of the chunk (must be <= CHUNK_SIZE)
    file_id     : hex file identifier (from the manifest)
    chunk_index : zero-based index of this chunk within the file
    mtu         : maximum datagram size in bytes (default 1 000)

    Returns
    -------
    Ordered list of ChunkFragment objects.
    """
    payload_size = mtu - _FRAG_HEADER_SIZE
    if payload_size <= 0:
        raise ValueError(f"MTU {mtu} is too small to fit the fragment header")

    fragments: List[ChunkFragment] = []
    frag_count = max(1, math.ceil(len(chunk_data) / payload_size))

    for i in range(frag_count):
        start   = i * payload_size
        payload = chunk_data[start : start + payload_size]
        fragments.append(
            ChunkFragment(
                file_id     = file_id,
                chunk_index = chunk_index,
                frag_index  = i,
                frag_count  = frag_count,
                payload     = payload,
            )
        )
    return fragments


def reassemble_fragments(fragments: List[ChunkFragment]) -> bytes:
    """
    Reassemble an (optionally unordered, no-duplicate) list of ChunkFragment
    objects back into the original chunk bytes.

    Raises ValueError if fragments are inconsistent or if any fragment is
    missing.
    """
    if not fragments:
        raise ValueError("No fragments to reassemble")

    frag_count = fragments[0].frag_count
    indexed: dict[int, bytes] = {}
    for frag in fragments:
        if frag.frag_count != frag_count:
            raise ValueError(
                f"Inconsistent frag_count: {frag.frag_count} vs {frag_count}"
            )
        if frag.frag_index in indexed:
            raise ValueError(f"Duplicate fragment index {frag.frag_index}")
        indexed[frag.frag_index] = frag.payload

    missing = set(range(frag_count)) - set(indexed)
    if missing:
        raise ValueError(f"Missing fragment indices: {sorted(missing)}")

    return b"".join(indexed[i] for i in range(frag_count))


# ── Convenience: iterate chunks from a file ───────────────────────────────────
def iter_chunks(path: str | Path, chunk_size: int = CHUNK_SIZE):
    """
    Generator that yields (chunk_index, chunk_bytes) for every chunk in the
    file.  Useful for streaming large files without loading them into RAM.
    """
    path = Path(path)
    index = 0
    with open(path, "rb") as fh:
        while True:
            data = fh.read(chunk_size)
            if not data:
                break
            yield index, data
            index += 1


# ── CLI smoke-test ────────────────────────────────────────────────────────────
if __name__ == "__main__":
    import sys, tempfile, random

    # Create a 3 MiB random test file
    test_path = Path(tempfile.mktemp(suffix=".bin"))
    test_path.write_bytes(bytes(random.getrandbits(8) for _ in range(3 * 1024 * 1024)))

    print(f"[6.1] Test file : {test_path}  ({test_path.stat().st_size:,} bytes)")

    manifest = split_file(test_path)
    print(f"[6.1] file_id   : {manifest.file_id}")
    print(f"[6.1] chunks    : {manifest.chunk_count} × {manifest.chunk_size} B")
    print(f"[6.1] hashes[0] : {manifest.chunk_hashes[0]}")

    # Save and reload manifest
    store = Path(tempfile.mkdtemp())
    save_manifest(manifest, store)
    m2 = load_manifest(manifest.file_id, store)
    assert m2.chunk_hashes == manifest.chunk_hashes, "Manifest round-trip failed"
    print(f"[6.1] Manifest saved and reloaded OK → {store}")

    # Fragment the first chunk and reassemble
    with open(test_path, "rb") as fh:
        first_chunk = fh.read(CHUNK_SIZE)
    frags = fragment_chunk(first_chunk, manifest.file_id, 0)
    print(f"[6.1] chunk[0] fragmented into {len(frags)} datagrams of ≤{DATAGRAM_MTU} B")
    reassembled = reassemble_fragments(frags)
    assert reassembled == first_chunk, "Fragment reassembly failed"
    print("[6.1] Fragment reassembly OK")

    # Clean up
    test_path.unlink()
    print("[6.1] All checks passed ✓")
