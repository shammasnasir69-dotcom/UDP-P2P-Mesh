"""
6.2 – Storage on Each Peer
==========================
Manages each peer's local chunk store: writing, reading, verifying, and
listing chunks.  Every chunk file is named  <file_id>_<chunk_index>.chunk
so names never collide across files or peers.  A lightweight peer-level
manifest tracks which chunks this peer actually holds.

Spec (from project document §6.2):
  • Each peer has its own storage directory and a small persistent manifest.
  • Name chunk files: <file_id>_<chunk_index>.chunk
  • Verify chunk hash before accepting any chunk.
  • The original file may stay privately with its owner but does NOT count
    as part of the distributed store.
  • In the demo, show the chunk-store directories.  

Public API
----------
  PeerStore(storage_dir)          – create / attach to a local store
      .store_chunk(file_id, chunk_index, data, expected_hash) -> bool
      .load_chunk(file_id, chunk_index)                       -> bytes
      .has_chunk(file_id, chunk_index)                        -> bool
      .delete_chunk(file_id, chunk_index)                     -> bool
      .verify_chunk(file_id, chunk_index)                     -> bool
      .list_chunks(file_id=None)  -> list[tuple[str, int]]
      .store_manifest(manifest)
      .load_manifest(file_id)     -> FileManifest | None
      .list_files()               -> list[str]   (file_ids)
      .stats()                    -> dict
"""

from __future__ import annotations

import hashlib
import json
import os
import shutil
import sys
import threading
import time

from pathlib import Path
from typing import List, Optional, Tuple

from chunking_and_metadata import FileManifest

if sys.platform == "win32":
    import msvcrt
else:
    import fcntl


# ── Helpers ───────────────────────────────────────────────────────────────────
def _sha256(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def _chunk_filename(file_id: str, chunk_index: int) -> str:
    """Canonical on-disk name for one chunk."""
    return f"{file_id}_{chunk_index}.chunk"


def _manifest_filename(file_id: str) -> str:
    return f"{file_id}.manifest.json"

def _acquire_file_lock(lock_file):
    lock_file.parent.mkdir(parents=True, exist_ok=True)
    fh = open(lock_file, "a+b")

    while True:
        try:
            fh.seek(0)
            if sys.platform == "win32":
                msvcrt.locking(fh.fileno(), msvcrt.LK_NBLCK, 1)
            else:
                fcntl.flock(fh.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
            return fh
        except OSError:
            time.sleep(0.05)


def _release_file_lock(fh):
    try:
        fh.seek(0)
        if sys.platform == "win32":
            msvcrt.locking(fh.fileno(), msvcrt.LK_UNLCK, 1)
        else:
            fcntl.flock(fh.fileno(), fcntl.LOCK_UN)
    finally:
        fh.close()

# ── PeerStore ─────────────────────────────────────────────────────────────────
class PeerStore:
    """
    Local chunk store for one peer.

    Thread-safe: a per-instance RLock serialises all index reads and writes
    so that concurrent ThreadPoolExecutor workers (§6.4) can safely call
    store_chunk(), has_chunk(), and delete_chunk() on the same store.

    Layout inside *storage_dir*:
        chunks/                   ← raw chunk binary files
            <file_id>_<idx>.chunk
        manifests/                ← file manifests (JSON)
            <file_id>.manifest.json
        index.json                ← lightweight index: {file_id: [chunk_indices]}
    """

    def __init__(self, storage_dir: str | Path) -> None:
        self._root      = Path(storage_dir)
        self._chunks    = self._root / "chunks"
        self._manifests = self._root / "manifests"
        self._index_path = self._root / "index.json"
        self._lock      = threading.RLock()   # protects _index + disk writes

        self._chunks.mkdir(parents=True, exist_ok=True)
        self._manifests.mkdir(parents=True, exist_ok=True)
        self._index: dict[str, list[int]] = self._load_index()

    # ── Index helpers (all called under self._lock) ───────────────────────────
    def _load_index(self) -> dict[str, list[int]]:
        if self._index_path.is_file():
            try:
                with open(self._index_path, "r", encoding="utf-8") as fh:
                    return json.load(fh)
            except (json.JSONDecodeError, OSError):
                pass
        return {}

    def _save_index(self) -> None:
        """Must be called while self._lock is already held."""
        tmp = self._index_path.with_suffix(".json.tmp")
        with open(tmp, "w", encoding="utf-8") as fh:
            json.dump(self._index, fh, indent=2)
        tmp.replace(self._index_path)   # atomic rename on POSIX; best-effort on Win

    def _index_add(self, file_id: str, chunk_index: int) -> None:
        """Must be called while self._lock is already held."""
        lst = self._index.setdefault(file_id, [])
        if chunk_index not in lst:
            lst.append(chunk_index)
            lst.sort()
            self._save_index()

    def _index_remove(self, file_id: str, chunk_index: int) -> None:
        """Must be called while self._lock is already held."""
        lst = self._index.get(file_id, [])
        if chunk_index in lst:
            lst.remove(chunk_index)
            if not lst:
                del self._index[file_id]
            self._save_index()

    # ── Chunk path ────────────────────────────────────────────────────────────
    def _chunk_path(self, file_id: str, chunk_index: int) -> Path:
        return self._chunks / _chunk_filename(file_id, chunk_index)

    # ── Core operations (all thread-safe via self._lock) ─────────────────────
    def store_chunk(
        self,
        file_id:       str,
        chunk_index:   int,
        data:          bytes,
        expected_hash: str,
    ) -> bool:
        """
        Persist *data* as chunk *chunk_index* of *file_id*.

        Thread-safe: the index update and disk rename are serialised by
        self._lock so concurrent workers do not collide on index.json.

        Steps:
          1. Compute SHA-256 of *data*.
          2. Reject (return False) if it does not match *expected_hash*.
          3. Write chunk bytes to disk atomically (temp file → rename).
          4. Under self._lock: update the in-memory index and persist it.

        Returns True on success, False if the hash check fails.
        """
        actual_hash = _sha256(data)
        if actual_hash != expected_hash:
            print(
                f"[PeerStore] REJECTED chunk {file_id[:8]}…[{chunk_index}]: "
                f"hash mismatch (got {actual_hash[:8]}… expected {expected_hash[:8]}…)"
            )
            return False

        dest = self._chunk_path(file_id, chunk_index)
        # Write chunk file outside the lock (large I/O, no index contention)
        # Unique temp name: two threads may receive the same chunk at once.
        tmp  = dest.with_name(f"{dest.name}.{os.getpid()}.{threading.get_ident()}.tmp")
        try:
            with open(tmp, "wb") as fh:
                fh.write(data)
            tmp.replace(dest)
        except OSError as exc:
            print(f"[PeerStore] ERROR writing chunk {file_id[:8]}…[{chunk_index}]: {exc}")
            if tmp.exists():
                tmp.unlink(missing_ok=True)
            return False

        # Update index under lock (protects index.json from concurrent writes)
        with self._lock:
            self._index_add(file_id, chunk_index)
        return True

    def load_chunk(self, file_id: str, chunk_index: int) -> bytes:
        """
        Read and return raw bytes for the requested chunk.

        Raises FileNotFoundError if this peer does not hold the chunk.
        """
        path = self._chunk_path(file_id, chunk_index)
        if not path.is_file():
            raise FileNotFoundError(
                f"Chunk {file_id[:8]}…[{chunk_index}] not in this store"
            )
        with open(path, "rb") as fh:
            return fh.read()

    def has_chunk(self, file_id: str, chunk_index: int) -> bool:
        """Return True if this peer holds the chunk (index + file check). Thread-safe."""
        with self._lock:
            in_index = chunk_index in self._index.get(file_id, [])
        return in_index and self._chunk_path(file_id, chunk_index).is_file()

    def delete_chunk(self, file_id: str, chunk_index: int) -> bool:
        """
        Remove a chunk from disk and the index.
        Only call this after the new replica holder has confirmed storage
        (CHUNK_STORED), never before.

        Returns True if the chunk was present and deleted. Thread-safe.
        """
        path = self._chunk_path(file_id, chunk_index)
        if not path.is_file():
            return False
        path.unlink()
        with self._lock:
            self._index_remove(file_id, chunk_index)
        return True

    def verify_chunk(self, file_id: str, chunk_index: int, expected_hash: str) -> bool:
        """
        Re-read the stored chunk and verify its SHA-256.

        Returns True if the chunk exists and its hash matches, False otherwise.
        Useful for periodic integrity checks.
        """
        try:
            data = self.load_chunk(file_id, chunk_index)
        except FileNotFoundError:
            return False
        return _sha256(data) == expected_hash

    def list_chunks(self, file_id: Optional[str] = None) -> List[Tuple[str, int]]:
        """
        List chunks held by this peer.

        Parameters
        ----------
        file_id : if given, return only chunks for that file; otherwise all.

        Returns
        -------
        Sorted list of (file_id, chunk_index) tuples.
        """
        result: List[Tuple[str, int]] = []
        if file_id is not None:
            for idx in self._index.get(file_id, []):
                result.append((file_id, idx))
        else:
            for fid, indices in self._index.items():
                for idx in indices:
                    result.append((fid, idx))
        result.sort()
        return result

    # ── Manifest persistence ──────────────────────────────────────────────────

    def store_manifest(self, manifest: FileManifest) -> Path:
        """Save a manifest safely across threads and peer processes."""
        import dataclasses
        import uuid

        with self._lock:
            self._manifests.mkdir(parents=True, exist_ok=True)

            dest = self._manifests / _manifest_filename(manifest.file_id)
            lock_path = dest.with_suffix(dest.suffix + ".lock")
            file_lock = _acquire_file_lock(lock_path)

            try:
                tmp = dest.with_name(
                    f"{dest.stem}.{uuid.uuid4().hex}.tmp"
                )

                try:
                    with open(tmp, "w", encoding="utf-8") as fh:
                        json.dump(dataclasses.asdict(manifest), fh, indent=2)

                    # Windows refuses to replace a file that another handle
                    # (antivirus, indexer, reader) has open: retry briefly.
                    for attempt in range(40):
                        try:
                            os.replace(tmp, dest)
                            break
                        except PermissionError:
                            if attempt == 39:
                                raise
                            time.sleep(0.05)
                finally:
                    if tmp.exists():
                        tmp.unlink()

                return dest
            finally:
                _release_file_lock(file_lock)


    def load_manifest(self, file_id: str) -> Optional[FileManifest]:
        """
        Load a FileManifest by file_id.  Returns None if not found.
        """
        path = self._manifests / _manifest_filename(file_id)
        if not path.is_file():
            return None
        # Readers take the same locks as writers, so a manifest is never open
        # while os.replace() targets it (the cause of WinError 5).
        with self._lock:
            file_lock = _acquire_file_lock(path.with_suffix(path.suffix + ".lock"))
            try:
                with open(path, "r", encoding="utf-8") as fh:
                    data = json.load(fh)
            finally:
                _release_file_lock(file_lock)
        return FileManifest(**data)

    def list_files(self) -> List[str]:
        """Return file_ids for which this peer holds a manifest."""
        return [
            p.stem.replace(".manifest", "")
            for p in self._manifests.glob("*.manifest.json")
        ]

    # ── Diagnostics ───────────────────────────────────────────────────────────
    def stats(self) -> dict:
        """
        Return a summary dict: total chunks held, total bytes, per-file counts.
        Useful for the demo and for rebalancing decisions.
        """
        total_chunks = 0
        total_bytes  = 0
        per_file: dict[str, dict] = {}

        for fid, indices in self._index.items():
            count = 0
            size  = 0
            for idx in indices:
                p = self._chunk_path(fid, idx)
                if p.is_file():
                    count += 1
                    size  += p.stat().st_size
            total_chunks += count
            total_bytes  += size
            per_file[fid] = {"chunk_count": count, "bytes": size}

        return {
            "storage_dir":  str(self._root),
            "total_chunks": total_chunks,
            "total_bytes":  total_bytes,
            "files":        per_file,
        }

    def show(self, verbose: bool = False) -> None:
        """Pretty-print the store's contents (for demo / debugging)."""
        s = self.stats()
        print(f"\n{'=' * 60}")
        print(f"  Peer store : {s['storage_dir']}")
        print(f"  Chunks     : {s['total_chunks']}")
        print(f"  Bytes used : {s['total_bytes']:,}")
        if verbose:
            for fid, info in s["files"].items():
                print(f"    file_id={fid[:16]}…  chunks={info['chunk_count']}  bytes={info['bytes']:,}")
                indices = self._index.get(fid, [])
                print(f"      indices held: {indices}")
        print(f"{'=' * 60}\n")


# ── CLI smoke-test ────────────────────────────────────────────────────────────
if __name__ == "__main__":
    import tempfile, random
    from chunking_and_metadata import split_file, CHUNK_SIZE, iter_chunks

    # 1. Create a 2.5 MiB random test file
    tmp_file = Path(tempfile.mktemp(suffix=".bin"))
    tmp_file.write_bytes(bytes(random.getrandbits(8) for _ in range(int(2.5 * 1024 * 1024))))
    print(f"[6.2] Test file : {tmp_file}  ({tmp_file.stat().st_size:,} bytes)")

    # 2. Build the manifest
    manifest = split_file(tmp_file)
    print(f"[6.2] file_id   : {manifest.file_id[:16]}…  chunks={manifest.chunk_count}")

    # 3. Create a PeerStore and ingest every chunk
    store_dir = Path(tempfile.mkdtemp(prefix="peer_store_"))
    store = PeerStore(store_dir)
    store.store_manifest(manifest)

    for idx, chunk_data in iter_chunks(tmp_file, CHUNK_SIZE):
        ok = store.store_chunk(
            file_id       = manifest.file_id,
            chunk_index   = idx,
            data          = chunk_data,
            expected_hash = manifest.chunk_hashes[idx],
        )
        assert ok, f"store_chunk failed for chunk {idx}"
    print(f"[6.2] Stored {manifest.chunk_count} chunks → {store_dir}")

    # 4. has_chunk / load_chunk
    assert store.has_chunk(manifest.file_id, 0)
    data0 = store.load_chunk(manifest.file_id, 0)
    assert hashlib.sha256(data0).hexdigest() == manifest.chunk_hashes[0]
    print("[6.2] load_chunk + hash verify OK")

    # 5. verify_chunk
    assert store.verify_chunk(manifest.file_id, 0, manifest.chunk_hashes[0])
    print("[6.2] verify_chunk OK")

    # 6. Corrupt-rejection test
    bad_hash = "0" * 64
    ok = store.store_chunk(manifest.file_id, 99, b"garbage", bad_hash)
    assert not ok
    print("[6.2] Bad-hash rejection OK")

    # 7. Delete a chunk
    store.delete_chunk(manifest.file_id, 0)
    assert not store.has_chunk(manifest.file_id, 0)
    print("[6.2] delete_chunk OK")

    # 8. Stats + show
    store.show(verbose=True)

    # 9. Reload manifest from disk
    m2 = store.load_manifest(manifest.file_id)
    assert m2 is not None and m2.file_id == manifest.file_id
    print("[6.2] manifest round-trip OK")

    # Clean up
    tmp_file.unlink()
    shutil.rmtree(store_dir)
    print("[6.2] All checks passed ✓")
