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
      .physical_chunks(file_id=None) -> list[tuple[str, int]]  (disk scan)
      .audit(self_peer_id=None)  -> dict  (physical vs index vs manifest)
      .reindex()                  -> int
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
import threading
<<<<<<< Updated upstream:6.2_storage_on_each_peer/peer_storage.py
from pathlib import Path
from typing import List, Optional, Tuple

# Import from sibling module (adjust the import path as needed once integrated)
import sys
sys.path.insert(0, str(Path(__file__).parent.parent / "6.1_chunking_and_metadata"))
from chunking_metadata import FileManifest  # noqa: E402


# ── Helpers ───────────────────────────────────────────────────────────────────
=======
import msvcrt
import time
import uuid
from contextlib import contextmanager
from pathlib import Path
from typing import Dict, List, Optional, Tuple
from chunking_and_metadata import FileManifest
>>>>>>> Stashed changes:storage_on_each_peer/peer_storage.py
def _sha256(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()
def _chunk_filename(file_id: str, chunk_index: int) -> str:
    """Canonical on-disk name for one chunk."""
    return f"{file_id}_{chunk_index}.chunk"
def _manifest_filename(file_id: str) -> str:
    return f"{file_id}.manifest.json"
<<<<<<< Updated upstream:6.2_storage_on_each_peer/peer_storage.py


# ── PeerStore ─────────────────────────────────────────────────────────────────
=======
def _acquire_file_lock(lock_file):
    lock_file.parent.mkdir(parents=True, exist_ok=True)
    fh = open(lock_file, "a+b")
    while True:
        try:
            fh.seek(0)
            msvcrt.locking(fh.fileno(), msvcrt.LK_NBLCK, 1)
            return fh
        except OSError:
            time.sleep(0.05)
def _release_file_lock(fh):
    try:
        fh.seek(0)
        msvcrt.locking(fh.fileno(), msvcrt.LK_UNLCK, 1)
    finally:
        fh.close()
def _safe_replace(src: Path, dest: Path, attempts: int = 8) -> bool:
    """
    os.replace() with retries.
    On Windows a reader (or the antivirus / index service) can hold the
    destination open briefly, which makes os.replace raise
    PermissionError (WinError 5).  Retry a few times before giving up.
    Returns True if the rename eventually succeeded.
    """
    for attempt in range(attempts):
        try:
            os.replace(src, dest)
            return True
        except OSError:
            if attempt == attempts - 1:
                return False
            time.sleep(0.05 * (attempt + 1))
    return False
>>>>>>> Stashed changes:storage_on_each_peer/peer_storage.py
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
        self._lock      = threading.RLock()                                  
        self._chunks.mkdir(parents=True, exist_ok=True)
        self._manifests.mkdir(parents=True, exist_ok=True)
        self._index: dict[str, list[int]] = self._load_index()
    @contextmanager
    def with_lock(self):
        """Context manager exposing the store's RLock.
        Use it to make a read-modify-write sequence on the manifests
        atomic within this process, e.g.::
            with store.with_lock():
                m = store.load_manifest(fid)
                m.replicas[i].append(new_holder)
                store.store_manifest(m)
        (FileSharingManager.update_manifest_replicas does exactly this
        with its own manifest_lock; this helper is the store-level
        equivalent.)
        """
        with self._lock:
            yield
    def modify_manifest(
        self, file_id: str, modifier
    ) -> Optional[FileManifest]:
        """
        Atomic in-process read-modify-write of one manifest.
        ``modifier(manifest)`` is called while BOTH the process-level RLock
        and the msvcrt file lock are held; it may mutate the manifest and
        either return it (→ saved) or return None (→ no change).  This is
        the safe primitive for replica bookkeeping: no update can be lost
        between the load and the save.
        """
        import dataclasses
        with self._lock:
            path = self._manifests / _manifest_filename(file_id)
            lock_path = path.with_suffix(path.suffix + ".lock")
            file_lock = _acquire_file_lock(lock_path)
            try:
                manifest = None
                if path.is_file():
                    try:
                        with open(path, "r", encoding="utf-8") as fh:
                            manifest = FileManifest(**json.load(fh))
                    except (OSError, json.JSONDecodeError):
                        manifest = None
                if manifest is None:
                    return None
                updated = modifier(manifest)
                if updated is None:
                    return manifest
                tmp = path.with_name(
                    f"{path.stem}.{uuid.uuid4().hex[:12]}.tmp"
                )
                try:
                    with open(tmp, "w", encoding="utf-8") as fh:
                        json.dump(dataclasses.asdict(updated), fh, indent=2)
                        fh.flush()
                        os.fsync(fh.fileno())
                    if not _safe_replace(tmp, path):
                        raise OSError("manifest rename failed after retries")
                finally:
                    tmp.unlink(missing_ok=True)
                return updated
            finally:
                _release_file_lock(file_lock)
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
        tmp = self._index_path.with_name(f"index.{uuid.uuid4().hex[:12]}.tmp")
        with open(tmp, "w", encoding="utf-8") as fh:
            json.dump(self._index, fh, indent=2)
        if not _safe_replace(tmp, self._index_path):
            tmp.unlink(missing_ok=True)
            raise OSError("could not persist index.json")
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
    def _chunk_path(self, file_id: str, chunk_index: int) -> Path:
        return self._chunks / _chunk_filename(file_id, chunk_index)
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
        tmp  = dest.with_name(f"{dest.name}.{uuid.uuid4().hex[:12]}.tmp")
        try:
            with open(tmp, "wb") as fh:
                fh.write(data)
            if not _safe_replace(tmp, dest):
                raise OSError("could not rename chunk temp file into place")
        except OSError as exc:
            print(f"[PeerStore] ERROR writing chunk {file_id[:8]}…[{chunk_index}]: {exc}")
            tmp.unlink(missing_ok=True)
            return False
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
<<<<<<< Updated upstream:6.2_storage_on_each_peer/peer_storage.py

    # ── Manifest persistence ──────────────────────────────────────────────────
    def store_manifest(self, manifest: FileManifest) -> Path:
        """
        Save a FileManifest to disk so this peer knows about the file even
        before it holds any chunks.

        Returns the path of the saved manifest file.
        """
        self._manifests.mkdir(parents=True, exist_ok=True)
        dest = self._manifests / _manifest_filename(manifest.file_id)
        import dataclasses
        tmp = dest.with_suffix(".json.tmp")
        with open(tmp, "w", encoding="utf-8") as fh:
            json.dump(dataclasses.asdict(manifest), fh, indent=2)
        tmp.replace(dest)
        return dest

=======
    def store_manifest(self, manifest: FileManifest) -> Path:
        """Save a manifest safely across threads and peer processes.
        The write happens to a unique temp file and is published with a
        retried os.replace while holding the sidecar file lock, so two
        concurrent writers (different peers, or the join/leave + download
        threads of one peer) never lose each other's updates.
        """
        import dataclasses
        with self._lock:
            self._manifests.mkdir(parents=True, exist_ok=True)
            dest = self._manifests / _manifest_filename(manifest.file_id)
            lock_path = dest.with_suffix(dest.suffix + ".lock")
            file_lock = _acquire_file_lock(lock_path)
            try:
                tmp = dest.with_name(
                    f"{dest.stem}.{uuid.uuid4().hex[:12]}.tmp"
                )
                try:
                    with open(tmp, "w", encoding="utf-8") as fh:
                        json.dump(dataclasses.asdict(manifest), fh, indent=2)
                        fh.flush()
                        os.fsync(fh.fileno())
                    if not _safe_replace(tmp, dest):
                        raise OSError(
                            f"manifest rename failed after retries: {dest}"
                        )
                finally:
                    tmp.unlink(missing_ok=True)
                return dest
            finally:
                _release_file_lock(file_lock)
>>>>>>> Stashed changes:storage_on_each_peer/peer_storage.py
    def load_manifest(self, file_id: str) -> Optional[FileManifest]:
        """
        Load a FileManifest by file_id.  Returns None if not found.
        Takes the same sidecar lock as store_manifest() so a writer from
        another process cannot race us while we read (the original
        lock-free read was one source of the WinError 5 failures).
        """
        path = self._manifests / _manifest_filename(file_id)
        if not path.is_file():
            return None
        lock_path = path.with_suffix(path.suffix + ".lock")
        file_lock = _acquire_file_lock(lock_path)
        try:
            with self._lock:
                try:
                    with open(path, "r", encoding="utf-8") as fh:
                        data = json.load(fh)
                except (OSError, json.JSONDecodeError):
                    return None
            return FileManifest(**data)
        finally:
            _release_file_lock(file_lock)
    def list_files(self) -> List[str]:
        """Return file_ids for which this peer holds a manifest."""
        return [
            p.stem.replace(".manifest", "")
            for p in self._manifests.glob("*.manifest.json")
        ]
    def physical_chunks(self, file_id: Optional[str] = None) -> List[Tuple[str, int]]:
        """
        Scan the chunks/ directory and report every chunk file that actually
        exists on disk, regardless of what index.json claims.
        This is the *physical* source of truth; index.json and the manifests
        are only *metadata* that can drift out of sync with it (the
        orphaned-copy problem in §6.2 of the project document).  Returns a
        sorted list of (file_id, chunk_index) tuples.
        """
        result: List[Tuple[str, int]] = []
        pattern = f"{file_id}_*.chunk" if file_id is not None else "*.chunk"
        for path in self._chunks.glob(pattern):
            name = path.name
            if not name.endswith(".chunk") or ".tmp" in name:
                continue
            try:
                fid, idx_s = name[: -len(".chunk")].rsplit("_", 1)
                idx = int(idx_s)
            except ValueError:
                continue
            if file_id is not None and fid != file_id:
                continue
            result.append((fid, idx))
        result.sort()
        return result
    def audit(self, self_peer_id: Optional[int] = None) -> dict:
        """
        Compare the physical chunk files on disk with the metadata
        (index.json + manifests).  Returns:
          {
            "verified":      [(file_id, idx), …]  physical + index + manifest
                                     hash all agree
            "orphaned":      [(file_id, idx), …]  physical copy exists (hash
                                     verified) but this peer was missing from
                                     index.json → just re-registered
            "stale_index":  [(file_id, idx), …]  in index.json but the file
                                     is gone/corrupt → just removed
            "phantom":      [(file_id, idx), …]  manifest lists *our* peer
                                     as a holder but we have no valid copy
            "corrupt":      [(file_id, idx, expected_hash), …]
          }
        Classification is local only: what this peer's own disks and
        metadata agree on.  Checking *other* peers' physical copies belongs
        to the network-level reconcile (NetworkLifecycleManager, which sees
        every peer's manifest).  Pass *self_peer_id* to also flag chunks
        whose manifest lists this peer as a holder but for which we have
        no valid copy ("phantom holder record on our own manifest").
        """
        audit: Dict[str, list] = {
            "verified": [], "orphaned": [], "stale_index": [],
            "phantom": [], "corrupt": [],
        }
        for fid, idx in self.physical_chunks():
            in_index = False
            with self._lock:
                in_index = idx in self._index.get(fid, [])
            manifest = self.load_manifest(fid)
            if manifest is None or idx >= len(manifest.chunk_hashes):
                if not in_index:
                    with self._lock:
                        self._index_add(fid, idx)
                continue
            expected = manifest.chunk_hashes[idx]
            if not self.verify_chunk(fid, idx, expected):
                audit["corrupt"].append((fid, idx, expected))
                continue
            if in_index:
                audit["verified"].append((fid, idx))
            else:
                with self._lock:
                    self._index_add(fid, idx)
                audit["orphaned"].append((fid, idx))
        for fid, idx in self.list_chunks():
            manifest = self.load_manifest(fid)
            if manifest is None or idx >= len(manifest.chunk_hashes):
                continue
            if not self.verify_chunk(fid, idx, manifest.chunk_hashes[idx]):
                with self._lock:
                    self._index_remove(fid, idx)
                audit["stale_index"].append((fid, idx))
        if self_peer_id is not None:
            for fid in self.list_files():
                manifest = self.load_manifest(fid)
                if manifest is None:
                    continue
                for idx, holders in enumerate(manifest.replicas):
                    if idx >= len(manifest.chunk_hashes):
                        continue
                    listed = any(
                        isinstance(h, dict) and h.get("peer_id") == self_peer_id
                        for h in holders
                    )
                    if listed and not self.verify_chunk(
                        fid, idx, manifest.chunk_hashes[idx]
                    ):
                        audit["phantom"].append((fid, idx))
        for key in audit:
            audit[key] = sorted(set(audit[key]))
        return audit
    def reindex(self) -> int:
        """
        Rebuild index.json from the physical chunks/ directory.
        Use after a crash or any suspected index drift.  Returns the number
        of entries repaired (added + removed).
        """
        repaired = 0
        physical = set(self.physical_chunks())
        with self._lock:
            for fid, indices in list(self._index.items()):
                for idx in list(indices):
                    if (fid, idx) not in physical:
                        indices.remove(idx)
                        repaired += 1
                if not indices:
                    del self._index[fid]
            for fid, idx in physical:
                if idx not in self._index.get(fid, []):
                    self._index_add(fid, idx)
                    repaired += 1
        return repaired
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
if __name__ == "__main__":
    import tempfile, random
<<<<<<< Updated upstream:6.2_storage_on_each_peer/peer_storage.py
    sys.path.insert(0, str(Path(__file__).parent.parent / "6.1_chunking_and_metadata"))
    from chunking_metadata import split_file, CHUNK_SIZE, iter_chunks

    # 1. Create a 2.5 MiB random test file
=======
    from chunking_and_metadata import split_file, CHUNK_SIZE, iter_chunks
>>>>>>> Stashed changes:storage_on_each_peer/peer_storage.py
    tmp_file = Path(tempfile.mktemp(suffix=".bin"))
    tmp_file.write_bytes(bytes(random.getrandbits(8) for _ in range(int(2.5 * 1024 * 1024))))
    print(f"[6.2] Test file : {tmp_file}  ({tmp_file.stat().st_size:,} bytes)")
    manifest = split_file(tmp_file)
    print(f"[6.2] file_id   : {manifest.file_id[:16]}…  chunks={manifest.chunk_count}")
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
    assert store.has_chunk(manifest.file_id, 0)
    data0 = store.load_chunk(manifest.file_id, 0)
    assert hashlib.sha256(data0).hexdigest() == manifest.chunk_hashes[0]
    print("[6.2] load_chunk + hash verify OK")
    assert store.verify_chunk(manifest.file_id, 0, manifest.chunk_hashes[0])
    print("[6.2] verify_chunk OK")
    bad_hash = "0" * 64
    ok = store.store_chunk(manifest.file_id, 99, b"garbage", bad_hash)
    assert not ok
    print("[6.2] Bad-hash rejection OK")
    store.delete_chunk(manifest.file_id, 0)
    assert not store.has_chunk(manifest.file_id, 0)
    print("[6.2] delete_chunk OK")
    store.show(verbose=True)
    m2 = store.load_manifest(manifest.file_id)
    assert m2 is not None and m2.file_id == manifest.file_id
    print("[6.2] manifest round-trip OK")
    tmp_file.unlink()
    shutil.rmtree(store_dir)
    print("[6.2] All checks passed ✓")
