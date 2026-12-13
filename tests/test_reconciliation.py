"""
tests/test_reconciliation.py
=============================
Regression tests for the manifest ↔ physical-storage consistency problem
identified in the CN-PROJ-TESTING handoff:
  • Orphaned chunk copies: a valid physical chunk file that no manifest
    lists as a holder (e.g. a downloaded copy that was never registered,
    or a holder that lost its manifest entry after a crash).
  • Phantom holders: a manifest entry that lists a peer which does not
    actually hold the chunk.
  • Stale index: index.json out of sync with the physical chunks/ dir.
  • Peer restart: a peer reopens its storage directory after a crash;
    its chunk files survive, its manifests may not.
  • Concurrent manifest / chunk writes: several threads hammering the
    same manifest or the same chunk file must not corrupt either
    (the WinError 5 / lost-update class of bugs).
  • All-sources-unavailable: reconciliation must report honestly and
    never hang.
  • Mid-download crash: a simulated peer that dies partway through a
    download; the download must complete via the surviving replicas.
These are in-process tests (real PeerStore directories, real threads,
real file locking) – they intentionally do NOT use real UDP sockets;
the real-socket version of the mid-download crash lives in
tests/test_real_udp_download.py.
"""
import hashlib
import json
import random
import shutil
import tempfile
import threading
import unittest
from pathlib import Path
from typing import Dict
from chunking_and_metadata import split_file, iter_chunks, CHUNK_SIZE
from storage_on_each_peer import PeerStore
from replica_placement import ReplicaPlanner, REPLICATION_FACTOR
from new_peers_and_departures import (
    JoinSyncManager,
    plan_reconciliation,
    execute_plan,
)
from reliability_and_parallel_download import SimulatedPeer, DownloadScheduler
def _build_initial_mesh(tmp_root: Path, num_peers: int = 4,
                        file_size: int = 2 * 1024 * 1024):
    peers = [
        {"peer_id": i + 1, "addr": "127.0.0.1", "port": 5000 + i + 1}
        for i in range(num_peers)
    ]
    peer_stores: Dict[int, PeerStore] = {}
    for pd in peers:
        pid = pd["peer_id"]
        peer_stores[pid] = PeerStore(tmp_root / f"peer_{pid}")
    test_file = tmp_root / "src.bin"
    test_file.write_bytes(
        bytes(random.getrandbits(8) for _ in range(file_size))
    )
    manifest = split_file(test_file)
    planner = ReplicaPlanner(peers)
    planner.update_manifest(manifest)
    for chunk_idx, chunk_data in iter_chunks(test_file, CHUNK_SIZE):
        for holder in manifest.replicas[chunk_idx]:
            pid = holder["peer_id"]
            peer_stores[pid].store_chunk(
                manifest.file_id, chunk_idx, chunk_data,
                manifest.chunk_hashes[chunk_idx],
            )
            peer_stores[pid].store_manifest(manifest)
    test_file.unlink()
    return manifest, peers, peer_stores
def _load_manifest_into_all(stores, manifest):
    for store in stores.values():
        store.store_manifest(manifest)
def _remove_holder_from_manifests(stores, file_id, idx, peer_id):
    for store in stores.values():
        m = store.load_manifest(file_id)
        if m is None or idx >= len(m.replicas):
            continue
        m.replicas[idx] = [
            h for h in m.replicas[idx]
            if not (isinstance(h, dict) and h.get("peer_id") == peer_id)
        ]
        store.store_manifest(m)
class TestReconciliation(unittest.TestCase):
    def setUp(self):
        self._tmpdir = Path(tempfile.mkdtemp(prefix="trec_"))
    def tearDown(self):
        shutil.rmtree(self._tmpdir, ignore_errors=True)
    def test_R1_orphaned_copy_registered(self):
        manifest, peers, stores = _build_initial_mesh(self._tmpdir)
        fid = manifest.file_id
        chunk3 = stores[4].load_chunk(fid, 3) if stores[4].has_chunk(fid, 3)\
            else stores[1].load_chunk(fid, 3)
        stores[4].store_chunk(fid, 3, chunk3, manifest.chunk_hashes[3])
        _remove_holder_from_manifests(stores, fid, 3, 4)
        current = stores[1].load_manifest(fid)
        plan = plan_reconciliation(
            my_pid=4,
            live_ids={1, 2, 3, 4},
            stores=stores,
            manifests=[current],
        )
        self.assertIn((fid, 3), plan["register"],
                      "Orphaned copy must be scheduled for self-registration")
        out = execute_plan(plan, stores, [current], my_pid=4,
                           live_ids={1, 2, 3, 4})
        for store in stores.values():
            m = store.load_manifest(fid)
            listed = {h.get("peer_id") for h in m.replicas[3]
                     if isinstance(h, dict)}
            self.assertIn(4, listed,
                          "Peer 4 must be listed as a holder of chunk 3 "
                          "after reconciliation")
            for idx in range(m.chunk_count):
                holders = {h.get("peer_id") for h in m.replicas[idx]
                           if isinstance(h, dict)}
                self.assertGreaterEqual(len(holders), REPLICATION_FACTOR,
                                        f"chunk {idx} lost replication")
    def test_R2_phantom_holder_pruned(self):
        manifest, peers, stores = _build_initial_mesh(self._tmpdir)
        fid = manifest.file_id
        for store in stores.values():
            m = store.load_manifest(fid)
            m.replicas[7].append({"peer_id": 2, "addr": "127.0.0.1",
                                  "port": 5002})
            store.store_manifest(m)
        stores[2].delete_chunk(fid, 7)
        current = stores[1].load_manifest(fid)
        plan = plan_reconciliation(
            my_pid=2, live_ids={1, 2, 3, 4}, stores=stores,
            manifests=[current],
        )
        self.assertIn((fid, 7), plan["prune"],
                      "Phantom holder record must be pruned")
        out = execute_plan(plan, stores, [current], my_pid=2,
                          live_ids={1, 2, 3, 4})
        m = stores[3].load_manifest(fid)
        holders = {h.get("peer_id") for h in m.replicas[7]
                   if isinstance(h, dict)}
        self.assertNotIn(2, holders,
                         "Peer 2 must no longer be listed for chunk 7")
    def test_R3_under_replicated_repaired(self):
        manifest, peers, stores = _build_initial_mesh(self._tmpdir)
        fid = manifest.file_id
        stores[1].delete_chunk(fid, 12)
        for store in stores.values():
            m = store.load_manifest(fid)
            m.replicas[12] = [
                {"peer_id": 2, "addr": "127.0.0.1", "port": 5002},
            ]
            store.store_manifest(m)
        plan = plan_reconciliation(
            my_pid=2, live_ids={1, 2, 3, 4}, stores=stores,
            manifests=[manifest],
        )
        self.assertTrue(any(
            f == fid and i == 12 and s == 2 for (f, i, s, d) in plan["sends"]
        ), "Peer 2 must be scheduled to repair chunk 12")
        out = execute_plan(plan, stores, [manifest], my_pid=2,
                          live_ids={1, 2, 3, 4})
        holders = {
            pid for pid in (1, 2, 3, 4)
            if stores[pid].has_chunk(fid, 12)
            and stores[pid].verify_chunk(fid, 12, manifest.chunk_hashes[12])
        }
        self.assertGreaterEqual(
            len(holders), REPLICATION_FACTOR,
            f"chunk 12 must be re-replicated, holders={holders}",
        )
        self.assertNotIn((fid, 12), out["weak"])
    def test_R4_peer_restart_rebuilds_index(self):
        manifest, peers, stores = _build_initial_mesh(self._tmpdir)
        fid = manifest.file_id
        expected = set(stores[1].physical_chunks(fid))
        self.assertTrue(expected, "Peer 1 must hold some chunks")
        stores[1]._index_path.write_text("{}")
        restarted = PeerStore(self._tmpdir / "peer_1")
        self.assertEqual(restarted.list_chunks(fid), [])
        self.assertEqual(
            set(restarted.physical_chunks(fid)),
            expected,
            "Physical chunk scan must match what peer 1 held before restart",
        )
        self.assertEqual(restarted.reindex(), len(expected))
        self.assertEqual(
            set(restarted.list_chunks(fid)), expected,
            "reindex() must rebuild index.json from the chunks/ directory",
        )
        for f, idx in expected:
            self.assertTrue(
                restarted.verify_chunk(f, idx, manifest.chunk_hashes[idx]),
                f"chunk {idx} failed verification after restart",
            )
        audit = restarted.audit()
        self.assertEqual(audit["stale_index"], [])
        self.assertEqual(audit["orphaned"], [])
    def test_R5_audit_cleans_stale_index(self):
        manifest, peers, stores = _build_initial_mesh(self._tmpdir)
        fid = manifest.file_id
        idx = 5
        stores[1].delete_chunk(fid, idx)                                
        stores[1]._index_add(fid, idx)
        audit = stores[1].audit()
        self.assertIn((fid, idx), audit["stale_index"])
        self.assertFalse(stores[1].has_chunk(fid, idx))
    def test_R6_concurrent_manifest_writes(self):
        manifest, peers, stores = _build_initial_mesh(self._tmpdir)
        fid = manifest.file_id
        threads = []
        errors: list = []
        base_manifest = stores[1].load_manifest(fid)
        base_replicas = [
            [dict(h) for h in base_manifest.replicas[i]]
            for i in range(base_manifest.chunk_count)
        ]
        def writer(thread_id: int):
            try:
                for i in range(10):
                    with stores[1].with_lock():
                        m = stores[1].load_manifest(fid)
                        m.replicas[thread_id % m.chunk_count].append(
                            {"peer_id": 9000 + thread_id,
                             "addr": "127.0.0.1", "port": 5000 + i}
                        )
                        stores[1].store_manifest(m)
            except Exception as exc:                             
                errors.append(exc)
        for t in range(8):
            p = threading.Thread(target=writer, args=(t,))
            threads.append(p)
            p.start()
        for p in threads:
            p.join()
        self.assertEqual(errors, [], f"Concurrent manifest writes raised: {errors}")
        m = stores[1].load_manifest(fid)
        self.assertIsNotNone(m, "Manifest must survive 8 concurrent writers")
        for t in range(8):
            listed = {
                h.get("peer_id") for h in m.replicas[t % m.chunk_count]
                if isinstance(h, dict)
            }
            self.assertIn(9000 + t, listed,
                          f"Thread {t} lost its manifest update")
    def test_R7_concurrent_chunk_store(self):
        manifest, peers, stores = _build_initial_mesh(self._tmpdir)
        fid = manifest.file_id
        data = stores[1].load_chunk(fid, 0)
        expected_hash = manifest.chunk_hashes[0]
        results: Dict[int, bool] = {}
        errors: list = []
        def storer(tid: int):
            try:
                results[tid] = stores[1].store_chunk(fid, 0, data,
                                                     expected_hash)
            except Exception as exc:                             
                errors.append(exc)
        threads = [threading.Thread(target=storer, args=(i,)) for i in range(8)]
        for p in threads:
            p.start()
        for p in threads:
            p.join()
        self.assertEqual(errors, [])
        self.assertTrue(all(results.values()),
                         "Every concurrent store_chunk must succeed")
        self.assertTrue(
            stores[1].verify_chunk(fid, 0, expected_hash),
            "Chunk file must be intact after concurrent writes",
        )
        self.assertFalse(
            list(stores[1]._chunks.glob(f"{fid}_0.*.tmp")),
            "No leftover chunk temp files",
        )
    def test_R8_all_sources_unavailable_reported(self):
        manifest, peers, stores = _build_initial_mesh(self._tmpdir)
        fid = manifest.file_id
        for pid in (1, 2, 3, 4):
            stores[pid].delete_chunk(fid, 10)
        for store in stores.values():
            m = store.load_manifest(fid)
            m.replicas[10] = [
                {"peer_id": 1, "addr": "127.0.0.1", "port": 5001},
                {"peer_id": 2, "addr": "127.0.0.1", "port": 5002},
            ]
            store.store_manifest(m)
        import time as _time
        t0 = _time.monotonic()
        plan = plan_reconciliation(
            my_pid=3, live_ids={1, 2, 3, 4}, stores=stores,
            manifests=[manifest],
        )
        out = execute_plan(plan, stores, [manifest], my_pid=3,
                          live_ids={1, 2, 3, 4})
        elapsed = _time.monotonic() - t0
        self.assertIn((fid, 10), out["weak"],
                      "Chunk with no source must be reported, not fabricated")
        self.assertFalse(any(
            f == fid and i == 10 for (f, i, _s, _d) in out["sends"]
        ), "No transfer can be scheduled without a verified source")
        self.assertLess(elapsed, 5.0, "Must not hang on unavailable chunks")
    def test_R9_join_source_fallback_across_drift(self):
        manifest, peers_4, stores = _build_initial_mesh(self._tmpdir)
        fid = manifest.file_id
        data12 = stores[1].load_chunk(fid, 12)
        stores[4].store_chunk(fid, 12, data12, manifest.chunk_hashes[12])
        for pid in (1, 2):
            stores[pid].delete_chunk(fid, 12)
        new_peer = {"peer_id": 5, "addr": "127.0.0.1", "port": 5005}
        peers_5 = peers_4 + [new_peer]
        stores[5] = PeerStore(self._tmpdir / "peer_5")
        mgr = JoinSyncManager([manifest], stores, peers_4, peers_5)
        result = mgr.sync_new_peer(new_peer)
        self.assertEqual(
            result.under_replicated, [],
            "Drifted chunk must be recoverable via physical fallback",
        )
        planner = ReplicaPlanner(peers_5)
        for h in planner.assign(12):
            pid = h["peer_id"]
            self.assertTrue(
                stores[pid].has_chunk(fid, 12),
                f"Peer {pid} (new holder of chunk 12) must hold it",
            )
    def test_R10_mid_download_crash_failover(self):
        manifest, peers, stores = _build_initial_mesh(self._tmpdir,
                                                      file_size=4 * 1024 * 1024)
        sim = {
            pid: SimulatedPeer(pid, stores[pid],
                               kill_after_chunks=(5 if pid == 2 else 0))
            for pid in (1, 2, 3, 4)
        }
        local = PeerStore(self._tmpdir / "downloader")
        sched = DownloadScheduler(manifest, sim, local, self._tmpdir / "out")
        result = sched.download()
        self.assertTrue(result.success, "Download must complete after crash")
        self.assertTrue(result.full_hash_ok, "SHA-256 must match")
        self.assertEqual(result.unavailable, [],
                         "No chunk may be unavailable after failover")
        served_by_2 = sum(1 for p in result.peer_map.values() if p == 2)
        self.assertGreaterEqual(served_by_2, 1,
                                "Peer 2 must have served chunks before dying")
        self.assertLess(served_by_2, 32,
                        "Peer 2 must be cut off by the simulated crash")
        surviving = {p for p in set(result.peer_map.values()) if p != 2}
        self.assertGreaterEqual(len(surviving), 1,
                                "Surviving peers must cover the lost chunks")
if __name__ == "__main__":
    unittest.main(verbosity=2)
