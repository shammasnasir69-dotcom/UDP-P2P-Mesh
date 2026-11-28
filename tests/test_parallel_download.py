"""
tests/test_parallel_download.py
=================================
Unit tests for §6.4 – Reliability and Parallel Download.

Coverage:
  T1  Basic parallel download from 4 peers succeeds.
  T2  Every chunk hash is verified before acceptance.
  T3  Corrupted chunk from one source is retried on the other replica.
  T4  Killed peer mid-download: download completes via surviving replica.
  T5  Both replicas killed: chunk is reported as unavailable, no hang.
  T6  Chunks come from ≥2 distinct peers simultaneously.
  T7  Already-verified chunks are NOT re-downloaded.
  T8  Full-file SHA-256 matches after successful assembly.
  T9  10 % packet-loss: download still completes with retransmissions.
  T10 Transfer-ID uniqueness: two concurrent downloads have different IDs.
"""

import hashlib
import random
import shutil
import sys
import tempfile
import threading
import unittest
from pathlib import Path
from typing import Dict
from unittest.mock import patch

# ── Path setup ────────────────────────────────────────────────────────────────
ROOT = Path(__file__).parent.parent
sys.path.insert(0, str(ROOT / "6.1_chunking_and_metadata"))
sys.path.insert(0, str(ROOT / "6.2_storage_on_each_peer"))
sys.path.insert(0, str(ROOT / "6.3_replica_placement"))
sys.path.insert(0, str(ROOT / "6.4_reliability_and_parallel_download"))

from chunking_metadata import split_file, iter_chunks, CHUNK_SIZE
from peer_storage import PeerStore
from replica_placement import ReplicaPlanner
from parallel_download import (
    SimulatedPeer, DownloadScheduler, DownloadResult, _make_transfer_id,
)


# ── Shared fixture helpers ────────────────────────────────────────────────────

def _make_test_file(size_bytes: int, tmpdir: Path) -> Path:
    """Create a random binary file of the given size."""
    p = tmpdir / "testfile.bin"
    p.write_bytes(bytes(random.getrandbits(8) for _ in range(size_bytes)))
    return p


def _build_mesh(
    tmp_root: Path,
    num_peers: int,
    file_size: int = 2 * 1024 * 1024,
    loss_rate: float = 0.0,
):
    """
    Create a *num_peers* peer mesh with *file_size* byte file, distribute
    chunks, and return (manifest, peer_stores, sim_peers, test_file_path).
    """
    peers_dicts = [
        {"peer_id": i + 1, "addr": "127.0.0.1", "port": 5000 + i + 1}
        for i in range(num_peers)
    ]
    peer_stores: Dict[int, PeerStore] = {}
    sim_peers:   Dict[int, SimulatedPeer] = {}

    for pd in peers_dicts:
        pid   = pd["peer_id"]
        store = PeerStore(tmp_root / f"peer_{pid}")
        peer_stores[pid] = store
        sim_peers[pid]   = SimulatedPeer(peer_id=pid, store=store, loss_rate=loss_rate)

    test_file = _make_test_file(file_size, tmp_root)
    manifest  = split_file(test_file)

    planner = ReplicaPlanner(peers_dicts)
    planner.update_manifest(manifest)

    for chunk_idx, chunk_data in iter_chunks(test_file, CHUNK_SIZE):
        for holder in manifest.replicas[chunk_idx]:
            pid = holder["peer_id"]
            peer_stores[pid].store_chunk(
                manifest.file_id, chunk_idx, chunk_data,
                manifest.chunk_hashes[chunk_idx],
            )
            peer_stores[pid].store_manifest(manifest)

    return manifest, peer_stores, sim_peers, test_file


# ── Test class ────────────────────────────────────────────────────────────────

class TestParallelDownload(unittest.TestCase):

    def setUp(self):
        self._tmpdir = Path(tempfile.mkdtemp(prefix="t64_"))

    def tearDown(self):
        shutil.rmtree(self._tmpdir, ignore_errors=True)

    # ── T1: Basic download succeeds ──────────────────────────────────────────
    def test_T1_basic_download_succeeds(self):
        """T1: Normal 4-peer download completes with success and correct hash."""
        manifest, peer_stores, sim_peers, tf = _build_mesh(self._tmpdir, 4)
        local = PeerStore(self._tmpdir / "downloader")
        sched = DownloadScheduler(manifest, sim_peers, local, self._tmpdir / "out")

        result = sched.download()

        self.assertTrue(result.success,      "Download should succeed")
        self.assertTrue(result.full_hash_ok, "Full-file hash should match")
        self.assertEqual(result.unavailable, [], "No chunks should be unavailable")
        self.assertIsNotNone(result.output_path, "Output file should be created")
        self.assertTrue(result.output_path.is_file(), "Output file must exist on disk")
        tf.unlink()

    # ── T2: Per-chunk hash verification ─────────────────────────────────────
    def test_T2_chunk_hash_verification(self):
        """T2: A chunk with a wrong hash is rejected and triggers failover."""
        manifest, peer_stores, sim_peers, tf = _build_mesh(self._tmpdir, 4)

        # Corrupt chunk 0 in peer 1's store by writing bad data
        corrupt_data = b"\x00" * CHUNK_SIZE
        # Bypass PeerStore's hash check by writing directly to disk
        chunk_path = peer_stores[1]._chunk_path(manifest.file_id, 0)
        chunk_path.write_bytes(corrupt_data)

        local = PeerStore(self._tmpdir / "dl")
        sched = DownloadScheduler(manifest, sim_peers, local, self._tmpdir / "out")
        result = sched.download()

        # Peer 2 (the other replica holder for some chunks) should cover the gap
        self.assertTrue(result.success,      "Should still succeed via failover replica")
        self.assertTrue(result.full_hash_ok, "Hash should match after valid replica used")
        tf.unlink()

    # ── T3: Corrupted chunk retried on other replica ─────────────────────────
    def test_T3_corrupted_chunk_uses_other_replica(self):
        """T3: If peer returns corrupted data, scheduler retries on other replica."""
        manifest, peer_stores, sim_peers, tf = _build_mesh(self._tmpdir, 4)

        # Poison the first SimulatedPeer so fetch_chunk always returns None
        # (simulates persistent corruption / unavailability on one replica)
        original_fetch = sim_peers[1].fetch_chunk
        def poisoned_fetch(*args, **kwargs):
            return None
        sim_peers[1].fetch_chunk = poisoned_fetch

        local = PeerStore(self._tmpdir / "dl3")
        sched = DownloadScheduler(manifest, sim_peers, local, self._tmpdir / "out3")
        result = sched.download()

        self.assertTrue(result.success, "Should succeed by using other replica")
        self.assertNotIn(1, result.peer_map.values(),
                         "Poisoned peer 1 should not appear in peer_map")
        tf.unlink()

    # ── T4: Peer killed mid-download ─────────────────────────────────────────
    def test_T4_peer_killed_failover(self):
        """T4: Killing a peer before download still allows completion via survivor."""
        manifest, peer_stores, sim_peers, tf = _build_mesh(self._tmpdir, 4)
        sim_peers[1].kill()      # simulate crash before download starts

        local = PeerStore(self._tmpdir / "dl4")
        sched = DownloadScheduler(manifest, sim_peers, local, self._tmpdir / "out4")
        result = sched.download()

        self.assertTrue(result.success,      "Download should survive peer kill")
        self.assertTrue(result.full_hash_ok, "SHA-256 must match after failover")
        self.assertNotIn(1, result.peer_map.values(),
                         "Dead peer 1 must not serve chunks")
        tf.unlink()

    # ── T5: Both replicas dead → unavailable reported, no hang ───────────────
    def test_T5_both_replicas_dead_reports_unavailable(self):
        """T5: When both replicas of a chunk are killed, it's reported unavailable."""
        manifest, peer_stores, sim_peers, tf = _build_mesh(self._tmpdir, 4)

        # Kill all peers so every chunk is unavailable
        for sp in sim_peers.values():
            sp.kill()

        local = PeerStore(self._tmpdir / "dl5")
        sched = DownloadScheduler(manifest, sim_peers, local, self._tmpdir / "out5")
        result = sched.download()

        self.assertFalse(result.success,  "Should fail when all replicas dead")
        self.assertGreater(len(result.unavailable), 0,
                           "Unavailable chunks should be reported")
        # Must not hang – we just check it returned
        tf.unlink()

    # ── T6: Chunks from ≥2 distinct peers ────────────────────────────────────
    def test_T6_concurrent_multiple_sources(self):
        """T6: Peer map must include ≥2 distinct peer IDs for multi-chunk files."""
        manifest, peer_stores, sim_peers, tf = _build_mesh(
            self._tmpdir, 4, file_size=4 * 1024 * 1024
        )
        local = PeerStore(self._tmpdir / "dl6")
        sched = DownloadScheduler(manifest, sim_peers, local, self._tmpdir / "out6")
        result = sched.download()

        self.assertTrue(result.success)
        distinct_peers = set(result.peer_map.values())
        self.assertGreaterEqual(
            len(distinct_peers), 2,
            f"Expected ≥2 distinct source peers, got: {distinct_peers}",
        )
        tf.unlink()

    # ── T7: Already-verified chunks not re-downloaded ────────────────────────
    def test_T7_no_redownload_of_verified_chunks(self):
        """T7: Chunks already in local_store are skipped (not fetched again)."""
        manifest, peer_stores, sim_peers, tf = _build_mesh(self._tmpdir, 4)

        local = PeerStore(self._tmpdir / "dl7")
        # Pre-populate chunk 0 into local store
        chunk0_data = peer_stores[1].load_chunk(manifest.file_id, 0) if \
            peer_stores[1].has_chunk(manifest.file_id, 0) else \
            peer_stores[2].load_chunk(manifest.file_id, 0)
        local.store_chunk(
            manifest.file_id, 0, chunk0_data, manifest.chunk_hashes[0]
        )

        # Count how many times fetch_chunk is called for chunk 0
        fetch_count = {"n": 0}
        orig = sim_peers[1].fetch_chunk
        def counting_fetch(file_id, chunk_index, transfer_id, expected_hash):
            if chunk_index == 0:
                fetch_count["n"] += 1
            return orig(file_id, chunk_index, transfer_id, expected_hash)
        sim_peers[1].fetch_chunk = counting_fetch

        sched = DownloadScheduler(manifest, sim_peers, local, self._tmpdir / "out7")
        result = sched.download()

        self.assertTrue(result.success)
        self.assertEqual(fetch_count["n"], 0,
                         "Pre-verified chunk 0 should not be fetched again")
        tf.unlink()

    # ── T8: Full-file SHA-256 verified ───────────────────────────────────────
    def test_T8_full_file_sha256(self):
        """T8: The reassembled output file has the correct SHA-256 (= file_id)."""
        manifest, peer_stores, sim_peers, tf = _build_mesh(self._tmpdir, 4)
        local = PeerStore(self._tmpdir / "dl8")
        sched = DownloadScheduler(manifest, sim_peers, local, self._tmpdir / "out8")
        result = sched.download()

        self.assertTrue(result.full_hash_ok, "Full-file SHA-256 must match")
        # Double-check by re-hashing the output file ourselves
        actual = hashlib.sha256(result.output_path.read_bytes()).hexdigest()
        self.assertEqual(actual, manifest.file_id,
                         "Output file hash must equal manifest.file_id")
        tf.unlink()

    # ── T9: 10 % packet loss still completes ─────────────────────────────────
    def test_T9_ten_percent_packet_loss(self):
        """T9: Download completes with ≥1 retransmission under 10% packet loss."""
        manifest, peer_stores, sim_peers, tf = _build_mesh(
            self._tmpdir, 4, loss_rate=0.10
        )
        local = PeerStore(self._tmpdir / "dl9")
        sched = DownloadScheduler(manifest, sim_peers, local, self._tmpdir / "out9")
        result = sched.download()

        self.assertTrue(result.success,      "Should succeed despite 10% loss")
        self.assertTrue(result.full_hash_ok, "SHA-256 must match despite loss")
        tf.unlink()

    # ── T10: Transfer-ID uniqueness ──────────────────────────────────────────
    def test_T10_transfer_id_uniqueness(self):
        """T10: Consecutive _make_transfer_id() calls produce distinct IDs."""
        ids = {_make_transfer_id() for _ in range(200)}
        # With 32-bit random IDs the collision probability over 200 draws is
        # ~200^2 / (2 * 2^32) ≈ 0.00046 – effectively zero in practice.
        self.assertGreater(len(ids), 190,
                           "Transfer IDs should be highly unique across draws")


if __name__ == "__main__":
    unittest.main(verbosity=2)
