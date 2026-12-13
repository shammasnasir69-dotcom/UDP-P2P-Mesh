"""
tests/test_real_udp_download.py
=================================
Real-UDP version of the "source failure during an active download"
demonstration (PRIORITY 4 of the handoff doc).
Unlike test_parallel_download.py (which uses SimulatedPeer, in-process),
this test runs four independent FileSharingManager instances, each on its
own UDP socket on 127.0.0.1 with its own receiver thread:
  source peer 1   1001
  source peer 2   1002   <- the peer that dies mid-download
  source peer 3   1003
  downloader       2000
Chunks travel the real protocol path:
  downloader --CHUNK_REQUEST--> source
  source     --CHUNK_DATA frag--> downloader  (per-fragment CHUNK_ACK)
  downloader stores each reassembled chunk and verifies its SHA-256.
The "death" of peer 2 uses the same test-only fault-injection hooks that
the live demo uses (P2P_TEST_SILENT_AFTER / P2P_TEST_CHUNK_DELAY env vars,
off by default in production) -- here set as attributes so the test stays
hermetic: after completing a fixed number of chunks, peer 2 stops
answering, exactly like a process that crashed mid-download.  The
DownloadScheduler must complete the file from the surviving replicas.
Coverage:
  U1  A source going silent mid-download (served 2 of its 5 chunks, then
      dies on the 3rd): the download still completes, full-file SHA-256
      matches, and the remaining chunks fail over to surviving peers.
  U2  A source that is already dead when the download starts: chunks that
      list it first still complete via the surviving replica (bounded wait,
      no hang), full-file SHA-256 matches.
"""
import hashlib
import os
import shutil
import socket
import tempfile
import threading
import unittest
from collections import Counter
from pathlib import Path
from chunking_and_metadata import split_file, iter_chunks
from replica_placement import ReplicaPlanner
from file_sharing import FileSharingManager
from protocol import MessageType, parse_packet
from reliability_and_parallel_download import UdpPeer, DownloadScheduler
SOURCE_IDS = (1001, 1002, 1003)
DOWNLOADER_ID = 2000
FILE_BYTES = 960 * 1024                               
def _start_receiver(sock, manager):
    """Daemon thread that dispatches incoming protocol packets to the
    right FileSharingManager handler (same dispatch the app does for its
    own socket)."""
    def loop():
        while True:
            try:
                data, address = sock.recvfrom(65536)
            except OSError:
                return                                            
            try:
                msg_type, sender_id, _seq, payload = parse_packet(data)
            except ValueError:
                continue
            if msg_type == MessageType.CHUNK_REQUEST:
                manager.handle_chunk_request(sender_id, payload, sock, address)
            elif msg_type == MessageType.CHUNK_DATA:
                manager.handle_chunk_data(sender_id, payload, sock, address)
            elif msg_type == MessageType.CHUNK_ACK:
                manager.handle_chunk_ack(sender_id, payload)
            elif msg_type == MessageType.CHUNK_STORE:
                manager.handle_chunk_fragment(sender_id, payload, sock, address)
            elif msg_type == MessageType.CHUNK_STORED:
                manager.handle_chunk_stored(sender_id, payload)
            elif msg_type == MessageType.REPLICA_UPDATE:
                manager.handle_replica_update(sender_id, payload)
            elif msg_type == MessageType.FILE_ANNOUNCE:
                manager.handle_file_announce(payload)
    thread = threading.Thread(target=loop, daemon=True)
    thread.start()
    return thread
class RealUdpDownloadTest(unittest.TestCase):
    def setUp(self):
        self.raw = os.urandom(FILE_BYTES)
        base = Path(tempfile.mkdtemp(prefix="real_udp_test_"))
        self.addCleanup(shutil.rmtree, base, ignore_errors=True)
        file_path = base / "payload.bin"
        file_path.write_bytes(self.raw)
        manifest = split_file(str(file_path))
        planner = ReplicaPlanner([
            {"peer_id": pid, "addr": "127.0.0.1", "port": 0}
            for pid in SOURCE_IDS
        ])
        planner.update_manifest(manifest)
        self.managers = {}
        self.socks = {}
        for pid in SOURCE_IDS:
            store_dir = base / f"store_{pid}"
            mgr = FileSharingManager(pid, str(store_dir))
            mgr.store.store_manifest(manifest)
            for index, data in iter_chunks(file_path, manifest.chunk_size):
                holders = manifest.replicas[index]
                if any(h["peer_id"] == pid for h in holders):
                    mgr.store.store_chunk(
                        file_id=manifest.file_id,
                        chunk_index=index,
                        data=data,
                        expected_hash=manifest.chunk_hashes[index],
                    )
            sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
            sock.bind(("127.0.0.1", 0))
            self.managers[pid] = mgr
            self.socks[pid] = sock
            mgr.sock = sock
            _start_receiver(sock, mgr)
            self.addCleanup(sock.close)
        self.dl_mgr = FileSharingManager(DOWNLOADER_ID, str(base / "store_dl"))
        self.dl_sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        self.dl_sock.bind(("127.0.0.1", 0))
        self.dl_mgr.sock = self.dl_sock
        _start_receiver(self.dl_sock, self.dl_mgr)
        self.addCleanup(self.dl_sock.close)
        self.manifest = manifest
        self.output_dir = base / "output"
    def _ports(self):
        return {
            pid: sock.getsockname()[1] for pid, sock in self.socks.items()
        }
    def _download(self, max_workers=8):
        sources = {
            pid: UdpPeer(pid, "127.0.0.1", port, self.dl_mgr)
            for pid, port in self._ports().items()
        }
        scheduler = DownloadScheduler(
            manifest=self.manifest,
            sim_peers=sources,
            local_store=self.dl_mgr.store,
            output_dir=self.output_dir,
            max_workers=max_workers,
        )
        return scheduler.download()
    def _verify_output(self, result):
        self.assertTrue(result.success, f"download failed: {result.stats}")
        self.assertTrue(result.full_hash_ok, "full-file SHA-256 mismatch")
        self.assertEqual(result.unavailable, [], "unexpectedly unavailable chunks")
        out = Path(result.output_path)
        self.assertTrue(out.exists())
        self.assertEqual(out.stat().st_size, FILE_BYTES)
        self.assertEqual(hashlib.sha256(out.read_bytes()).hexdigest(),
                         self.manifest.file_id)
        self.assertEqual(out.read_bytes(), self.raw)
        for idx in range(self.manifest.chunk_count):
            self.assertTrue(
                self.dl_mgr.store.has_chunk(self.manifest.file_id, idx),
                f"chunk {idx} missing from downloader store",
            )
    def test_mid_download_source_death_failover(self):
        """U1: peer 2 completes 2 chunks then goes silent WHILE the download
        is in flight; the remaining chunks must fail over to surviving peers."""
        dead = self.managers[1002]
        dead._test_silent_after = 2                                          
        result = self._download(max_workers=1)
        self._verify_output(result)
        counts = Counter(result.peer_map.values())
        self.assertEqual(counts[1002], 2,
                         "1002 should serve exactly 2 chunks before dying")
        self.assertIn(1003, counts, "no failover to surviving replica happened")
        self.assertEqual(set(counts), {1001, 1002, 1003},
                         "download should use the multi-source placement")
        self.assertEqual(dead._chunks_served, 2)
    def test_already_dead_source_failover(self):
        """U2: peer 2 is silent from the start; every chunk that lists it
        must complete via the surviving replica within the bounded wait."""
        dead = self.managers[1002]
        dead._test_silent_after = 1
        dead._silent_to.add(DOWNLOADER_ID)                               
        result = self._download()
        self._verify_output(result)
        counts = Counter(result.peer_map.values())
        self.assertNotIn(1002, counts,
                         "a dead source must not appear as a serving peer")
        self.assertIn(1003, counts)
        self.assertIn(1001, counts)
if __name__ == "__main__":
    unittest.main(verbosity=2)
