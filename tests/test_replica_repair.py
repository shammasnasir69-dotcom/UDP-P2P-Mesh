"""Regression tests for replica repair, run over real UDP sockets on
localhost. Every remote peer is a separate process that can be killed."""
import hashlib
import json
import os
import socket
import subprocess
import sys
import tempfile
import threading
import time
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

import discovery
import file_sharing
from chunking_and_metadata import split_file, iter_chunks
from new_peers_and_departures import NetworkLifecycleManager


def make_peer(pid, port, storage, peer_ports):
    """One real peer: UDP socket, receive thread, manager and lifecycle."""
    discovery.PEER_ID = file_sharing.PEER_ID = pid
    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    sock.bind(("127.0.0.1", port))
    others = {int(p): {"ip": "127.0.0.1", "port": v}
              for p, v in peer_ports.items() if int(p) != pid}
    fm = file_sharing.FileSharingManager(pid, storage)
    fm.bind_socket(sock)
    life = NetworkLifecycleManager(fm, lambda: dict(others), "127.0.0.1", port)
    fm.attach_lifecycle(life)
    threading.Thread(target=discovery.receive_messages,
                     args=(sock, fm.handle_file_message), daemon=True).start()
    return fm, life, others, sock


def free_ports(n):
    socks = [socket.socket(socket.AF_INET, socket.SOCK_DGRAM) for _ in range(n)]
    for s in socks:
        s.bind(("127.0.0.1", 0))
    ports = [s.getsockname()[1] for s in socks]
    for s in socks:
        s.close()
    return ports


class RepairTests(unittest.TestCase):

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory(ignore_cleanup_errors=True)
        self.dir = Path(self.tmp.name)
        self.ports = dict(zip((1, 2, 3), free_ports(3)))
        self.src = self.dir / "data.bin"
        self.src.write_bytes(os.urandom(6 * 65536))
        self.manifest = split_file(self.src)
        self.fid = self.manifest.file_id
        self.chunks = dict(iter_chunks(self.src, self.manifest.chunk_size))
        self.procs, self.socks = [], []

    def tearDown(self):
        for p in self.procs:
            p.kill()
            p.wait()
            p.stdout.close()
        for s in self.socks:
            s.close()
        self.tmp.cleanup()

    def holder(self, pid):
        return {"peer_id": pid, "addr": "127.0.0.1", "port": self.ports[pid]}

    def seed(self, pid, replicas, chunks=()):
        """Write manifest (replicas = list of peer ids per chunk) and chunks."""
        store = file_sharing.PeerStore(self.dir / str(pid))
        self.manifest.replicas = [[self.holder(p) for p in r] for r in replicas]
        store.store_manifest(self.manifest)
        for i in chunks:
            store.store_chunk(self.fid, i, self.chunks[i],
                              self.manifest.chunk_hashes[i])
        return store

    def spawn(self, pid, delay=0):
        env = dict(os.environ, P2P_TEST_SERVE_DELAY=str(delay))
        p = subprocess.Popen(
            [sys.executable, __file__, "worker", str(pid),
             str(self.ports[pid]), str(self.dir / str(pid)),
             json.dumps(self.ports)],
            env=env, stdout=subprocess.PIPE, text=True, cwd=ROOT)
        self.procs.append(p)
        while p.stdout.readline().strip() != "READY":
            self.assertIsNone(p.poll(), "worker died")
        threading.Thread(target=p.stdout.read, daemon=True).start()
        return p

    def local_peer(self):
        fm, life, others, sock = make_peer(
            1, self.ports[1], self.dir / "1", self.ports)
        self.socks.append(sock)
        return fm, life, others

    def test_stale_announce_keeps_known_holders(self):
        fm = file_sharing.FileSharingManager(1, self.dir / "1")
        self.seed(1, [[2, 3]] * 6)
        self.manifest.replicas = [[] for _ in range(6)]
        fm.receive_manifest(self.manifest)
        for r in fm.store.load_manifest(self.fid).replicas:
            self.assertEqual({h["peer_id"] for h in r}, {2, 3})

    def test_orphan_chunks_are_registered_and_re_replicated(self):
        # Peer 1 has the files on disk but in neither index nor manifest
        # (restart with stale metadata). Nobody else has a copy.
        self.seed(1, [[]] * 6, range(6))
        (self.dir / "1" / "index.json").unlink()
        for pid in (2, 3):
            self.seed(pid, [[]] * 6)
            self.spawn(pid)
        fm, life, _ = self.local_peer()
        life.reconcile_local()
        self.assertEqual(life.repair_under_replicated(), [])
        time.sleep(0.5)
        for pid in (1, 2):
            store = file_sharing.PeerStore(self.dir / str(pid))
            for i in range(6):
                self.assertTrue(store.has_chunk(self.fid, i))
            for r in store.load_manifest(self.fid).replicas:
                self.assertGreaterEqual(len({h["peer_id"] for h in r}), 2)

    def test_corrupt_copy_is_not_claimed_and_loss_is_reported(self):
        self.seed(1, [[1]] * 6, range(6))
        (self.dir / "1" / "chunks" / f"{self.fid}_0.chunk").write_bytes(b"bad")
        fm, life, others = self.local_peer()
        others.clear()                      # every other source is offline
        life.reconcile_local()
        self.assertEqual(fm.store.load_manifest(self.fid).replicas[0], [])
        self.assertIn((self.fid, 0), life.repair_under_replicated())

    def test_damaged_copy_is_overwritten_by_repair(self):
        self.seed(2, [[1, 2]] * 6, range(6))
        bad = self.dir / "2" / "chunks" / f"{self.fid}_0.chunk"
        bad.write_bytes(b"bad")
        self.spawn(2)
        self.seed(1, [[1]] * 6, range(6))
        fm, life, _ = self.local_peer()
        self.assertEqual(life.repair_under_replicated(), [])
        self.assertEqual(bad.read_bytes(), self.chunks[0])

    def test_simultaneous_updates_and_reads(self):
        fm = file_sharing.FileSharingManager(1, self.dir / "1")
        self.seed(1, [[]] * 6)
        errors = []

        def work(pid):
            try:
                for i in range(6):
                    fm.update_manifest_replicas(
                        self.fid, i,
                        add=[{"peer_id": pid, "addr": "x", "port": pid}])
                    fm.store.load_manifest(self.fid)
            except Exception as exc:
                errors.append(exc)

        threads = [threading.Thread(target=work, args=(p,)) for p in range(8)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()
        self.assertEqual(errors, [])
        for r in fm.store.load_manifest(self.fid).replicas:
            self.assertEqual(len(r), 8)

    def test_surplus_copy_kept_when_new_holder_lacks_chunk(self):
        for pid in (2, 3):
            self.seed(pid, [[1, 2, 3]] * 6)         # claims, but no data
            self.spawn(pid)
        self.seed(1, [[1, 2, 3]] * 6, range(6))
        fm, life, _ = self.local_peer()
        for i in range(6):
            life.on_replica_changed(self.fid, i)
        for i in range(6):
            self.assertTrue(fm.store.has_chunk(self.fid, i))

    def test_source_killed_during_active_download(self):
        workers = {}
        for pid in (2, 3):
            self.seed(pid, [[2, 3]] * 6, range(6))
            workers[pid] = self.spawn(pid, delay=1)
        self.seed(1, [[2, 3]] * 6)                  # downloader has no chunks
        fm, _, others = self.local_peer()
        out, file_sharing.BASE_DIR = file_sharing.BASE_DIR, self.dir
        self.addCleanup(setattr, file_sharing, "BASE_DIR", out)
        result, killed_while_pending = {}, []
        download = threading.Thread(target=lambda: result.update(
            path=fm.download_file(self.fid, peers=others)))
        download.start()
        time.sleep(0.4)
        with fm.download_lock:
            killed_while_pending = [k for k in fm.pending_downloads if k[2] == 2]
        workers[2].kill()
        download.join(90)
        self.assertTrue(killed_while_pending, "peer 2 was not mid-transfer")
        self.assertEqual(hashlib.sha256(Path(result["path"]).read_bytes()).hexdigest(),
                         hashlib.sha256(self.src.read_bytes()).hexdigest())


def worker(pid, port, storage, ports):
    make_peer(pid, port, storage, ports)
    print("READY", flush=True)
    while True:
        time.sleep(1)


if __name__ == "__main__":
    if sys.argv[1:2] == ["worker"]:
        worker(int(sys.argv[2]), int(sys.argv[3]), sys.argv[4],
               json.loads(sys.argv[5]))
    else:
        unittest.main()
