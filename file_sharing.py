import sys
import json
import os
import socket
import threading
import struct
<<<<<<< Updated upstream

from pathlib import Path

# Add existing project modules to Python's search path
BASE_DIR = Path(__file__).parent

sys.path.insert(0, str(BASE_DIR / "6.1_chunking_and_metadata"))
sys.path.insert(0, str(BASE_DIR / "6.2_storage_on_each_peer"))
sys.path.insert(0, str(BASE_DIR / "6.3_replica_placement"))

# Import project modules AFTER setting the paths
from chunking_metadata import split_file, iter_chunks, fragment_chunk
from peer_storage import PeerStore
=======
import hashlib
import time
import uuid
from pathlib import Path
BASE_DIR = Path(__file__).parent
from chunking_and_metadata import split_file, iter_chunks, fragment_chunk
from storage_on_each_peer import PeerStore
>>>>>>> Stashed changes
from replica_placement import ReplicaPlanner
from protocol import MessageType, create_packet
<<<<<<< Updated upstream
from discovery import PEER_ID

def send_file_packet(sock, peer, msg_type, payload=b""):

=======
from reliability_and_parallel_download import UdpPeer, DownloadScheduler
from reliability_and_parallel_download.parallel_download import (
    FRAG_TIMEOUT,
    MAX_RETRIES as DOWNLOAD_MAX_RETRIES,
    CHUNK_TIMEOUT,
)
def send_file_packet(sock, peer, msg_type, payload=b"", sender_id=None):
>>>>>>> Stashed changes
    packet = create_packet(
        msg_type,
        sender_id,
        0,
        payload
    )
    sock.sendto(
        packet,
        (peer["ip"], peer["port"])
    )
class FileSharingManager:
    def __init__(self, peer_id, storage_dir):
        self.peer_id = peer_id
        self.store = PeerStore(storage_dir)
        self.pending_fragments = {}
        self.pending_transfers = {}
        self.pending_fragment_acks = {}
        self.transfer_lock = threading.Lock()
<<<<<<< Updated upstream

=======
        self.pending_data_acks = {}
        self.active_serves = set()
        self.manifest_lock = threading.RLock()
        self.sock = None                                                
        self.lifecycle = None                                             
        self._test_chunk_delay = float(
            os.environ.get("P2P_TEST_CHUNK_DELAY", "") or 0
        )
        self._test_silent_after = int(
            os.environ.get("P2P_TEST_SILENT_AFTER", "") or 0
        )
        self._chunks_served = 0
        self._silent_to: set = set()
    def _test_maybe_silence(self, requester_id):
        """Test-only: mark a requester as 'dead' once the chunk budget is
        spent so later CHUNK_REQUESTs from it are ignored.  Only fully
        delivered chunks count, so with a single in-flight chunk the death
        point is deterministic."""
        if self._test_silent_after <= 0:
            return
        self._chunks_served += 1
        if self._chunks_served >= self._test_silent_after:
            self._silent_to.add(requester_id)
    def _test_is_silent(self, requester_id) -> bool:
        return self._test_silent_after > 0 and requester_id in self._silent_to
    def bind_socket(self, sock):
        """Register the application's UDP peer socket for outgoing traffic
        used by the download scheduler and the join/departure logic."""
        self.sock = sock
    def attach_lifecycle(self, lifecycle):
        """Attach the 6.5 join/departure manager."""
        self.lifecycle = lifecycle
>>>>>>> Stashed changes
    def prepare_file(self, file_path, peers):
        if len(peers) < 2:
            raise ValueError("At least 2 peers are required.")
        manifest = split_file(file_path)
        manifest.originator = str(self.peer_id)
        planner = ReplicaPlanner(peers)
        planner.update_manifest(manifest)
        self.store.store_manifest(manifest)
        stored_count = 0
        for index, data in iter_chunks(file_path, manifest.chunk_size):
            holders = manifest.replicas[index]
            assigned_here = any(
                holder["peer_id"] == self.peer_id
                for holder in holders
            )
            if assigned_here:
                success = self.store.store_chunk(
                    file_id=manifest.file_id,
                    chunk_index=index,
                    data=data,
                    expected_hash=manifest.chunk_hashes[index]
                )
                if success:
                    stored_count += 1
                else:
                    raise RuntimeError(
                        f"Failed to store chunk {index}"
                    )
        return manifest, stored_count
<<<<<<< Updated upstream
    
    def show_storage(self):
        self.store.show(verbose=True)
    
    def handle_file_announce(self, payload):
        from chunking_metadata import FileManifest

=======
    def show_storage(self):
        self.store.show(verbose=True)
    def handle_file_announce(self, payload):
        from chunking_and_metadata import FileManifest
>>>>>>> Stashed changes
        data = json.loads(payload.decode("utf-8"))
        manifest = FileManifest(**data)
        self.receive_manifest(manifest)
        print(f"\nFile announced: {manifest.filename}")
    def handle_chunk_stored(self, sender_id, payload):
        data = json.loads(payload.decode("utf-8"))
        key = (
            data["file_id"],
            data["chunk_index"],
            sender_id
        )
        with self.transfer_lock:
            event = self.pending_transfers.get(key)
        if event is not None:
            event.set()
    def handle_chunk_ack(self, sender_id, payload):
        data = json.loads(payload.decode("utf-8"))
<<<<<<< Updated upstream

=======
        if data.get("error") == "not_found":
            with self.download_lock:
                pending = self.pending_downloads.get(
                    (data["file_id"], data["chunk_index"], sender_id)
                )
                if pending is not None:
                    pending["failed"] = True
                    pending["done"].set()
            return
>>>>>>> Stashed changes
        key = (
            data["file_id"],
            data["chunk_index"],
            sender_id,
            data["frag_index"]
        )
        with self.transfer_lock:
<<<<<<< Updated upstream
            event = self.pending_fragment_acks.get(key)

=======
            if data.get("transfer") == "download":
                event = self.pending_data_acks.get(key)
            else:
                event = self.pending_fragment_acks.get(key)
>>>>>>> Stashed changes
        if event is not None:
            event.set()
    def send_chunk_to_peer(
        self, file_id, chunk_index, chunk_data, peer, sock,
        retries=5, timeout=1
    ):
        fragments = fragment_chunk(
            chunk_data, file_id, chunk_index, mtu=986
        )
        peer_id = peer["peer_id"]
        chunk_key = (file_id, chunk_index, peer_id)
        chunk_event = threading.Event()
        with self.transfer_lock:
            self.pending_transfers[chunk_key] = chunk_event
        success = False
        try:
<<<<<<< Updated upstream
            print(
                f"Sending chunk {chunk_index} to peer {peer_id} "
                f"({len(fragments)} fragments)"
            )

            # Send each fragment and wait for its individual ACK.
=======
>>>>>>> Stashed changes
            for fragment in fragments:
                frag_key = (
                    file_id, chunk_index, peer_id,
                    fragment.frag_index
                )
                frag_event = threading.Event()
                with self.transfer_lock:
                    self.pending_fragment_acks[frag_key] = frag_event
                acknowledged = False
                try:
                    packet = create_packet(
                        MessageType.CHUNK_STORE,
                        self.peer_id,
                        0,
                        fragment.to_bytes()
                    )
                    for attempt in range(retries):
                        sock.sendto(
                            packet,
                            (peer["ip"], peer["port"])
                        )
                        if frag_event.wait(timeout):
                            acknowledged = True
                            break
                        print(
                            f"Fragment {fragment.frag_index}: "
                            f"retry {attempt + 1}/{retries}"
                        )
                    if not acknowledged:
                        print(
                            f"Failed to send fragment "
                            f"{fragment.frag_index} of chunk {chunk_index}"
                        )
                        return False
                finally:
                    with self.transfer_lock:
                        self.pending_fragment_acks.pop(frag_key, None)
            for attempt in range(retries):
                if chunk_event.wait(timeout):
                    success = True
                    break
                last_packet = create_packet(
                    MessageType.CHUNK_STORE,
                    self.peer_id,
                    0,
                    fragments[-1].to_bytes()
                )
                sock.sendto(
                    last_packet,
                    (peer["ip"], peer["port"])
                )
            if not success:
                print(f"Chunk {chunk_index}: storage confirmation failed")
            return success
        finally:
            with self.transfer_lock:
                self.pending_transfers.pop(chunk_key, None)
<<<<<<< Updated upstream

                
=======
>>>>>>> Stashed changes
    def announce_file(self, manifest, peers, sock):
        manifest_data = json.dumps(
            manifest.__dict__
        ).encode("utf-8")
        for peer_id, details in peers.items():
            peer = {
                "peer_id": peer_id,
                "ip": details["ip"],
                "port": details["port"]
            }
            send_file_packet(
                sock,
                peer,
                MessageType.FILE_ANNOUNCE,
                manifest_data,
                sender_id=self.peer_id,
            )
        print(f"Manifest announced: {manifest.filename}")
    def receive_manifest(self, manifest):
        self.store.store_manifest(manifest)
    def receive_chunk(self, file_id, chunk_index, data, expected_hash):
        return self.store.store_chunk(
            file_id=file_id,
            chunk_index=chunk_index,
            data=data,
            expected_hash=expected_hash
        )
<<<<<<< Updated upstream
    
    def handle_chunk_fragment(self, sender_id, payload, sock, address):

        from chunking_metadata import ChunkFragment, reassemble_fragments

=======
    def handle_chunk_fragment(self, sender_id, payload, sock, address):
        from chunking_and_metadata import ChunkFragment, reassemble_fragments
>>>>>>> Stashed changes
        if len(payload) < 16:
            return
        try:
            prefix, chunk_index, frag_index, frag_count = struct.unpack(
                "!8sIHH", payload[:16]
            )
            if frag_count < 1 or frag_index >= frag_count or frag_count > 100:
                return
            prefix = prefix.decode("ascii")
            file_id = None
            for candidate in self.store.list_files():
                if candidate.startswith(prefix):
                    file_id = candidate
                    break
            if file_id is None:
                return
            manifest = self.store.load_manifest(file_id)
            if manifest is None or chunk_index >= manifest.chunk_count:
                return
            fragment = ChunkFragment.from_bytes(file_id, payload)
            ack_payload = json.dumps({
                "file_id": file_id,
                "chunk_index": chunk_index,
                "frag_index": frag_index
            }).encode("utf-8")
            ack_packet = create_packet(
                MessageType.CHUNK_ACK, self.peer_id, 0, ack_payload
            )
            sock.sendto(ack_packet, address)
            if self.store.has_chunk(file_id, chunk_index):
                stored_payload = json.dumps({
                    "file_id": file_id,
                    "chunk_index": chunk_index
                }).encode("utf-8")
                stored_packet = create_packet(
                    MessageType.CHUNK_STORED, self.peer_id, 0, stored_payload
                )
                sock.sendto(stored_packet, address)
                return
            key = (file_id, chunk_index, sender_id)
            with self.transfer_lock:
                fragments = self.pending_fragments.setdefault(key, {})
                if fragments:
                    first_fragment = next(iter(fragments.values()))
                    if first_fragment.frag_count != frag_count:
                        fragments.clear()
                fragments[frag_index] = fragment
                complete = len(fragments) == frag_count
                if complete:
                    ordered_fragments = [
                        fragments[i] for i in range(frag_count)
                    ]
                    del self.pending_fragments[key]
            if not complete:
                return
            chunk_data = reassemble_fragments(ordered_fragments)
            expected_hash = manifest.chunk_hashes[chunk_index]
            success = self.store.store_chunk(
                file_id, chunk_index, chunk_data, expected_hash
            )
            if success:
<<<<<<< Updated upstream

                print(
                    f"Stored chunk {chunk_index} of file {manifest.filename}"
                )

=======
>>>>>>> Stashed changes
                stored_payload = json.dumps({
                    "file_id": file_id,
                    "chunk_index": chunk_index
                }).encode("utf-8")
                stored_packet = create_packet(
                    MessageType.CHUNK_STORED, self.peer_id, 0, stored_payload
                )
                sock.sendto(stored_packet, address)
        except (ValueError, KeyError, UnicodeDecodeError) as error:
            print(f"Fragment error: {error}")
    def distribute_file(self, file_path, peers, sock, local_ip, local_port):
        planner_peers = []
        for peer_id, details in peers.items():
            planner_peers.append({
                "peer_id": peer_id,
                "addr": details["ip"],
                "port": details["port"]
            })
        planner_peers.append({
            "peer_id": self.peer_id,
            "addr": local_ip,
            "port": local_port
        })
        manifest, stored_count = self.prepare_file(
            file_path,
            planner_peers
        )
        self.announce_file(manifest, peers, sock)
<<<<<<< Updated upstream

        import time
=======
>>>>>>> Stashed changes
        time.sleep(1)
        success_count = 0
        failure_count = 0
        for index, data in iter_chunks(
            file_path,
            manifest.chunk_size
        ):
            holders = manifest.replicas[index]
            for holder in holders:
                if holder["peer_id"] == self.peer_id:
                    continue
                remote_peer = {
                    "peer_id": holder["peer_id"],
                    "ip": holder["addr"],
                    "port": holder["port"]
                }
                success = self.send_chunk_to_peer(
                    manifest.file_id,
                    index,
                    data,
                    remote_peer,
                    sock
                )
                if success:
                    success_count += 1
                else:
                    failure_count += 1
        print("\n--- FILE DISTRIBUTION RESULT ---")
        print("File:", manifest.filename)
        print("Locally stored chunks:", stored_count)
        print("Remote successful copies:", success_count)
        print("Remote failed copies:", failure_count)
        return manifest
<<<<<<< Updated upstream

    
=======
    def handle_chunk_request(self, sender_id, payload, sock, address):
        try:
            request = json.loads(payload.decode("utf-8"))
            serve_key = (
                sender_id, request["file_id"], int(request["chunk_index"])
            )
        except (ValueError, KeyError, UnicodeDecodeError):
            return
        with self.transfer_lock:
            if serve_key in self.active_serves:
                return
            self.active_serves.add(serve_key)
        threading.Thread(
            target=self._send_requested_chunk,
            args=(sender_id, payload, sock, address, serve_key),
            daemon=True
        ).start()
    def _send_requested_chunk(self, sender_id, payload, sock, address,
                              serve_key=None):
        try:
            request = json.loads(payload.decode("utf-8"))
            file_id = request["file_id"]
            chunk_index = int(request["chunk_index"])
            if self._test_is_silent(sender_id):
                return
            if not self.store.has_chunk(file_id, chunk_index):
                nack = json.dumps({
                    "file_id": file_id,
                    "chunk_index": chunk_index,
                    "error": "not_found"
                }).encode("utf-8")
                sock.sendto(
                    create_packet(MessageType.CHUNK_ACK, self.peer_id, 0, nack),
                    address
                )
                return
            chunk_data = self.store.load_chunk(file_id, chunk_index)
            fragments = fragment_chunk(chunk_data, file_id, chunk_index, mtu=986)
            for fragment in fragments:
                if self._test_chunk_delay > 0:
                    time.sleep(self._test_chunk_delay)
                key = (file_id, chunk_index, sender_id, fragment.frag_index)
                event = threading.Event()
                with self.transfer_lock:
                    self.pending_data_acks[key] = event
                try:
                    packet = create_packet(
                        MessageType.CHUNK_DATA, self.peer_id, 0,
                        fragment.to_bytes()
                    )
                    for _ in range(5):
                        sock.sendto(packet, address)
                        if event.wait(1):
                            break
                    else:
                        print(f"Download fragment {fragment.frag_index} failed")
                        return
                finally:
                    with self.transfer_lock:
                        self.pending_data_acks.pop(key, None)
            self._test_maybe_silence(sender_id)
        except (ValueError, KeyError, OSError) as error:
            print(f"Chunk request error: {error}")
        finally:
            if serve_key is not None:
                with self.transfer_lock:
                    self.active_serves.discard(serve_key)
    def handle_chunk_data(self, sender_id, payload, sock, address):
        from chunking_and_metadata import ChunkFragment
        try:
            if len(payload) < 16:
                return
            prefix, chunk_index, frag_index, frag_count = struct.unpack(
                "!8sIHH", payload[:16]
            )
            prefix = prefix.decode("ascii")
            with self.download_lock:
                match = None
                for key, value in self.pending_downloads.items():
                    if (
                        key[2] == sender_id
                        and key[1] == chunk_index
                        and key[0].startswith(prefix)
                    ):
                        match = (key, value)
                        break
                if match is None:
                    return
                key, pending = match
                fragment = ChunkFragment.from_bytes(key[0], payload)
                if fragment.frag_count != frag_count:
                    return
                pending["fragments"][frag_index] = fragment
                pending["progress"].set()
                if len(pending["fragments"]) == frag_count:
                    pending["done"].set()
            ack = json.dumps({
                "file_id": key[0],
                "chunk_index": chunk_index,
                "frag_index": frag_index,
                "transfer": "download"
            }).encode("utf-8")
            sock.sendto(
                create_packet(MessageType.CHUNK_ACK, self.peer_id, 0, ack),
                address
            )
        except (ValueError, KeyError, UnicodeDecodeError, OSError):
            return
    def request_chunk_from_peer(
        self, peer_id, ip, port, file_id, chunk_index, expected_hash,
        retry_counter=None
    ):
        """
        Fetch one chunk from ONE remote peer over UDP (CHUNK_REQUEST ->
        CHUNK_DATA fragments, each fragment ACKed).
        Retransmits the request when no fragment arrives for FRAG_TIMEOUT
        seconds; gives up after DOWNLOAD_MAX_RETRIES silent timeouts, after
        CHUNK_TIMEOUT seconds in total, or immediately if the peer reports
        that it does not hold the chunk. Returns verified bytes or None so
        the DownloadScheduler can fail over to the other replica.
        """
        from chunking_and_metadata import reassemble_fragments
        if self.sock is None:
            raise RuntimeError("UDP socket not bound (call bind_socket)")
        key = (file_id, chunk_index, peer_id)
        pending = {
            "fragments": {},
            "progress": threading.Event(),
            "done": threading.Event(),
            "failed": False,
        }
        with self.download_lock:
            self.pending_downloads[key] = pending
        try:
            request = json.dumps({
                "file_id": file_id,
                "chunk_index": chunk_index
            }).encode("utf-8")
            packet = create_packet(
                MessageType.CHUNK_REQUEST, self.peer_id, 0, request
            )
            address = (ip, port)
            deadline = time.monotonic() + CHUNK_TIMEOUT
            misses = 0
            self.sock.sendto(packet, address)
            while (
                time.monotonic() < deadline
                and misses < DOWNLOAD_MAX_RETRIES
            ):
                if pending["done"].wait(FRAG_TIMEOUT):
                    break
                if pending["progress"].is_set():
                    pending["progress"].clear()
                    misses = 0
                    continue
                misses += 1
                if retry_counter is not None:
                    retry_counter[0] += 1
                self.sock.sendto(packet, address)
            if pending["failed"] or not pending["done"].is_set():
                print(
                    f"Peer {peer_id} could not supply chunk {chunk_index}"
                )
                return None
            fragments = pending["fragments"]
            count = next(iter(fragments.values())).frag_count
            if len(fragments) != count:
                return None
            data = reassemble_fragments([fragments[i] for i in range(count)])
            if hashlib.sha256(data).hexdigest() != expected_hash:
                print(f"Chunk {chunk_index} from peer {peer_id}: bad hash")
                return None
            return data
        except (ValueError, OSError) as error:
            print(f"Chunk request to peer {peer_id} failed: {error}")
            return None
        finally:
            with self.download_lock:
                self.pending_downloads.pop(key, None)
    def download_file(self, file_id, sock=None, peers=None):
        """
        Download a file with the 6.4 DownloadScheduler running on real UDP.
        * Chunks are fetched in parallel (thread pool) from different
          replica holders.
        * If a holder is unreachable / silent / corrupt, only the affected
          chunk fails over to the other replica.
        * Chunks that are unavailable on every replica are reported.
        peers: dict returned by discovery.get_peers(); holders that are not
               in it are considered offline and skipped. Discovered
               addresses take precedence over the addresses in the manifest.
        """
        if sock is not None:
            self.sock = sock
        if self.sock is None:
            raise RuntimeError("UDP socket not bound.")
        manifest = self.store.load_manifest(file_id)
        if manifest is None:
            raise ValueError("File manifest not found.")
        sources = {}
        for holders in manifest.replicas:
            for holder in holders:
                pid = holder["peer_id"]
                if pid == self.peer_id or pid in sources:
                    continue
                if peers is not None:
                    details = peers.get(pid)
                    if details is None:
                        continue                      
                    ip, port = details["ip"], details["port"]
                else:
                    ip, port = holder["addr"], holder["port"]
                sources[pid] = UdpPeer(pid, ip, port, self)
        scheduler = DownloadScheduler(
            manifest=manifest,
            sim_peers=sources,
            local_store=self.store,
            output_dir=BASE_DIR / "downloads"
        )
        result = scheduler.download()
        result.print_summary()
        if not result.success:
            if result.unavailable:
                raise RuntimeError(
                    f"Chunks unavailable on all replicas: {result.unavailable}"
                )
            raise ValueError("Final file integrity verification failed.")
        return result.output_path
    def update_manifest_replicas(self, file_id, chunk_index,
                                 add=None, remove=None):
        """Idempotently add/remove holders of one chunk in the stored
        manifest. add = [{"peer_id","addr","port"}], remove = [peer_id].
        The whole read-modify-write is one atomic store operation
        (PeerStore.modify_manifest): while another thread is between its
        load and its save, this call cannot clobber its update.
        """
        with self.manifest_lock:
            removed = set(remove or [])
            additions = list(add or [])
            def _apply(manifest):
                if not (0 <= chunk_index < len(manifest.replicas)):
                    return None
                holders = [
                    h for h in manifest.replicas[chunk_index]
                    if h["peer_id"] not in removed
                ]
                known = {h["peer_id"] for h in holders}
                for holder in additions:
                    if holder["peer_id"] not in known:
                        holders.append({
                            "peer_id": holder["peer_id"],
                            "addr": holder.get("addr", ""),
                            "port": holder.get("port", 0)
                        })
                        known.add(holder["peer_id"])
                manifest.replicas[chunk_index] = holders
                return manifest
            try:
                return self.store.modify_manifest(file_id, _apply) is not None
            except OSError:
                return False
    def broadcast_replica_update(self, file_id, chunk_index, peers,
                                 add=None, remove=None):
        """Apply a replica change locally and tell every live peer."""
        self.update_manifest_replicas(file_id, chunk_index, add, remove)
        if self.sock is None:
            return
        payload = json.dumps({
            "file_id": file_id,
            "chunk_index": chunk_index,
            "add": add or [],
            "remove": remove or []
        }).encode("utf-8")
        for peer_id, details in peers.items():
            if peer_id == self.peer_id:
                continue
            send_file_packet(
                self.sock,
                {"ip": details["ip"], "port": details["port"]},
                MessageType.REPLICA_UPDATE,
                payload,
                sender_id=self.peer_id
            )
    def handle_replica_update(self, sender_id, payload):
        try:
            data = json.loads(payload.decode("utf-8"))
            file_id = data["file_id"]
            chunk_index = int(data["chunk_index"])
            self.update_manifest_replicas(
                file_id, chunk_index, data.get("add"), data.get("remove")
            )
        except (ValueError, KeyError, UnicodeDecodeError):
            return
        if self.lifecycle is not None:
            threading.Thread(
                target=self.lifecycle.on_replica_changed,
                args=(file_id, chunk_index),
                daemon=True
            ).start()
>>>>>>> Stashed changes
    def get_chunk(self, file_id, chunk_index):
        return self.store.load_chunk(file_id, chunk_index)
    def has_chunk(self, file_id, chunk_index):
        return self.store.has_chunk(file_id, chunk_index)
    def handle_file_message(self, msg_type, sender_id, seq_num, payload, address, sock):
        if msg_type == MessageType.FILE_ANNOUNCE:
            self.handle_file_announce(payload)
        elif msg_type == MessageType.CHUNK_STORE:
            self.handle_chunk_fragment(
                sender_id,
                payload,
                sock,
                address
            )
        elif msg_type == MessageType.CHUNK_STORED:
            self.handle_chunk_stored(sender_id, payload)
        elif msg_type == MessageType.CHUNK_ACK:
            self.handle_chunk_ack(sender_id, payload)
<<<<<<< Updated upstream

=======
        elif msg_type == MessageType.CHUNK_REQUEST:
            self.handle_chunk_request(
                sender_id, payload, sock, address
            )
        elif msg_type == MessageType.CHUNK_DATA:
            self.handle_chunk_data(sender_id, payload, sock, address)
        elif msg_type == MessageType.REPLICA_UPDATE:
            self.handle_replica_update(sender_id, payload)
>>>>>>> Stashed changes
