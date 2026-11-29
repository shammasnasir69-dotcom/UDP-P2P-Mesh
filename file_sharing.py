import sys
import json
import socket
import threading
import struct
import hashlib
import uuid
from concurrent.futures import ThreadPoolExecutor

from pathlib import Path

# Add existing project modules to Python's search path
BASE_DIR = Path(__file__).parent

sys.path.insert(0, str(BASE_DIR / "6.1_chunking_and_metadata"))
sys.path.insert(0, str(BASE_DIR / "6.2_storage_on_each_peer"))
sys.path.insert(0, str(BASE_DIR / "6.3_replica_placement"))

# Import project modules AFTER setting the paths
from chunking_metadata import split_file, iter_chunks, fragment_chunk
from peer_storage import PeerStore
from replica_placement import ReplicaPlanner

from protocol import MessageType, create_packet
from discovery import PEER_ID

def send_file_packet(sock, peer, msg_type, payload=b""):

    packet = create_packet(
        msg_type,
        PEER_ID,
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
        self.pending_downloads = {}
        self.download_lock = threading.Lock()
        self.transfer_lock = threading.Lock()
        self.pending_data_acks = {}

    def prepare_file(self, file_path, peers):

        if len(peers) < 2:
            raise ValueError("At least 2 peers are required.")

        # Generate file metadata and chunk hashes
        manifest = split_file(file_path)

        # Assign two replica holders to every chunk
        planner = ReplicaPlanner(peers)
        planner.update_manifest(manifest)

        # Save the manifest locally
        self.store.store_manifest(manifest)

        # Store only the chunks assigned to this peer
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

    def show_storage(self):
        self.store.show(verbose=True)

    def handle_file_announce(self, payload):
        from chunking_metadata import FileManifest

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

        key = (
            data["file_id"],
            data["chunk_index"],
            sender_id,
            data["frag_index"]
        )

        with self.transfer_lock:
            if data.get("transfer") == "download":
                event = self.pending_data_acks.get(key)
            else:
                event = self.pending_fragment_acks.get(key)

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
            print(
                f"Sending chunk {chunk_index} to peer {peer_id} "
                f"({len(fragments)} fragments)"
            )

            # Send each fragment and wait for its individual ACK.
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
                        PEER_ID,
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

            # All fragments acknowledged. Wait for final storage confirmation.
            for attempt in range(retries):

                if chunk_event.wait(timeout):
                    success = True
                    break

                # Resend the last fragment to request confirmation again.
                last_packet = create_packet(
                    MessageType.CHUNK_STORE,
                    PEER_ID,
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
                manifest_data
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

    def handle_chunk_fragment(self, sender_id, payload, sock, address):

        from chunking_metadata import ChunkFragment, reassemble_fragments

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

            # Acknowledge this fragment immediately.
            ack_payload = json.dumps({
                "file_id": file_id,
                "chunk_index": chunk_index,
                "frag_index": frag_index
            }).encode("utf-8")

            ack_packet = create_packet(
                MessageType.CHUNK_ACK, PEER_ID, 0, ack_payload
            )

            sock.sendto(ack_packet, address)

            # If the chunk is already stored, resend final confirmation.
            if self.store.has_chunk(file_id, chunk_index):

                stored_payload = json.dumps({
                    "file_id": file_id,
                    "chunk_index": chunk_index
                }).encode("utf-8")

                stored_packet = create_packet(
                    MessageType.CHUNK_STORED, PEER_ID, 0, stored_payload
                )

                sock.sendto(stored_packet, address)
                return

            key = (file_id, chunk_index, sender_id)

            with self.transfer_lock:

                fragments = self.pending_fragments.setdefault(key, {})

                # Discard inconsistent fragment sets.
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

                print(
                    f"Stored chunk {chunk_index} of file {manifest.filename}"
                )

                stored_payload = json.dumps({
                    "file_id": file_id,
                    "chunk_index": chunk_index
                }).encode("utf-8")

                stored_packet = create_packet(
                    MessageType.CHUNK_STORED, PEER_ID, 0, stored_payload
                )

                sock.sendto(stored_packet, address)

        except (ValueError, KeyError, UnicodeDecodeError) as error:
            print(f"Fragment error: {error}")

    def distribute_file(self, file_path, peers, sock, local_ip, local_port):

        # Convert discovered peers to replica planner format
        planner_peers = []

        for peer_id, details in peers.items():
            planner_peers.append({
                "peer_id": peer_id,
                "addr": details["ip"],
                "port": details["port"]
            })

        # Include this peer in the replica assignments
        planner_peers.append({
            "peer_id": self.peer_id,
            "addr": local_ip,
            "port": local_port
        })

        manifest, stored_count = self.prepare_file(
            file_path,
            planner_peers
        )

        # Announce the manifest to discovered peers
        self.announce_file(manifest, peers, sock)

        import time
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

    def handle_chunk_request(self, sender_id, payload, sock, address):
        threading.Thread(
            target=self._send_requested_chunk,
            args=(sender_id, payload, sock, address),
            daemon=True
        ).start()


    def _send_requested_chunk(self, sender_id, payload, sock, address):
        try:
            request = json.loads(payload.decode("utf-8"))
            file_id = request["file_id"]
            chunk_index = int(request["chunk_index"])

            if not self.store.has_chunk(file_id, chunk_index):
                return

            chunk_data = self.store.load_chunk(file_id, chunk_index)
            fragments = fragment_chunk(chunk_data, file_id, chunk_index, mtu=986)

            for fragment in fragments:
                key = (file_id, chunk_index, sender_id, fragment.frag_index)
                event = threading.Event()

                with self.transfer_lock:
                    self.pending_data_acks[key] = event

                try:
                    packet = create_packet(
                        MessageType.CHUNK_DATA, PEER_ID, 0,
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

        except (ValueError, KeyError, OSError) as error:
            print(f"Chunk request error: {error}")

    def handle_chunk_data(self, sender_id, payload, sock, address):
        from chunking_metadata import ChunkFragment

        try:
            if len(payload) < 16:
                return

            prefix, chunk_index, frag_index, frag_count = struct.unpack(
                "!8sIHH", payload[:16]
            )
            prefix = prefix.decode("ascii")

            with self.download_lock:
                matches = [
                    (key, value)
                    for key, value in self.pending_downloads.items()
                    if isinstance(key, tuple)
                    and key[0].startswith(prefix)
                    and key[1] == chunk_index
                ]

                if not matches:
                    return

                key, pending = matches[0]
                fragment = ChunkFragment.from_bytes(key[0], payload)

                if fragment.frag_count != frag_count:
                    return

                pending["fragments"][frag_index] = fragment

                if len(pending["fragments"]) == frag_count:
                    pending["event"].set()

            ack = json.dumps({
                "file_id": key[0],
                "chunk_index": chunk_index,
                "frag_index": frag_index,
                "transfer": "download"
            }).encode("utf-8")

            sock.sendto(
                create_packet(MessageType.CHUNK_ACK, PEER_ID, 0, ack),
                address
            )

        except (ValueError, KeyError, UnicodeDecodeError, OSError):
            return

    def download_file(self, file_id, sock):
        from chunking_metadata import reassemble_fragments

        manifest = self.store.load_manifest(file_id)

        if manifest is None:
            raise ValueError("File manifest not found.")

        def download_chunk(index):
            if self.store.has_chunk(file_id, index):
                return index, self.store.load_chunk(file_id, index)

            for holder in manifest.replicas[index]:
                if holder["peer_id"] == self.peer_id:
                    continue

                key = (file_id, index)
                pending = {
                    "fragments": {},
                    "event": threading.Event()
                }

                with self.download_lock:
                    self.pending_downloads[key] = pending

                try:
                    request = json.dumps({
                        "file_id": file_id,
                        "chunk_index": index
                    }).encode("utf-8")

                    packet = create_packet(
                        MessageType.CHUNK_REQUEST, PEER_ID, 0, request
                    )

                    for _ in range(3):
                        sock.sendto(
                            packet,
                            (holder["addr"], holder["port"])
                        )

                        if pending["event"].wait(3):
                            break

                    if not pending["event"].is_set():
                        continue

                    fragments = pending["fragments"]
                    count = next(iter(fragments.values())).frag_count

                    if len(fragments) != count:
                        continue

                    data = reassemble_fragments([
                        fragments[i] for i in range(count)
                    ])

                    if self.store.store_chunk(
                        file_id, index, data, manifest.chunk_hashes[index]
                    ):
                        return index, data

                finally:
                    with self.download_lock:
                        self.pending_downloads.pop(key, None)

            raise RuntimeError(f"Could not download chunk {index}")

        chunks = {}

        with ThreadPoolExecutor(max_workers=8) as executor:
            futures = [
                executor.submit(download_chunk, i)
                for i in range(manifest.chunk_count)
            ]

            for future in futures:
                index, data = future.result()
                chunks[index] = data

        output_dir = BASE_DIR / "downloads"
        output_dir.mkdir(exist_ok=True)

        output_path = output_dir / Path(manifest.filename).name

        with open(output_path, "wb") as output:
            for index in range(manifest.chunk_count):
                output.write(chunks[index])

        file_hash = hashlib.sha256(output_path.read_bytes()).hexdigest()

        if file_hash != file_id:
            output_path.unlink()
            raise ValueError("Final file integrity verification failed.")

        print(f"Download completed: {output_path}")
        return output_path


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

        elif msg_type == MessageType.CHUNK_REQUEST:
            self.handle_chunk_request(
                sender_id, payload, sock, address
            )

        elif msg_type == MessageType.CHUNK_DATA:
            self.handle_chunk_data(sender_id, payload, sock, address)

