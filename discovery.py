import socket
import threading
import time
import uuid
<<<<<<< Updated upstream

from protocol import MessageType, create_packet, parse_packet

DISCOVERY_PORT = 5000
BROADCAST_INTERVAL = 3
PEER_TIMEOUT = 10

PEER_ID = uuid.uuid4().int & 0xFFFFFFFF

=======
from protocol import MessageType, create_packet, parse_packet
DISCOVERY_PORT = 5000
BROADCAST_INTERVAL = 3
PEER_TIMEOUT = 10
PEER_ID = uuid.uuid4().int & 0xFFFFFFFF
>>>>>>> Stashed changes
peers = {}
peers_lock = threading.Lock()
ack_events = {}
ack_lock = threading.Lock()
<<<<<<< Updated upstream

send_sequences = {}
sequence_lock = threading.Lock()

expected_sequences = {}
received_messages = {}
message_lock = threading.Lock()

ACK_TIMEOUT = 1
MAX_RETRIES = 3
stop_event = threading.Event()


def create_socket(port):
    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)

    sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    sock.setsockopt(socket.SOL_SOCKET, socket.SO_BROADCAST, 1)

    sock.bind(("", port))

    return sock


def announce_peer(sock, peer_port):
    payload = str(peer_port).encode("utf-8")

=======
send_sequences = {}
sequence_lock = threading.Lock()
send_locks = {}
pending_messages = {}
expected_sequences = {}
received_messages = {}
message_lock = threading.Lock()
ACK_TIMEOUT = 1
MAX_RETRIES = 3
stop_event = threading.Event()
_join_callbacks = []
_leave_callbacks = []
def register_peer_callbacks(on_join=None, on_leave=None):
    """Register membership callbacks. Each runs in its own thread so the
    discovery receive/monitor loops are never blocked by file transfers."""
    if on_join is not None:
        _join_callbacks.append(on_join)
    if on_leave is not None:
        _leave_callbacks.append(on_leave)
def _fire(callbacks, *args):
    for callback in list(callbacks):
        threading.Thread(
            target=callback, args=args, daemon=True
        ).start()
def create_socket(port):
    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    sock.setsockopt(socket.SOL_SOCKET, socket.SO_BROADCAST, 1)
    sock.bind(("", port))
    return sock
def announce_peer(sock, peer_port):
    payload = str(peer_port).encode("utf-8")
>>>>>>> Stashed changes
    packet = create_packet(
        MessageType.DISCOVER,
        PEER_ID,
        0,
        payload
    )
<<<<<<< Updated upstream

    sock.sendto(packet, ("255.255.255.255", DISCOVERY_PORT))

=======
    sock.sendto(packet, ("255.255.255.255", DISCOVERY_PORT))
>>>>>>> Stashed changes
    while not stop_event.is_set():
        packet = create_packet(
            MessageType.HEARTBEAT,
            PEER_ID,
            0,
            payload
        )
<<<<<<< Updated upstream

        sock.sendto(packet, ("255.255.255.255", DISCOVERY_PORT))

        stop_event.wait(BROADCAST_INTERVAL)


=======
        sock.sendto(packet, ("255.255.255.255", DISCOVERY_PORT))
        stop_event.wait(BROADCAST_INTERVAL)
>>>>>>> Stashed changes
def receive_peers(sock):
    while not stop_event.is_set():
        try:
            packet, address = sock.recvfrom(65507)
<<<<<<< Updated upstream

            msg_type, sender_id, seq_num, payload = parse_packet(packet)

            if sender_id == PEER_ID:
                continue

            if msg_type == MessageType.LEAVE:
                with peers_lock:
                    if sender_id in peers:
                        del peers[sender_id]
                        print(f"\nPeer left the network: {sender_id}")

=======
            msg_type, sender_id, seq_num, payload = parse_packet(packet)
            if sender_id == PEER_ID:
                continue
            if msg_type == MessageType.LEAVE:
                left_details = None
                with peers_lock:
                    if sender_id in peers:
                        left_details = {
                            "ip": peers[sender_id]["ip"],
                            "port": peers[sender_id]["port"]
                        }
                        del peers[sender_id]
                        print(f"\nPeer left the network: {sender_id}")
                if left_details is not None:
                    _fire(_leave_callbacks, sender_id, left_details, "leave")
>>>>>>> Stashed changes
            elif msg_type in (
                MessageType.DISCOVER,
                MessageType.HEARTBEAT
            ):
                peer_port = int(payload.decode("utf-8"))
<<<<<<< Updated upstream

                with peers_lock:
                    is_new = sender_id not in peers

=======
                with peers_lock:
                    is_new = sender_id not in peers
>>>>>>> Stashed changes
                    peers[sender_id] = {
                        "ip": address[0],
                        "port": peer_port,
                        "last_seen": time.time()
                    }
<<<<<<< Updated upstream

=======
>>>>>>> Stashed changes
                if is_new:
                    print(
                        f"\nNew peer discovered: "
                        f"{sender_id} at {address[0]}:{peer_port}"
                    )
<<<<<<< Updated upstream

        except (ValueError, UnicodeDecodeError):
            continue

        except OSError:
            if stop_event.is_set():
                break


def monitor_peers():
    while not stop_event.is_set():
        current_time = time.time()

        with peers_lock:
            inactive_peers = []

            for peer_id, details in peers.items():
                if current_time - details["last_seen"] > PEER_TIMEOUT:
                    inactive_peers.append(peer_id)

            for peer_id in inactive_peers:
                del peers[peer_id]
                print(f"\nPeer disconnected or crashed: {peer_id}")

        stop_event.wait(2)


=======
                    _fire(
                        _join_callbacks,
                        sender_id,
                        {"ip": address[0], "port": peer_port}
                    )
        except (ValueError, UnicodeDecodeError):
            continue
        except OSError:
            if stop_event.is_set():
                break
def monitor_peers():
    while not stop_event.is_set():
        current_time = time.time()
        with peers_lock:
            inactive_peers = []
            for peer_id, details in peers.items():
                if current_time - details["last_seen"] > PEER_TIMEOUT:
                    inactive_peers.append(peer_id)
            timed_out = []
            for peer_id in inactive_peers:
                timed_out.append((peer_id, {
                    "ip": peers[peer_id]["ip"],
                    "port": peers[peer_id]["port"]
                }))
                del peers[peer_id]
                print(f"\nPeer disconnected or crashed: {peer_id}")
        for peer_id, details in timed_out:
            _fire(_leave_callbacks, peer_id, details, "timeout")
        stop_event.wait(2)
>>>>>>> Stashed changes
def get_peers():
    with peers_lock:
        return {
            peer_id: {
                "ip": details["ip"],
                "port": details["port"]
            }
            for peer_id, details in peers.items()
        }
<<<<<<< Updated upstream


def leave_network(sock, peer_port):
    payload = str(peer_port).encode("utf-8")

=======
def leave_network(sock, peer_port):
    payload = str(peer_port).encode("utf-8")
>>>>>>> Stashed changes
    packet = create_packet(
        MessageType.LEAVE,
        PEER_ID,
        0,
        payload
    )
<<<<<<< Updated upstream

=======
>>>>>>> Stashed changes
    try:
        sock.sendto(packet, ("255.255.255.255", DISCOVERY_PORT))
        print("\nLeaving the network...")
    except OSError:
        pass
<<<<<<< Updated upstream

    stop_event.set()
    sock.close()


def start_discovery(peer_port):
    sock = create_socket(DISCOVERY_PORT)

=======
    stop_event.set()
    sock.close()
def start_discovery(peer_port):
    sock = create_socket(DISCOVERY_PORT)
>>>>>>> Stashed changes
    threading.Thread(
        target=receive_peers,
        args=(sock,),
        daemon=True
    ).start()
<<<<<<< Updated upstream

=======
>>>>>>> Stashed changes
    threading.Thread(
        target=announce_peer,
        args=(sock, peer_port),
        daemon=True
    ).start()
<<<<<<< Updated upstream

=======
>>>>>>> Stashed changes
    threading.Thread(
        target=monitor_peers,
        daemon=True
    ).start()
<<<<<<< Updated upstream

    print(f"Peer ID: {PEER_ID}")
    print(f"Discovery running on port {DISCOVERY_PORT}")

    return sock

=======
    print(f"Peer ID: {PEER_ID}")
    print(f"Discovery running on port {DISCOVERY_PORT}")
    return sock
>>>>>>> Stashed changes
def create_peer_socket(peer_port):
    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    sock.bind(("", peer_port))
    sock.settimeout(0.5)
<<<<<<< Updated upstream

    return sock



=======
    return sock
>>>>>>> Stashed changes
def receive_messages(sock, file_handler=None):
    while not stop_event.is_set():
        try:
            packet, address = sock.recvfrom(65507)
<<<<<<< Updated upstream

            msg_type, sender_id, seq_num, payload = parse_packet(packet)

            # Handle chat acknowledgements
            if msg_type == MessageType.ACK:
                with ack_lock:
                    event = ack_events.get((sender_id, seq_num))

                if event:
                    event.set()

            # Handle chat messages
            elif msg_type == MessageType.CHAT:

=======
            msg_type, sender_id, seq_num, payload = parse_packet(packet)
            if msg_type == MessageType.ACK:
                with ack_lock:
                    event = ack_events.get((sender_id, seq_num))
                if event:
                    event.set()
            elif msg_type == MessageType.CHAT:
>>>>>>> Stashed changes
                ack_packet = create_packet(
                    MessageType.ACK,
                    PEER_ID,
                    seq_num
                )
<<<<<<< Updated upstream

                sock.sendto(ack_packet, address)

                message = payload.decode("utf-8")

                with message_lock:
                    expected = expected_sequences.get(sender_id, 1)

                    if seq_num >= expected:
                        if sender_id not in received_messages:
                            received_messages[sender_id] = {}

                        received_messages[sender_id][seq_num] = message

=======
                sock.sendto(ack_packet, address)
                message = payload.decode("utf-8")
                with message_lock:
                    expected = expected_sequences.get(sender_id, 1)
                    if seq_num >= expected:
                        if sender_id not in received_messages:
                            received_messages[sender_id] = {}
                        received_messages[sender_id][seq_num] = message
>>>>>>> Stashed changes
                    while (
                        sender_id in received_messages
                        and expected in received_messages[sender_id]
                    ):
                        text = received_messages[sender_id].pop(expected)
<<<<<<< Updated upstream

                        print(
                            f"\nMessage from Peer {sender_id}: {text}"
                        )

                        expected += 1

                    expected_sequences[sender_id] = expected

            # Handle file-sharing messages
=======
                        print(
                            f"\nMessage from Peer {sender_id}: {text}"
                        )
                        expected += 1
                    expected_sequences[sender_id] = expected
>>>>>>> Stashed changes
            elif file_handler is not None:
                file_handler(
                    msg_type,
                    sender_id,
                    seq_num,
                    payload,
                    address,
                    sock
                )
<<<<<<< Updated upstream

        except socket.timeout:
            continue

        except (ValueError, UnicodeDecodeError):
            continue

        except OSError:
            if stop_event.is_set():
                break



def send_reliably(sock, peer_id, peer, message):

    with sequence_lock:
        seq_num = send_sequences.get(peer_id, 0) + 1

    event = threading.Event()

    with ack_lock:
        ack_events[(peer_id, seq_num)] = event

    packet = create_packet(
        MessageType.CHAT,
        PEER_ID,
        seq_num,
        message.encode("utf-8")
    )

    success = False

    try:
        for attempt in range(MAX_RETRIES):

            sock.sendto(
                packet,
                (peer["ip"], peer["port"])
            )

            print(
                f"Sending to {peer_id} "
                f"(attempt {attempt + 1}/{MAX_RETRIES})"
            )

            if event.wait(ACK_TIMEOUT):
                success = True
                break

        if success:
            with sequence_lock:
                send_sequences[peer_id] = seq_num

            print(f"Message delivered to peer {peer_id}.")

        else:
            print(f"Delivery failed: peer {peer_id} did not ACK.")

    finally:
        with ack_lock:
            ack_events.pop((peer_id, seq_num), None)

    return success


def send_message(sock, peer_id, message):
    active_peers = get_peers()

    if peer_id not in active_peers:
        print("Peer not found or disconnected.")
        return

=======
        except socket.timeout:
            continue
        except (ValueError, UnicodeDecodeError):
            continue
        except OSError:
            if stop_event.is_set():
                break
def send_reliably(sock, peer_id, peer, message):
    with sequence_lock:
        peer_lock = send_locks.setdefault(peer_id, threading.Lock())
    with peer_lock:
        while True:
            with sequence_lock:
                pending = pending_messages.get(peer_id)
                if pending is None:
                    seq_num = send_sequences.get(peer_id, 0) + 1
                    pending = (seq_num, message)
                    pending_messages[peer_id] = pending
            seq_num, pending_message = pending
            event = threading.Event()
            with ack_lock:
                ack_events[(peer_id, seq_num)] = event
            packet = create_packet(
                MessageType.CHAT,
                PEER_ID,
                seq_num,
                pending_message.encode("utf-8")
            )
            success = False
            try:
                for attempt in range(MAX_RETRIES):
                    sock.sendto(packet, (peer["ip"], peer["port"]))
                    print(
                        f"Sending to {peer_id} "
                        f"(attempt {attempt + 1}/{MAX_RETRIES})"
                    )
                    if event.wait(ACK_TIMEOUT):
                        success = True
                        break
            finally:
                with ack_lock:
                    ack_events.pop((peer_id, seq_num), None)
            if not success:
                print(f"Delivery failed: peer {peer_id} did not ACK.")
                return False
            with sequence_lock:
                send_sequences[peer_id] = seq_num
                pending_messages.pop(peer_id, None)
            print(f"Message delivered to peer {peer_id}.")
            if pending_message == message:
                return True
def send_message(sock, peer_id, message):
    active_peers = get_peers()
    if peer_id not in active_peers:
        print("Peer not found or disconnected.")
        return
>>>>>>> Stashed changes
    send_reliably(
        sock,
        peer_id,
        active_peers[peer_id],
        message
    )
<<<<<<< Updated upstream

def send_group_message(sock, message):
    active_peers = get_peers()

    if not active_peers:
        print("No peers available.")
        return

    successful = 0

    for peer_id, peer in active_peers.items():

        if send_reliably(sock, peer_id, peer, message):
            successful += 1

    print(
        f"Group message delivered to "
        f"{successful}/{len(active_peers)} peers."
    )
=======
def send_group_message(sock, message):
    active_peers = get_peers()
    if not active_peers:
        print("No peers available.")
        return
    successful = 0
    for peer_id, peer in active_peers.items():
        if send_reliably(sock, peer_id, peer, message):
            successful += 1
    print(
        f"Group message delivered to "
        f"{successful}/{len(active_peers)} peers."
    )
>>>>>>> Stashed changes
