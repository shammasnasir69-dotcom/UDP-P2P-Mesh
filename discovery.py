
import socket
import threading
import time
import uuid

from protocol import MessageType, create_packet, parse_packet

DISCOVERY_PORT = 5000
BROADCAST_INTERVAL = 3
PEER_TIMEOUT = 10

PEER_ID = uuid.uuid4().int & 0xFFFFFFFF

peers = {}
peers_lock = threading.Lock()


def create_socket(port):
    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    sock.setsockopt(socket.SOL_SOCKET, socket.SO_BROADCAST, 1)
    sock.bind(("", port))
    return sock


def announce_peer(sock, peer_port):
    while True:
        payload = str(peer_port).encode("utf-8")

        packet = create_packet(
            MessageType.DISCOVER,
            PEER_ID,
            0,
            payload
        )

        sock.sendto(packet, ("255.255.255.255", DISCOVERY_PORT))
        time.sleep(BROADCAST_INTERVAL)


def send_heartbeats(sock):
    while True:
        packet = create_packet(
            MessageType.HEARTBEAT,
            PEER_ID,
            0,
            b""
        )

        with peers_lock:
            destinations = list(peers.items())

        for peer_id, details in destinations:
            try:
                sock.sendto(
                    packet,
                    (details["ip"], DISCOVERY_PORT)
                )
            except OSError:
                pass

        time.sleep(BROADCAST_INTERVAL)


def receive_peers(sock):
    while True:
        try:
            packet, address = sock.recvfrom(2048)

            msg_type, sender_id, seq_num, payload = parse_packet(packet)

            if sender_id == PEER_ID:
                continue

            if msg_type == MessageType.DISCOVER:
                peer_port = int(payload.decode("utf-8"))

                with peers_lock:
                    is_new = sender_id not in peers

                    peers[sender_id] = {
                        "ip": address[0],
                        "port": peer_port,
                        "last_seen": time.time()
                    }

                if is_new:
                    print(
                        f"\nNew peer discovered: "
                        f"{sender_id} at {address[0]}:{peer_port}"
                    )

            elif msg_type == MessageType.HEARTBEAT:
                with peers_lock:
                    if sender_id in peers:
                        peers[sender_id]["last_seen"] = time.time()

        except (ValueError, UnicodeDecodeError):
            continue


def remove_inactive_peers():
    while True:
        current_time = time.time()

        with peers_lock:
            inactive = [
                peer_id
                for peer_id, details in peers.items()
                if current_time - details["last_seen"] > PEER_TIMEOUT
            ]

            for peer_id in inactive:
                details = peers.pop(peer_id)

                print(
                    f"\nPeer disconnected: "
                    f"{peer_id} at {details['ip']}:{details['port']}"
                )

        time.sleep(2)


def start_discovery(peer_port):
    sock = create_socket(DISCOVERY_PORT)

    threading.Thread(
        target=receive_peers,
        args=(sock,),
        daemon=True
    ).start()

    threading.Thread(
        target=announce_peer,
        args=(sock, peer_port),
        daemon=True
    ).start()

    threading.Thread(
        target=send_heartbeats,
        args=(sock,),
        daemon=True
    ).start()

    threading.Thread(
        target=remove_inactive_peers,
        daemon=True
    ).start()

    print(f"Peer ID: {PEER_ID}")
    print(f"Discovery running on port {DISCOVERY_PORT}")


def get_active_peers():
    with peers_lock:
        return {
            peer_id: details.copy()
            for peer_id, details in peers.items()
        }
