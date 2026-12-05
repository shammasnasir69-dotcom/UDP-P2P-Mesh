from enum import IntEnum

import encryption

PROTOCOL_VERSION = 1            # plaintext packets
ENCRYPTED_VERSION = 2           # AES-256-GCM protected payload (see encryption.py)

class MessageType(IntEnum):
    JOIN = 1
    JOIN_ACK = 2
    LEAVE = 3
    HEARTBEAT = 4
    CHAT = 5
    ACK = 6
    FILE_LIST = 7
    CHUNK_REQUEST = 8
    CHUNK_DATA = 9
    CHUNK_ACK = 10
    FILE_ANNOUNCE = 11
    CHUNK_STORE = 12
    CHUNK_STORED = 13
    DISCOVER = 14
    REPLICA_UPDATE = 15   # 6.5: replica-holder change for a chunk (add/remove)

import struct

HEADER_FORMAT = "!BBIII"
HEADER_SIZE = struct.calcsize(HEADER_FORMAT)

def create_packet(msg_type, sender_id, seq_num, payload=b""):
    if encryption.is_enabled():
        # The header (with the final encrypted length) is authenticated as
        # AAD, so type / sender / sequence cannot be altered undetected.
        header = struct.pack(
            HEADER_FORMAT,
            ENCRYPTED_VERSION,
            msg_type,
            sender_id,
            seq_num,
            len(payload) + encryption.OVERHEAD
        )
        return header + encryption.encrypt(payload, header)

    header = struct.pack(
        HEADER_FORMAT,
        PROTOCOL_VERSION,
        msg_type,
        sender_id,
        seq_num,
        len(payload)
    )
    return header + payload


def parse_packet(packet):
    if len(packet) < HEADER_SIZE:
        raise ValueError("Invalid packet size")

    header = packet[:HEADER_SIZE]

    version, msg_type, sender_id, seq_num, payload_len = struct.unpack(
        HEADER_FORMAT, header
    )

    if len(packet) != HEADER_SIZE + payload_len:
        raise ValueError("Invalid payload length")

    payload = packet[HEADER_SIZE:]

    if version == ENCRYPTED_VERSION:
        if not encryption.is_enabled():
            raise ValueError("Encrypted packet but no key configured")

        payload = encryption.decrypt(payload, header)

    elif version == PROTOCOL_VERSION:
        if encryption.is_enabled():
            # Downgrade protection: never accept plaintext once a key is set.
            raise ValueError("Plaintext packet rejected")

    else:
        raise ValueError("Unsupported protocol version")

    return msg_type, sender_id, seq_num, payload
