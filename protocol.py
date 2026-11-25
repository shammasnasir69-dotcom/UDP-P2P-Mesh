from enum import IntEnum

PROTOCOL_VERSION = 1

class MessageType(IntEnum):
    JOIN = 1
    JOIN_ACK = 2
    LEAVE = 3
    HEARTBEAT = 15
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

import struct

HEADER_FORMAT = "!BBIII"
HEADER_SIZE = struct.calcsize(HEADER_FORMAT)

def create_packet(msg_type, sender_id, seq_num, payload=b""):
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

    version, msg_type, sender_id, seq_num, payload_len = struct.unpack(
        HEADER_FORMAT, packet[:HEADER_SIZE]
    )

    if version != PROTOCOL_VERSION:
        raise ValueError("Unsupported protocol version")

    if len(packet) != HEADER_SIZE + payload_len:
        raise ValueError("Invalid payload length")

    payload = packet[HEADER_SIZE:]

    return msg_type, sender_id, seq_num, payload