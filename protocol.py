from enum import IntEnum
<<<<<<< Updated upstream

PROTOCOL_VERSION = 1

=======
import encryption
PROTOCOL_VERSION = 1                               
ENCRYPTED_VERSION = 2                                                              
>>>>>>> Stashed changes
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
<<<<<<< Updated upstream

=======
    REPLICA_UPDATE = 15                                                        
>>>>>>> Stashed changes
import struct
HEADER_FORMAT = "!BBIII"
HEADER_SIZE = struct.calcsize(HEADER_FORMAT)
def create_packet(msg_type, sender_id, seq_num, payload=b""):
<<<<<<< Updated upstream
=======
    if encryption.is_enabled():
        header = struct.pack(
            HEADER_FORMAT,
            ENCRYPTED_VERSION,
            msg_type,
            sender_id,
            seq_num,
            len(payload) + encryption.OVERHEAD
        )
        return header + encryption.encrypt(payload, header)
>>>>>>> Stashed changes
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
<<<<<<< Updated upstream

=======
    header = packet[:HEADER_SIZE]
>>>>>>> Stashed changes
    version, msg_type, sender_id, seq_num, payload_len = struct.unpack(
        HEADER_FORMAT, packet[:HEADER_SIZE]
    )
<<<<<<< Updated upstream

    if version != PROTOCOL_VERSION:
        raise ValueError("Unsupported protocol version")

=======
>>>>>>> Stashed changes
    if len(packet) != HEADER_SIZE + payload_len:
        raise ValueError("Invalid payload length")
    payload = packet[HEADER_SIZE:]
<<<<<<< Updated upstream

    return msg_type, sender_id, seq_num, payload
=======
    if version == ENCRYPTED_VERSION:
        if not encryption.is_enabled():
            raise ValueError("Encrypted packet but no key configured")
        payload = encryption.decrypt(payload, header)
    elif version == PROTOCOL_VERSION:
        if encryption.is_enabled():
            raise ValueError("Plaintext packet rejected")
    else:
        raise ValueError("Unsupported protocol version")
    return msg_type, sender_id, seq_num, payload
>>>>>>> Stashed changes
