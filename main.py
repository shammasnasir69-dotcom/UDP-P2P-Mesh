from protocol import MessageType, create_packet, parse_packet

packet = create_packet(
    MessageType.CHAT,
    1,
    1,
    b"Hello Abdullah"
)

print("Packet created:", packet)
print("Packet decoded:", parse_packet(packet))