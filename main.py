
import sys
import time

from discovery import start_discovery, get_active_peers

if len(sys.argv) != 2:
    print("Usage: python main.py <peer_port>")
    exit()

peer_port = int(sys.argv[1])

start_discovery(peer_port)

while True:
    print("\nActive discovered peers:")

    active_peers = get_active_peers()

    for peer_id, details in active_peers.items():
        print(
            peer_id,
            details["ip"],
            details["port"]
        )

    time.sleep(5)
