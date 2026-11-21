import sys
import threading

from discovery import (
    start_discovery,
    get_peers,
    leave_network,
    create_peer_socket,
    receive_messages,
    send_message,
    send_group_message
)

if len(sys.argv) != 2:
    print("Usage: python main.py <peer_port>")
    exit()

peer_port = int(sys.argv[1])

discovery_sock = start_discovery(peer_port)
peer_sock = create_peer_socket(peer_port)

threading.Thread(
    target=receive_messages,
    args=(peer_sock,),
    daemon=True
).start()

try:
    while True:
        print("\n--- P2P MENU ---")
        print("1. Show active peers")
        print("2. Send private message")
        print("3. Send group message")
        print("4. Exit")

        choice = input("Choose an option: ")

        if choice == "1":
            active_peers = get_peers()

            if not active_peers:
                print("No peers discovered.")
            else:
                for peer_id, details in active_peers.items():
                    print(peer_id, details)

        elif choice == "2":
            active_peers = get_peers()

            if not active_peers:
                print("No peers available.")
                continue

            print("\nAvailable peers:")

            for peer_id, details in active_peers.items():
                print(peer_id, details)

            try:
                target_id = int(input("\nEnter destination Peer ID: "))
            except ValueError:
                print("Invalid Peer ID.")
                continue

            message = input("Enter message: ")

            if message.strip():
                send_message(peer_sock, target_id, message)

        elif choice == "3":
            message = input("Enter group message: ")

            if message.strip():
                send_group_message(peer_sock, message)

        elif choice == "4":
            break

        else:
            print("Invalid option.")

except KeyboardInterrupt:
    pass

finally:
    leave_network(discovery_sock, peer_port)
    peer_sock.close()
    print("Peer stopped.")