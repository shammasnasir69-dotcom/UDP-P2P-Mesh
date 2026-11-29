
import sys
import threading
import socket
import os

from discovery import (
    start_discovery,
    get_peers,
    leave_network,
    create_peer_socket,
    receive_messages,
    send_message,
    send_group_message,
    PEER_ID
)

from file_sharing import FileSharingManager

if len(sys.argv) != 2:
    print("Usage: python main.py <peer_port>")
    exit()

peer_port = int(sys.argv[1])

# Start peer discovery and networking
discovery_sock = start_discovery(peer_port)
peer_sock = create_peer_socket(peer_port)

# Create file-sharing manager
storage_dir = f"peer_storage_{peer_port}"

file_manager = FileSharingManager(
    PEER_ID,
    storage_dir
)

# Start receiver with file-sharing handler
threading.Thread(
    target=receive_messages,
    args=(peer_sock, file_manager.handle_file_message),
    daemon=True
).start()

try:
    while True:
        print("1. Show active peers")
        print("2. Send private message")
        print("3. Send group message")
        print("4. Show stored files and chunks")
        print("5. Distribute a file")
        print("6. Download a file")
        print("7. Exit")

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
            file_manager.show_storage()

        elif choice == "5":

            file_path = input("Enter full path of file: ")

            if not os.path.isfile(file_path):
                print("File does not exist.")
                continue

            active_peers = get_peers()

            local_ip = socket.gethostbyname(
                socket.gethostname()
            )

            try:
                manifest = file_manager.distribute_file(
                    file_path,
                    active_peers,
                    peer_sock,
                    local_ip,
                    peer_port
                )

                print("File distribution completed.")

            except Exception as error:
                print("Distribution error:", error)

        elif choice == "6":
            file_ids = file_manager.store.list_files()

            if not file_ids:
                print("No available files.")
                continue

            for i, file_id in enumerate(file_ids):
                manifest = file_manager.store.load_manifest(file_id)
                print(f"{i + 1}. {manifest.filename} ({file_id})")

            try:
                selection = int(input("Select file number: ")) - 1

                if selection < 0 or selection >= len(file_ids):
                    print("Invalid selection.")
                    continue

                file_manager.download_file(file_ids[selection], peer_sock)

            except (ValueError, RuntimeError, OSError) as error:
                print("Download error:", error)

        elif choice == "7":
            break

        else:
            print("Invalid option.")

except KeyboardInterrupt:
    pass

finally:
    leave_network(discovery_sock, peer_port)
    peer_sock.close()
    print("Peer stopped.")
