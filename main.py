import sys
import threading
import socket
import os
<<<<<<< Updated upstream

=======
import getpass
import encryption
import uuid
import discovery
import file_sharing
>>>>>>> Stashed changes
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
<<<<<<< Updated upstream

=======
from new_peers_and_departures import NetworkLifecycleManager
>>>>>>> Stashed changes
if len(sys.argv) != 2:
    print("Usage: python main.py <peer_port>")
    exit()
peer_port = int(sys.argv[1])
<<<<<<< Updated upstream

# Start peer discovery and networking
discovery_sock = start_discovery(peer_port)
peer_sock = create_peer_socket(peer_port)

# Create file-sharing manager
storage_dir = f"peer_storage_{peer_port}"

=======
secret = os.environ.get("P2P_SECRET") or getpass.getpass(
    "Mesh encryption secret (same on all peers): "
)
if not secret:
    print("An encryption secret is required.")
    exit()
encryption.configure(secret)
print("Encryption: AES-256-GCM enabled")
peer_sock = create_peer_socket(peer_port)
local_ip = socket.gethostbyname(socket.gethostname())
storage_dir = f"peer_storage_{peer_port}"
peer_id_file = os.path.join(storage_dir, "peer_id.txt")
os.makedirs(storage_dir, exist_ok=True)
if os.path.exists(peer_id_file):
    with open(peer_id_file, "r") as f:
        peer_id = int(f.read().strip())
else:
    peer_id = uuid.uuid4().int & 0xFFFFFFFF
    with open(peer_id_file, "w") as f:
        f.write(str(peer_id))
discovery.PEER_ID = peer_id
print(f"Persistent Peer ID: {peer_id}")
>>>>>>> Stashed changes
file_manager = FileSharingManager(
    PEER_ID,
    storage_dir
)
<<<<<<< Updated upstream

# Start receiver with file-sharing handler
=======
file_manager.bind_socket(peer_sock)
lifecycle = NetworkLifecycleManager(
    file_manager,
    get_peers,
    local_ip,
    peer_port
)
file_manager.attach_lifecycle(lifecycle)
register_peer_callbacks(
    on_join=lifecycle.on_peer_joined,
    on_leave=lifecycle.on_peer_left
)
discovery_sock = start_discovery(peer_port)
>>>>>>> Stashed changes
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
<<<<<<< Updated upstream
        print("6. Exit")

=======
        print("6. Download a file")
        print("7. Show replica health")
        print("8. Repair replica health")
        print("9. Exit")
>>>>>>> Stashed changes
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
<<<<<<< Updated upstream

            local_ip = socket.gethostbyname(
                socket.gethostname()
            )

=======
>>>>>>> Stashed changes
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
<<<<<<< Updated upstream
=======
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
                file_manager.download_file(
                    file_ids[selection],
                    peer_sock,
                    get_peers()
                )
            except (ValueError, RuntimeError, OSError) as error:
                print("Download error:", error)
        elif choice == "7":
            lifecycle.replica_report()
        elif choice == "8":
            lifecycle.reconcile_replicas().print_summary()
        elif choice == "9":
>>>>>>> Stashed changes
            break
        else:
            print("Invalid option.")
except KeyboardInterrupt:
    pass
finally:
    leave_network(discovery_sock, peer_port)
    peer_sock.close()
    print("Peer stopped.")
