import tempfile
import random
import shutil
from pathlib import Path

from file_sharing import FileSharingManager

# Create temporary test directory
test_dir = Path(tempfile.mkdtemp())

try:
    # Generate a 3 MB test file
    source = test_dir / "test_file.bin"
    source.write_bytes(
        bytes(random.getrandbits(8) for _ in range(3 * 1024 * 1024))
    )

    # Simulate four peers
    peers = [
        {"peer_id": 1, "addr": "127.0.0.1", "port": 5001},
        {"peer_id": 2, "addr": "127.0.0.1", "port": 5002},
        {"peer_id": 3, "addr": "127.0.0.1", "port": 5003},
        {"peer_id": 4, "addr": "127.0.0.1", "port": 5004}
    ]

    managers = []

    # Each peer gets its own storage
    for peer in peers:
        manager = FileSharingManager(
            peer["peer_id"],
            test_dir / f"peer_{peer['peer_id']}"
        )

        managers.append(manager)

    manifest = None

    # Prepare the file on all four peers
    for manager in managers:
        manifest, count = manager.prepare_file(
            source,
            peers
        )

        print(
            f"Peer {manager.peer_id}: stored {count} chunks"
        )

    # The loop above always runs, so a manifest exists here
    assert manifest is not None

    # Verify all replica copies
    print("\nChecking replicas...")

    total_copies = 0

    for index, holders in enumerate(manifest.replicas):

        if len(holders) != 2:
            raise Exception(
                f"Chunk {index} does not have exactly 2 holders"
            )

        for holder in holders:

            peer_index = holder["peer_id"] - 1
            manager = managers[peer_index]

            if not manager.has_chunk(
                manifest.file_id,
                index
            ):
                raise Exception(
                    f"Missing chunk {index} on peer {holder['peer_id']}"
                )

            total_copies += 1

    print("All replica checks passed.")
    print("Total chunks:", manifest.chunk_count)
    print("Total stored copies:", total_copies)

finally:
    shutil.rmtree(test_dir)

print("\nSUCCESS: File placement test passed.")