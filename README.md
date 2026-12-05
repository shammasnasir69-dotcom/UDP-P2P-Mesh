# UDP-P2P-Mesh
Decentralized UDP-based group chat and distributed file sharing system


## Real-socket integration of modules 6.4 and 6.5

Parallel download, failover and join/departure handling now run over the real
UDP sockets of the application (`main.py`), not only on `SimulatedPeer`.

| Concern | Where | How it works over UDP |
|---|---|---|
| Parallel download | `FileSharingManager.download_file()` | Builds a `UdpPeer` per live replica holder and runs the §6.4 `DownloadScheduler` (thread pool) on them. |
| Per-chunk transfer | `FileSharingManager.request_chunk_from_peer()` | `CHUNK_REQUEST` -> fragmented `CHUNK_DATA`, every fragment ACKed; request is retransmitted when fragments stall; holder answers `not_found` so failover is immediate. |
| Failover | `ChunkWorker` (6.4) | A silent / dead / corrupt holder only fails the affected chunk, which moves to the other replica. Chunks missing on every replica are reported as unavailable. |
| Membership events | `discovery.register_peer_callbacks()` | New peer, `LEAVE` and heartbeat timeout trigger `NetworkLifecycleManager`. |
| Join (6.5) | `NetworkLifecycleManager.sync_after_join()` | Manifests pushed with `FILE_ANNOUNCE`; chunks of the new placement copied with `CHUNK_STORE`/`CHUNK_STORED`; surplus replicas deleted only after the new holders are confirmed. |
| Departure (6.5) | `NetworkLifecycleManager.handle_departure()` | Under-replicated chunks are re-copied from a surviving holder to a new live peer; if fewer than 2 peers remain they are reported, not waited on. |
| Placement bookkeeping | `MessageType.REPLICA_UPDATE` | Idempotent add/remove of one chunk holder, broadcast to all live peers. |

There is no central coordinator: for each chunk the live holder with the
lowest `peer_id` performs the copy, so each transfer is done exactly once.

New menu option **7. Show replica health** lists chunks with fewer than 2 live
replicas. The in-process `SimulatedPeer`, `JoinSyncManager` and
`DepartureManager` are kept for the unit tests in `tests/`.


## Encryption (`encryption.py`)

Every UDP packet payload - private and group chat, manifests, file chunks,
replica updates, heartbeats and LEAVE notices - is protected with
**AES-256-GCM** (`pip install -r requirements.txt`).

* All peers share one secret. Provide it with the `P2P_SECRET` environment
  variable or type it at start-up; the 256-bit key is derived with
  PBKDF2-HMAC-SHA256.
* The packet header stays readable but is authenticated, so tampering,
  spoofed senders and fake LEAVE messages are dropped silently.
* Peers with a different secret (or plaintext peers) are ignored: they do not
  appear in the peer list and cannot read or inject anything.
* Limits: shared secret (no per-peer identity, no forward secrecy); only data
  in transit is encrypted, chunks on disk are plaintext.
