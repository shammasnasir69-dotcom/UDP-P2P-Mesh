# Review of §6.4 and §6.5 (updated 6 Dec 2026)

## Verified
- All 22 unit tests pass (10 for 6.4, 12 for 6.5), re-run once on 6 Dec after the socket integration (4.5 s).
  Run:  `python -m unittest discover -s tests -t . -v`   (no pytest needed; run from the project root)
  These tests still use `SimulatedPeer` / in-process stores on purpose; they are NOT the evidence for the real-socket work below.
- `test_file_sharing.py` (placement check, 4 peers) passes.
- The module self-demos (`python -m ...parallel_download`, `python -m ...peer_lifecycle`) were NOT re-run this time.

### 6.4 and 6.5 over real UDP sockets (new)
6.4 and 6.5 are now wired into `main.py` / `file_sharing.py` / `discovery.py` and were tested with
separate `main.py` processes talking over real UDP sockets on localhost (not `SimulatedPeer`):
- **Parallel download:** `download_file()` runs the 6.4 `DownloadScheduler` on `UdpPeer` sources
  (CHUNK_REQUEST -> fragmented CHUNK_DATA, per-fragment ACK, request retransmit on stall).
  Chunks came from 2+ distinct peers; assembled file SHA-256 matched the original; no peer held the whole file.
- **Peer killed during a download:** 5 processes, 8 MiB file (128 chunks). A peer that was first-choice source
  for ~26 chunks was terminated while the downloader held 55-58 of 128 chunks. Done twice:
  `kill -9` (crash) and menu Exit (graceful LEAVE). Both downloads completed with matching SHA-256;
  20-21 chunks failed over to the other replica; no chunk unavailable.
- **Re-replication after departure (crash and graceful):** every chunk ended with >= 2 live holders that really have the chunk on disk.
- **Join:** a 5th peer received the manifests and exactly its assigned chunks; surplus replicas were deleted only
  after the new holders were recorded; every chunk kept >= 2 holders.
- **Below minimum peers:** under-replication is reported and the menu stays responsive (no hang).
- **Private (one-to-one) messages:** delivered with ACK, correct sender, bidirectional, unicode/long text, in order,
  not seen by third peers, unknown peer rejected, crashed peer -> "Delivery failed" after retries.
- **Encryption (new `encryption.py`, AES-256-GCM on every packet):** raw packet capture of 2,300+ real packets
  showed only encrypted packets; chat text, file content and file name never appear on the wire; a wrong key decrypts 0 packets;
  forged plaintext / wrong-key packets are dropped; a replayed captured chat packet is not shown twice;
  a peer with a different secret is never discovered and receives nothing.
- The ad-hoc harness scripts used for these runs are NOT in the repo (they lived outside the project folder).
  Results above come from one run each, on one machine.

## NOT done yet (do not claim as complete in the report/demo)
1. `reliable_udp.py` and `chat.py` are still empty. Reliability exists, but inside other files:
   chat ACK / 3 retries / in-order delivery / duplicate suppression in `discovery.py`; per-fragment ACK and
   retransmit for file chunks in `file_sharing.py`. It was not refactored into a separate `reliable_udp.py`.
2. Task E packet-loss measurements are not produced. No loss was injected on the real sockets (loopback only);
   the 0/5/10% numbers still come only from the `SimulatedPeer` self-demo. No CSV and no graphs exist.
3. Untested on real sockets: both replicas of a chunk dead (reported as unavailable only in the simulated tests),
   two peers terminated at the same time, real network latency/loss, other machines/subnets, Windows.
   Discovery relies on UDP broadcast to 255.255.255.255:5000 and may behave differently on other networks.
4. Payload schemas are still not in a protocol spec (`docs/protocol-spec.md` does not exist; `docs/` has only .docx files).
   Differences from the handoff doc to confirm with Shammas: `DISCOVER=14` (existing), `REPLICA_UPDATE=15` (new),
   protocol version 2 = encrypted packet, JSON `{"error": "not_found"}` inside CHUNK_ACK, and the real-socket path does
   NOT send the 4-byte `transfer_id` extension described in 6.4 (downloads are demultiplexed by
   file_id + chunk_index + source peer id instead; `transfer_id` is only generated/logged).

## Known limitations of the integration
- Encryption uses one shared secret: anyone with it can read and impersonate any peer; no forward secrecy;
  only data in transit is encrypted (chunks on disk are plaintext); old packets are not rejected at that layer.
- Failover to the other replica happens after ~10 s of silence from the dead source (5 x 2 s), so a download
  that loses a source mid-transfer finishes about that much later. Surviving sources are tried only after the primary fails.
- A peer that downloads a file keeps the chunks in its own store, but they are not registered as replicas in the manifest.
- Placement is `chunk_index mod N`, so a join reshuffles many chunks (a join in the test moved 6-12 chunks per peer).
- Join/departure decisions use each peer's own discovery view and the manifest copy it holds; there is no central coordinator
  (the live holder with the lowest peer_id acts per chunk). Peers with inconsistent views could briefly disagree.
- The distributor's own address in manifests comes from `gethostbyname(hostname)` (can be 127.0.0.1 / 127.0.1.1);
  discovered addresses take precedence when downloading and re-replicating.
- Added files: `encryption.py`, `requirements.txt` (needs the `cryptography` package). `main.py` now asks for the secret
  (or reads `P2P_SECRET`); menu option 7 = replica health, Exit is now option 8.

## Housekeeping
Test storage folders (`peer_storage_*`, `downloads/`) and `__pycache__/` were removed from the working copy after the runs.
