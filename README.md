# UDP-P2P-Mesh
<<<<<<< Updated upstream
Decentralized UDP-based group chat and distributed file sharing system
=======
Decentralized UDP-based group chat and distributed file sharing system for the CN Lab project (EC-330).

---

## Requirement Matrix (what the examiner checks)

| # | Requirement | Verified By | Command / Evidence |
|---|-------------|-------------|---------------------|
| 1 | **Decentralized UDP-only group communication** | Running the mesh | `python main.py 5001` in four terminals; all traffic is UDP |
| 2 | **At least four participating peers** | Four `main.py` processes | Each on a distinct port (5001–5004) with the same `P2P_SECRET` |
| 3 | **Peer discovery, membership, active peer listing** | Menu 1 | Start four peers → choose **1. Show active peers** |
| 4 | **Graceful departure and crash detection** | Menu 1 + `LEAVE` | **9. Exit** or kill a terminal → others show it gone within ~5 s |
| 5 | **Group messaging** | Menu 3 | **3. Send group message** → all peers display it |
| 6 | **Private messaging** | Menu 2 | **2. Send private message** → only target shows it |
| 7 | **Reliable message delivery & same-sender ordering, duplicate suppression** | Live chat logs | ACK timeout 1 s, 3 retries, per-sender sequence numbers; retry prints show "attempt 1/3 … attempt 2/3" on loss |
| 8 | **TCP-like reliability over UDP (no congestion control)** | File transfer | `CHUNK_REQUEST` → fragmented `CHUNK_DATA` (each ACKed); request retransmit on stall; 15 s chunk timeout; failover to other replica |
| 9 | **Distributed file storage** | Menu 4 / 5 | **5. Distribute a file** writes manifest + chunks to local store; **4. Show stored files and chunks** lists them |
|10| **Every participant shares ≥ 2 files, each ≥ 2 MB** | `scripts/verify_sharing.py` | See **Verification of Requirement 10** below |
|11| **Files split into fixed chunks** | Code + Menu 4 | `CHUNK_SIZE = 64 KiB`; each file divided into chunks in `split_file()` |
|12| **Every chunk has ≥ 2 distinct replicas** | Menu 7 / 8 | **7. Show replica health** lists chunks with < 2 live holders; **8. Repair replica health** fixes it |
|13| **No single peer holds an entire file** | `verify_sharing.py` check | Per-store replica counts; FAIL if any peer has all chunks of a file |
|14| **New peers receive metadata and assigned chunks** | Menu 1 → join | New peer starts, gets `FILE_ANNOUNCE` for every file, then `CHUNK_STORE` for its assigned chunks |
|15| **Downloads use ≥ 2 source peers simultaneously** | Menu 6 logs | **6. Download a file** → logs show "Chunks served by N distinct peer(s): [A, B, …]" with N ≥ 2 |
|16| **Download survives a source crash mid-transfer** | Menu 6 + kill / `test_real_udp_download.py` | Kill a source peer while download is running → log shows "peer X returned nothing – trying next source", download completes, full SHA-256 OK |
|17| **Protocol specification** | `docs/protocol-spec.md` | Header, encryption, message types, fragment format, join/leave/download flows |
|18| **Final ZIP** | CI script (manual) | `python scripts/package_zip.py` → produces submission ZIP |
|19| **Live demo with 4 peers + forced kill mid-download** | Run book below | Step-by-step live demonstration procedure at the end |

---

## Quick Start (single machine, four terminals)

```bash
# 1. Install dependency (Windows / Git Bash / WSL / Linux)
pip install -r requirements.txt

# 2. Pick a shared secret (same on all four terminals)
#    Option A: export it so you don't type it four times
export P2P_SECRET="my-mesh-secret"

# 3. In FOUR separate terminals, run:
python main.py 5001
python main.py 5002
python main.py 5003
python main.py 5004
# (The first run on each port creates peer_storage_<port>/peer_id.txt)

# 4. In each terminal you see:
#    Persistent Peer ID: <number>
#    1. Show active peers ...
```

Wait 2–3 seconds for broadcast discovery, then in **any** terminal:
```
1. Show active peers
```
You should see all four peer IDs with IP/port.

---

## End-to-End Feature Walk-Through

### A. Reliable Group Chat (Req 5, 7, 8)
1. Terminal 1: **3. Send group message** → type "hello mesh"
2. All four terminals print:
   ```
   [Group] 1234567890: hello mesh
   ```
3. The log prints retry attempts if a packet is lost:
   ```
   Sending to 1234567890 (attempt 1/3)
   Sending to 1234567890 (attempt 2/3)
   Message delivered to peer 1234567890.
   ```

### B. Reliable Private Chat (Req 6)
1. Terminal 1: **2. Send private message** → target peer ID → type "secret"
2. Only the target terminal shows:
   ```
   [Private] 1234567890: secret
   ```

### C. Distribute a File (Req 9, 11, 12, 13)
1. **Create the required test files** (do this **once per participant**):
   ```bash
   python scripts/make_test_files.py --count 2 --min-size-mb 2 --out demo_files --label alice
   # repeat on bob's machine, carol's, dave's machine with their labels
   ```
2. In **each** peer's terminal, run menu option 5 **twice** (once per file):
   ```
   5. Distribute a file
   Enter full path of file: C:\CN PROJECT\UDP-P2P-Mesh\demo_files\alice_file_1.bin
   5. Distribute a file
   Enter full path of file: C:\CN PROJECT\UDP-P2P-Mesh\demo_files\alice_file_2.bin
   ```
   The manifest is stamped with **this participant as the originator**.  That is what counts as "sharing" – merely storing chunks of someone else's file does **not**.

3. **4. Show stored files and chunks** lists every file and which chunks this peer physically holds.

### D. Download a File (Req 15, 16)
1. **6. Download a file** → pick from the list.
2. Logs print per-chunk progress:
   ```
   [Scheduler] ✓ chunk 0  peer=1234567890
   [Scheduler] ✓ chunk 1  peer=9876543210
   [Scheduler] Chunks served by 2 distinct peer(s): [1234567890, 9876543210]
   [Scheduler] Full-file SHA-256 ✓  aa454483… → downloads/foo.bin
   ```
3. If a source goes silent mid-download the log shows failover:
   ```
   [Worker] chunk 4 peer 1111111111 returned nothing – trying next source
   [Worker] chunk 4 ✓ from peer 2222222222  (10.09 s, 6 retx)
   ```

### E. Replica Health & Self-Healing (Req 12, 14)
1. **7. Show replica health** – lists every chunk whose **live** replica count is < 2.
2. **8. Repair replica health** – two phases:
   - Registers any valid physical chunks this peer has that are missing from its manifest ("orphaned copies").
   - Re-replicates under-replicated chunks from the **lowest-ID live holder** to a new live peer, broadcasts `REPLICA_UPDATE`, and reports a summary.
3. The mesh heals automatically on join/leave via background threads; option 8 is the on-demand repair.

---

## Verification of Requirement 10 (every participant shares ≥ 2 files ≥ 2 MB)

The wording **"shares"** means the participant **originated / distributed** the file (menu option 5), not merely that it stores chunks of it.  The `originator` field in each manifest (stamped by `distribute_file()`) is the authoritative proof.

Run the verification script **after every participant has distributed their two files**:

```bash
python scripts/verify_sharing.py
```

It scans all `./peer_storage_*` directories, reads the manifests, and prints a table:

```
================================================================
  Participant 1234567890  (store: peer_storage_5001)
  SHARED (originated here) – 2 file(s):
    [OK ] alice_file_1.bin  (2,162,688 bytes, 33 chunks held locally)
    [OK ] alice_file_2.bin  (2,162,688 bytes, 33 chunks held locally)
  STORED-ONLY (shared by others) – 3 file(s):
    [held] bob_file_1.bin   (2,162,688 bytes)  originator: 1111111111
    ...
  Result: PASS
================================================================

All audited participants share >= 2 file(s) of >= 2.0 MB
and no replica-rule violation was found.
```

*Exit code 0 = PASS; exit code 1 = FAIL with reasons.*

Key points:
- **SHARED** files = this participant is the `originator`. These are the only ones that count toward the requirement.
- **STORED-ONLY** files = this participant merely holds chunks because another participant shared them. These do **not** count.
- The script also sanity-checks replica rules (≥ 2 holders per chunk; no single peer owns all chunks of a file) and prints NOTEs for any manifest-level drift that the live mesh can fix with menu option 8.

---

## Automated Test Suite

All unit / integration tests (no live network required):

```bash
# 34 in-process tests (storage, lifecycle, reconciliation, parallel download, real UDP)
python -m unittest discover -s tests -t .

# Root-level file-sharing integration test
python test_file_sharing.py
```

Output ends with:
```
Ran 34 tests in 118s
OK
```
plus the root test's `SUCCESS: File placement test passed.`

---

## Protocol Specification

`docs/protocol-spec.md` contains:

- Header format `!BBIII` (14 bytes), versions 1 (plaintext) / 2 (AES-256-GCM)
- Message type table (15 types: JOIN, JOIN_ACK, LEAVE, HEARTBEAT, CHAT, ACK, FILE_LIST, CHUNK_REQUEST, CHUNK_DATA, CHUNK_ACK, FILE_ANNOUNCE, CHUNK_STORE, CHUNK_STORED, DISCOVER, REPLICA_UPDATE)
- Fragment header `!8sIHH` (16 bytes), max payload 970 bytes
- Encryption: AES-256-GCM, PBKDF2-SHA256 (200 k iter), header as AAD, plaintext downgrade rejected
- Full wire flows for: discovery, group chat, private chat, file announce, chunk store/serve, chunk request/download, join sync, departure re-replication, replica update
- Known limitations section (updated to reflect reconciliation exists)

---

## Live Demonstration Script (examiner walk-through)

1. **Four terminals** – run `python main.py 5001 … 5004` with shared `P2P_SECRET`.
2. **Wait for discovery** – in each: `1. Show active peers` → four entries.
3. **Chat demo** – terminal 1: `3. Send group message` → "hello"; all four show it. Terminal 2: `2. Send private message` → terminal 3's ID → "secret"; only 2 & 3 show it.
4. **File sharing prep** – on each machine, run `scripts/make_test_files.py` with a unique label, then in each terminal run `5. Distribute a file` **twice** (once per file).  Verify with `scripts/verify_sharing.py` → PASS.
5. **Parallel download** – in any terminal: `6. Download a file` → pick a file → logs show "Chunks served by 2 distinct peer(s): […]".
6. **Source crash mid-download**:
   - Terminal 1 starts a download of a large file (15+ chunks).
   - While "Chunks served by 3 distinct peer(s)" is still printing, **kill terminal 3** (Ctrl-C or close window).
   - Terminal 1 continues, prints failover lines:
     ```
     [Worker] chunk 4 peer <dead-id> returned nothing – trying next source
     [Worker] chunk 4 ✓ from peer <survivor-id>
     ```
   - Download finishes, `Full-file SHA-256 ✓` prints.
7. **Replica repair** – in any terminal: `7. Show replica health` (shows the under-replicated chunks left by the dead peer), then `8. Repair replica health` (fixes them, prints summary).
8. **Graceful leave** – terminal 2: `9. Exit` → others show it gone within heartbeat timeout.

---

## Build Submission ZIP

```bash
python scripts/package_zip.py
```
Produces `UDP-P2P-Mesh-submission.zip` containing:
- All source code (excluding `__pycache__`, `*.pyc`, test output dirs, `*.log`)
- `docs/protocol-spec.md`
- `README.md` (this file)
- `REVIEW.md` (architecture & test review)
- `requirements.txt`
- No runtime files (`peer_storage_*`, logs, downloaded files)

---

## Directory Layout

```
UDP-P2P-Mesh/
├── main.py                     # entry point, menu, peer socket, lifecycle wiring
├── protocol.py                 # header, message types, create_packet / parse_packet
├── encryption.py               # AES-256-GCM + PBKDF2, shared-secret config
├── discovery.py                # UDP broadcast discovery, heartbeat, reliable chat
├── file_sharing.py             # manifests, chunk store/serve, download, replica bookkeeping
├── chat.py / reliable_udp.py   # (legacy empty files)
├── chunking_and_metadata/      # split_file, fragment_chunk, FileManifest, ChunkFragment
├── storage_on_each_peer/       # PeerStore (chunks, manifests, index, audit, locks)
├── replica_placement/          # ReplicaPlanner (i mod N / (i+1) mod N)
├── new_peers_and_departures/   # NetworkLifecycleManager (join/leave/reconcile)
├── reliability_and_parallel_download/
│   └── parallel_download.py    # DownloadScheduler, ChunkWorker, UdpPeer, SimulatedPeer
├── docs/
│   └── protocol-spec.md
├── scripts/
│   ├── make_test_files.py      # creates ≥ 2 MB files for each participant
│   ├── verify_sharing.py       # audits the "shares ≥ 2 files ≥ 2 MB" rule
│   └── package_zip.py          # builds the final submission ZIP
├── tests/
│   ├── test_parallel_download.py   # 10 tests (T1–T10)
│   ├── test_peer_lifecycle.py      # 12 tests (J1–J6, D1–D6)
│   ├── test_reconciliation.py      # 10 tests (R1–R10)
│   └── test_real_udp_download.py   # 2 tests (U1, U2 – real UDP mid-download death)
└── test_file_sharing.py        # root integration test
```

---

## Design Notes & Limits

- **Encryption**: one shared secret for all peers (set via `P2P_SECRET` env var or prompt). No per-peer identity, no forward secrecy. Only data in transit is encrypted; chunks on disk are plaintext.
- **Discovery**: UDP broadcast to `255.255.255.255:5000`. Works on LAN; may need firewall allowances. Peer ports 5001–5005 by convention.
- **Reliability**: per-fragment ACK (2 s timeout, 5 retries), per-chunk timeout 15 s, 8-thread pool. No congestion control.
- **Replica placement**: deterministic `i mod N` / `(i+1) mod N` over sorted live peer list. Lowest live peer ID acts as coordinator per chunk (no central coordinator).
- **Manifest writes**: unique temp names + retried `os.replace` + msvcrt sidecar lock + `with_lock()` atomic read-modify-write (fixes Windows `WinError 5` and lost updates).
- **Reconciliation**: two-layer – local `PeerStore.audit()`/`reindex()` (physical ↔ metadata) and mesh-level `NetworkLifecycleManager.reconcile_replicas()` (self-registration + lowest-ID re-replication + honest `unavailable`).
- **Test-only hooks**: `P2P_TEST_CHUNK_DELAY` and `P2P_TEST_SILENT_AFTER` env vars / `FileSharingManager._test_chunk_delay` / `_test_silent_after` / `_chunks_served` – off by default, only for tests & demo. `SimulatedPeer(kill_after_chunks=N)` for in-process crash.
- **No fabricated test results**: all logs above come from real runs. Do not copy-paste screenshots; run the commands yourself.

---

## Troubleshooting

| Symptom | Fix |
|---------|-----|
| `WinError 5` on manifest rename | Fixed in code (unique temps, retried replace, file lock). If seen: ensure no anti-virus is locking `*.manifest.json`. |
| Peers don't discover each other | Same `P2P_SECRET` on all? Broadcast allowed by firewall? Same subnet? Try `netsh advfirewall firewall add rule name="P2P Mesh" dir=in action=allow protocol=UDP localport=5000-5005`. |
| Download hangs | Check **7. Show replica health** – if the source has < 2 live replicas, run **8. Repair replica health**. |
| "Peer not found" in private chat | Discovery not settled yet – wait 3 s after startup. |
| `verify_sharing.py` FAIL | You must distribute files via **menu 5** from that participant. Merely having chunks in store is not enough. |

---

## License & Attribution

University coursework (EC-330 Computer Networks).  Co-authored with Shammas (networking & chat) and Abdullah (storage & transfer).
>>>>>>> Stashed changes
