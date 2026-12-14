# UDP P2P Mesh: Protocol Specification

## 1. Overview

A decentralized system for group chat and distributed file storage over UDP. There is no central server. Peers discover each other by broadcast, talk directly, store files as replicated chunks and download from several sources in parallel.

## 2. Network configuration

| Parameter | Value |
|---|---|
| Transport | UDP |
| Discovery port / address | 5000 / 255.255.255.255 |
| Peer traffic | Direct to the peer's IP and port |
| Heartbeat interval | 3 s |
| Peer timeout | 10 s (checked every 2 s) |
| Peer ID | Random 32-bit number, saved in `peer_storage_<port>/peer_id.txt` |
| Chunk size | 65,536 bytes |
| Replication factor | 2 |

## 3. Packet header

Every packet starts with a 14-byte header, `struct` format `!BBIII` (big-endian).

| Field | Size | Meaning |
|---|---:|---|
| Version | 1 | 1 = plaintext, 2 = encrypted |
| Message type | 1 | See section 5 |
| Sender ID | 4 | Peer ID |
| Sequence number | 4 | Used by CHAT and ACK; 0 otherwise |
| Payload length | 4 | Bytes following the header |

A packet whose length does not match the header is dropped.

## 4. Encryption

`main.py` requires a shared secret, so the application always sends version 2.

- Algorithm: AES-256-GCM.
- Key: PBKDF2-HMAC-SHA256, 200,000 iterations, 32 bytes, fixed application salt.
- Payload layout: 12-byte nonce, ciphertext, 16-byte tag (28 bytes overhead).
- The 14-byte header is authenticated as additional data.
- Packets that fail authentication, and plaintext packets while a key is set, are dropped.

## 5. Message types

| ID | Name | Payload | Used at run time |
|---:|---|---|---|
| 1 | JOIN | none | No (reserved) |
| 2 | JOIN_ACK | none | No (reserved) |
| 3 | LEAVE | port as UTF-8 text | Yes |
| 4 | HEARTBEAT | port as UTF-8 text | Yes |
| 5 | CHAT | UTF-8 message | Yes |
| 6 | ACK | empty | Yes (chat only) |
| 7 | FILE_LIST | none | No (reserved) |
| 8 | CHUNK_REQUEST | JSON | Yes |
| 9 | CHUNK_DATA | binary fragment | Yes (download) |
| 10 | CHUNK_ACK | JSON | Yes |
| 11 | FILE_ANNOUNCE | JSON manifest | Yes |
| 12 | CHUNK_STORE | binary fragment | Yes (distribution and repair) |
| 13 | CHUNK_STORED | JSON | Yes |
| 14 | DISCOVER | port as UTF-8 text | Yes |
| 15 | REPLICA_UPDATE | JSON | Yes |

## 6. Discovery and membership

1. A starting peer broadcasts DISCOVER, then HEARTBEAT every 3 s.
2. A receiver takes the IP from the UDP source address and the port from the payload. An unknown sender ID is added as a new peer.
3. On exit a peer broadcasts LEAVE and is removed at once.
4. A peer silent for more than 10 s is treated as crashed and removed.

Joining and removal both trigger replica handling (section 10). A separate JOIN handshake is not needed.

## 7. Chat

- The sender keeps a sequence number per destination, starting at 1.
- It sends CHAT and waits 1 s for an ACK with the same sequence number, for at most 3 attempts.
- An unacknowledged message stays pending and is resent, with the same number, before the next message to that peer.
- The receiver ACKs every CHAT, buffers early messages, displays in sequence order and ignores numbers already displayed.
- A group message is a separate reliable send to each known peer, one peer at a time.

## 8. Files, manifests and placement

The file ID is the SHA-256 of the whole file, in hex.

| Manifest field | Meaning |
|---|---|
| `filename`, `total_bytes` | Original name and size |
| `file_id` | SHA-256 of the file |
| `chunk_size`, `chunk_count` | Chunking parameters |
| `chunk_hashes` | SHA-256 of each chunk |
| `replicas` | Per chunk, a list of `{peer_id, addr, port}` |

Placement: peers are sorted by peer ID. With N peers, chunk `i` goes to peers `i mod N` and `(i+1) mod N`. Membership changes can leave extra copies, so a chunk may have more than 2 holders.

**FILE_ANNOUNCE** carries the whole manifest as JSON in one datagram and is not acknowledged. The receiver merges it with its own copy, so an announcement never removes holders already known.

## 9. Fragments and transfers

### 9.1 Fragment format

Chunks are split into fragments with a 16-byte header, `!8sIHH`.

| Field | Size | Meaning |
|---|---:|---|
| File ID prefix | 8 | First 8 hex characters of the file ID |
| Chunk index | 4 | Chunk number |
| Fragment index | 2 | Position in the chunk |
| Fragment count | 2 | Fragments in the chunk (receiver of CHUNK_STORE accepts at most 100) |

Each fragment carries up to 970 data bytes, so a full chunk has 68 fragments. The largest UDP payload for a fragment is 14 + 28 + 16 + 970 = 1,028 bytes.

### 9.2 Storing a chunk (distribution and repair)

1. The sender sends one CHUNK_STORE fragment and waits for CHUNK_ACK `{file_id, chunk_index, frag_index}` (5 attempts, 1 s each), then sends the next.
2. The receiver needs the manifest first. Once all fragments arrive it checks the SHA-256, stores the chunk and replies CHUNK_STORED `{file_id, chunk_index}`.
3. If the sender gets no CHUNK_STORED, it resends the last fragment up to 5 times.
4. A receiver that already holds a valid copy replies CHUNK_STORED. A damaged copy is overwritten.

### 9.3 Downloading a chunk

1. The downloader sends CHUNK_REQUEST `{file_id, chunk_index}`.
2. The holder sends CHUNK_DATA fragments one at a time, each acknowledged by CHUNK_ACK `{file_id, chunk_index, frag_index, "transfer": "download"}` (5 attempts, 1 s each).
3. A holder without the chunk replies CHUNK_ACK `{file_id, chunk_index, "error": "not_found"}`.
4. The downloader repeats the request after 2 s without progress. It gives up on that source after 5 silent periods or 15 s in total.
5. The chunk is verified against its hash. On any failure the next replica is tried.

### 9.4 Parallel download

Up to 8 chunks are fetched at once from live holders listed in the manifest. Chunks already held and verified locally are skipped. The assembled file is checked against the file ID.

## 10. Replica management

### 10.1 REPLICA_UPDATE

```json
{"file_id": "...", "chunk_index": 0, "add": [], "remove": []}
```

`add` holds `{peer_id, addr, port}` entries and `remove` holds peer IDs. Applying it twice has the same effect as once. It is not acknowledged; periodic repair resends holdings.

### 10.2 Peer joins

After 2 s, the lowest-ID live peer other than the newcomer sends it the manifests. For each chunk whose assigned holders are missing, the lowest-ID live holder copies it with CHUNK_STORE and announces it with REPLICA_UPDATE.

A peer no longer assigned to a chunk deletes its copy only after it has fetched and hash-checked the chunk from every newly assigned holder.

### 10.3 Peer leaves or crashes

Each peer removes the departed holder from its manifests. If fewer than 2 live holders remain, the lowest-ID survivor copies the chunk to another live peer.

### 10.4 Self-repair

Run after a join and every 30 s:

1. **Reconcile:** hash every chunk on disk. Advertise valid ones (including unregistered ones), delete damaged ones, and withdraw claims for missing ones.
2. Wait 1 s.
3. **Repair:** for each chunk with fewer than 2 live holders, the lowest-ID live holder copies it to another live peer.

A chunk with no valid copy on any live peer cannot be recovered and stays reported as under-replicated (menu option 7).

## 11. Limitations

- No congestion control. Each chunk transfer sends one fragment and waits for its ACK.
- Chat is tried 3 times per send, so delivery is not guaranteed under heavy loss.
- Chat sequence numbers are held in memory. After a peer restarts with the same ID, peers that stayed online treat its new messages as old and do not display them, although they still ACK them.
- The manifest must fit in one datagram, which limits shared files to roughly 15 to 20 MB.
- A downloader keeps the chunks it fetched, and self-repair registers them as replicas, so it can hold a complete file.
- Transfer IDs exist inside the download scheduler but are not sent in packets.
- One shared secret: no per-peer identity, forward secrecy or replay protection. Chunks on disk are not encrypted.
- Broadcast discovery works within one subnet.
