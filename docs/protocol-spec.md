

\# UDP P2P Mesh – Protocol Specification



\## 1. Overview



The UDP P2P Mesh is a decentralized peer-to-peer file-sharing and messaging system. Peers discover one another using UDP broadcast, exchange messages directly, and distribute files as chunks across multiple peers.



The protocol supports:

\- Peer discovery and heartbeat monitoring.

\- Graceful peer departure and crash detection.

\- Reliable private and group messaging.

\- File chunk distribution and storage.

\- Parallel multi-source file downloads.

\- Replica updates and download failover.

\- AES-256-GCM packet encryption.



\## 2. Transport and Network Configuration



| Parameter | Value |

|---|---|

| Transport protocol | UDP |

| Discovery port | 5000 |

| Discovery address | 255.255.255.255 |

| Peer communication | Direct peer IP and port |

| Discovery interval | 3 seconds |

| Peer timeout | 10 seconds |

| Logical chunk size | 65,536 bytes (64 KiB) |



Each peer listens for discovery traffic on UDP port 5000 and uses its configured peer port for direct communication.



\## 3. Packet Header Format



Every protocol packet contains a 14-byte header.



The header uses the Python structure format:



`!BBIII`



The exclamation mark indicates network byte order (big-endian).



| Field | Size | Description |

|---|---:|---|

| Version | 1 byte | Protocol version |

| Message Type | 1 byte | Identifies the message |

| Sender ID | 4 bytes | Unique peer identifier |

| Sequence Number | 4 bytes | Message sequence number |

| Payload Length | 4 bytes | Payload length in bytes |



\*\*Total header size: 14 bytes.\*\*



\## 4. Protocol Versions and Encryption



The implementation supports two packet versions:



| Version | Description |

|---|---|

| 1 | Plaintext packet format |

| 2 | AES-256-GCM encrypted packet format |



The encrypted packet uses:

\- AES-256-GCM authenticated encryption.

\- A 12-byte nonce.

\- Encrypted payload.

\- A 16-byte authentication tag.

\- The packet header as authenticated additional data (AAD).



The encryption overhead is 28 bytes.



The encryption key is derived from the shared passphrase using PBKDF2-HMAC-SHA256 with 200,000 iterations and a 32-byte output key.



All peers must use the same encryption secret. When encryption is enabled, plaintext version-1 packets are rejected.



\## 5. Message Types



The following message identifiers are defined in `protocol.py`.



| ID | Message | Purpose |

|---:|---|---|

| 1 | JOIN | Join message type defined in the protocol |

| 2 | JOIN\_ACK | Join acknowledgement type defined in the protocol |

| 3 | LEAVE | Notify peers of graceful departure |

| 4 | HEARTBEAT | Announce peer availability |

| 5 | CHAT | Send a chat message |

| 6 | ACK | Acknowledge a chat message or packet |

| 7 | FILE\_LIST | File-list message type |

| 8 | CHUNK\_REQUEST | Request a file chunk |

| 9 | CHUNK\_DATA | Transfer a chunk fragment |

| 10 | CHUNK\_ACK | Acknowledge a fragment or report a missing chunk |

| 11 | FILE\_ANNOUNCE | Announce a file manifest |

| 12 | CHUNK\_STORE | Chunk storage message type |

| 13 | CHUNK\_STORED | Confirm chunk storage |

| 14 | DISCOVER | Discover other peers |

| 15 | REPLICA\_UPDATE | Update replica-holder information |



JOIN, JOIN\_ACK, FILE\_LIST and CHUNK\_STORE are defined in the message enumeration; their use is not part of the packet flows documented below.



\## 6. Peer Discovery and Membership



\### 6.1 DISCOVER



Message type: 14



The peer broadcasts its configured peer port as UTF-8 text.



Example payload:



`5001`



The receiving peer obtains the sender's IP address from the UDP source address and the peer port from the payload.



\### 6.2 HEARTBEAT



Message type: 4



Peers periodically broadcast their peer port as UTF-8 text.



The default heartbeat interval is 3 seconds.



Receiving a heartbeat updates the sender's last-seen timestamp.



\### 6.3 LEAVE



Message type: 3



When a peer exits gracefully, it broadcasts its peer port as UTF-8 text.



Other peers remove it from their membership list and trigger departure handling.



\### 6.4 Crash Detection



The peer monitor checks membership every 2 seconds.



If a peer has not been heard from for more than 10 seconds, it is removed from the local peer list and treated as disconnected or crashed.



\## 7. Chat Protocol



\### 7.1 CHAT



Message type: 5



The payload contains the UTF-8 encoded chat message.



The sender assigns a sequence number for each destination peer.



\### 7.2 ACK



Message type: 6



The receiver sends an acknowledgement using the same sequence number as the received CHAT packet.



The ACK payload is empty.



\### 7.3 Reliable Message Delivery



The sender waits up to 1 second for an acknowledgement.



If no ACK arrives, the sender retransmits the message. The maximum number of transmission attempts is 3.



If all attempts fail, the sender reports delivery failure.



\### 7.4 Ordered Message Delivery



Each sender maintains a separate sequence counter for each destination peer.



The receiver buffers messages by sequence number and displays them in order. Messages received ahead of the expected sequence number wait until missing earlier messages arrive.



\### 7.5 Group Messaging



Group messages are sent individually to every currently discovered peer.



Each peer receives the message through the same reliable private-message mechanism. The sender reports the number of successful deliveries.



\## 8. File Manifest and Chunking



\### 8.1 File Manifest



A file manifest contains the metadata required to identify, distribute and reconstruct a file.



The manifest is serialized as JSON.



| Field | Type | Description |

|---|---|---|

| filename | String | Original filename |

| total\_bytes | Integer | Original file size |

| file\_id | String | SHA-256 hash of the complete file |

| chunk\_size | Integer | Logical chunk size |

| chunk\_count | Integer | Number of logical chunks |

| chunk\_hashes | String array | SHA-256 hash of each chunk |

| replicas | Nested array | Replica-holder information for each chunk |



Each replica entry contains peer information, including peer ID, address and port.



\### 8.2 Logical Chunking



Files are divided into logical chunks of 65,536 bytes (64 KiB).



The system calculates:

\- SHA-256 hash of the complete file.

\- SHA-256 hash of every individual chunk.



The file ID is the hexadecimal SHA-256 hash of the complete file.



\## 9. File Transfer Messages



\### 9.1 FILE\_ANNOUNCE



Message type: 11



The sender serializes the complete file manifest as JSON and sends it to the known peers.



The receiving peer reconstructs the manifest and stores its metadata.



\### 9.2 CHUNK\_REQUEST



Message type: 8



The requester sends a JSON payload:



```json

{

&#x20; "file\_id": "file identifier",

&#x20; "chunk\_index": 0

}

```



The receiving peer checks whether it stores the requested chunk.



\### 9.3 CHUNK\_DATA



Message type: 9



The requested chunk is divided into smaller fragments for UDP transmission.



Each fragment contains a 16-byte binary header followed by fragment data.



Binary header format:



`!8sIHH`



| Field | Size | Description |

|---|---:|---|

| File ID prefix | 8 bytes | First eight ASCII characters of the file ID |

| Chunk index | 4 bytes | Logical chunk index |

| Fragment index | 2 bytes | Fragment's position |

| Fragment count | 2 bytes | Total number of fragments |



The fragment header is 16 bytes.



The sender calls the fragmentation function with an MTU argument of 986 bytes, allowing up to 970 bytes of fragment data after the 16-byte fragment header.



The fragment is then encapsulated in the outer protocol packet.



\### 9.4 CHUNK\_ACK



Message type: 10



This message supports fragment acknowledgements and missing-chunk responses.



A normal fragment acknowledgement contains:



```json

{

&#x20; "file\_id": "file identifier",

&#x20; "chunk\_index": 0,

&#x20; "frag\_index": 0

}

```



A download fragment acknowledgement additionally includes:



```json

{

&#x20; "transfer": "download"

}

```



If the requested chunk is unavailable, the holder responds with:



```json

{

&#x20; "file\_id": "file identifier",

&#x20; "chunk\_index": 0,

&#x20; "error": "not\_found"

}

```



\### 9.5 CHUNK\_STORED



Message type: 13



After successfully storing a chunk, the receiving peer sends:



```json

{

&#x20; "file\_id": "file identifier",

&#x20; "chunk\_index": 0

}

```



This confirms that the chunk has been stored.



\### 9.6 REPLICA\_UPDATE



Message type: 15



Replica changes are distributed using:



```json

{

&#x20; "file\_id": "file identifier",

&#x20; "chunk\_index": 0,

&#x20; "add": \[],

&#x20; "remove": \[]

}

```



The `add` field identifies new replica holders, while `remove` identifies holders to be removed.



Peers update their local manifest replica information.



\## 10. Reliability and Retransmission



\### 10.1 Chat Reliability



| Parameter | Value |

|---|---:|

| ACK timeout | 1 second |

| Maximum attempts | 3 |



Chat messages are retransmitted if acknowledgements are not received.



\### 10.2 File Transfer Reliability



| Parameter | Value |

|---|---:|

| Fragment timeout | 2 seconds |

| Maximum download retries | 5 |

| Per-source chunk timeout | 15 seconds |

| Fragment sender attempts | 5 |

| Fragment sender ACK wait | 1 second |



Each transmitted fragment is acknowledged individually.



The receiver stores fragments by their fragment index and reassembles them when all fragments have arrived.



If a source does not provide the requested chunk, the download scheduler can attempt another replica.



\## 11. Multi-Source Download



The download scheduler distributes chunk requests across multiple available peers.



The downloader:

1\. Obtains the file manifest.

2\. Identifies peers holding the required chunks.

3\. Requests chunks from multiple sources.

4\. Receives and acknowledges individual fragments.

5\. Reassembles the logical chunks.

6\. Verifies chunk integrity using SHA-256.

7\. Reconstructs the complete file.

8\. Verifies the complete file using its SHA-256 identifier.



If a source becomes unavailable during a download, the scheduler can fail over to another available replica.



\## 12. Communication Sequences



\### 12.1 Peer Discovery



1\. A peer starts its discovery service.

2\. It broadcasts a DISCOVER packet.

3\. Other peers receive the packet and record its IP and port.

4\. The peer periodically broadcasts HEARTBEAT packets.

5\. Peers update their last-seen timestamps.

6\. A graceful departure sends LEAVE.

7\. A crashed peer is removed after the heartbeat timeout.



\### 12.2 Reliable Chat



1\. The sender creates a CHAT packet with a sequence number.

2\. The receiver receives and acknowledges the packet.

3\. The receiver buffers the message by sequence number.

4\. Messages are displayed in order.

5\. The sender stops retransmitting after receiving the ACK.

6\. If no ACK arrives after the allowed attempts, delivery fails.



\### 12.3 File Download



1\. The downloader obtains the file manifest.

2\. It identifies the available chunk holders.

3\. It sends CHUNK\_REQUEST messages.

4\. Holders respond with CHUNK\_DATA fragments.

5\. The downloader acknowledges each fragment using CHUNK\_ACK.

6\. The holder sends fragments with retransmission when required.

7\. The downloader reassembles and verifies each chunk.

8\. The scheduler uses another replica if a source fails.

9\. The complete file is reconstructed and verified.



\## 13. Security Considerations



The implementation uses AES-256-GCM to protect packet payloads and authenticate packet headers.



The shared secret is used to derive the encryption key.



Current limitations:

\- All peers sharing the same secret can communicate using the same encryption key.

\- The system does not provide forward secrecy.

\- Stored file chunks are not encrypted at rest.

\- Encryption-level replay protection is not implemented.

\- Chat logic suppresses duplicate messages using sequence numbers.



\## 14. Known Limitations



\- Peer discovery uses UDP broadcast and may behave differently across networks and subnets.

\- A failed source may take several seconds to be detected before failover.

\- Replica placement and membership depend on peers maintaining sufficiently consistent membership views.

\- Downloaded chunks can be registered locally via PeerStore.audit() / reindex()
  and propagated across the live mesh via NetworkLifecycleManager.reconcile_replicas()
  (or menu option 8 "Repair replica health").

\- Packet-loss benchmarking on real UDP sockets remains separate from the existing simulated tests.



\## 15. Summary



The UDP P2P Mesh uses a decentralized architecture with UDP communication, peer discovery, heartbeat monitoring, reliable messaging, distributed file storage, chunk fragmentation, replica management and encrypted packet transmission.



Its protocol combines JSON control messages with binary chunk-fragment headers to support peer communication and reliable file transfer.
