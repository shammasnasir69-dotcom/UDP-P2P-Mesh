# Review of §6.4 and §6.5 (checked 29 Nov 2026)

## Verified
- All 22 unit tests pass (10 for 6.4, 12 for 6.5), repeated 3 times with no flakiness.
  Run:  `python -m unittest discover -s tests -v`   (no pytest needed)
- Module self-demos run clean: `python 6.4_reliability_and_parallel_download/parallel_download.py`
  and `python 6.5_new_peers_and_departures/peer_lifecycle.py`
- `test_file_sharing.py` (placement check, 4 peers) passes.
- 6.4: per-chunk SHA-256 check, failover to other replica, unavailable chunks reported (no hang),
  verified chunks not re-downloaded, full-file hash check, 10% loss simulation.
- 6.5: join sync, confirm-before-delete, no peer holds a full file after join,
  re-replication after departure, no hang below minimum peers.

## NOT done yet (do not claim as complete in the report/demo)
1. **6.4 and 6.5 are not wired to real UDP.** They use `SimulatedPeer` (in-process). Nothing in
   `main.py` / `file_sharing.py` imports them. Task D (CHUNK_REQUEST/CHUNK_DATA over sockets with
   real ACK/retransmit) is still open.
2. `reliable_udp.py` and `chat.py` are empty (Shammas's part). Real reliability over UDP
   (ACK, timeout, retransmit, duplicate suppression) does not exist yet.
3. Packet loss is simulated by random drops inside `SimulatedPeer`; the 0/5/10% measurements
   (time, throughput, retransmissions, CSV + graphs) required in Task E are not produced.
4. No four-process localhost demo with a killed source has been run on real sockets.
5. Payload schemas (transfer ID, fragment fields) are not yet agreed in a protocol spec doc
   (`docs/protocol-spec.md` does not exist). `protocol.py` now has an extra `DISCOVER=14`
   that is not in the handoff doc - confirm with Shammas.
6. README is a 2-line stub: add run instructions before submission.
7. Report (spec, flow diagrams, graphs) is not in the repo.

## Housekeeping done in this zip
Removed `.pytest_cache/`, `__pycache__/`, and the Word lock file `docs/~$P-P2P-Mesh ...docx`.
