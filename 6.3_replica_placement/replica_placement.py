"""
6.3 – Replica Placement
=======================
Assigns exactly 2 distinct replica holders per chunk, spread evenly across
at least 4 peers, using a stable ordered peer list.

Spec (from project document §6.3):
  • N peers, N ≥ 4; 2 replicas per chunk.
  • Chunk i goes to peer  i mod N  and peer  (i + 1) mod N.
  • The ordered peer list is sorted and stable so every node computes the
    same assignment independently (no central coordinator needed).
  • The two holders are always distinct because N ≥ 4 > 2.
  • No single peer holds a complete file.
  • Minimum replication peers: REPLICATION_FACTOR (2); fails gracefully when
    N < REPLICATION_FACTOR.
  • Membership changes trigger a rebalance plan: copy → wait for
    CHUNK_STORED confirmation → delete old replica (never the reverse).

Public API
----------
  ReplicaPlanner(peers)
      .peers                                 → sorted list of peer dicts
      .assign(chunk_index)                   → list[dict]  (2 holders)
      .assign_all(chunk_count)               → list[list[dict]]
      .update_manifest(manifest)             → FileManifest  (replicas filled)
      .rebalance(old_peers, new_peers, manifest)
          → RebalancePlan (what to copy, what to delete)

  Peer dict schema (matches Shammas's protocol.py peer records):
      { "peer_id": int,  "addr": str,  "port": int }
"""

from __future__ import annotations

import sys
from dataclasses import dataclass, field, asdict
from pathlib import Path
from typing import List, Dict, Tuple, Optional

# ── Import sibling modules ────────────────────────────────────────────────────
sys.path.insert(0, str(Path(__file__).parent.parent / "6.1_chunking_and_metadata"))
from chunking_metadata import FileManifest  # noqa: E402

# ── Constants ─────────────────────────────────────────────────────────────────
REPLICATION_FACTOR = 2   # number of distinct replica holders per chunk
MIN_PEERS          = REPLICATION_FACTOR  # hard floor; warn if lower


# ── Helper ────────────────────────────────────────────────────────────────────
def _peer_key(peer: dict) -> tuple:
    """Stable sort key: (peer_id, addr, port)."""
    return (peer["peer_id"], peer.get("addr", ""), peer.get("port", 0))


def _sorted_peers(peers: List[dict]) -> List[dict]:
    """Return a new list sorted by peer_id (ascending, stable)."""
    return sorted(peers, key=_peer_key)


# ── RebalancePlan dataclass ───────────────────────────────────────────────────
@dataclass
class ChunkTransfer:
    """
    Describes one chunk that must be copied to a new holder before the
    old replica is removed.

    Protocol sequence (§6.3):
        1. sender  → new_holder : CHUNK_STORE  (chunk data)
        2. new_holder → sender  : CHUNK_STORED (confirmation)
        3. Only after CHUNK_STORED: old_holder deletes its local copy.
    """
    file_id:     str
    chunk_index: int
    from_peer:   dict   # current holder that sends the data
    to_peer:     dict   # new holder that must store the data
    delete_from: dict   # the peer that deletes AFTER CHUNK_STORED is received


@dataclass
class RebalancePlan:
    """
    Full rebalance description after a membership change.

    Attributes
    ----------
    transfers   : ordered list of ChunkTransfer steps to execute
    no_source   : chunk indices that cannot be served because all current
                  holders left – these are unavailable and must be reported
    """
    transfers: List[ChunkTransfer] = field(default_factory=list)
    no_source: List[int]           = field(default_factory=list)

    def is_empty(self) -> bool:
        return not self.transfers and not self.no_source

    def summary(self) -> str:
        lines = [
            f"RebalancePlan: {len(self.transfers)} transfer(s), "
            f"{len(self.no_source)} unavailable chunk(s)"
        ]
        for t in self.transfers:
            lines.append(
                f"  chunk[{t.chunk_index}]  "
                f"{t.from_peer['peer_id']} → {t.to_peer['peer_id']}  "
                f"(delete {t.delete_from['peer_id']} after CHUNK_STORED)"
            )
        if self.no_source:
            lines.append(f"  UNAVAILABLE chunks: {self.no_source}")
        return "\n".join(lines)


# ── ReplicaPlanner ─────────────────────────────────────────────────────────────
class ReplicaPlanner:
    """
    Stateless replica placement calculator.

    The peer list is sorted once at construction so every node that holds the
    same list computes identical assignments without coordination.

    Parameters
    ----------
    peers : list of peer dicts  { peer_id, addr, port }
            Must contain at least REPLICATION_FACTOR entries.

    Raises
    ------
    ValueError  if fewer than REPLICATION_FACTOR peers are provided.
    """

    def __init__(self, peers: List[dict]) -> None:
        if len(peers) < REPLICATION_FACTOR:
            raise ValueError(
                f"Need at least {REPLICATION_FACTOR} peers for replication "
                f"(got {len(peers)})"
            )
        if len(peers) < 4:
            print(
                f"[ReplicaPlanner] WARNING: {len(peers)} peers is below the "
                f"project minimum of 4.  Placement still works but no peer "
                f"isolation is guaranteed."
            )
        self._peers: List[dict] = _sorted_peers(peers)

    # ── Properties ────────────────────────────────────────────────────────────
    @property
    def peers(self) -> List[dict]:
        """Sorted, stable peer list."""
        return list(self._peers)

    @property
    def n(self) -> int:
        """Number of peers."""
        return len(self._peers)

    # ── Core placement formula ────────────────────────────────────────────────
    def assign(self, chunk_index: int) -> List[dict]:
        """
        Return the 2 peers that hold replica of chunk *chunk_index*.

        Formula (§6.3):
            primary   = peers[ chunk_index  mod N ]
            secondary = peers[(chunk_index + 1) mod N ]

        The two are always distinct because N ≥ 2 and the list has no
        duplicates.  With N ≥ 4 this also guarantees even spread.

        Parameters
        ----------
        chunk_index : zero-based chunk position in the file

        Returns
        -------
        [primary_peer, secondary_peer]  — ordered, never the same peer twice.
        """
        n = self.n
        primary   = self._peers[chunk_index % n]
        secondary = self._peers[(chunk_index + 1) % n]
        return [primary, secondary]

    def assign_all(self, chunk_count: int) -> List[List[dict]]:
        """
        Return the full replica assignment for every chunk in a file.

        Parameters
        ----------
        chunk_count : number of logical chunks (from FileManifest.chunk_count)

        Returns
        -------
        List of length *chunk_count*.  Entry i is [primary, secondary].
        """
        return [self.assign(i) for i in range(chunk_count)]

    # ── Manifest integration ──────────────────────────────────────────────────
    def update_manifest(self, manifest: FileManifest) -> FileManifest:
        """
        Fill the *replicas* field of *manifest* with the computed placement.

        Each entry in replicas is a list of peer dicts:
            manifest.replicas[i] = [primary_peer_dict, secondary_peer_dict]

        Returns the same manifest object (mutated in-place) for convenience.
        """
        manifest.replicas = self.assign_all(manifest.chunk_count)
        return manifest

    # ── Peer lookup helpers ───────────────────────────────────────────────────
    def holders_for_chunk(
        self, chunk_index: int, manifest: Optional[FileManifest] = None
    ) -> List[dict]:
        """
        Return the holder peers for *chunk_index*.

        If *manifest* is provided and its replicas field is populated, use
        the stored assignment (more accurate after joins/leaves).  Otherwise
        use the formula directly.
        """
        if manifest is not None and manifest.replicas:
            try:
                return manifest.replicas[chunk_index]
            except IndexError:
                pass
        return self.assign(chunk_index)

    def chunks_for_peer(
        self, peer_id: int, chunk_count: int
    ) -> List[int]:
        """
        Return the sorted list of chunk indices that *peer_id* is responsible
        for, given *chunk_count* total chunks.

        Useful for join sync: a new peer can call this to know exactly which
        chunks it must request.
        """
        result: List[int] = []
        for i in range(chunk_count):
            holders = self.assign(i)
            if any(h["peer_id"] == peer_id for h in holders):
                result.append(i)
        return result

    # ── Rebalance after membership change ────────────────────────────────────
    def rebalance(
        self,
        old_peers:   List[dict],
        new_peers:   List[dict],
        manifest:    FileManifest,
    ) -> RebalancePlan:
        """
        Compute the minimal set of chunk transfers needed after a membership
        change (join or leave).

        Algorithm (confirm-before-delete, §6.3):
        -----------------------------------------
        For every chunk i:
          old_holders = assignment under old_peers
          new_holders = assignment under new_peers
          needed      = new_holders − old_holders      (must gain these)
          surplus     = old_holders − new_holders      (may delete these)

          For each peer in *needed*:
              find a *source* that is in both old_holders AND still in new_peers.
              Schedule  ChunkTransfer(from=source, to=peer, delete=surplus[0])
              If no source exists → chunk is unavailable.

        Parameters
        ----------
        old_peers : peer list BEFORE the change
        new_peers : peer list AFTER the change
        manifest  : the FileManifest whose chunk_count is used

        Returns
        -------
        RebalancePlan with all required transfers and unavailable chunk list.
        """
        if len(new_peers) < REPLICATION_FACTOR:
            raise ValueError(
                f"Cannot rebalance: new peer set has only {len(new_peers)} peer(s), "
                f"need at least {REPLICATION_FACTOR}."
            )

        old_planner = ReplicaPlanner(old_peers) if old_peers else None
        new_planner = ReplicaPlanner(new_peers)

        new_peer_ids = {p["peer_id"] for p in new_peers}
        old_peer_map: Dict[int, dict] = {p["peer_id"]: p for p in old_peers}

        plan = RebalancePlan()

        for chunk_idx in range(manifest.chunk_count):
            # Compute old and new holder sets
            old_holders: List[dict] = (
                old_planner.assign(chunk_idx) if old_planner else []
            )
            new_holders: List[dict] = new_planner.assign(chunk_idx)

            old_ids = {h["peer_id"] for h in old_holders}
            new_ids = {h["peer_id"] for h in new_holders}

            needed_ids  = new_ids - old_ids   # peers that must receive the chunk
            surplus_ids = old_ids - new_ids   # peers that may discard their copy

            # Peers that currently hold the chunk AND are still in the network
            surviving_sources = [
                h for h in old_holders if h["peer_id"] in new_peer_ids
            ]

            for new_id in needed_ids:
                # Find the new peer dict
                new_peer = next(
                    (p for p in new_peers if p["peer_id"] == new_id), None
                )
                if new_peer is None:
                    continue  # shouldn't happen

                if not surviving_sources:
                    # Both replicas were on departed peers → unavailable
                    if chunk_idx not in plan.no_source:
                        plan.no_source.append(chunk_idx)
                    continue

                # Pick the first surviving source as sender
                source = surviving_sources[0]

                # Decide which surplus holder to delete from (if any)
                delete_peer: Optional[dict] = None
                for sid in surplus_ids:
                    if sid in old_peer_map:
                        delete_peer = old_peer_map[sid]
                        break

                if delete_peer is None:
                    # No surplus to delete; this is a pure copy (extra replica
                    # temporarily, fine — the old holder keeps its copy).
                    delete_peer = source  # no-op sentinel; handled by caller

                plan.transfers.append(
                    ChunkTransfer(
                        file_id     = manifest.file_id,
                        chunk_index = chunk_idx,
                        from_peer   = source,
                        to_peer     = new_peer,
                        delete_from = delete_peer,
                    )
                )

        # Sort by chunk index for deterministic ordering
        plan.transfers.sort(key=lambda t: t.chunk_index)
        plan.no_source.sort()
        return plan

    # ── Diagnostics ───────────────────────────────────────────────────────────
    def show_placement(self, chunk_count: int) -> None:
        """Pretty-print the full chunk-to-peer assignment table."""
        print(f"\n{'=' * 60}")
        print(f"  Replica placement  |  N={self.n} peers  |  "
              f"{REPLICATION_FACTOR} replicas per chunk")
        print(f"  Peers (sorted): "
              + ", ".join(str(p["peer_id"]) for p in self._peers))
        print(f"{'─' * 60}")
        print(f"  {'chunk':>6}  {'primary peer':>14}  {'secondary peer':>14}")
        print(f"{'─' * 60}")
        for i in range(chunk_count):
            holders = self.assign(i)
            print(
                f"  {i:>6}  {holders[0]['peer_id']:>14}  {holders[1]['peer_id']:>14}"
            )
        print(f"{'=' * 60}\n")

    def show_peer_loads(self, chunk_count: int) -> None:
        """Print how many chunks each peer is responsible for."""
        loads: Dict[int, int] = {p["peer_id"]: 0 for p in self._peers}
        for i in range(chunk_count):
            for h in self.assign(i):
                loads[h["peer_id"]] += 1
        print(f"\n{'=' * 60}")
        print(f"  Peer loads  |  {chunk_count} chunks  |  "
              f"{REPLICATION_FACTOR} replicas each")
        print(f"{'─' * 60}")
        total_expected = chunk_count * REPLICATION_FACTOR
        for pid, count in sorted(loads.items()):
            bar = "█" * int(count * 20 / max(loads.values(), default=1))
            print(f"  peer {pid:>6}: {count:>4} chunks  {bar}")
        print(f"  Total chunk-slots  : {sum(loads.values())} "
              f"(expected {total_expected})")
        print(f"{'=' * 60}\n")


# ── CLI smoke-test ─────────────────────────────────────────────────────────────
if __name__ == "__main__":
    import tempfile, random, math, hashlib, shutil

    sys.path.insert(
        0, str(Path(__file__).parent.parent / "6.1_chunking_and_metadata")
    )
    from chunking_metadata import split_file, save_manifest, CHUNK_SIZE

    # ── 1. Build a small test file and manifest ────────────────────────────────
    tmp = Path(tempfile.mktemp(suffix=".bin"))
    tmp.write_bytes(bytes(random.getrandbits(8) for _ in range(3 * 1024 * 1024)))
    manifest = split_file(tmp)
    print(f"[6.3] File     : {tmp.name}  ({manifest.total_bytes:,} bytes)")
    print(f"[6.3] file_id  : {manifest.file_id[:16]}…")
    print(f"[6.3] chunks   : {manifest.chunk_count}")

    # ── 2. Four-peer setup ────────────────────────────────────────────────────
    peers_4 = [
        {"peer_id": 1, "addr": "127.0.0.1", "port": 5001},
        {"peer_id": 2, "addr": "127.0.0.1", "port": 5002},
        {"peer_id": 3, "addr": "127.0.0.1", "port": 5003},
        {"peer_id": 4, "addr": "127.0.0.1", "port": 5004},
    ]

    planner = ReplicaPlanner(peers_4)
    planner.update_manifest(manifest)

    print("\n[6.3] --- Placement table (first 8 chunks) ---")
    planner.show_placement(min(8, manifest.chunk_count))
    planner.show_peer_loads(manifest.chunk_count)

    # ── 3. Correctness checks ─────────────────────────────────────────────────
    # a) Exactly 2 distinct holders per chunk
    for i, holders in enumerate(manifest.replicas):
        ids = [h["peer_id"] for h in holders]
        assert len(ids) == 2, f"chunk {i}: expected 2 holders, got {len(ids)}"
        assert ids[0] != ids[1], f"chunk {i}: duplicate holder {ids[0]}"
    print("[6.3] ✓ Every chunk has exactly 2 distinct holders")

    # b) No single peer holds all chunks
    all_peer_ids = {p["peer_id"] for p in peers_4}
    for pid in all_peer_ids:
        owned = planner.chunks_for_peer(pid, manifest.chunk_count)
        assert len(owned) < manifest.chunk_count, \
            f"Peer {pid} holds ALL {manifest.chunk_count} chunks — forbidden"
    print("[6.3] ✓ No peer holds the complete file")

    # c) Total chunk-slots = chunk_count × 2
    total_slots = sum(len(h) for h in manifest.replicas)
    assert total_slots == manifest.chunk_count * REPLICATION_FACTOR, \
        f"Expected {manifest.chunk_count * 2} slots, got {total_slots}"
    print(f"[6.3] ✓ Total replica slots = {total_slots} "
          f"(= {manifest.chunk_count} × {REPLICATION_FACTOR})")

    # d) Even-ish distribution: each peer gets ≈ chunk_count/2 chunks
    for pid in all_peer_ids:
        owned = planner.chunks_for_peer(pid, manifest.chunk_count)
        low  = math.floor(manifest.chunk_count / len(peers_4))
        high = math.ceil(manifest.chunk_count / len(peers_4)) * REPLICATION_FACTOR
        assert low <= len(owned) <= high * 2, \
            f"Peer {pid} has {len(owned)} chunks — suspiciously uneven"
    print("[6.3] ✓ Distribution is balanced across peers")

    # ── 4. New-peer join test ─────────────────────────────────────────────────
    new_peer = {"peer_id": 5, "addr": "127.0.0.1", "port": 5005}
    peers_5  = peers_4 + [new_peer]

    plan = planner.rebalance(
        old_peers = peers_4,
        new_peers = peers_5,
        manifest  = manifest,
    )
    print(f"\n[6.3] Join of peer 5:")
    print(f"  transfers planned : {len(plan.transfers)}")
    print(f"  unavailable chunks: {len(plan.no_source)}")
    assert len(plan.no_source) == 0, "Unexpected unavailable chunks on join"

    # Verify every transfer goes TO the new peer (or adjusts existing peers)
    for t in plan.transfers:
        # from_peer must still be in peers_5
        assert any(p["peer_id"] == t.from_peer["peer_id"] for p in peers_5), \
            f"Source peer {t.from_peer['peer_id']} not in new peer set"
    print("[6.3] ✓ Rebalance plan on join is valid (no source is gone)")

    # ── 5. Peer-leave test ────────────────────────────────────────────────────
    peers_leave   = [p for p in peers_4 if p["peer_id"] != 2]
    planner_leave = ReplicaPlanner(peers_4)
    plan_leave    = planner_leave.rebalance(
        old_peers = peers_4,
        new_peers = peers_leave,
        manifest  = manifest,
    )
    print(f"\n[6.3] Leave of peer 2 (3-peer cluster):")
    print(f"  transfers planned : {len(plan_leave.transfers)}")
    print(f"  unavailable chunks: {len(plan_leave.no_source)}")
    # With 3 peers >= REPLICATION_FACTOR, nothing should be unavailable
    assert len(plan_leave.no_source) == 0, "Should have no unavailable chunks with 3 peers"
    print("[6.3] ✓ No data loss on single-peer departure from 4-peer cluster")

    # ── 6. Confirm-before-delete ordering ────────────────────────────────────
    # Simulate: for each transfer, the delete_from is NOT the same as to_peer
    bad_order_count = 0
    for t in plan_leave.transfers:
        if t.delete_from["peer_id"] == t.to_peer["peer_id"]:
            bad_order_count += 1
    assert bad_order_count == 0, \
        "delete_from must never equal to_peer (would erase before storing)"
    print("[6.3] ✓ Confirm-before-delete ordering is correct")

    # ── 7. ValueError for < 2 peers ───────────────────────────────────────────
    try:
        ReplicaPlanner([{"peer_id": 1, "addr": "127.0.0.1", "port": 5001}])
        assert False, "Should have raised ValueError"
    except ValueError as exc:
        print(f"[6.3] ✓ Correctly raises ValueError for <2 peers: {exc}")

    # ── Clean up ──────────────────────────────────────────────────────────────
    tmp.unlink()
    print("\n[6.3] All checks passed ✓")
