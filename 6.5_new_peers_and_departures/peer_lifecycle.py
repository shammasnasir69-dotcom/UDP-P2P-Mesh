"""
6.5 – New Peers and Departures
================================
Implements the join-sync and departure-replication logic described in §6.5
of the project document.
Spec (§6.5):
─────────────────────────────────────────────────────────────────────────────
  JOIN:
    1. Send the new peer the file metadata (FileManifest) for every known file.
    2. Compute which chunks belong to the new peer under the updated placement.
    3. Transfer those chunks to the new peer (using the §6.4 DownloadScheduler
       protocol: CHUNK_STORE → CHUNK_STORED confirmation).
    4. Only after the new peer confirms durable storage, remove any surplus old
       replica (confirm-before-delete rule from §6.3).
  LEAVE:
    1. When a peer leaves (graceful or detected via timeout), identify every
       chunk that now has fewer than REPLICATION_FACTOR holders.
    2. If at least REPLICATION_FACTOR eligible peers remain, copy each
       under-replicated chunk from a surviving holder to a new holder.
    3. If fewer than REPLICATION_FACTOR eligible peers remain, mark affected
       chunks as under-replicated and report – do not hang.
Design:
─────────────────────────────────────────────────────────────────────────────
  JoinSyncManager   – orchestrates a new peer joining the mesh.
  DepartureManager  – orchestrates the departure of one or more peers.
<<<<<<< Updated upstream:6.5_new_peers_and_departures/peer_lifecycle.py

Both classes operate on in-process PeerStore objects and SimulatedPeer objects
(from §6.4) so they can be unit-tested without real sockets.  In real
integration, replace the _transfer_chunk() helper with Shammas's UDP transport.

=======
JoinSyncManager / DepartureManager operate on in-process PeerStore objects so
they can be unit-tested without real sockets.
NetworkLifecycleManager is the REAL, socket-based implementation used by
main.py.  It is driven by discovery.py membership callbacks (new peer /
LEAVE / heartbeat timeout) and moves chunks with the application's real UDP
protocol:
  * manifests  -> FILE_ANNOUNCE
  * chunks     -> CHUNK_STORE fragments, confirmed by CHUNK_ACK/CHUNK_STORED
                  (FileSharingManager.send_chunk_to_peer)
  * placement  -> REPLICA_UPDATE (add/remove a holder of one chunk)
There is no central coordinator: for every chunk the live holder with the
lowest peer_id is the one that acts, so exactly one peer performs each copy.
>>>>>>> Stashed changes:new_peers_and_departures/peer_lifecycle.py
Public API
──────────
  JoinSyncManager(all_manifests, peer_stores, sim_peers, peers_before, peers_after)
      .sync_new_peer(new_peer_dict)  → JoinSyncResult
  DepartureManager(all_manifests, peer_stores, sim_peers, current_peers)
      .handle_departure(leaving_peer_id)  → DepartureResult
  JoinSyncResult
      .chunks_sent      → int
      .chunks_confirmed → int
      .chunks_deleted   → int    (old surplus replicas removed)
      .under_replicated → list[tuple[str, int]]  (file_id, chunk_index)
      .elapsed_s        → float
  DepartureResult
      .chunks_recovered    → int
      .under_replicated    → list[tuple[str, int]]
      .elapsed_s           → float
"""
from __future__ import annotations
import hashlib
import logging
import shutil
import tempfile
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from dataclasses import dataclass, field
from pathlib import Path
from typing import Dict, List, Optional, Tuple
<<<<<<< Updated upstream:6.5_new_peers_and_departures/peer_lifecycle.py

import sys
sys.path.insert(0, str(Path(__file__).parent.parent / "6.1_chunking_and_metadata"))
sys.path.insert(0, str(Path(__file__).parent.parent / "6.2_storage_on_each_peer"))
sys.path.insert(0, str(Path(__file__).parent.parent / "6.3_replica_placement"))
sys.path.insert(0, str(Path(__file__).parent.parent / "6.4_reliability_and_parallel_download"))

from chunking_metadata import FileManifest, iter_chunks, CHUNK_SIZE   # noqa: E402
from peer_storage import PeerStore                                      # noqa: E402
from replica_placement import ReplicaPlanner, REPLICATION_FACTOR       # noqa: E402
from parallel_download import SimulatedPeer, DownloadScheduler         # noqa: E402

# ── Logging ───────────────────────────────────────────────────────────────────
=======
from chunking_and_metadata import FileManifest, iter_chunks, CHUNK_SIZE
from storage_on_each_peer import PeerStore
from replica_placement import ReplicaPlanner, REPLICATION_FACTOR
from reliability_and_parallel_download import SimulatedPeer, DownloadScheduler
from typing import Optional as _Optional
>>>>>>> Stashed changes:new_peers_and_departures/peer_lifecycle.py
log = logging.getLogger("6.5.peer_lifecycle")
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
)
@dataclass
class JoinSyncResult:
    """
    Summary of a new-peer join synchronisation.
    Attributes
    ----------
    chunks_sent      : number of chunk transfers initiated toward the new peer.
    chunks_confirmed : number of chunks the new peer confirmed (CHUNK_STORED).
    chunks_deleted   : old surplus replicas removed after confirmation.
    under_replicated : (file_id, chunk_index) pairs that could not be synced.
    elapsed_s        : wall-clock seconds for the whole sync.
    """
    chunks_sent:      int   = 0
    chunks_confirmed: int   = 0
    chunks_deleted:   int   = 0
    under_replicated: List[Tuple[str, int]] = field(default_factory=list)
    elapsed_s:        float = 0.0
    def print_summary(self) -> None:
        print("\n" + "=" * 60)
        print("  Join Sync Summary")
        print(f"  Chunks sent      : {self.chunks_sent}")
        print(f"  Chunks confirmed : {self.chunks_confirmed}")
        print(f"  Old replicas del.: {self.chunks_deleted}")
        if self.under_replicated:
            print(f"  Under-replicated : {len(self.under_replicated)} chunk(s)")
            for fid, cidx in self.under_replicated:
                print(f"    {fid[:12]}…[{cidx}]")
        else:
            print("  Under-replicated : 0")
        print(f"  Elapsed          : {self.elapsed_s:.2f} s")
        print("=" * 60 + "\n")
@dataclass
class ReconcileResult:
    """
    Summary of a physical-storage / manifest reconciliation run.
    registered   : (file_id, chunk_index) where this peer's own verified
                   physical copy was registered as a manifest holder.
    repaired     : chunks this peer re-replicated to a live peer so the
                   chunk has ≥ REPLICATION_FACTOR live holders again.
    under_replicated : chunks still holding < REPLICATION_FACTOR live
                   holders after this run (repair pending on another peer
                   or impossible).
    unavailable  : chunks with NO live holder at all – reported, not hung on.
    elapsed_s    : wall-clock seconds.
    """
    registered:       List[Tuple[str, int]] = field(default_factory=list)
    repaired:         List[Tuple[str, int]] = field(default_factory=list)
    under_replicated: List[Tuple[str, int]] = field(default_factory=list)
    unavailable:      List[Tuple[str, int]] = field(default_factory=list)
    elapsed_s:        float = 0.0
    def print_summary(self) -> None:
        print("\n" + "=" * 60)
        print("  Replica Reconciliation Summary")
        print(f"  Self-registered chunks : {len(self.registered)}")
        for fid, cidx in self.registered:
            print(f"    {fid[:12]}…[{cidx}]")
        print(f"  Chunks re-replicated   : {len(self.repaired)}")
        for fid, cidx in self.repaired:
            print(f"    {fid[:12]}…[{cidx}]")
        if self.under_replicated:
            print(f"  Still under-replicated : {len(self.under_replicated)}")
            for fid, cidx in self.under_replicated:
                print(f"    {fid[:12]}…[{cidx}]")
        else:
            print("  Still under-replicated : 0")
        if self.unavailable:
            print(f"  UNAVAILABLE chunks     : {len(self.unavailable)}")
            for fid, cidx in self.unavailable:
                print(f"    {fid[:12]}…[{cidx}]")
        print(f"  Elapsed                : {self.elapsed_s:.2f} s")
        print("=" * 60 + "\n")
@dataclass
class DepartureResult:
    """
    Summary of a peer departure and the subsequent re-replication.
    Attributes
    ----------
    chunks_recovered    : chunks successfully re-replicated to a new holder.
    under_replicated    : (file_id, chunk_index) pairs that remain under-replicated
                          because fewer than REPLICATION_FACTOR peers are available.
    elapsed_s           : wall-clock seconds.
    """
    chunks_recovered:  int   = 0
    under_replicated:  List[Tuple[str, int]] = field(default_factory=list)
    elapsed_s:         float = 0.0
    def print_summary(self) -> None:
        print("\n" + "=" * 60)
        print("  Departure Summary")
        print(f"  Chunks recovered : {self.chunks_recovered}")
        if self.under_replicated:
            print(f"  Under-replicated : {len(self.under_replicated)} chunk(s)")
            for fid, cidx in self.under_replicated:
                print(f"    {fid[:12]}…[{cidx}]")
        else:
            print("  Under-replicated : 0")
        print(f"  Elapsed          : {self.elapsed_s:.2f} s")
        print("=" * 60 + "\n")
def plan_reconciliation(
    my_pid: int,
    live_ids: set,
    stores: Dict[int, PeerStore],
    manifests: List[FileManifest],
) -> Dict[str, list]:
    """
    Pure, transport-agnostic reconciliation plan (no sockets, no writes).
    This is the algorithm behind both NetworkLifecycleManager.reconcile_
    replicas() and the in-process repair used by the tests.  It repairs the
    "orphaned copy" problem: physical chunk files on disk that are not
    registered in the manifest replica lists, manifest entries for peers
    that no longer have the chunk ("phantom holders"), and chunks that
    dropped below REPLICATION_FACTOR live holders.
    Parameters
    ----------
    my_pid    : this peer's id.
    live_ids  : set of live peer ids (including my_pid).
    stores    : peer_id → PeerStore for every store the caller can inspect
                locally.  In-process tests pass ALL stores; the network
                manager passes only {my_pid: own store} (other peers'
                physical state is discovered through their manifests,
                which they keep honest via self-registration / pruning).
    manifests : FileManifest objects known to this peer.
    Returns a dict:
      register : [(file_id, idx)] – caller must add my_pid as holder.
      prune    : [(file_id, idx)] – caller must remove my_pid (I am listed
                 but hold no valid copy: a phantom record on my manifest).
      sends    : [(file_id, idx, src_pid, dst_pid)] – chunks to copy from
                 src_pid to dst_pid.  Deterministic rule: the lowest-id
                 live peer that (a) is a known holder or holds a valid
                 physical copy, and (b) is the lowest-id such peer, does
                 the copy.  In network mode only sends with src_pid ==
                 my_pid are executable by the caller; the rest are left
                 to their owner.
      weak     : [(file_id, idx)] – chunks that will still have <
                 REPLICATION_FACTOR live holders after the plan is
                 applied (reported, never hung on).  Includes chunks with
                 0 available source ("unavailable").
    """
    plan = {"register": [], "prune": [], "sends": [], "weak": []}
    my_store = stores.get(my_pid)
    def holders_of(m, idx):
        if m is None or idx >= len(m.replicas):
            return []
        return m.replicas[idx]
    for m in manifests:
        for idx in range(m.chunk_count):
            expected = m.chunk_hashes[idx]
            listed = {
                h.get("peer_id") for h in holders_of(m, idx)
                if isinstance(h, dict)
            } & live_ids
            physical = {
                p for p in (listed | {my_pid}) & live_ids
                if p in stores and stores[p].verify_chunk(m.file_id, idx, expected)
            }
            i_have = my_store is not None and my_store.verify_chunk(
                m.file_id, idx, expected
            )
            if i_have and my_pid not in listed:
                plan["register"].append((m.file_id, idx))
            if (not i_have) and my_pid in listed:
                plan["prune"].append((m.file_id, idx))
            effective = set(physical)
            if i_have:
                effective.add(my_pid)
            if len(effective) >= REPLICATION_FACTOR:
                continue
            planner = None
            try:
                planner = ReplicaPlanner(
                    [
                        {"peer_id": p, "addr": "?", "port": 0}
                        for p in sorted(live_ids)
                    ]
                )
            except ValueError:
                planner = None
            targets: List[int] = []
            if planner is not None:
                targets += [
                    h["peer_id"] for h in planner.assign(idx)
                    if h["peer_id"] in live_ids and h["peer_id"] not in effective
                ]
            targets += sorted(
                p for p in live_ids if p not in effective and p not in targets
            )
            if not targets:
                plan["weak"].append((m.file_id, idx))
                continue
            target = targets[0]
            source = min(physical) if physical else None
            if source is None:
                plan["weak"].append((m.file_id, idx))
                continue
            plan["sends"].append((m.file_id, idx, source, target))
            if source != my_pid:
                continue
        seen = set()
        for key in ("register", "prune", "sends", "weak"):
            items = []
            for item in plan[key]:
                if item not in seen:
                    seen.add(item)
                    items.append(item)
            plan[key] = items
    return plan
def execute_plan(
    plan: Dict[str, list],
    stores: Dict[int, PeerStore],
    manifests: List[FileManifest],
    my_pid: int,
    live_ids: set,
) -> Dict[str, list]:
    """
    In-process executor for plan_reconciliation() (no sockets).
    Applies register / prune entries to the manifests on every store and
    copies the data for every send.  *live_ids* is the set of peer ids
    currently alive (all others' manifest entries are ignored when
    counting final replica levels).  Returns the applied items plus a
    recomputed final "weak" list: chunks that, after all transfers, still
    have fewer than REPLICATION_FACTOR *live* holders with a verified
    physical copy.
    """
    by_id = {m.file_id: m for m in manifests}
    applied: Dict[str, list] = {"register": [], "prune": [], "sends": [],
                                "failed_sends": []}
    def _live_holder_ids(fid: str, idx: int) -> set:
        holders: set = set()
        for store_pid, store in stores.items():
            if store_pid not in live_ids:
                continue
            if store.has_chunk(fid, idx) and store.verify_chunk(
                fid, idx, by_id[fid].chunk_hashes[idx]
            ):
                holders.add(store_pid)
        return holders
    for fid, idx in plan["register"]:
        for store in stores.values():
            m = store.load_manifest(fid)
            if m is None or idx >= len(m.replicas):
                continue
            holder_ids = {
                h.get("peer_id") for h in m.replicas[idx] if isinstance(h, dict)
            }
            if my_pid not in holder_ids:
                m.replicas[idx].append(
                    {"peer_id": my_pid, "addr": "", "port": 0}
                )
                store.store_manifest(m)
        applied["register"].append((fid, idx))
    for fid, idx in plan["prune"]:
        for store in stores.values():
            m = store.load_manifest(fid)
            if m is None or idx >= len(m.replicas):
                continue
            m.replicas[idx] = [
                h for h in m.replicas[idx]
                if not (isinstance(h, dict) and h.get("peer_id") == my_pid)
            ]
            store.store_manifest(m)
        applied["prune"].append((fid, idx))
    for fid, idx, src, dst in plan["sends"]:
        ok = _transfer_chunk(
            file_id=fid,
            chunk_index=idx,
            expected_hash=by_id[fid].chunk_hashes[idx],
            source_store=stores[src],
            dest_store=stores[dst],
        )
        (applied["sends"] if ok else applied["failed_sends"]).append(
            (fid, idx, src, dst)
        )
    final_weak: List[Tuple[str, int]] = []
    for m in manifests:
        for idx in range(m.chunk_count):
            if len(_live_holder_ids(m.file_id, idx)) < REPLICATION_FACTOR:
                final_weak.append((m.file_id, idx))
    return {
        "register": applied["register"],
        "prune": applied["prune"],
        "sends": applied["sends"],
        "failed_sends": applied["failed_sends"],
        "weak": final_weak,
    }
def _transfer_chunk(
    file_id:       str,
    chunk_index:   int,
    expected_hash: str,
    source_store:  PeerStore,
    dest_store:    PeerStore,
) -> bool:
    """
    Copy one chunk from *source_store* to *dest_store*, verifying the hash.
    This is the in-process equivalent of the CHUNK_STORE / CHUNK_STORED
    protocol exchange.  Replace with Shammas's UDP CHUNK_STORE call in
    real integration.
    Returns True on success (simulates CHUNK_STORED confirmation).
    """
    try:
        data = source_store.load_chunk(file_id, chunk_index)
    except FileNotFoundError:
        log.warning(
            "[Transfer] chunk %d of %s not found in source store",
            chunk_index, file_id[:12],
        )
        return False
    actual = hashlib.sha256(data).hexdigest()
    if actual != expected_hash:
        log.error(
            "[Transfer] chunk %d source hash mismatch – skipping",
            chunk_index,
        )
        return False
    ok = dest_store.store_chunk(file_id, chunk_index, data, expected_hash)
    if ok:
        log.info(
            "[Transfer] chunk %d of %s … → dest store ✓",
            chunk_index, file_id[:12],
        )
    return ok
class JoinSyncManager:
    """
    Coordinates the metadata and chunk transfer needed when a new peer joins.
    Protocol (§6.5 JOIN):
      1. Push every known FileManifest to the new peer's store.
      2. Compute new_peer's chunk assignments using the UPDATED peer list.
      3. For each assigned chunk:
           a. Find a current holder (from old_peers).
           b. Transfer the chunk: source → new_peer (CHUNK_STORE).
           c. Wait for confirmation (CHUNK_STORED) → store_chunk returns True.
           d. Only after confirmation: remove the now-surplus old replica.
      4. Record any chunk that cannot be sourced (unavailable).
    Parameters
    ----------
    all_manifests : list of FileManifest objects known to the mesh.
    peer_stores   : dict[peer_id → PeerStore] for all existing peers.
    peers_before  : peer dict list BEFORE the new peer joined.
    peers_after   : peer dict list AFTER the new peer joined.
                    Must include the new peer.
    """
    def __init__(
        self,
        all_manifests: List[FileManifest],
        peer_stores:   Dict[int, PeerStore],
        peers_before:  List[dict],
        peers_after:   List[dict],
    ) -> None:
        self._manifests    = all_manifests
        self._stores       = peer_stores
        self._peers_before = peers_before
        self._peers_after  = peers_after
    def sync_new_peer(self, new_peer_dict: dict) -> JoinSyncResult:
        """
        Execute the full join sync for *new_peer_dict* and return a summary.
        The new peer's PeerStore must already be in self._stores under its
        peer_id before calling this method.
        """
        t0 = time.monotonic()
        new_pid  = new_peer_dict["peer_id"]
        new_store = self._stores.get(new_pid)
        if new_store is None:
            raise ValueError(
                f"No PeerStore registered for new peer {new_pid}. "
                "Add it to peer_stores before calling sync_new_peer()."
            )
        result = JoinSyncResult()
        try:
            old_planner = ReplicaPlanner(self._peers_before)
        except ValueError:
            old_planner = None
        new_planner = ReplicaPlanner(self._peers_after)
        old_peer_ids = {p["peer_id"] for p in self._peers_before}
        for manifest in self._manifests:
            log.info(
                "[JoinSync] Syncing file %s (%d chunks) to new peer %d",
                manifest.file_id[:12], manifest.chunk_count, new_pid,
            )
            new_store.store_manifest(manifest)
            log.info("[JoinSync] Manifest pushed to peer %d ✓", new_pid)
            for chunk_idx in range(manifest.chunk_count):
                old_holders_list = (
                    old_planner.assign(chunk_idx) if old_planner is not None else []
                )
                new_holders_list = new_planner.assign(chunk_idx)
                old_holder_ids = {h["peer_id"] for h in old_holders_list}
                new_holder_ids = {h["peer_id"] for h in new_holders_list}
                need_chunk = [
                    h for h in new_holders_list
                    if h["peer_id"] not in old_holder_ids
                    or not self._stores.get(h["peer_id"], None)
                    or not self._stores[h["peer_id"]].has_chunk(manifest.file_id, chunk_idx)
                ]
                if not need_chunk:
                    continue
                source_pid: Optional[int] = None
                for holder in sorted(old_holders_list, key=lambda h: h["peer_id"]):
                    hpid = holder["peer_id"]
                    if (
                        hpid in self._stores
                        and self._stores[hpid].has_chunk(manifest.file_id, chunk_idx)
                    ):
                        source_pid = hpid
                        break
                if source_pid is None:
                    for hpid in sorted(self._stores):
                        if hpid in old_peer_ids and hpid != new_pid and\
                                self._stores[hpid].has_chunk(manifest.file_id, chunk_idx):
                            source_pid = hpid
                            log.info(
                                "[JoinSync] chunk %d of %s recovered from "
                                "physical copy on peer %d (manifest drift)",
                                chunk_idx, manifest.file_id[:12], hpid,
                            )
                            break
                if source_pid is None:
                    log.error(
                        "[JoinSync] chunk %d of %s has no reachable source",
                        chunk_idx, manifest.file_id[:12],
                    )
                    result.under_replicated.append((manifest.file_id, chunk_idx))
                    continue
                for dest_peer in need_chunk:
                    dest_pid = dest_peer["peer_id"]
                    if dest_pid not in self._stores:
                        log.error(
                            "[JoinSync] dest peer %d has no registered store", dest_pid
                        )
                        result.under_replicated.append((manifest.file_id, chunk_idx))
                        continue
                    result.chunks_sent += 1
                    ok = _transfer_chunk(
                        file_id       = manifest.file_id,
                        chunk_index   = chunk_idx,
                        expected_hash = manifest.chunk_hashes[chunk_idx],
                        source_store  = self._stores[source_pid],
                        dest_store    = self._stores[dest_pid],
                    )
                    if ok:
                        result.chunks_confirmed += 1
                        log.info(
                            "[JoinSync] chunk %d confirmed at peer %d (CHUNK_STORED ✓)",
                            chunk_idx, dest_pid,
                        )
                    else:
                        log.error(
                            "[JoinSync] chunk %d transfer to peer %d FAILED",
                            chunk_idx, dest_pid,
                        )
                        result.under_replicated.append((manifest.file_id, chunk_idx))
                current_holders = [
                    pid for pid in list(old_holder_ids) + list(new_holder_ids)
                    if self._stores.get(pid)
                    and self._stores[pid].has_chunk(manifest.file_id, chunk_idx)
                ]
                if len(current_holders) > REPLICATION_FACTOR:
                    surplus_pids = [
                        h["peer_id"] for h in old_holders_list
                        if h["peer_id"] not in new_holder_ids
                        and h["peer_id"] in self._stores
                    ]
                    for hpid in surplus_pids:
                        deleted = self._stores[hpid].delete_chunk(
                            manifest.file_id, chunk_idx
                        )
                        if deleted:
                            result.chunks_deleted += 1
                            log.info(
                                "[JoinSync] surplus replica of chunk %d deleted from peer %d ✓",
                                chunk_idx, hpid,
                            )
        result.elapsed_s = time.monotonic() - t0
        log.info(
            "[JoinSync] Done. sent=%d confirmed=%d deleted=%d under_rep=%d",
            result.chunks_sent,
            result.chunks_confirmed,
            result.chunks_deleted,
            len(result.under_replicated),
        )
        return result
class DepartureManager:
    """
    Coordinates re-replication after a peer leaves (graceful or crash-detected).
    Protocol (§6.5 LEAVE):
      1. Remove *leaving_peer_id* from the peer list.
      2. For every file, find chunks that are now under-replicated
         (fewer than REPLICATION_FACTOR distinct holders that are still alive).
      3. For each under-replicated chunk:
           a. Find a surviving holder.
           b. Find a surviving peer that does NOT already hold the chunk.
           c. Transfer: survivor → new_holder (CHUNK_STORE / CHUNK_STORED).
      4. If fewer than REPLICATION_FACTOR peers remain, mark as under-replicated
         and report – never hang.
    Parameters
    ----------
    all_manifests  : list of FileManifest objects known to the mesh.
    peer_stores    : dict[peer_id → PeerStore] for ALL peers (including leaving).
    current_peers  : peer dict list BEFORE the departure.
    """
    def __init__(
        self,
        all_manifests: List[FileManifest],
        peer_stores:   Dict[int, PeerStore],
        current_peers: List[dict],
    ) -> None:
        self._manifests     = all_manifests
        self._stores        = peer_stores
        self._current_peers = current_peers
    def handle_departure(self, leaving_peer_id: int) -> DepartureResult:
        """
        Handle the departure of *leaving_peer_id* and return a summary.
        The store for *leaving_peer_id* remains in self._stores for sourcing
        chunks that might not yet be on surviving peers, but it will not be
        assigned new chunks and will be excluded from new placements.
        """
        t0  = time.monotonic()
        res = DepartureResult()
        surviving_peers = [
            p for p in self._current_peers if p["peer_id"] != leaving_peer_id
        ]
        surviving_ids = {p["peer_id"] for p in surviving_peers}
        log.info(
            "[Departure] Peer %d leaving.  Surviving peers: %s",
            leaving_peer_id, sorted(surviving_ids),
        )
        if len(surviving_peers) < REPLICATION_FACTOR:
            log.warning(
                "[Departure] Only %d peer(s) remain – cannot maintain %d replicas",
                len(surviving_peers), REPLICATION_FACTOR,
            )
            for manifest in self._manifests:
                for idx in range(manifest.chunk_count):
                    res.under_replicated.append((manifest.file_id, idx))
            res.elapsed_s = time.monotonic() - t0
            return res
        new_planner = ReplicaPlanner(surviving_peers)
        for manifest in self._manifests:
            log.info(
                "[Departure] Checking file %s (%d chunks)",
                manifest.file_id[:12], manifest.chunk_count,
            )
            for chunk_idx in range(manifest.chunk_count):
                new_holders     = new_planner.assign(chunk_idx)
                new_holder_ids  = {h["peer_id"] for h in new_holders}
                actual_holders  = [
                    pid for pid in surviving_ids
                    if self._stores.get(pid) is not None
                    and self._stores[pid].has_chunk(manifest.file_id, chunk_idx)
                ]
                if len(actual_holders) >= REPLICATION_FACTOR:
                    continue
                log.info(
                    "[Departure] chunk %d of %s under-replicated "
                    "(actual=%d, need=%d). Re-replicating …",
                    chunk_idx, manifest.file_id[:12],
                    len(actual_holders), REPLICATION_FACTOR,
                )
                source_pid: Optional[int] = None
                for pid in actual_holders:
                    if self._stores.get(pid) is not None:
                        source_pid = pid
                        break
                if source_pid is None:
                    leaving_store = self._stores.get(leaving_peer_id)
                    if leaving_store and leaving_store.has_chunk(
                        manifest.file_id, chunk_idx
                    ):
                        source_pid = leaving_peer_id
                        log.info(
                            "[Departure] Using leaving peer %d as source for chunk %d",
                            leaving_peer_id, chunk_idx,
                        )
                if source_pid is None:
                    log.error(
                        "[Departure] chunk %d of %s has NO available source – "
                        "UNAVAILABLE",
                        chunk_idx, manifest.file_id[:12],
                    )
                    res.under_replicated.append((manifest.file_id, chunk_idx))
                    continue
                target_pid: Optional[int] = None
                for h in new_holders:
                    hpid = h["peer_id"]
                    if hpid in surviving_ids and not (
                        self._stores.get(hpid)
                        and self._stores[hpid].has_chunk(manifest.file_id, chunk_idx)
                    ):
                        target_pid = hpid
                        break
                if target_pid is None:
                    log.info(
                        "[Departure] chunk %d already on all required new holders",
                        chunk_idx,
                    )
                    continue
                ok = _transfer_chunk(
                    file_id       = manifest.file_id,
                    chunk_index   = chunk_idx,
                    expected_hash = manifest.chunk_hashes[chunk_idx],
                    source_store  = self._stores[source_pid],
                    dest_store    = self._stores[target_pid],
                )
                if ok:
                    res.chunks_recovered += 1
                    log.info(
                        "[Departure] chunk %d recovered: peer %d → peer %d ✓",
                        chunk_idx, source_pid, target_pid,
                    )
                else:
                    log.error(
                        "[Departure] chunk %d transfer FAILED (src=%d dst=%d)",
                        chunk_idx, source_pid, target_pid,
                    )
                    res.under_replicated.append((manifest.file_id, chunk_idx))
        res.elapsed_s = time.monotonic() - t0
        log.info(
            "[Departure] Done. recovered=%d under_replicated=%d",
            res.chunks_recovered, len(res.under_replicated),
        )
        return res
<<<<<<< Updated upstream:6.5_new_peers_and_departures/peer_lifecycle.py


# ── CLI smoke-test ────────────────────────────────────────────────────────────
=======
class NetworkLifecycleManager:
    """
    Socket-based §6.5 join / departure handling for one running peer.
    Parameters
    ----------
    file_manager : file_sharing.FileSharingManager (must be bound to the UDP
                   peer socket via bind_socket()).
    get_peers    : callable returning discovery.get_peers()-style dict
                   {peer_id: {"ip": ..., "port": ...}} of LIVE remote peers.
    local_addr, local_port : this peer's own UDP endpoint.
    """
    JOIN_SETTLE_S = 2.0                                               
    def __init__(self, file_manager, get_peers, local_addr, local_port) -> None:
        self._fm         = file_manager
        self._get_peers  = get_peers
        self._addr       = local_addr
        self._port       = local_port
        self._work_lock  = threading.Lock()                                
        self._prune_lock = threading.Lock()
        self.pid         = file_manager.peer_id
        self.deleted_count = 0
    def _alive(self) -> Dict[int, dict]:
        return dict(self._get_peers())
    def _peer_list(self, alive: Dict[int, dict]) -> List[dict]:
        peers = [
            {"peer_id": pid, "addr": d["ip"], "port": d["port"]}
            for pid, d in alive.items()
        ]
        peers.append(
            {"peer_id": self.pid, "addr": self._addr, "port": self._port}
        )
        return peers
    def _manifests(self) -> List[FileManifest]:
        out = []
        for fid in self._fm.store.list_files():
            m = self._fm.store.load_manifest(fid)
            if m is not None:
                out.append(m)
        return out
    def _holder_ids(self, file_id: str, chunk_idx: int) -> set:
        m = self._fm.store.load_manifest(file_id)
        if m is None or chunk_idx >= len(m.replicas):
            return set()
        return {h["peer_id"] for h in m.replicas[chunk_idx]}
    def _send_chunk(self, manifest, chunk_idx, data, dest_pid, alive) -> bool:
        details = alive.get(dest_pid)
        if details is None:
            return False
        dest = {"peer_id": dest_pid, "ip": details["ip"], "port": details["port"]}
        return self._fm.send_chunk_to_peer(
            manifest.file_id, chunk_idx, data, dest, self._fm.sock
        )
    def on_peer_joined(self, peer_id: int, details: dict) -> None:
        """discovery callback: a new peer appeared."""
        time.sleep(self.JOIN_SETTLE_S)
        with self._work_lock:
            try:
                result = self.sync_after_join(peer_id)
            except Exception as exc:                                                  
                log.error("[NetJoin] sync for peer %s failed: %s", peer_id, exc)
                return
        if result.chunks_sent or result.under_replicated:
            result.print_summary()
        threading.Thread(
            target=self._auto_reconcile, daemon=True
        ).start()
    def sync_after_join(self, new_pid: int) -> JoinSyncResult:
        t0     = time.monotonic()
        result = JoinSyncResult()
        alive  = self._alive()
        if new_pid not in alive:
            return result
        manifests = self._manifests()
        if not manifests:
            return result
        peers_after = self._peer_list(alive)
        try:
            planner = ReplicaPlanner(peers_after)
        except ValueError:
            log.warning("[NetJoin] fewer than %d peers - nothing to rebalance",
                        REPLICATION_FACTOR)
            return result
        live_ids = set(alive) | {self.pid}
        senders = sorted(live_ids - {new_pid})
        if senders and senders[0] == self.pid:
            for m in manifests:
                self._fm.announce_file(m, {new_pid: alive[new_pid]}, self._fm.sock)
            time.sleep(1.0)                                                    
        deleted_before = self.deleted_count
        for m in manifests:
            for idx in range(m.chunk_count):
                holder_ids = self._holder_ids(m.file_id, idx)
                missing = [
                    h for h in planner.assign(idx)
                    if h["peer_id"] not in holder_ids
                ]
                if not missing:
                    continue
                usable = sorted(p for p in holder_ids if p in live_ids)
                if not usable:
                    log.warning(
                        "[NetJoin] chunk %d of %s: no live manifest holder "
                        "- flagged for reconciliation",
                        idx, m.file_id[:12],
                    )
                    result.under_replicated.append((m.file_id, idx))
                    continue
                if usable[0] != self.pid:
                    continue                                         
                if not self._fm.store.has_chunk(m.file_id, idx):
                    log.warning(
                        "[NetJoin] chunk %d of %s: acting holder %d has no "
                        "local copy - flagged for reconciliation",
                        idx, m.file_id[:12], self.pid,
                    )
                    result.under_replicated.append((m.file_id, idx))
                    continue
                data = self._fm.store.load_chunk(m.file_id, idx)
                for h in missing:
                    dest_pid = h["peer_id"]
                    if dest_pid == self.pid or dest_pid not in alive:
                        continue
                    result.chunks_sent += 1
                    ok = self._send_chunk(m, idx, data, dest_pid, alive)
                    if ok:
                        result.chunks_confirmed += 1
                        self._fm.broadcast_replica_update(
                            m.file_id, idx, alive,
                            add=[{"peer_id": dest_pid,
                                  "addr": alive[dest_pid]["ip"],
                                  "port": alive[dest_pid]["port"]}],
                        )
                    else:
                        result.under_replicated.append((m.file_id, idx))
                self.on_replica_changed(m.file_id, idx)
        result.chunks_deleted = self.deleted_count - deleted_before
        result.elapsed_s = time.monotonic() - t0
        return result
    def on_replica_changed(self, file_id: str, chunk_idx: int) -> None:
        """
        Called after a REPLICA_UPDATE.  If this peer holds a replica it is no
        longer assigned, and EVERY newly assigned holder is live and already
        confirmed in the manifest, the surplus local copy is deleted.
        """
        with self._prune_lock:
            alive = self._alive()
            try:
                planner = ReplicaPlanner(self._peer_list(alive))
            except ValueError:
                return
            if not self._fm.store.has_chunk(file_id, chunk_idx):
                return
            holder_ids = self._holder_ids(file_id, chunk_idx)
            if self.pid not in holder_ids:
                return                                                           
            assigned = {h["peer_id"] for h in planner.assign(chunk_idx)}
            live_ids = set(alive) | {self.pid}
            if self.pid in assigned:
                return
            if not (assigned <= holder_ids and assigned <= live_ids):
                return                                                     
            if len(assigned) < REPLICATION_FACTOR:
                return
            if self._fm.store.delete_chunk(file_id, chunk_idx):
                self.deleted_count += 1
                log.debug("[NetJoin] surplus replica of chunk %d (%s) deleted ✓",
                         chunk_idx, file_id[:12])
                self._fm.broadcast_replica_update(
                    file_id, chunk_idx, alive, remove=[self.pid]
                )
    def _auto_reconcile(self) -> None:
        """Run a reconciliation pass in the background and print any repair.
        Called after join/leave events to self-heal manifest/physical drift
        that the event pass could not resolve on its own.  Skips quickly when
        every chunk already has enough live holders.
        """
        alive = self._alive()
        live_ids = set(alive) | {self.pid}
        weak = 0
        for m in self._manifests():
            for idx in range(m.chunk_count):
                if len(self._holder_ids(m.file_id, idx) & live_ids) < REPLICATION_FACTOR:
                    weak += 1
                    break
        if weak == 0:
            return
        with self._work_lock:
            try:
                result = self.reconcile_replicas()
            except Exception as exc:
                log.error("[AutoReconcile] failed: %s", exc)
                return
        if result.registered or result.repaired or result.unavailable:
            result.print_summary()
    def on_peer_left(self, peer_id: int, details: dict, reason: str = "leave") -> None:
        """discovery callback: peer sent LEAVE or its heartbeat timed out."""
        with self._work_lock:
            try:
                result = self.handle_departure(peer_id)
            except Exception as exc:
                log.error("[NetLeave] handling peer %s failed: %s", peer_id, exc)
                return
        print(f"\nPeer {peer_id} departed ({reason}).")
        if result.chunks_recovered or result.under_replicated:
            result.print_summary()
        threading.Thread(target=self._auto_reconcile, daemon=True).start()
    def handle_departure(self, leaving_pid: int) -> DepartureResult:
        t0    = time.monotonic()
        res   = DepartureResult()
        alive = self._alive()
        alive.pop(leaving_pid, None)
        live_ids = set(alive) | {self.pid}
        try:
            planner = ReplicaPlanner(self._peer_list(alive))
        except ValueError:
            planner = None
        for m in self._manifests():
            for idx in range(m.chunk_count):
                holder_ids = self._holder_ids(m.file_id, idx)
                if leaving_pid not in holder_ids:
                    continue
                self._fm.update_manifest_replicas(
                    m.file_id, idx, remove=[leaving_pid]
                )
                holder_ids.discard(leaving_pid)
                survivors = sorted(holder_ids & live_ids)
                if len(survivors) >= REPLICATION_FACTOR:
                    continue
                if not survivors:
                    log.error("[NetLeave] chunk %d of %s UNAVAILABLE",
                              idx, m.file_id[:12])
                    res.under_replicated.append((m.file_id, idx))
                    continue
                if survivors[0] != self.pid:
                    continue                                                 
                if not self._fm.store.has_chunk(m.file_id, idx):
                    log.warning(
                        "[NetLeave] chunk %d of %s: survivor %d has no "
                        "local copy - flagged for reconciliation",
                        idx, m.file_id[:12], self.pid,
                    )
                    res.under_replicated.append((m.file_id, idx))
                    continue
                candidates: List[int] = []
                if planner is not None:
                    candidates += [
                        h["peer_id"] for h in planner.assign(idx)
                        if h["peer_id"] in alive and h["peer_id"] not in holder_ids
                    ]
                candidates += sorted(
                    p for p in alive
                    if p not in holder_ids and p not in candidates
                )
                if not candidates:
                    log.warning("[NetLeave] no eligible peer for chunk %d "
                                "- under-replicated", idx)
                    res.under_replicated.append((m.file_id, idx))
                    continue
                target = candidates[0]
                data   = self._fm.store.load_chunk(m.file_id, idx)
                if self._send_chunk(m, idx, data, target, alive):
                    res.chunks_recovered += 1
                    self._fm.broadcast_replica_update(
                        m.file_id, idx, alive,
                        add=[{"peer_id": target,
                              "addr": alive[target]["ip"],
                              "port": alive[target]["port"]}],
                        remove=[leaving_pid],
                    )
                else:
                    res.under_replicated.append((m.file_id, idx))
        res.elapsed_s = time.monotonic() - t0
        return res
    def reconcile_replicas(self) -> ReconcileResult:
        """
        Repair manifest ↔ physical-storage divergence.  Safe to call from
        the menu at any time (option 8) or automatically after join/leave.
        Two-phase, transport-agnostic (uses the shared §6.5 primitives):
          Phase 1 – self-registration
            For every chunk this peer physically holds, verify it, and
            make sure the manifest lists us as a holder (add) or not
            (prune).  Broadcast the change so every other peer's manifest
            converges to the same set of holders.
          Phase 2 – re-replication
            After a short settle window lets Phase-1 broadcasts land,
            re-read the manifests.  For every chunk with < REPLICATION_
            FACTOR live holders, the deterministic lowest-id live holder
            copies the chunk to a live non-holder.  Because every peer
            runs this same logic, each transfer happens exactly once.
        Returns a ReconcileResult.  Chunks with 0 live holders after the
        phase are reported as unavailable; < 2 are under-replicated.
        Never blocks the calling thread.
        """
        t0 = time.monotonic()
        result = ReconcileResult()
        try:
            repaired = self._fm.store.reindex()
            if repaired:
                log.info("[Reconcile] reindexed %d index entries from disk",
                         repaired)
        except OSError as exc:
            log.warning("[Reconcile] reindex failed: %s", exc)
        alive   = self._alive()
        live_ids = set(alive) | {self.pid}
        manifests = self._manifests()
        for m in manifests:
            for fid, idx in self._fm.store.physical_chunks(m.file_id):
                if idx >= m.chunk_count:
                    continue
                expected = m.chunk_hashes[idx]
                if not self._fm.store.verify_chunk(fid, idx, expected):
                    continue
                holder_ids = self._holder_ids(fid, idx)
                if self.pid in holder_ids:
                    continue
                self._fm.update_manifest_replicas(
                    fid, idx,
                    add=[{"peer_id": self.pid,
                          "addr": self._addr,
                          "port": self._port}]
                )
                result.registered.append((fid, idx))
                self._fm.broadcast_replica_update(
                    fid, idx, alive,
                    add=[{"peer_id": self.pid,
                          "addr": self._addr,
                          "port": self._port}]
                )
            for idx in range(m.chunk_count):
                if self.pid in self._holder_ids(m.file_id, idx)\
                        and not self._fm.store.has_chunk(m.file_id, idx):
                    self._fm.update_manifest_replicas(m.file_id, idx,
                                                     remove=[self.pid])
                    self._fm.broadcast_replica_update(
                        m.file_id, idx, alive, remove=[self.pid]
                    )
        time.sleep(0.5)
        alive2 = self._alive()
        live2  = set(alive2) | {self.pid}
        try:
            planner = ReplicaPlanner(self._peer_list(alive2))
        except ValueError:
            planner = None
        for m in self._manifests():
            for idx in range(m.chunk_count):
                holders = self._holder_ids(m.file_id, idx) & live2
                if len(holders) >= REPLICATION_FACTOR:
                    continue
                if not holders:
                    result.unavailable.append((m.file_id, idx))
                    continue
                actor = min(holders)
                if actor != self.pid:
                    result.under_replicated.append((m.file_id, idx))
                    continue
                if not self._fm.store.has_chunk(m.file_id, idx):
                    result.under_replicated.append((m.file_id, idx))
                    continue
                data = self._fm.store.load_chunk(m.file_id, idx)
                target: _Optional[int] = None
                if planner is not None:
                    for h in planner.assign(idx):
                        if h["peer_id"] in alive2 and h["peer_id"] not in holders:
                            target = h["peer_id"]
                            break
                if target is None:
                    for p in sorted(alive2):
                        if p not in holders:
                            target = p
                            break
                if target is None:
                    result.under_replicated.append((m.file_id, idx))
                    continue
                if self._send_chunk(m, idx, data, target, alive2):
                    result.repaired.append((m.file_id, idx))
                    self._fm.broadcast_replica_update(
                        m.file_id, idx, alive2,
                        add=[{"peer_id": target,
                              "addr": alive2[target]["ip"],
                              "port": alive2[target]["port"]}],
                    )
                else:
                    result.under_replicated.append((m.file_id, idx))
        seen = set()
        deduped = []
        for item in result.under_replicated:
            if item not in seen:
                seen.add(item)
                deduped.append(item)
        result.under_replicated = deduped
        result.elapsed_s = time.monotonic() - t0
        log.info(
            "[Reconcile] registered=%d repaired=%d weak=%d unavailable=%d",
            len(result.registered), len(result.repaired),
            len(result.under_replicated), len(result.unavailable),
        )
        return result
    def replica_report(self) -> None:
        """Print live replica counts for every known file."""
        alive    = self._alive()
        live_ids = set(alive) | {self.pid}
        manifests = self._manifests()
        if not manifests:
            print("No known files.")
            return
        for m in manifests:
            weak = []
            for idx in range(m.chunk_count):
                n = len(self._holder_ids(m.file_id, idx) & live_ids)
                if n < REPLICATION_FACTOR:
                    weak.append((idx, n))
            status = "OK" if not weak else f"{len(weak)} under-replicated"
            print(f"{m.filename} ({m.file_id[:12]}…): "
                  f"{m.chunk_count} chunks - {status}")
            for idx, n in weak:
                print(f"    chunk {idx}: {n} live replica(s)")
>>>>>>> Stashed changes:new_peers_and_departures/peer_lifecycle.py
if __name__ == "__main__":
    import random
    print("=" * 60)
    print("  §6.5 New Peers and Departures – smoke test")
    print("=" * 60)
<<<<<<< Updated upstream:6.5_new_peers_and_departures/peer_lifecycle.py

    sys.path.insert(0, str(Path(__file__).parent.parent / "6.1_chunking_and_metadata"))
    sys.path.insert(0, str(Path(__file__).parent.parent / "6.2_storage_on_each_peer"))
    sys.path.insert(0, str(Path(__file__).parent.parent / "6.3_replica_placement"))

    from chunking_metadata import split_file, CHUNK_SIZE, iter_chunks
    from peer_storage import PeerStore
=======
    from chunking_and_metadata import split_file, CHUNK_SIZE, iter_chunks
    from storage_on_each_peer import PeerStore
>>>>>>> Stashed changes:new_peers_and_departures/peer_lifecycle.py
    from replica_placement import ReplicaPlanner
    base_tmp = Path(tempfile.mkdtemp(prefix="peer65_"))
    tmp_file = Path(tempfile.mktemp(suffix=".bin"))
    tmp_file.write_bytes(bytes(random.getrandbits(8) for _ in range(int(2.5 * 1024 * 1024))))
    print(f"\n[6.5] Test file: {tmp_file}  ({tmp_file.stat().st_size:,} bytes)")
    manifest = split_file(tmp_file)
    print(f"[6.5] file_id  : {manifest.file_id[:16]}…  chunks={manifest.chunk_count}")
    peers_4 = [
        {"peer_id": i + 1, "addr": "127.0.0.1", "port": 5000 + i + 1}
        for i in range(4)
    ]
    peer_stores: Dict[int, PeerStore] = {}
    for pd in peers_4:
        pid = pd["peer_id"]
        peer_stores[pid] = PeerStore(base_tmp / f"peer_{pid}")
    planner = ReplicaPlanner(peers_4)
    planner.update_manifest(manifest)
    for chunk_idx, chunk_data in iter_chunks(tmp_file, CHUNK_SIZE):
        for holder in manifest.replicas[chunk_idx]:
            pid = holder["peer_id"]
            peer_stores[pid].store_chunk(
                manifest.file_id, chunk_idx, chunk_data,
                manifest.chunk_hashes[chunk_idx],
            )
            peer_stores[pid].store_manifest(manifest)
    print(f"[6.5] Initial distribution complete (4 peers).")
    for pd in peers_4:
        pid   = pd["peer_id"]
        owned = peer_stores[pid].list_chunks(manifest.file_id)
        assert len(owned) < manifest.chunk_count,\
            f"Peer {pid} holds ALL chunks – violates §6.4 requirement"
    print("[6.5] ✓ No single peer holds a complete file")
    print("\n[6.5] --- NEW PEER JOIN TEST ---")
    new_peer = {"peer_id": 5, "addr": "127.0.0.1", "port": 5005}
    peers_5  = peers_4 + [new_peer]
    new_store = PeerStore(base_tmp / "peer_5")
    peer_stores[5] = new_store
    join_mgr = JoinSyncManager(
        all_manifests = [manifest],
        peer_stores   = peer_stores,
        peers_before  = peers_4,
        peers_after   = peers_5,
    )
    join_result = join_mgr.sync_new_peer(new_peer)
    join_result.print_summary()
    new_planner   = ReplicaPlanner(peers_5)
    expected_chunks = set(new_planner.chunks_for_peer(5, manifest.chunk_count))
    held_by_new   = {idx for _, idx in new_store.list_chunks(manifest.file_id)}
    assert expected_chunks == held_by_new, (
        f"New peer missing chunks: {expected_chunks - held_by_new}\n"
        f"Expected: {expected_chunks}\nHeld: {held_by_new}"
    )
    assert join_result.chunks_confirmed == join_result.chunks_sent,\
        "All sent chunks should be confirmed"
    assert len(join_result.under_replicated) == 0,\
        "No chunk should be under-replicated after join"
    print("[6.5] ✓ New peer received its exact assigned chunks")
    print("[6.5] ✓ All chunks confirmed (CHUNK_STORED) before any old replica deleted")
    m2 = new_store.load_manifest(manifest.file_id)
    assert m2 is not None and m2.file_id == manifest.file_id,\
        "Manifest should have been pushed to new peer"
    print("[6.5] ✓ File manifest pushed to new peer")
    print("\n[6.5] --- PEER DEPARTURE TEST ---")
    leaving_id = 2
    peers_after_leave = [p for p in peers_5 if p["peer_id"] != leaving_id]
    dep_mgr = DepartureManager(
        all_manifests = [manifest],
        peer_stores   = peer_stores,                                             
        current_peers = peers_5,
    )
    dep_result = dep_mgr.handle_departure(leaving_id)
    dep_result.print_summary()
    assert len(dep_result.under_replicated) == 0,\
        "No chunk should be permanently under-replicated with 4 surviving peers"
    print("[6.5] ✓ No data lost after single-peer departure from 5-peer cluster")
    surviving_peer_ids = {p["peer_id"] for p in peers_after_leave}
    for chunk_idx in range(manifest.chunk_count):
        holders = [
            pid for pid in surviving_peer_ids
            if peer_stores[pid].has_chunk(manifest.file_id, chunk_idx)
        ]
        assert len(holders) >= REPLICATION_FACTOR, (
            f"chunk {chunk_idx} only has {len(holders)} replica(s) after departure"
        )
    print("[6.5] ✓ Every chunk has ≥2 replicas after departure")
    print("\n[6.5] --- BELOW-MINIMUM DEPARTURE TEST ---")
    peers_tiny = [{"peer_id": 1, "addr": "127.0.0.1", "port": 5001}]
    dep_mgr2   = DepartureManager(
        all_manifests = [manifest],
        peer_stores   = peer_stores,
        current_peers = [
            {"peer_id": 1, "addr": "127.0.0.1", "port": 5001},
            {"peer_id": 2, "addr": "127.0.0.1", "port": 5002},
        ],
    )
    dep_result2 = dep_mgr2.handle_departure(leaving_peer_id=2)
    dep_result2.print_summary()
    assert len(dep_result2.under_replicated) > 0,\
        "Should report under-replicated chunks when only 1 peer survives"
    print("[6.5] ✓ Correctly reports under-replication when <2 peers remain")
    print("[6.5] ✓ Did NOT hang – reported and returned immediately")
    tmp_file.unlink()
    shutil.rmtree(base_tmp)
    print("\n[6.5] All checks passed ✓")
