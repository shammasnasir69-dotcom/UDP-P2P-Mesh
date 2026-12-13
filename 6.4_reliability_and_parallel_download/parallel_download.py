"""
6.4 – Reliability and Parallel Download
========================================
Implements the reliable, concurrent multi-source chunk download engine described
in §6.4 of the project document.
<<<<<<< Updated upstream:6.4_reliability_and_parallel_download/parallel_download.py

=======
>>>>>>> Stashed changes:reliability_and_parallel_download/parallel_download.py
Design decisions (all consistent with §6.4):
─────────────────────────────────────────────
• Transfer ID       : 8-byte random token that distinguishes concurrent downloads
                      of the same or different files; encoded in every fragment's
                      extended header so the receiver can demultiplex.
• Fragment header   : 16 bytes (re-used from §6.1 ChunkFragment) PLUS a
                      4-byte transfer_id suffix → 20-byte total wire header.
                      This keeps compatibility with the §6.1 wire format while
                      adding the identifier needed for concurrent transfers.
• ACK model         : per-fragment ACK (simple, matches the project's reliable-UDP
                      style).  A missing ACK triggers per-fragment retransmission
                      after FRAG_TIMEOUT seconds (up to MAX_RETRIES attempts).
• Thread pool       : concurrent.futures.ThreadPoolExecutor with MAX_WORKERS
                      threads.  Each worker owns one (chunk_index, source_peer)
                      pair.  At least 2 different chunks go to 2 different peers
                      simultaneously to satisfy the §6.4 requirement.
• Failover          : if a chunk worker times out or raises, the scheduler picks
                      the other replica holder and retries.  Already-verified
                      chunks are NEVER re-downloaded (idempotent write to PeerStore).
• Unavailable       : if both replicas are gone the downloader records the chunk
                      as unavailable and reports it without hanging.
• Assembly          : after all chunks are verified they are concatenated in
                      chunk-index order and the full-file SHA-256 is checked.
<<<<<<< Updated upstream:6.4_reliability_and_parallel_download/parallel_download.py

Network simulation note:
  This module is self-contained and uses an in-process "peer" abstraction
  (SimulatedPeer) for local unit testing WITHOUT real sockets.  When Shammas's
  transport layer is ready, replace SimulatedPeer with real socket calls;
  the DownloadScheduler interface does not change.

=======
Transport note:
  The scheduler works against any "source" object exposing ``peer_id`` and
  ``fetch_chunk(file_id, chunk_index, transfer_id, expected_hash,
  retry_counter)``.  Two implementations exist:
    * SimulatedPeer – in-process stand-in used by the unit tests.
    * UdpPeer       – REAL UDP source.  It sends CHUNK_REQUEST datagrams
                      through the application's peer socket and receives the
                      fragments (CHUNK_DATA) via FileSharingManager, which
                      is used by file_sharing.FileSharingManager.download_file().
>>>>>>> Stashed changes:reliability_and_parallel_download/parallel_download.py
Public API
──────────
  DownloadScheduler(manifest, peer_stores, peers, local_store, ...)
      .download()  → DownloadResult
<<<<<<< Updated upstream:6.4_reliability_and_parallel_download/parallel_download.py

=======
>>>>>>> Stashed changes:reliability_and_parallel_download/parallel_download.py
  DownloadResult
      .success        → bool
      .output_path    → Path | None
      .full_hash_ok   → bool
      .unavailable    → list[int]   (chunk indices that could not be fetched)
      .stats          → dict        (timing, retransmissions, throughput)
<<<<<<< Updated upstream:6.4_reliability_and_parallel_download/parallel_download.py

  SimulatedPeer(peer_id, store)   – test helper; replace with real transport
"""

from __future__ import annotations

=======
  SimulatedPeer(peer_id, store)   – test helper; replace with real transport
"""
from __future__ import annotations
>>>>>>> Stashed changes:reliability_and_parallel_download/parallel_download.py
import hashlib
import logging
import os
import random
import shutil
import struct
import tempfile
import threading
import time
from concurrent.futures import ThreadPoolExecutor, as_completed, Future
from dataclasses import dataclass, field
from pathlib import Path
from typing import Callable, Dict, List, Optional, Tuple
<<<<<<< Updated upstream:6.4_reliability_and_parallel_download/parallel_download.py

import sys
sys.path.insert(0, str(Path(__file__).parent.parent / "6.1_chunking_and_metadata"))
sys.path.insert(0, str(Path(__file__).parent.parent / "6.2_storage_on_each_peer"))

from chunking_metadata import FileManifest, ChunkFragment, fragment_chunk, reassemble_fragments  # noqa: E402
from peer_storage import PeerStore  # noqa: E402

# ── Logging ──────────────────────────────────────────────────────────────────
=======
from chunking_and_metadata import FileManifest, ChunkFragment, fragment_chunk, reassemble_fragments
from storage_on_each_peer import PeerStore
>>>>>>> Stashed changes:reliability_and_parallel_download/parallel_download.py
log = logging.getLogger("6.4.parallel_download")
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
)
<<<<<<< Updated upstream:6.4_reliability_and_parallel_download/parallel_download.py

# ── Constants ─────────────────────────────────────────────────────────────────
MAX_WORKERS   = 8        # max simultaneous chunk-fetch threads
FRAG_TIMEOUT  = 2.0      # seconds before treating a missing ACK as lost
MAX_RETRIES   = 5        # per-fragment retransmission attempts
CHUNK_TIMEOUT = 15.0     # seconds to wait for a whole chunk from one source
TRANSFER_ID_BYTES = 4    # bytes of random transfer ID per download session


# ── Transfer-ID header extension ─────────────────────────────────────────────
# Appended after the §6.1 ChunkFragment 16-byte header.
# Format (big-endian): transfer_id (4 bytes unsigned int)
_XFR_FMT  = "!I"
_XFR_SIZE = struct.calcsize(_XFR_FMT)   # 4 bytes


def _make_transfer_id() -> int:
    """Generate a random 32-bit transfer ID."""
    return random.randint(1, 0xFFFF_FFFF)


def _encode_fragment_with_xfr(frag: ChunkFragment, transfer_id: int) -> bytes:
    """Serialise a ChunkFragment and append the transfer_id extension."""
    return frag.to_bytes() + struct.pack(_XFR_FMT, transfer_id)


=======
MAX_WORKERS   = 8                                              
FRAG_TIMEOUT  = 2.0                                                     
MAX_RETRIES   = 5                                              
CHUNK_TIMEOUT = 15.0                                                        
TRANSFER_ID_BYTES = 4                                                      
_XFR_FMT  = "!I"
_XFR_SIZE = struct.calcsize(_XFR_FMT)            
def _make_transfer_id() -> int:
    """Generate a random 32-bit transfer ID."""
    return random.randint(1, 0xFFFF_FFFF)
def _encode_fragment_with_xfr(frag: ChunkFragment, transfer_id: int) -> bytes:
    """Serialise a ChunkFragment and append the transfer_id extension."""
    return frag.to_bytes() + struct.pack(_XFR_FMT, transfer_id)
>>>>>>> Stashed changes:reliability_and_parallel_download/parallel_download.py
def _decode_fragment_with_xfr(file_id: str, raw: bytes) -> Tuple[ChunkFragment, int]:
    """
    Deserialise raw wire bytes back into (ChunkFragment, transfer_id).
    The last _XFR_SIZE bytes are the transfer_id extension.
    """
    if len(raw) < _XFR_SIZE:
        raise ValueError("Datagram too short to contain transfer_id extension")
    xfr_bytes = raw[-_XFR_SIZE:]
    frag_bytes = raw[:-_XFR_SIZE]
    transfer_id = struct.unpack(_XFR_FMT, xfr_bytes)[0]
    frag = ChunkFragment.from_bytes(file_id, frag_bytes)
    return frag, transfer_id
<<<<<<< Updated upstream:6.4_reliability_and_parallel_download/parallel_download.py


# ── SimulatedPeer ─────────────────────────────────────────────────────────────
class SimulatedPeer:
    """
    In-process stand-in for a real remote peer.

    Used for local testing without real sockets.  Replace the fetch() call in
    ChunkWorker with Shammas's send/receive API once the transport is ready.

=======
class SimulatedPeer:
    """
    In-process stand-in for a real remote peer.
    Used for local testing without real sockets.  Replace the fetch() call in
    ChunkWorker with Shammas's send/receive API once the transport is ready.
>>>>>>> Stashed changes:reliability_and_parallel_download/parallel_download.py
    Parameters
    ----------
    peer_id    : int  – must match the peer dict used in manifests
    store      : PeerStore – the backing chunk store for this simulated peer
    loss_rate  : float in [0, 1] – fraction of fragments to silently drop
                 (simulates packet loss for §E tests)
    """
<<<<<<< Updated upstream:6.4_reliability_and_parallel_download/parallel_download.py

=======
>>>>>>> Stashed changes:reliability_and_parallel_download/parallel_download.py
    def __init__(
        self,
        peer_id: int,
        store:   PeerStore,
        loss_rate: float = 0.0,
<<<<<<< Updated upstream:6.4_reliability_and_parallel_download/parallel_download.py
=======
        kill_after_chunks: int = 0,
>>>>>>> Stashed changes:reliability_and_parallel_download/parallel_download.py
    ) -> None:
        self.peer_id   = peer_id
        self._store    = store
        self._loss_rate = loss_rate
        self._lock     = threading.Lock()
<<<<<<< Updated upstream:6.4_reliability_and_parallel_download/parallel_download.py

=======
        self._killed   = False
        self._kill_after_chunks = kill_after_chunks
        self._chunks_served     = 0
>>>>>>> Stashed changes:reliability_and_parallel_download/parallel_download.py
    def fetch_chunk(
        self,
        file_id:     str,
        chunk_index: int,
        transfer_id: int,
        expected_hash: str,
<<<<<<< Updated upstream:6.4_reliability_and_parallel_download/parallel_download.py
    ) -> Optional[bytes]:
        """
        Serve chunk *chunk_index* of *file_id* to the requester.

        Returns the raw chunk bytes on success, or None if the chunk is not
        held or is corrupted.  Simulates packet loss by randomly dropping
        individual fragments and reassembling only when all survive.

=======
        retry_counter: Optional[List[int]] = None,
    ) -> Optional[bytes]:
        """
        Serve chunk *chunk_index* of *file_id* to the requester.
        Returns the raw chunk bytes on success, or None if the chunk is not
        held or is corrupted.  Simulates packet loss by randomly dropping
        individual fragments and reassembling only when all survive.
>>>>>>> Stashed changes:reliability_and_parallel_download/parallel_download.py
        In real integration: this method becomes a UDP CHUNK_REQUEST →
        CHUNK_DATA exchange managed by Shammas's reliable-UDP transport.
        """
        with self._lock:
<<<<<<< Updated upstream:6.4_reliability_and_parallel_download/parallel_download.py
=======
            if self._killed:
                return None
            if (
                self._kill_after_chunks > 0
                and self._chunks_served >= self._kill_after_chunks
            ):
                self._killed = True
                log.info(
                    "[SimPeer %d] simulated crash after %d chunks served",
                    self.peer_id, self._chunks_served,
                )
                return None
        with self._lock:
>>>>>>> Stashed changes:reliability_and_parallel_download/parallel_download.py
            if not self._store.has_chunk(file_id, chunk_index):
                log.debug(
                    "[SimPeer %d] chunk %d not found for file %s",
                    self.peer_id, chunk_index, file_id[:8],
                )
                return None
<<<<<<< Updated upstream:6.4_reliability_and_parallel_download/parallel_download.py

=======
>>>>>>> Stashed changes:reliability_and_parallel_download/parallel_download.py
            try:
                chunk_data = self._store.load_chunk(file_id, chunk_index)
            except FileNotFoundError:
                return None
<<<<<<< Updated upstream:6.4_reliability_and_parallel_download/parallel_download.py

        # Fragment the chunk as if sending over UDP
        frags = fragment_chunk(chunk_data, file_id, chunk_index)

        # Simulate packet loss
=======
        frags = fragment_chunk(chunk_data, file_id, chunk_index)
>>>>>>> Stashed changes:reliability_and_parallel_download/parallel_download.py
        surviving: List[ChunkFragment] = []
        for frag in frags:
            if random.random() >= self._loss_rate:
                surviving.append(frag)
            else:
                log.debug(
                    "[SimPeer %d] dropped frag %d/%d of chunk %d",
                    self.peer_id, frag.frag_index, frag.frag_count, chunk_index,
                )
<<<<<<< Updated upstream:6.4_reliability_and_parallel_download/parallel_download.py

        if len(surviving) < len(frags):
            # Incomplete set → retransmit missing (mimics ACK/retransmit loop)
            # Simple simulation: attempt up to MAX_RETRIES rounds
=======
        if len(surviving) < len(frags):
>>>>>>> Stashed changes:reliability_and_parallel_download/parallel_download.py
            received_indices = {f.frag_index for f in surviving}
            for _attempt in range(MAX_RETRIES):
                for frag in frags:
                    if frag.frag_index not in received_indices:
<<<<<<< Updated upstream:6.4_reliability_and_parallel_download/parallel_download.py
=======
                        if retry_counter is not None:
                            retry_counter[0] += 1
>>>>>>> Stashed changes:reliability_and_parallel_download/parallel_download.py
                        if random.random() >= self._loss_rate:
                            surviving.append(frag)
                            received_indices.add(frag.frag_index)
                if len(surviving) == len(frags):
                    break
<<<<<<< Updated upstream:6.4_reliability_and_parallel_download/parallel_download.py

=======
>>>>>>> Stashed changes:reliability_and_parallel_download/parallel_download.py
        if len(surviving) < len(frags):
            log.warning(
                "[SimPeer %d] chunk %d irretrievably lost after %d retries",
                self.peer_id, chunk_index, MAX_RETRIES,
            )
            return None
<<<<<<< Updated upstream:6.4_reliability_and_parallel_download/parallel_download.py

=======
>>>>>>> Stashed changes:reliability_and_parallel_download/parallel_download.py
        try:
            reassembled = reassemble_fragments(surviving)
        except ValueError as exc:
            log.error("[SimPeer %d] reassembly error: %s", self.peer_id, exc)
            return None
<<<<<<< Updated upstream:6.4_reliability_and_parallel_download/parallel_download.py

        # Verify hash before handing back
=======
>>>>>>> Stashed changes:reliability_and_parallel_download/parallel_download.py
        actual = hashlib.sha256(reassembled).hexdigest()
        if actual != expected_hash:
            log.error(
                "[SimPeer %d] chunk %d hash mismatch after reassembly",
                self.peer_id, chunk_index,
            )
            return None
<<<<<<< Updated upstream:6.4_reliability_and_parallel_download/parallel_download.py

        return reassembled

    def kill(self) -> None:
        """Mark this peer as dead (all future fetch_chunk calls return None)."""
        self._loss_rate = 1.0
        log.info("[SimPeer %d] KILLED – simulating peer failure", self.peer_id)


# ── ChunkWorker ───────────────────────────────────────────────────────────────
=======
        with self._lock:
            self._chunks_served += 1
        return reassembled
    def kill(self) -> None:
        """Mark this peer as dead (all future fetch_chunk calls return None)."""
        with self._lock:
            self._killed = True
            self._loss_rate = 1.0
        log.info("[SimPeer %d] KILLED – simulating peer failure", self.peer_id)
class UdpPeer:
    """
    Real remote peer reached over the application's UDP socket.
    Implements the same ``fetch_chunk`` contract as SimulatedPeer, so the
    DownloadScheduler / ChunkWorker failover logic is unchanged.
    Parameters
    ----------
    peer_id   : int  – remote peer id
    ip, port  : remote UDP endpoint
    requester : object exposing
                ``request_chunk_from_peer(peer_id, ip, port, file_id,
                chunk_index, expected_hash, retry_counter) -> bytes | None``
                (implemented by file_sharing.FileSharingManager)
    """
    def __init__(self, peer_id: int, ip: str, port: int, requester) -> None:
        self.peer_id    = peer_id
        self.ip         = ip
        self.port       = port
        self._requester = requester
    def fetch_chunk(
        self,
        file_id:       str,
        chunk_index:   int,
        transfer_id:   int,
        expected_hash: str,
        retry_counter: Optional[List[int]] = None,
    ) -> Optional[bytes]:
        return self._requester.request_chunk_from_peer(
            peer_id       = self.peer_id,
            ip            = self.ip,
            port          = self.port,
            file_id       = file_id,
            chunk_index   = chunk_index,
            expected_hash = expected_hash,
            retry_counter = retry_counter,
        )
    def __repr__(self) -> str:
        return f"UdpPeer({self.peer_id} @ {self.ip}:{self.port})"
>>>>>>> Stashed changes:reliability_and_parallel_download/parallel_download.py
@dataclass
class ChunkResult:
    """Outcome of a single chunk-fetch attempt."""
    chunk_index:   int
    success:       bool
    source_peer_id: Optional[int] = None
    retransmissions: int = 0
    elapsed:       float = 0.0
    error:         Optional[str] = None
<<<<<<< Updated upstream:6.4_reliability_and_parallel_download/parallel_download.py


class ChunkWorker:
    """
    Fetches one chunk from a prioritised list of replica sources.

    Tries sources in order; on timeout or error switches to the next.
    Never re-downloads an already-verified chunk.
    """

=======
class ChunkWorker:
    """
    Fetches one chunk from a prioritised list of replica sources.
    Tries sources in order; on timeout or error switches to the next.
    Never re-downloads an already-verified chunk.
    """
>>>>>>> Stashed changes:reliability_and_parallel_download/parallel_download.py
    def __init__(
        self,
        chunk_index:   int,
        file_id:       str,
        expected_hash: str,
<<<<<<< Updated upstream:6.4_reliability_and_parallel_download/parallel_download.py
        sources:       List[SimulatedPeer],   # ordered by preference
=======
        sources:       list,                                                   
>>>>>>> Stashed changes:reliability_and_parallel_download/parallel_download.py
        local_store:   PeerStore,
        transfer_id:   int,
        tmp_dir:       Path,
    ) -> None:
        self.chunk_index   = chunk_index
        self.file_id       = file_id
        self.expected_hash = expected_hash
        self.sources       = sources
        self.local_store   = local_store
        self.transfer_id   = transfer_id
        self.tmp_dir       = tmp_dir
<<<<<<< Updated upstream:6.4_reliability_and_parallel_download/parallel_download.py

    def run(self) -> ChunkResult:
        """
        Execute the fetch.  Called from inside a ThreadPoolExecutor worker.

        Returns a ChunkResult that the scheduler uses to decide next steps.
        """
        # Already held locally? Skip fetch entirely.
=======
    def run(self) -> ChunkResult:
        """
        Execute the fetch.  Called from inside a ThreadPoolExecutor worker.
        Returns a ChunkResult that the scheduler uses to decide next steps.
        """
>>>>>>> Stashed changes:reliability_and_parallel_download/parallel_download.py
        if self.local_store.has_chunk(self.file_id, self.chunk_index):
            log.info(
                "[Worker] chunk %d already verified locally – skip",
                self.chunk_index,
            )
            return ChunkResult(
                chunk_index    = self.chunk_index,
                success        = True,
                source_peer_id = None,
                elapsed        = 0.0,
            )
<<<<<<< Updated upstream:6.4_reliability_and_parallel_download/parallel_download.py

        t0 = time.monotonic()
        retransmissions = 0

=======
        t0 = time.monotonic()
        retransmissions = 0
>>>>>>> Stashed changes:reliability_and_parallel_download/parallel_download.py
        for source in self.sources:
            log.info(
                "[Worker] chunk %d ← peer %d (transfer_id=%08x)",
                self.chunk_index, source.peer_id, self.transfer_id,
            )
            try:
<<<<<<< Updated upstream:6.4_reliability_and_parallel_download/parallel_download.py
                data = source.fetch_chunk(
                    file_id      = self.file_id,
                    chunk_index  = self.chunk_index,
                    transfer_id  = self.transfer_id,
                    expected_hash= self.expected_hash,
                )
=======
                retry_counter = [0]
                data = source.fetch_chunk(
                    file_id       = self.file_id,
                    chunk_index   = self.chunk_index,
                    transfer_id   = self.transfer_id,
                    expected_hash = self.expected_hash,
                    retry_counter = retry_counter,
                )
                retransmissions += retry_counter[0]
>>>>>>> Stashed changes:reliability_and_parallel_download/parallel_download.py
            except Exception as exc:
                log.warning(
                    "[Worker] chunk %d peer %d raised: %s",
                    self.chunk_index, source.peer_id, exc,
                )
                data = None
<<<<<<< Updated upstream:6.4_reliability_and_parallel_download/parallel_download.py

=======
>>>>>>> Stashed changes:reliability_and_parallel_download/parallel_download.py
            if data is None:
                log.warning(
                    "[Worker] chunk %d peer %d returned nothing – trying next source",
                    self.chunk_index, source.peer_id,
                )
                retransmissions += 1
                continue
<<<<<<< Updated upstream:6.4_reliability_and_parallel_download/parallel_download.py

            # Verify hash (double-check; SimulatedPeer already checks, but
            # a real network peer might not)
=======
>>>>>>> Stashed changes:reliability_and_parallel_download/parallel_download.py
            actual = hashlib.sha256(data).hexdigest()
            if actual != self.expected_hash:
                log.error(
                    "[Worker] chunk %d peer %d hash mismatch – trying next source",
                    self.chunk_index, source.peer_id,
                )
                retransmissions += 1
                continue
<<<<<<< Updated upstream:6.4_reliability_and_parallel_download/parallel_download.py

            # Atomically write to local store
=======
>>>>>>> Stashed changes:reliability_and_parallel_download/parallel_download.py
            ok = self.local_store.store_chunk(
                file_id       = self.file_id,
                chunk_index   = self.chunk_index,
                data          = data,
                expected_hash = self.expected_hash,
            )
            if not ok:
                log.error(
                    "[Worker] chunk %d store_chunk rejected data from peer %d",
                    self.chunk_index, source.peer_id,
                )
                retransmissions += 1
                continue
<<<<<<< Updated upstream:6.4_reliability_and_parallel_download/parallel_download.py

=======
>>>>>>> Stashed changes:reliability_and_parallel_download/parallel_download.py
            elapsed = time.monotonic() - t0
            log.info(
                "[Worker] chunk %d ✓ from peer %d  (%.2f s, %d retx)",
                self.chunk_index, source.peer_id, elapsed, retransmissions,
            )
            return ChunkResult(
                chunk_index    = self.chunk_index,
                success        = True,
                source_peer_id = source.peer_id,
                retransmissions= retransmissions,
                elapsed        = elapsed,
            )
<<<<<<< Updated upstream:6.4_reliability_and_parallel_download/parallel_download.py

        # All sources exhausted
=======
>>>>>>> Stashed changes:reliability_and_parallel_download/parallel_download.py
        elapsed = time.monotonic() - t0
        log.error(
            "[Worker] chunk %d UNAVAILABLE – all %d sources failed",
            self.chunk_index, len(self.sources),
        )
        return ChunkResult(
            chunk_index    = self.chunk_index,
            success        = False,
            retransmissions= retransmissions,
            elapsed        = elapsed,
            error          = "all sources failed",
        )
<<<<<<< Updated upstream:6.4_reliability_and_parallel_download/parallel_download.py


# ── DownloadResult ────────────────────────────────────────────────────────────
=======
>>>>>>> Stashed changes:reliability_and_parallel_download/parallel_download.py
@dataclass
class DownloadResult:
    """
    Summary of a completed (or failed) download.
<<<<<<< Updated upstream:6.4_reliability_and_parallel_download/parallel_download.py

=======
>>>>>>> Stashed changes:reliability_and_parallel_download/parallel_download.py
    Attributes
    ----------
    success        : True if every chunk was fetched and the full-file hash matched.
    output_path    : Path to the reassembled file, or None if assembly failed.
    full_hash_ok   : True if SHA-256 of the reassembled file matches file_id.
    unavailable    : chunk indices that could not be fetched from any source.
    stats          : timing, throughput, retransmission counts.
    peer_map       : chunk_index → peer_id that served it (for demo logging).
    """
    success:      bool
    output_path:  Optional[Path]
    full_hash_ok: bool
    unavailable:  List[int]
    stats:        Dict
    peer_map:     Dict[int, int] = field(default_factory=dict)
<<<<<<< Updated upstream:6.4_reliability_and_parallel_download/parallel_download.py

=======
>>>>>>> Stashed changes:reliability_and_parallel_download/parallel_download.py
    def print_summary(self) -> None:
        """Pretty-print the download summary (shown in demo)."""
        print("\n" + "=" * 60)
        print(f"  Download {'SUCCESS ✓' if self.success else 'FAILED ✗'}")
        print(f"  Output   : {self.output_path}")
        print(f"  Hash OK  : {self.full_hash_ok}")
        if self.unavailable:
            print(f"  UNAVAILABLE chunks: {self.unavailable}")
        print(f"  Elapsed  : {self.stats.get('elapsed_s', 0):.2f} s")
        print(f"  Throughput: {self.stats.get('throughput_mbps', 0):.3f} MB/s")
        print(f"  Retransmissions: {self.stats.get('total_retransmissions', 0)}")
        if self.peer_map:
            print("  Chunk sources:")
            for cidx in sorted(self.peer_map):
                print(f"    chunk[{cidx:3d}] ← peer {self.peer_map[cidx]}")
        print("=" * 60 + "\n")
<<<<<<< Updated upstream:6.4_reliability_and_parallel_download/parallel_download.py


# ── DownloadScheduler ─────────────────────────────────────────────────────────
class DownloadScheduler:
    """
    Parallel chunk-download scheduler (§6.4).

=======
class DownloadScheduler:
    """
    Parallel chunk-download scheduler (§6.4).
>>>>>>> Stashed changes:reliability_and_parallel_download/parallel_download.py
    Satisfies all §6.4 requirements:
    ─ Uses a bounded thread pool so chunks are fetched concurrently.
    ─ Sends at least 2 chunks to at least 2 different peers simultaneously.
    ─ Verifies every chunk hash before accepting it.
    ─ On source failure, reschedules only the failed chunk on a surviving replica.
    ─ Never re-downloads a chunk that is already verified in local_store.
    ─ Reports unavailable chunks (both replicas gone) without hanging.
    ─ Assembles the file in chunk-index order and verifies the full-file SHA-256.
<<<<<<< Updated upstream:6.4_reliability_and_parallel_download/parallel_download.py

=======
>>>>>>> Stashed changes:reliability_and_parallel_download/parallel_download.py
    Parameters
    ----------
    manifest       : FileManifest with replicas field populated (by §6.3).
    sim_peers      : dict[peer_id → SimulatedPeer] – the simulated network.
                     In real integration, replace with Shammas's send/receive.
    local_store    : PeerStore – where downloaded chunks are written.
    output_dir     : directory to write the reassembled file.
    max_workers    : size of the thread pool (default MAX_WORKERS).
    """
<<<<<<< Updated upstream:6.4_reliability_and_parallel_download/parallel_download.py

    def __init__(
        self,
        manifest:    FileManifest,
        sim_peers:   Dict[int, "SimulatedPeer"],
=======
    def __init__(
        self,
        manifest:    FileManifest,
        sim_peers:   Dict[int, object],
>>>>>>> Stashed changes:reliability_and_parallel_download/parallel_download.py
        local_store: PeerStore,
        output_dir:  Path,
        max_workers: int = MAX_WORKERS,
    ) -> None:
        self._manifest    = manifest
        self._sim_peers   = sim_peers
        self._store       = local_store
        self._output_dir  = Path(output_dir)
        self._max_workers = max_workers
        self._transfer_id = _make_transfer_id()
        self._tmp_dir     = Path(tempfile.mkdtemp(prefix="dl_tmp_"))
<<<<<<< Updated upstream:6.4_reliability_and_parallel_download/parallel_download.py

    # ── Main entry point ──────────────────────────────────────────────────────
    def download(self) -> DownloadResult:
        """
        Execute the full parallel download and return a DownloadResult.

=======
    def download(self) -> DownloadResult:
        """
        Execute the full parallel download and return a DownloadResult.
>>>>>>> Stashed changes:reliability_and_parallel_download/parallel_download.py
        Steps:
          1. Build a worker for each chunk (sources = replica holders).
          2. Submit all workers to the thread pool.
          3. Collect results; on failure, reschedule on alternate replicas.
          4. Assemble verified chunks in order; verify full-file SHA-256.
          5. Report progress per chunk (which peer served which chunk).
        """
        m = self._manifest
        t0 = time.monotonic()
<<<<<<< Updated upstream:6.4_reliability_and_parallel_download/parallel_download.py

=======
>>>>>>> Stashed changes:reliability_and_parallel_download/parallel_download.py
        log.info(
            "[Scheduler] Starting download: file=%s  chunks=%d  transfer_id=%08x",
            m.file_id[:16], m.chunk_count, self._transfer_id,
        )
<<<<<<< Updated upstream:6.4_reliability_and_parallel_download/parallel_download.py

        peer_map:    Dict[int, int]   = {}   # chunk_index → serving peer_id
        unavailable: List[int]        = []
        total_retx:  int              = 0

        # Build initial work queue: (chunk_index, [primary, secondary])
        # The replica list comes from manifest.replicas (set by §6.3).
=======
        peer_map:    Dict[int, int]   = {}                                  
        unavailable: List[int]        = []
        total_retx:  int              = 0
>>>>>>> Stashed changes:reliability_and_parallel_download/parallel_download.py
        work: List[Tuple[int, List[SimulatedPeer]]] = []
        for idx in range(m.chunk_count):
            replicas = m.replicas[idx] if m.replicas else []
            sources  = self._resolve_sources(replicas)
            work.append((idx, sources))
<<<<<<< Updated upstream:6.4_reliability_and_parallel_download/parallel_download.py

        # Submit to thread pool
=======
>>>>>>> Stashed changes:reliability_and_parallel_download/parallel_download.py
        future_to_chunk: Dict[Future, int] = {}
        with ThreadPoolExecutor(max_workers=self._max_workers) as pool:
            for chunk_idx, sources in work:
                if not sources:
                    log.error("[Scheduler] chunk %d has no reachable sources", chunk_idx)
                    unavailable.append(chunk_idx)
                    continue
<<<<<<< Updated upstream:6.4_reliability_and_parallel_download/parallel_download.py

=======
>>>>>>> Stashed changes:reliability_and_parallel_download/parallel_download.py
                worker = ChunkWorker(
                    chunk_index   = chunk_idx,
                    file_id       = m.file_id,
                    expected_hash = m.chunk_hashes[chunk_idx],
                    sources       = sources,
                    local_store   = self._store,
                    transfer_id   = self._transfer_id,
                    tmp_dir       = self._tmp_dir,
                )
                f = pool.submit(worker.run)
                future_to_chunk[f] = chunk_idx
<<<<<<< Updated upstream:6.4_reliability_and_parallel_download/parallel_download.py

            # Collect results as they complete
=======
>>>>>>> Stashed changes:reliability_and_parallel_download/parallel_download.py
            for future in as_completed(future_to_chunk):
                chunk_idx = future_to_chunk[future]
                try:
                    result: ChunkResult = future.result()
                except Exception as exc:
                    log.error("[Scheduler] chunk %d future raised: %s", chunk_idx, exc)
                    unavailable.append(chunk_idx)
                    continue
<<<<<<< Updated upstream:6.4_reliability_and_parallel_download/parallel_download.py

                total_retx += result.retransmissions

=======
                total_retx += result.retransmissions
>>>>>>> Stashed changes:reliability_and_parallel_download/parallel_download.py
                if result.success:
                    if result.source_peer_id is not None:
                        peer_map[chunk_idx] = result.source_peer_id
                    log.info(
                        "[Scheduler] ✓ chunk %d  peer=%s",
                        chunk_idx,
                        result.source_peer_id if result.source_peer_id else "local",
                    )
                else:
                    log.error("[Scheduler] ✗ chunk %d unavailable", chunk_idx)
                    unavailable.append(chunk_idx)
<<<<<<< Updated upstream:6.4_reliability_and_parallel_download/parallel_download.py

        elapsed = time.monotonic() - t0

        # ── Multi-source concurrency evidence ─────────────────────────────────
        # §6.4: "logs show concurrent requests to 2+ peers"
=======
        elapsed = time.monotonic() - t0
>>>>>>> Stashed changes:reliability_and_parallel_download/parallel_download.py
        serving_peers = set(peer_map.values())
        log.info(
            "[Scheduler] Chunks served by %d distinct peer(s): %s",
            len(serving_peers), sorted(serving_peers),
        )
        if len(serving_peers) < 2 and m.chunk_count > 1:
            log.warning(
                "[Scheduler] WARNING: only 1 peer served all chunks. "
                "Ensure ≥4 peers for proper parallel distribution."
            )
<<<<<<< Updated upstream:6.4_reliability_and_parallel_download/parallel_download.py

        # ── Assemble file ────────────────────────────────────────────────────
        output_path, full_hash_ok = self._assemble(unavailable)

        total_bytes = m.total_bytes
        throughput  = (total_bytes / elapsed / 1_048_576) if elapsed > 0 else 0.0

=======
        output_path, full_hash_ok = self._assemble(unavailable)
        total_bytes = m.total_bytes
        throughput  = (total_bytes / elapsed / 1_048_576) if elapsed > 0 else 0.0
>>>>>>> Stashed changes:reliability_and_parallel_download/parallel_download.py
        stats = {
            "elapsed_s":            round(elapsed, 3),
            "throughput_mbps":      round(throughput, 4),
            "total_retransmissions": total_retx,
            "chunks_ok":            m.chunk_count - len(unavailable),
            "chunks_unavailable":   len(unavailable),
            "distinct_sources":     len(serving_peers),
        }
<<<<<<< Updated upstream:6.4_reliability_and_parallel_download/parallel_download.py

=======
>>>>>>> Stashed changes:reliability_and_parallel_download/parallel_download.py
        result = DownloadResult(
            success      = (len(unavailable) == 0 and full_hash_ok),
            output_path  = output_path,
            full_hash_ok = full_hash_ok,
            unavailable  = sorted(unavailable),
            stats        = stats,
            peer_map     = peer_map,
        )
<<<<<<< Updated upstream:6.4_reliability_and_parallel_download/parallel_download.py

        # Clean up temp dir
        shutil.rmtree(self._tmp_dir, ignore_errors=True)

        return result

    # ── Internal helpers ──────────────────────────────────────────────────────
=======
        shutil.rmtree(self._tmp_dir, ignore_errors=True)
        return result
>>>>>>> Stashed changes:reliability_and_parallel_download/parallel_download.py
    def _resolve_sources(
        self, replicas: List[dict]
    ) -> List[SimulatedPeer]:
        """
        Map replica peer dicts to live SimulatedPeer objects.
<<<<<<< Updated upstream:6.4_reliability_and_parallel_download/parallel_download.py

=======
>>>>>>> Stashed changes:reliability_and_parallel_download/parallel_download.py
        A peer that is not in self._sim_peers (e.g., it was killed) is simply
        omitted.  The caller gets an empty list if all replicas are gone.
        """
        sources: List[SimulatedPeer] = []
        for peer_dict in replicas:
            pid = peer_dict.get("peer_id")
            if pid in self._sim_peers:
                sources.append(self._sim_peers[pid])
        return sources
<<<<<<< Updated upstream:6.4_reliability_and_parallel_download/parallel_download.py

=======
>>>>>>> Stashed changes:reliability_and_parallel_download/parallel_download.py
    def _assemble(
        self, unavailable: List[int]
    ) -> Tuple[Optional[Path], bool]:
        """
        Concatenate all verified chunks from local_store in chunk-index order,
        write to output_dir/<filename>, and verify the full-file SHA-256.
<<<<<<< Updated upstream:6.4_reliability_and_parallel_download/parallel_download.py

=======
>>>>>>> Stashed changes:reliability_and_parallel_download/parallel_download.py
        Returns (output_path, hash_ok).
        """
        m = self._manifest
        if unavailable:
            log.error(
                "[Scheduler] Cannot assemble: %d chunk(s) unavailable: %s",
                len(unavailable), unavailable,
            )
            return None, False
<<<<<<< Updated upstream:6.4_reliability_and_parallel_download/parallel_download.py

        self._output_dir.mkdir(parents=True, exist_ok=True)
        out_path = self._output_dir / m.filename

=======
        self._output_dir.mkdir(parents=True, exist_ok=True)
        out_path = self._output_dir / Path(m.filename).name
>>>>>>> Stashed changes:reliability_and_parallel_download/parallel_download.py
        hasher = hashlib.sha256()
        try:
            with open(out_path, "wb") as out_fh:
                for idx in range(m.chunk_count):
                    chunk_data = self._store.load_chunk(m.file_id, idx)
                    out_fh.write(chunk_data)
                    hasher.update(chunk_data)
        except (FileNotFoundError, OSError) as exc:
            log.error("[Scheduler] Assembly I/O error: %s", exc)
            return None, False
<<<<<<< Updated upstream:6.4_reliability_and_parallel_download/parallel_download.py

=======
>>>>>>> Stashed changes:reliability_and_parallel_download/parallel_download.py
        actual_hash = hasher.hexdigest()
        ok = (actual_hash == m.file_id)
        if ok:
            log.info(
                "[Scheduler] Full-file SHA-256 ✓  %s → %s",
                m.file_id[:16], out_path,
            )
        else:
            log.error(
                "[Scheduler] Full-file SHA-256 MISMATCH  expected=%s  got=%s",
                m.file_id[:16], actual_hash[:16],
            )
        return out_path, ok
<<<<<<< Updated upstream:6.4_reliability_and_parallel_download/parallel_download.py


# ── CLI smoke-test ────────────────────────────────────────────────────────────
if __name__ == "__main__":
    import math

    sys.path.insert(0, str(Path(__file__).parent.parent / "6.1_chunking_and_metadata"))
    sys.path.insert(0, str(Path(__file__).parent.parent / "6.2_storage_on_each_peer"))
    sys.path.insert(0, str(Path(__file__).parent.parent / "6.3_replica_placement"))

    from chunking_metadata import split_file, iter_chunks, CHUNK_SIZE
    from peer_storage import PeerStore
    from replica_placement import ReplicaPlanner

    print("=" * 60)
    print("  §6.4 Parallel Download – smoke test")
    print("=" * 60)

    # ── 1. Create a 3 MiB random test file ───────────────────────────────────
    tmp_file = Path(tempfile.mktemp(suffix=".bin"))
    tmp_file.write_bytes(bytes(random.getrandbits(8) for _ in range(3 * 1024 * 1024)))
    print(f"\n[6.4] Test file  : {tmp_file}  ({tmp_file.stat().st_size:,} bytes)")

    # ── 2. Chunk and build manifest ───────────────────────────────────────────
    manifest = split_file(tmp_file)
    print(f"[6.4] file_id    : {manifest.file_id[:16]}…")
    print(f"[6.4] chunk_count: {manifest.chunk_count}")

    # ── 3. Set up 4 simulated peers with individual stores ───────────────────
=======
if __name__ == "__main__":
    import math
    from chunking_and_metadata import split_file, iter_chunks, CHUNK_SIZE
    from storage_on_each_peer import PeerStore
    from replica_placement import ReplicaPlanner
    print("=" * 60)
    print("  §6.4 Parallel Download – smoke test")
    print("=" * 60)
    tmp_file = Path(tempfile.mktemp(suffix=".bin"))
    tmp_file.write_bytes(bytes(random.getrandbits(8) for _ in range(3 * 1024 * 1024)))
    print(f"\n[6.4] Test file  : {tmp_file}  ({tmp_file.stat().st_size:,} bytes)")
    manifest = split_file(tmp_file)
    print(f"[6.4] file_id    : {manifest.file_id[:16]}…")
    print(f"[6.4] chunk_count: {manifest.chunk_count}")
>>>>>>> Stashed changes:reliability_and_parallel_download/parallel_download.py
    base_tmp = Path(tempfile.mkdtemp(prefix="peer_stores_"))
    peers_dicts = [
        {"peer_id": i + 1, "addr": "127.0.0.1", "port": 5000 + i + 1}
        for i in range(4)
    ]
<<<<<<< Updated upstream:6.4_reliability_and_parallel_download/parallel_download.py

    peer_stores:   Dict[int, PeerStore]      = {}
    sim_peers:     Dict[int, SimulatedPeer]  = {}

=======
    peer_stores:   Dict[int, PeerStore]      = {}
    sim_peers:     Dict[int, SimulatedPeer]  = {}
>>>>>>> Stashed changes:reliability_and_parallel_download/parallel_download.py
    for pd in peers_dicts:
        pid   = pd["peer_id"]
        store = PeerStore(base_tmp / f"peer_{pid}")
        peer_stores[pid] = store
        sim_peers[pid]   = SimulatedPeer(peer_id=pid, store=store)
<<<<<<< Updated upstream:6.4_reliability_and_parallel_download/parallel_download.py

    # ── 4. Assign replicas using §6.3 placement ───────────────────────────────
=======
>>>>>>> Stashed changes:reliability_and_parallel_download/parallel_download.py
    planner = ReplicaPlanner(peers_dicts)
    planner.update_manifest(manifest)
    print(f"[6.4] Replica assignment (first 5 chunks):")
    for i in range(min(5, manifest.chunk_count)):
        holders = manifest.replicas[i]
        print(f"       chunk[{i}] → peers {[h['peer_id'] for h in holders]}")
<<<<<<< Updated upstream:6.4_reliability_and_parallel_download/parallel_download.py

    # ── 5. Distribute chunks to holder stores ─────────────────────────────────
=======
>>>>>>> Stashed changes:reliability_and_parallel_download/parallel_download.py
    for chunk_idx, chunk_data in iter_chunks(tmp_file, CHUNK_SIZE):
        holders = manifest.replicas[chunk_idx]
        for holder in holders:
            pid = holder["peer_id"]
            peer_stores[pid].store_chunk(
                file_id       = manifest.file_id,
                chunk_index   = chunk_idx,
                data          = chunk_data,
                expected_hash = manifest.chunk_hashes[chunk_idx],
            )
            peer_stores[pid].store_manifest(manifest)
    print(f"[6.4] Chunks distributed to 4 peer stores ✓")
<<<<<<< Updated upstream:6.4_reliability_and_parallel_download/parallel_download.py

    # ── 6. Download to a fresh local store (simulates a 5th peer or requester)
    download_store_dir = base_tmp / "downloader"
    local_store = PeerStore(download_store_dir)
    output_dir  = base_tmp / "output"

=======
    download_store_dir = base_tmp / "downloader"
    local_store = PeerStore(download_store_dir)
    output_dir  = base_tmp / "output"
>>>>>>> Stashed changes:reliability_and_parallel_download/parallel_download.py
    scheduler = DownloadScheduler(
        manifest    = manifest,
        sim_peers   = sim_peers,
        local_store = local_store,
        output_dir  = output_dir,
    )
    result = scheduler.download()
    result.print_summary()
<<<<<<< Updated upstream:6.4_reliability_and_parallel_download/parallel_download.py

    assert result.success,      "Download should succeed"
    assert result.full_hash_ok, "Full-file SHA-256 should match"
    assert len(result.unavailable) == 0, "No chunks should be unavailable"
    assert len(set(result.peer_map.values())) >= 2, \
        "Chunks should come from ≥2 distinct peers"
    print("[6.4] ✓ Parallel download from ≥2 peers confirmed")

    # ── 7. Failover test: kill peer 1 mid-download ───────────────────────────
    print("\n[6.4] Failover test: killing peer 1 before download …")
    sim_peers[1].kill()

=======
    assert result.success,      "Download should succeed"
    assert result.full_hash_ok, "Full-file SHA-256 should match"
    assert len(result.unavailable) == 0, "No chunks should be unavailable"
    assert len(set(result.peer_map.values())) >= 2,\
        "Chunks should come from ≥2 distinct peers"
    print("[6.4] ✓ Parallel download from ≥2 peers confirmed")
    print("\n[6.4] Failover test: killing peer 1 before download …")
    sim_peers[1].kill()
>>>>>>> Stashed changes:reliability_and_parallel_download/parallel_download.py
    local_store2 = PeerStore(base_tmp / "downloader2")
    scheduler2   = DownloadScheduler(
        manifest    = manifest,
        sim_peers   = sim_peers,
        local_store = local_store2,
        output_dir  = base_tmp / "output2",
    )
    result2 = scheduler2.download()
    result2.print_summary()
<<<<<<< Updated upstream:6.4_reliability_and_parallel_download/parallel_download.py

    assert result2.success,      "Download should still succeed after peer 1 killed"
    assert result2.full_hash_ok, "Full-file SHA-256 should still match after failover"
    assert 1 not in result2.peer_map.values(), \
        "Dead peer 1 should not appear in peer_map"
    print("[6.4] ✓ Failover to surviving replica confirmed")

    # ── 8. Packet-loss test (10%) ─────────────────────────────────────────────
    print("\n[6.4] Packet-loss test: 10% loss on all peers …")
    for sp in sim_peers.values():
        sp._loss_rate = 0.10

    local_store3 = PeerStore(base_tmp / "downloader3")
    scheduler3   = DownloadScheduler(
        manifest    = manifest,
        sim_peers   = sim_peers,
        local_store = local_store3,
        output_dir  = base_tmp / "output3",
    )
    result3 = scheduler3.download()
    result3.print_summary()

    assert result3.success,      "Download should complete despite 10% packet loss"
    assert result3.full_hash_ok, "SHA-256 should match despite 10% packet loss"
    print("[6.4] ✓ Completed with 10% simulated packet loss")

    # ── Clean up ──────────────────────────────────────────────────────────────
    tmp_file.unlink()
    shutil.rmtree(base_tmp)
    print("\n[6.4] All checks passed ✓")
=======
    assert result2.success,      "Download should still succeed after peer 1 killed"
    assert result2.full_hash_ok, "Full-file SHA-256 should still match after failover"
    assert 1 not in result2.peer_map.values(),\
        "Dead peer 1 should not appear in peer_map"
    print("[6.4] ✓ Failover to surviving replica confirmed")
    print("\n[6.4] Packet-loss benchmark")
    for loss_rate in (0.0, 0.05, 0.10):
        measurements = []
        for run in range(3):
            for sp in sim_peers.values():
                sp._loss_rate = loss_rate
            local_store = PeerStore(
                base_tmp / f"benchmark_{int(loss_rate * 100)}_{run}"
            )
            scheduler = DownloadScheduler(
                manifest=manifest,
                sim_peers=sim_peers,
                local_store=local_store,
                output_dir=base_tmp / f"benchmark_output_{int(loss_rate * 100)}_{run}",
            )
            result = scheduler.download()
            assert result.success and result.full_hash_ok, (
                f"Benchmark failed at {loss_rate * 100:.0f}% loss, run {run + 1}"
            )
            measurements.append(result.stats)
        avg_time = sum(x["elapsed_s"] for x in measurements) / 3
        avg_throughput = sum(x["throughput_mbps"] for x in measurements) / 3
        avg_retransmissions = sum(
            x["total_retransmissions"] for x in measurements
        ) / 3
        print(
            f"Loss: {loss_rate * 100:>4.0f}% | "
            f"Avg time: {avg_time:.3f}s | "
            f"Avg throughput: {avg_throughput:.4f} MB/s | "
            f"Avg retransmissions: {avg_retransmissions:.2f}"
        )
    tmp_file.unlink()
    shutil.rmtree(base_tmp)
    print("\n[6.4] All checks passed")
>>>>>>> Stashed changes:reliability_and_parallel_download/parallel_download.py
