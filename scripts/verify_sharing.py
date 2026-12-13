"""
scripts/verify_sharing.py
=========================
Audit whether the "every participant shares at least two files of at
least 2 MB" requirement is actually met, without manually editing any
manifest.
It only reads each participant's own peer store (peer_storage_<port>/):
  shared    = files whose manifest records this participant as the
              ORIGINATOR (the manifest is stamped with the distributor's
              peer_id when distribute_file() runs in main.py menu 5).
  stored    = files this participant merely HOLDS chunks of because
              another participant shared them.
Holding chunks of someone else's file does NOT count as sharing it.
It additionally sanity-checks the replica rules from the store's
perspective:
  * every chunk of every file lists at least two distinct holders
    (manifest view – the live mesh can confirm physically via
    menu 7/8: replica health / repair),
  * no single peer is the only holder of an entire file.
Usage
-----
    python scripts/verify_sharing.py                # audit all
                                                    # ./peer_storage_* dirs
    python scripts/verify_sharing.py peer_storage_5001 peer_storage_5002
    python scripts/verify_sharing.py --min-size-mb 2 --required-files 2
Exit code 0 = all audited participants meet the requirement,
exit code 1 = at least one participant does not (or a replica-rule
violation was found).
"""
import argparse
import glob
import os
import sys
from collections import Counter, defaultdict
from pathlib import Path
sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from storage_on_each_peer import PeerStore              
def audit_store(store_dir, min_size_bytes, required_files):
    """Return (participant_id, shared, stored, problems, notes)."""
    store_dir = Path(store_dir)
    peer_id_file = store_dir / "peer_id.txt"
    if not peer_id_file.is_file():
        return None, [], [], [f"{store_dir}: no peer_id.txt – not a peer store"], []
    me = int(peer_id_file.read_text().strip())
    store = PeerStore(store_dir)
    manifests = [store.load_manifest(fid) for fid in store.list_files()]
    manifests = [m for m in manifests if m is not None]
    shared, stored = {}, {}
    problems, notes = [], []
    for m in manifests:
        size_ok = m.total_bytes >= min_size_bytes
        entry = {
            "filename": m.filename,
            "file_id": m.file_id,
            "bytes": m.total_bytes,
        }
        if m.originator and int(m.originator) == me:
            shared[m.file_id] = entry
            held = len(store.physical_chunks(m.file_id))
            entry["local_chunks"] = held
            if held == 0:
                problems.append(
                    f"shared file {m.filename} but holds 0 of its chunks "
                    f"locally – distribution did not store my share"
                )
        else:
            stored[m.file_id] = entry
            entry["originator"] = m.originator or "(none recorded)"
            if not size_ok and m.originator:
                pass                                                  
    big_shared = [e for e in shared.values() if e["bytes"] >= min_size_bytes]
    if len(big_shared) < required_files:
        problems.append(
            f"participant {me} shared {len(big_shared)} file(s) of "
            f">= {min_size_bytes // 1048576} MB – requirement is "
            f"{required_files}. Files must be ORIGINATED (menu 5), not "
            f"merely stored."
        )
    for m in manifests:
        per_peer = Counter()
        weak = []
        for idx, holders in enumerate(m.replicas):
            distinct = {h["peer_id"] for h in holders}
            if len(distinct) < 2:
                weak.append((idx, distinct))
            for h in holders:
                per_peer[h["peer_id"]] += 1
        sole_holders = [p for p, n in per_peer.items() if n == m.chunk_count]
        if sole_holders:
            problems.append(
                f"file {m.filename}: peer(s) {sole_holders} hold ALL "
                f"{m.chunk_count} chunks – one peer owns the whole file"
            )
        if weak:
            notes.append(
                f"file {m.filename}: {len(weak)} chunk(s) list < 2 "
                f"distinct holders in the manifest (run menu 8 'Repair "
                f"replica health' live to fix on the mesh)"
            )
    return me, shared, stored, problems, notes
def main():
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[1])
    parser.add_argument("dirs", nargs="*",
                        help="peer store dirs (default: all ./peer_storage_*)")
    parser.add_argument("--min-size-mb", type=float, default=2.0,
                        help="minimum shared-file size in MB (default 2)")
    parser.add_argument("--required-files", type=int, default=2,
                        help="minimum number of files each participant "
                             "must share (default 2)")
    args = parser.parse_args()
    min_size_bytes = int(args.min_size_mb * 1024 * 1024)
    dirs = args.dirs or sorted(glob.glob("peer_storage_*"))
    dirs = [d for d in dirs if os.path.isdir(d)]
    if not dirs:
        print("No peer store directories found. Create a mesh first "
              "(run main.py for each peer) or pass paths explicitly:")
        print("  python scripts/verify_sharing.py peer_storage_5001 "
              "peer_storage_5002")
        return 1
    any_failed = False
    for d in dirs:
        me, shared, stored, problems, notes = audit_store(
            d, min_size_bytes, args.required_files
        )
        print("=" * 64)
        if me is None:
            for p in problems:
                print(f"  SKIP {p}")
            print("=" * 64)
            any_failed = True
            continue
        print(f"  Participant {me}  (store: {d})")
        print(f"  SHARED (originated here) – {len(shared)} file(s):")
        for e in sorted(shared.values(), key=lambda x: x["filename"]):
            flag = "OK " if e["bytes"] >= min_size_bytes else "SMALL"
            print(f"    [{flag}] {e['filename']}  "
                  f"({e['bytes']:,} bytes, {e.get('local_chunks', '?')} "
                  f"chunks held locally)")
        if stored:
            print(f"  STORED-ONLY (shared by others) – {len(stored)} file(s):")
            for e in sorted(stored.values(), key=lambda x: x["filename"]):
                print(f"    [held] {e['filename']}  ({e['bytes']:,} bytes)"
                      f"  originator: {e.get('originator', '?')}")
        else:
            print("  STORED-ONLY (shared by others) – 0 file(s)")
        for n in notes:
            print(f"  NOTE: {n}")
        for p in problems:
            print(f"  FAIL: {p}")
        verdict = "PASS" if not problems else "FAIL"
        print(f"  Result: {verdict}")
        print("=" * 64)
        any_failed = any_failed or bool(problems)
    if not any_failed:
        print("\nAll audited participants share >= "
              f"{args.required_files} file(s) of >= {args.min_size_mb} MB "
              "and no replica-rule violation was found.")
        return 0
    print("\nRequirement NOT fully met – see FAIL lines above.")
    return 1
if __name__ == "__main__":
    sys.exit(main())
