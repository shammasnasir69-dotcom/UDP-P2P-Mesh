"""
scripts/make_test_files.py
==========================
Create the test files used by the live demonstration.
The project requires **every participant to share (originate) at least
two files of at least 2 MB**.  This script generates random files of
that size; run it once on the machine of every participant so each
participant distributes their own set through menu option 5 in main.py.
Usage
-----
    python scripts/make_test_files.py
    python scripts/make_test_files.py --count 2 --min-size-mb 2 --out demo_files --label alice
Options
-------
    --count        number of files to create            (default 2)
    --min-size-mb  minimum size of each file in MB      (default 2)
    --out          output directory                     (default demo_files)
    --label        label used in the file names         (default "peer")
The files are plain random bytes, so their SHA-256 (the file_id) is
different for every run – the meshes of two machines never mix up
whose file is whose.
After creating the files, in each peer's main.py menu:
    5. Distribute a file  ->  enter the full path of the file
Run this on every participant's peer, twice (once per file), so the
manifests are stamped with that participant as originator.  Then
verify with:
    python scripts/verify_sharing.py
"""
import argparse
import os
import secrets
from pathlib import Path
def main() -> None:
    parser = argparse.ArgumentParser(description="Create demo test files")
    parser.add_argument("--count", type=int, default=2,
                        help="number of files to create")
    parser.add_argument("--min-size-mb", type=float, default=2.0,
                        help="minimum size of each file in MB")
    parser.add_argument("--out", default="demo_files",
                        help="output directory")
    parser.add_argument("--label", default="peer",
                        help="label embedded in the file names")
    args = parser.parse_args()
    out_dir = Path(args.out)
    out_dir.mkdir(parents=True, exist_ok=True)
    size_bytes = int(args.min_size_mb * 1024 * 1024) + 64 * 1024
    print(f"Creating {args.count} file(s) of ~{size_bytes / 1048576:.2f} MB "
          f"each in {out_dir!s}/")
    for i in range(1, args.count + 1):
        path = out_dir / f"{args.label}_file_{i}.bin"
        with open(path, "wb") as fh:
            block = secrets.token_bytes(1024 * 1024)
            written = 0
            while written < size_bytes:
                chunk = block[: min(len(block), size_bytes - written)]
                fh.write(chunk)
                written += len(chunk)
        actual = path.stat().st_size
        print(f"  {path}  ({actual:,} bytes)")
        if actual < int(args.min_size_mb * 1024 * 1024):
            raise SystemExit(f"{path} is smaller than the required "
                             f"{args.min_size_mb} MB")
    print("\nNext: in each peer's main.py menu, distribute these files "
          "with option 5 (one at a time, from every participant).")
    print("Then run:  python scripts/verify_sharing.py")
if __name__ == "__main__":
    main()
