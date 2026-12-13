"""
scripts/package_zip.py
======================
Build the final submission ZIP for the EC-330 CN project.
Excludes runtime artefacts (peer stores, logs, __pycache__, downloaded files,
test temp dirs) and any .docx files in docs/ that are working documents.
"""
import os
import shutil
import zipfile
from pathlib import Path
ROOT = Path(__file__).resolve().parent.parent
OUT = ROOT / "UDP-P2P-Mesh-submission.zip"
EXCLUDE_DIRS = {
    "__pycache__", ".git", ".vscode", ".idea",
    "peer_storage_5001", "peer_storage_5002", "peer_storage_5003",
    "peer_storage_5004", "peer_storage_5005",
}
EXCLUDE_DIR_PREFIXES = ("peer_storage_", "dl_tmp_", "peer_stores_",
                        "benchmark_", "real_udp_test_", "verify_")
EXCLUDE_EXT = {".pyc", ".pyo", ".log", ".tmp", ".bin", ".zip"}
EXCLUDE_FILES = {
    "docs/CN PROJ TESTING SS.docx",
    "docs/Abdullah_CN_P2P_Project_Handoff.docx",
    "docs/UDP-P2P-Mesh Abdullah's Project Breakdown & Task Plan.docx",
    "docs/project .docx",
}
def should_exclude(path: Path) -> bool:
    rel = path.relative_to(ROOT)
    if rel.name in EXCLUDE_DIRS:
        return True
    for prefix in EXCLUDE_DIR_PREFIXES:
        if rel.name.startswith(prefix):
            return True
    if rel.suffix in EXCLUDE_EXT:
        return True
    if str(rel) in EXCLUDE_FILES:
        return True
    for part in rel.parts:
        if part == "__pycache__":
            return True
    return False
def main():
    if OUT.exists():
        OUT.unlink()
    with zipfile.ZipFile(OUT, "w", compression=zipfile.ZIP_DEFLATED) as zf:
        for root, dirs, files in os.walk(ROOT):
            root_path = Path(root)
            dirs[:] = [d for d in dirs if not should_exclude(root_path / d)]
            for f in files:
                fp = root_path / f
                if should_exclude(fp):
                    continue
                arcname = fp.relative_to(ROOT)
                zf.write(fp, arcname)
    print(f"Created {OUT} ({OUT.stat().st_size:,} bytes)")
    with zipfile.ZipFile(OUT, "r") as zf:
        for info in sorted(zf.infolist(), key=lambda x: x.filename):
            print(f"  {info.filename}  ({info.file_size:,} bytes)")
if __name__ == "__main__":
    main()
