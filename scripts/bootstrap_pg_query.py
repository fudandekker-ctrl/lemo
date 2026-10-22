#!/usr/bin/env python3
"""Install the checksum-pinned PostgreSQL parser source and static library."""
import argparse
import hashlib
import os
from pathlib import Path
import shutil
import subprocess
import tarfile
import tempfile
import urllib.request

COMMIT = "1c1a32ed2f4c7799830d50bf4cb159222aafec48"
VERSION = "17-6.1.0"
SHA256 = "1315eb938e465e4675e2fe489f05140bd81180dfabd484c15d7ef6e14e9f9120"
URL = f"https://codeload.github.com/pganalyze/libpg_query/tar.gz/{COMMIT}"
ROOT = Path(__file__).resolve().parents[1] / ".deps" / "pg_query"


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--archive", type=Path, help="Use a previously downloaded pinned archive")
    args = parser.parse_args()
    ROOT.parent.mkdir(exist_ok=True)
    marker = ROOT / "cspark-source.sha256"
    if ROOT.exists():
        if not marker.is_file() or marker.read_text().strip() != SHA256:
            raise RuntimeError("Existing pg_query directory has a different or unknown source pin")
    else:
        with tempfile.TemporaryDirectory(dir=ROOT.parent) as temporary:
            archive = args.archive
            if archive is None:
                archive = Path(temporary) / "source.tar.gz"
                with urllib.request.urlopen(URL, timeout=60) as source, archive.open("wb") as output:
                    shutil.copyfileobj(source, output)
            digest = hashlib.sha256(archive.read_bytes()).hexdigest()
            if digest != SHA256:
                raise RuntimeError(f"libpg_query checksum mismatch: {digest}")
            prefix = f"libpg_query-{COMMIT}"
            with tarfile.open(archive) as source:
                for member in source.getmembers():
                    parts = Path(member.name).parts
                    if not parts or parts[0] != prefix or ".." in parts or not (member.isfile() or member.isdir()):
                        raise RuntimeError(f"Unexpected archive entry: {member.name}")
                source.extractall(temporary)
            extracted = Path(temporary) / prefix
            (extracted / marker.name).write_text(SHA256 + "\n")
            extracted.rename(ROOT)
    subprocess.run(["make", "-j", str(min(os.cpu_count() or 2, 8)), "build"], cwd=ROOT, check=True)
    print(f"libpg_query {VERSION} ({COMMIT}) ready at {ROOT}")


if __name__ == "__main__":
    main()
