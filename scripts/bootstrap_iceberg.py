#!/usr/bin/env python3
"""Provision the isolated C++23 metadata build; never changes execution dependencies."""
import argparse
import hashlib
import os
import json
import platform
import zipfile
from pathlib import Path
import shutil
import subprocess
import tarfile
import urllib.request

REVISION = "62c5c2f81b1d31622e343890b4cd0ba7d2a9eca9"
SHA256 = "cc571f795cadcd28d047956cb6468a344b9b8bdcbd4ca5b39c0a5a9fdda63d68"
ROOT = Path(__file__).resolve().parents[1]


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--compiler", default=os.environ.get("CXX", "clang++"))
    parser.add_argument("--jobs", type=int, default=4)
    parser.add_argument("--configure-only", action="store_true")
    args = parser.parse_args()
    if args.jobs < 1:
        parser.error("--jobs must be positive")
    compiler = shutil.which(args.compiler)
    if compiler is None:
        parser.error("C++23 compiler not found: " + args.compiler)
    deps = ROOT / ".deps"
    deps.mkdir(exist_ok=True)
    archive = deps / "iceberg-cpp-source.tar.gz"
    if not archive.exists():
        temporary = archive.with_suffix(".download")
        try:
            with urllib.request.urlopen("https://codeload.github.com/apache/iceberg-cpp/tar.gz/" + REVISION, timeout=120) as response:
                with temporary.open("wb") as output:
                    shutil.copyfileobj(response, output)
            if hashlib.sha256(temporary.read_bytes()).hexdigest() != SHA256:
                raise RuntimeError("iceberg-cpp source checksum mismatch")
            temporary.replace(archive)
        finally:
            temporary.unlink(missing_ok=True)
    if hashlib.sha256(archive.read_bytes()).hexdigest() != SHA256:
        raise RuntimeError("iceberg-cpp source checksum mismatch")
    def download(name, url, checksum):
        destination = deps / name
        if not destination.exists():
            temporary = destination.with_suffix(".download")
            try:
                with urllib.request.urlopen(url, timeout=120) as response, temporary.open("wb") as output:
                    shutil.copyfileobj(response, output)
                if hashlib.sha256(temporary.read_bytes()).hexdigest() != checksum:
                    raise RuntimeError(name + " checksum mismatch")
                temporary.replace(destination)
            finally:
                temporary.unlink(missing_ok=True)
        if hashlib.sha256(destination.read_bytes()).hexdigest() != checksum:
            raise RuntimeError(name + " checksum mismatch")
        return destination
    download("avro-source.tar.gz", "https://codeload.github.com/apache/avro/tar.gz/3a207fa6e87c535b95eafca4cf5a6ef524d77df2",
             "058f3ba014be8cc4823b5e3e96a9309628a3f27548181bcea2a2f137ae67ddcd")
    wheels = json.loads((ROOT / "services/catalog/arrow-wheels.json").read_text())
    machine = platform.machine()
    if machine == "arm64" and platform.system() == "Linux": machine = "aarch64"
    key = platform.system() + "-" + machine
    if key not in wheels: raise RuntimeError("unsupported Arrow binary platform: " + key)
    wheel = wheels[key]
    wheel_path = download(wheel["filename"], wheel["url"], wheel["sha256"])
    arrow_root = deps / "arrow25"
    arrow_marker = arrow_root / ".cspark-wheel-sha256"
    if not arrow_marker.exists() or arrow_marker.read_text().strip() != wheel["sha256"]:
        arrow_root.mkdir(exist_ok=True)
        with zipfile.ZipFile(wheel_path) as bundle:
            for member in bundle.infolist():
                path = Path(member.filename)
                if path.is_absolute() or ".." in path.parts: raise RuntimeError("unsafe Arrow wheel path")
            bundle.extractall(arrow_root)
        arrow_marker.write_text(wheel["sha256"] + "\n")
    source = deps / "iceberg-pinned"
    marker = source / ".cspark-source-sha256"
    if source.exists() and not marker.exists():
        # An unmanaged tree may have local patches; never overwrite or adopt it.
        raise RuntimeError(f"unmanaged source directory: {source}; preserve it and choose a fresh .deps source directory")
    if marker.exists() and marker.read_text().strip() != SHA256:
        raise RuntimeError("existing iceberg-cpp tree belongs to a different source archive")
    if not source.exists():
        staging = deps / "iceberg-extract"
        staging.mkdir(exist_ok=False)
        try:
            with tarfile.open(archive) as bundle:
                for member in bundle.getmembers():
                    relative = Path(*Path(member.name).parts[1:])
                    if relative.is_absolute() or ".." in relative.parts or member.issym() or member.islnk():
                        raise RuntimeError("unsafe source archive member")
                    if not relative.parts:
                        continue
                    target = staging / relative
                    if member.isdir():
                        target.mkdir(parents=True, exist_ok=True)
                    elif member.isfile():
                        target.parent.mkdir(parents=True, exist_ok=True)
                        with bundle.extractfile(member) as input_file, target.open("wb") as output:
                            shutil.copyfileobj(input_file, output)
            (staging / ".cspark-source-sha256").write_text(SHA256 + "\n")
            staging.rename(source)
        finally:
            if staging.exists():
                shutil.rmtree(staging)
    build = deps / "metadata-build"
    subprocess.run(["cmake", "-S", str(ROOT / "services/catalog"), "-B", str(build), "-G", "Ninja",
                    "-DCMAKE_BUILD_TYPE=Release", "-DCMAKE_CXX_COMPILER=" + compiler], check=True)
    if not args.configure_only:
        subprocess.run(["cmake", "--build", str(build), "-j", str(args.jobs)], check=True)
    print(f"Pinned iceberg-cpp {REVISION}; metadata build: {build}")


if __name__ == "__main__":
    main()
