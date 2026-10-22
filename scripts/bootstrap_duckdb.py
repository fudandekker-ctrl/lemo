#!/usr/bin/env python3
"""Install a checksum-pinned official DuckDB release using only Python's standard library."""
import argparse
import concurrent.futures
import hashlib
import pathlib
import platform
import urllib.request
import zipfile
import tarfile

VERSION = "1.4.3"
SOURCE_SHA256 = "b6a2afd09d9cf07e50d5cd07077df7f7697b61cca2eb00754f5adf89a1ae6c64"
# Digests/sizes from the official v1.4.3 GitHub release asset metadata.
ARTIFACTS = {
    "osx-universal": ("efd0c2424589f0d5743ffdc0de22ce84b99bf307c330752f44277cffa3406e43", 34189615, "libduckdb.dylib"),
    "linux-amd64": ("3c7bb8d586d39ccce56442c3f6bafa97f53d7b6bb5405dac827442fcb31494aa", 36042490, "libduckdb.so"),
    "linux-arm64": ("2882ed153f620a7f185b232d13694d481db3458ad1e4c04a4775d97b60567b4a", 33288758, "libduckdb.so"),
}
ROOT = pathlib.Path(__file__).resolve().parents[1] / ".deps" / "duckdb"


def native_target(system=None, machine=None):
    system = system or platform.system()
    machine = (machine or platform.machine()).lower()
    if system == "Darwin" and machine in ("arm64", "x86_64"):
        return "osx-universal"
    if system == "Linux":
        return {"x86_64": "linux-amd64", "amd64": "linux-amd64",
                "aarch64": "linux-arm64", "arm64": "linux-arm64"}.get(machine)
    return None


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--target", choices=ARTIFACTS, help="artifact platform; defaults to host")
    parser.add_argument("--destination", type=pathlib.Path, help="installation/cache directory")
    parser.add_argument("--cpp", action="store_true", help="also install matching checksum-pinned C++ source headers")
    args = parser.parse_args()
    native = native_target()
    target = args.target or native
    if target is None:
        parser.error("unsupported host; supply a pinned --target and --destination for artifact preparation")
    if target != native and args.destination is None:
        parser.error("cross-platform preparation requires an explicit --destination")
    root = args.destination.resolve() if args.destination else ROOT
    if target != native and root == ROOT.resolve():
        parser.error("cross-platform artifacts cannot replace the default host dependency")
    sha256, size, library = ARTIFACTS[target]
    root.mkdir(parents=True, exist_ok=True)
    archive = root / f"libduckdb-{target}.zip"
    url = f"https://github.com/duckdb/duckdb/releases/download/v{VERSION}/{archive.name}"

    def verified():
        return archive.exists() and hashlib.sha256(archive.read_bytes()).hexdigest() == sha256

    if not verified():
        print(f"Downloading official DuckDB v{VERSION} (checksum pinned)", flush=True)
        with urllib.request.urlopen(urllib.request.Request(url, method="HEAD"), timeout=30) as response:
            direct = response.url
        parts = root / (archive.stem + "-parts")
        parts.mkdir(exist_ok=True)
        step = 1024 * 1024

        def download(index):
            start = index * step
            end = min(size, start + step) - 1
            path = parts / str(index)
            if path.exists() and path.stat().st_size == end - start + 1:
                return path
            for attempt in range(3):
                try:
                    request = urllib.request.Request(direct, headers={"Range": f"bytes={start}-{end}"})
                    with urllib.request.urlopen(request, timeout=90) as response:
                        data = response.read()
                        if response.status != 206 or response.headers.get("Content-Range") != f"bytes {start}-{end}/{size}":
                            raise RuntimeError("release server did not honor the requested range")
                    if len(data) != end - start + 1:
                        raise RuntimeError("truncated release download")
                    path.write_bytes(data)
                    return path
                except Exception:
                    if attempt == 2:
                        raise

        with concurrent.futures.ThreadPoolExecutor(max_workers=16) as pool:
            paths = list(pool.map(download, range((size + step - 1) // step)))
        partial = archive.with_suffix(".download")
        with partial.open("wb") as output:
            for path in paths:
                output.write(path.read_bytes())
        if hashlib.sha256(partial.read_bytes()).hexdigest() != sha256:
            partial.unlink()
            raise SystemExit("DuckDB checksum mismatch; remove the artifact parts directory before retrying")
        partial.replace(archive)
    with zipfile.ZipFile(archive) as source:
        for name in ("duckdb.h", library):
            (root / name).write_bytes(source.read(name))
    if args.cpp:
        source_archive = root / f"v{VERSION}-source.tar.gz"
        if not source_archive.exists() or hashlib.sha256(source_archive.read_bytes()).hexdigest() != SOURCE_SHA256:
            partial = source_archive.with_suffix(".download")
            with urllib.request.urlopen(f"https://codeload.github.com/duckdb/duckdb/tar.gz/refs/tags/v{VERSION}", timeout=90) as response:
                partial.write_bytes(response.read())
            if hashlib.sha256(partial.read_bytes()).hexdigest() != SOURCE_SHA256:
                partial.unlink()
                raise SystemExit("DuckDB C++ source checksum mismatch")
            partial.replace(source_archive)
        # Only regular headers under the pinned source prefix are installed.
        prefix = f"duckdb-{VERSION}/src/include/"
        with tarfile.open(source_archive) as source:
            for member in source:
                if not member.isfile() or not member.name.startswith(prefix):
                    continue
                relative = pathlib.PurePosixPath(member.name[len(prefix):])
                if relative.is_absolute() or ".." in relative.parts:
                    raise SystemExit("invalid DuckDB source path")
                target_header = root / "source" / "src" / "include" / relative
                target_header.parent.mkdir(parents=True, exist_ok=True)
                target_header.write_bytes(source.extractfile(member).read())
    print(f"DuckDB v{VERSION} verified and installed for {target} at {root}")


if __name__ == "__main__":
    main()
