#!/usr/bin/env python3
"""Install a checksum-pinned official DuckDB release using only Python's standard library."""
import argparse
import concurrent.futures
import hashlib
import pathlib
import platform
import urllib.request
import tarfile
import shutil
from repository_downloads import copy_archive

VERSION = "2.0.0"
YYJSON_HEADER = f"duckdb-{VERSION}/third_party/yyjson/include/yyjson.hpp"
SOURCE_SHA256 = "7e89053255046bfb26afbd7f524a2fb84df7dbef496aa911ea35e4a1182fdc00"
# Digests/sizes from the official v2.0.0 GitHub release asset metadata.
ARTIFACTS = {
    "osx-universal": ("14cd63180614cfd961f7959146ecd9087527ff20b67311efdc3fa1c29c18204d", 40361654, "libduckdb.dylib"),
    "linux-amd64": ("993ad89e7dfca66cd6da994c2cad090c2fc160ddf9f550498a098ab4bb13cfb1", 27841656, "libduckdb.so"),
    "linux-arm64": ("c60eecf91143ca6bbac55c4f4d40dc22520488b0ac257c86e0fe9a2b451cf2b7", 25735927, "libduckdb.so"),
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
    parser.add_argument("--request-cancellation", action="store_true", help="build pinned request-cancellable DuckDB/httpfs")
    parser.add_argument("--jobs", type=int, default=4)
    parser.add_argument("--cpp", action="store_true", help="also install matching checksum-pinned C++ source headers")
    parser.add_argument('--parquet-diagnostics', action='store_true', help='Build the pinned source with timing-only Parquet instrumentation')
    parser.add_argument('--source-root', type=pathlib.Path, help='Read-only official archive cache for diagnostic preparation')
    args = parser.parse_args()
    if args.request_cancellation and args.parquet_diagnostics:
        parser.error("cancellation and diagnostic builds require separate destinations")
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
    if args.request_cancellation:
        if not args.cpp or target != native or args.jobs < 1:
            raise SystemExit("request cancellation build requires native --cpp and positive jobs")
        from bootstrap_duckdb_cancel import verified as cancellation_verified
        if cancellation_verified(pathlib.Path(__file__).resolve().parents[1], root, library):
            print(f"DuckDB v{VERSION} request cancellation build verified at {root}")
            return
    if args.parquet_diagnostics:
        if target != native or not args.cpp or args.jobs < 1:
            parser.error('diagnostic preparation requires native --cpp and positive --jobs')
        from duckdb_parquet_diagnostics import verify, build
        if verify(root, library):
            return
        if (root / 'parquet-diagnostics.json').exists():
            raise RuntimeError('Existing diagnostic dependency failed verification; preserve it and use a fresh destination')
        if args.source_root:
            if args.source_root.resolve() == root:
                parser.error('diagnostic destination must differ from the read-only archive source')
            for name in (f'duckdb-shared-libs-{target}.tar.gz', f'v{VERSION}-source.tar.gz'):
                destination = root / name
                if not destination.exists():
                    shutil.copyfile(args.source_root / name, destination)
    archive = root / f"duckdb-shared-libs-{target}.tar.gz"
    url = f"https://github.com/duckdb/duckdb/releases/download/v{VERSION}/{archive.name}"

    def verified():
        return archive.exists() and hashlib.sha256(archive.read_bytes()).hexdigest() == sha256

    if not verified():
        copy_archive(pathlib.Path(__file__).resolve().parents[1], archive.name, sha256, archive)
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
    with tarfile.open(archive) as source:
        for name in ("duckdb.h", library):
            matches = [member for member in source if member.isfile() and pathlib.PurePosixPath(member.name).name == name]
            if len(matches) != 1:
                raise SystemExit(f"release archive must contain exactly one {name}")
            (root / name).write_bytes(source.extractfile(matches[0]).read())
    if args.cpp:
        source_archive = root / f"v{VERSION}-source.tar.gz"
        if not source_archive.exists() or hashlib.sha256(source_archive.read_bytes()).hexdigest() != SOURCE_SHA256:
            copy_archive(pathlib.Path(__file__).resolve().parents[1], source_archive.name, SOURCE_SHA256, source_archive)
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
                if not member.isfile():
                    continue
                if member.name.startswith(prefix):
                    relative = pathlib.PurePosixPath(member.name[len(prefix):])
                    if relative.is_absolute() or ".." in relative.parts:
                        raise SystemExit("invalid DuckDB source path")
                    target_header = root / "source" / "src" / "include" / relative
                elif member.name in (
                    f"duckdb-{VERSION}/extension/core_functions/include/core_functions/scalar/generic_functions.hpp",
                    f"duckdb-{VERSION}/extension/core_functions/include/core_functions/aggregate/distributive_functions.hpp",
                    f"duckdb-{VERSION}/extension/json/include/json_functions.hpp",
                    f"duckdb-{VERSION}/extension/json/include/json_common.hpp",
                    f"duckdb-{VERSION}/third_party/yyjson/include/yyjson.hpp",
                    f"duckdb-{VERSION}/third_party/yyjson/include/yyjson_memory.hpp",
                ):
                    # Exact pinned declaration shared by fresh/direct installs
                    # and immutable SDK kits; never synthesize exported ABI.
                    target_header = root / "source" / pathlib.PurePosixPath(member.name).relative_to(f"duckdb-{VERSION}")
                else:
                    continue
                target_header.parent.mkdir(parents=True, exist_ok=True)
                target_header.write_bytes(source.extractfile(member).read())
        with tarfile.open(source_archive) as source:
            header = source.extractfile(YYJSON_HEADER).read()
        target_header = root / "source/src/include/duckdb/third_party/yyjson.hpp"
        target_header.parent.mkdir(parents=True, exist_ok=True)
        target_header.write_bytes(header)
    if args.request_cancellation:
        from bootstrap_duckdb_cancel import prepare
        prepare(pathlib.Path(__file__).resolve().parents[1], root, library, args.jobs)
    if args.parquet_diagnostics:
        build(root, library, args.jobs)
    print(f"DuckDB v{VERSION} verified and installed for {target} at {root}")


if __name__ == "__main__":
    main()
