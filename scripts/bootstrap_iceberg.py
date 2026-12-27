#!/usr/bin/env python3
"""Provision the isolated C++23 metadata build; never changes execution dependencies."""
import argparse
import hashlib
import os
import json
import platform
import posixpath
import zipfile
from pathlib import Path, PurePosixPath
import shutil
import subprocess
import tarfile
import urllib.request
from repository_downloads import copy_archive

from bootstrap_provenance import fingerprint, verify_receipt, write_receipt

REVISION = "62c5c2f81b1d31622e343890b4cd0ba7d2a9eca9"
SHA256 = "cc571f795cadcd28d047956cb6468a344b9b8bdcbd4ca5b39c0a5a9fdda63d68"
ROOT = Path(__file__).resolve().parents[1]


def extract_source(archive, staging, prefix):
    """Materialize internal regular-file links; never create filesystem links."""
    with tarfile.open(archive) as bundle:
        for member in bundle.getmembers():
            name = PurePosixPath(member.name)
            if name.is_absolute() or '..' in name.parts or not name.parts or name.parts[0] != prefix:
                raise RuntimeError('unsafe source archive member')
            relative = Path(*name.parts[1:])
            if len(name.parts) == 1:
                continue
            target = staging / relative
            if member.isdir():
                target.mkdir(parents=True, exist_ok=True)
                continue
            source = member
            if member.issym() or member.islnk():
                link = PurePosixPath(member.linkname)
                if link.is_absolute():
                    raise RuntimeError('unsafe source archive link')
                resolved = PurePosixPath(posixpath.normpath(str(name.parent / link) if member.issym() else str(link)))
                if not resolved.parts or resolved.parts[0] != prefix or '..' in resolved.parts:
                    raise RuntimeError('unsafe source archive link')
                source = bundle.getmember(str(resolved))
            if not source.isfile():
                raise RuntimeError('source archive link must refer directly to a regular file')
            target.parent.mkdir(parents=True, exist_ok=True)
            with bundle.extractfile(source) as input_file, target.open('wb') as output:
                shutil.copyfileobj(input_file, output)


PATCHES = ('iceberg_gc_patch', 'iceberg_partition_patch', 'iceberg_toolchain_patch')
PATCH_SOURCES = [f'modules/catalog/service/{name}.py' for name in PATCHES] + [
    'modules/catalog/service/iceberg_ranges_internal.h']
DEPENDENCY_SOURCES = ['scripts/bootstrap_iceberg.py', 'scripts/bootstrap_provenance.py',
                      'modules/catalog/service/arrow-wheels.json', *PATCH_SOURCES]
DEPENDENCY_OUTPUTS = ['iceberg-cpp-source.tar.gz', 'avro-source.tar.gz',
                      'croaring-v4.7.1.tar.gz', 'apache-arrow-nanoarrow-0.9.0.tar.gz',
                      'utf8proc-2.10.0.tar.gz', 'nlohmann-json-3.11.3.tar.xz',
                      'iceberg-pinned', 'arrow25']


def pinned_wheel(root):
    wheels = json.loads((root / 'modules/catalog/service/arrow-wheels.json').read_text())
    machine = platform.machine()
    if machine == 'arm64' and platform.system() == 'Linux':
        machine = 'aarch64'
    key = platform.system() + '-' + machine
    if key not in wheels:
        raise RuntimeError('unsupported Arrow binary platform: ' + key)
    return wheels[key]


def configure_metadata(build, compiler, build_type, hudi_bridge, compiler_launcher, dependency_prefix=""):
    expected = {'CMAKE_BUILD_TYPE': build_type, 'CMAKE_CXX_COMPILER': compiler,
                'CMAKE_C_COMPILER_LAUNCHER': compiler_launcher,
                'CMAKE_CXX_COMPILER_LAUNCHER': compiler_launcher,
                'LEMO_METADATA_PREFIX': str(dependency_prefix)}
    if hudi_bridge:
        expected['LEMO_HUDI_BRIDGE'] = str(hudi_bridge.resolve())
    command = ['cmake', '-S', str(ROOT / 'modules/catalog/service'), '-B', str(build), '-G', 'Ninja',
               *['-D' + name + '=' + value for name, value in expected.items()]]
    cache = build / 'CMakeCache.txt'
    # CMake resets -D settings when changing compilers. Reapply once and verify.
    for attempt in range(2):
        result = subprocess.run(command, check=False)
        values = {}
        if cache.exists():
            for line in cache.read_text().splitlines():
                if '=' in line and ':' in line.split('=', 1)[0]:
                    name, value = line.split('=', 1)
                    values[name.split(':', 1)[0]] = value
        matches = all(values.get(name) == value for name, value in expected.items())
        if result.returncode == 0 and matches:
            return
        if matches or attempt:
            raise RuntimeError('Metadata configuration failed or discarded requested settings; inspect ' + str(cache))


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--compiler", default=os.environ.get("CXX", "clang++"))
    parser.add_argument("--jobs", type=int, default=4)
    parser.add_argument("--build-type", choices=["Debug", "Release", "RelWithDebInfo"], default="Release")
    parser.add_argument("--compiler-launcher", default="", help="Verified runner compiler cache launcher")
    parser.add_argument("--dependency-prefix", default="", help="Verified independent metadata dependency package")
    parser.add_argument("--configure-only", action="store_true")
    parser.add_argument("--build-dir", type=Path, help="Independent metadata build directory")
    parser.add_argument("--hudi-bridge", type=Path, help="Hudi launcher for this metadata build")
    modes = parser.add_mutually_exclusive_group()
    modes.add_argument('--dependencies-only', action='store_true', help='Prepare pinned inputs without configuring the service')
    modes.add_argument('--check-only', action='store_true', help='Verify existing inputs without writes or configuration')
    modes.add_argument('--no-prepare', action='store_true', help='Configure/build using verified inputs; never download or extract')
    args = parser.parse_args(argv)
    if args.jobs < 1:
        parser.error("--jobs must be positive")
    deps = ROOT / '.deps'
    # Keep this receipt separate from other dependency bootstrap receipts.
    receipt_dir = deps / 'metadata-inputs'
    wheel = pinned_wheel(ROOT)
    outputs = ['../' + name for name in [*DEPENDENCY_OUTPUTS, wheel['filename']]]
    if args.check_only or args.no_prepare:
        if not verify_receipt(ROOT, receipt_dir, DEPENDENCY_SOURCES,
                              outputs):
            raise RuntimeError('Metadata dependencies missing, stale or modified; prepare the environment first')
        if args.check_only:
            return
    else:
        deps.mkdir(exist_ok=True)
        receipt = receipt_dir / 'bootstrap-provenance.json'
        if receipt.exists():
            recorded = json.loads(receipt.read_text())
            if recorded.get('output_sha256') != fingerprint(receipt_dir, outputs):
                raise RuntimeError('Metadata dependencies modified; preserving existing inputs')
    archive = deps / "iceberg-cpp-source.tar.gz"
    if not archive.exists() and not args.no_prepare:
        copy_archive(ROOT, archive.name, SHA256, archive)
    if not archive.exists():
        if args.no_prepare:
            raise RuntimeError("Metadata source archive missing")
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
        if not destination.exists() and not args.no_prepare:
            copy_archive(ROOT, name, checksum, destination)
        if not destination.exists():
            if args.no_prepare:
                raise RuntimeError("Metadata dependency missing: " + name)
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
    # Use the pinned upstream's URL overrides. CRoaring's FetchContent omits
    # URL_HASH; freeze the same 4.7.1 archive used by the existing project build.
    # Nanoarrow/utf8proc digests also match IcebergThirdpartyToolchain.cmake.
    thirdparty = [
        ('croaring-v4.7.1.tar.gz', 'https://github.com/RoaringBitmap/CRoaring/archive/refs/tags/v4.7.1.tar.gz',
         '56657dab885c3dd1d3ff3b4a795a5ae05cb0a70c0f53d0093b0c281af30aa8ac', 'ICEBERG_CROARING_URL'),
        ('apache-arrow-nanoarrow-0.9.0.tar.gz', 'https://archive.apache.org/dist/arrow/apache-arrow-nanoarrow-0.9.0/apache-arrow-nanoarrow-0.9.0.tar.gz',
         '801200a0e95e869d5c4bdeb5b535dba58551482bb782b7dc8bd599c8b6e8cacf', 'ICEBERG_NANOARROW_URL'),
        ('utf8proc-2.10.0.tar.gz', 'https://github.com/JuliaStrings/utf8proc/releases/download/v2.10.0/utf8proc-2.10.0.tar.gz',
         '276a37dc4d1dd24d7896826a579f4439d1e5fe33603add786bb083cab802e23e', 'ICEBERG_UTF8PROC_URL'),
        ('nlohmann-json-3.11.3.tar.xz', 'https://github.com/nlohmann/json/releases/download/v3.11.3/json.tar.xz',
         'd6c65aca6b1ed68e7a182f4757257b107ae403032760ed6ef121c9d55e81757d', 'ICEBERG_NLOHMANN_JSON_URL'),
    ]
    for name, url, checksum, variable in thirdparty:
        os.environ[variable] = download(name, url, checksum).resolve().as_uri()
    wheel_path = download(wheel["filename"], wheel["url"], wheel["sha256"])
    arrow_root = deps / "arrow25"
    arrow_marker = arrow_root / ".lemo-wheel-sha256"
    if not arrow_marker.exists() or arrow_marker.read_text().strip() != wheel["sha256"]:
        if args.no_prepare:
            raise RuntimeError("Prepared Arrow payload missing")
        arrow_root.mkdir(exist_ok=True)
        with zipfile.ZipFile(wheel_path) as bundle:
            for member in bundle.infolist():
                path = Path(member.filename)
                if path.is_absolute() or ".." in path.parts: raise RuntimeError("unsafe Arrow wheel path")
            bundle.extractall(arrow_root)
        arrow_marker.write_text(wheel["sha256"] + "\n")
    source = deps / "iceberg-pinned"
    marker = source / ".lemo-source-sha256"
    if source.exists() and not marker.exists():
        # An unmanaged tree may have local patches; never overwrite or adopt it.
        raise RuntimeError(f"unmanaged source directory: {source}; preserve it and choose a fresh .deps source directory")
    if marker.exists() and marker.read_text().strip() != SHA256:
        raise RuntimeError("existing iceberg-cpp tree belongs to a different source archive")
    if not source.exists():
        if args.no_prepare:
            raise RuntimeError("Prepared Iceberg source missing")
        staging = deps / "iceberg-extract"
        staging.mkdir(exist_ok=False)
        try:
            extract_source(archive, staging, 'iceberg-cpp-' + REVISION)
            (staging / ".lemo-source-sha256").write_text(SHA256 + "\n")
            staging.rename(source)
        finally:
            if staging.exists():
                shutil.rmtree(staging)
    if not args.no_prepare:
        import importlib.util
        for name in PATCHES:
            spec = importlib.util.spec_from_file_location(name, ROOT / 'modules/catalog/service' / (name + '.py'))
            patch = importlib.util.module_from_spec(spec)
            spec.loader.exec_module(patch)
            patch.apply(source)
        receipt_dir.mkdir(exist_ok=True)
        write_receipt(ROOT, receipt_dir, DEPENDENCY_SOURCES,
                      outputs)
    if args.dependencies_only:
        print('Pinned metadata inputs ready; no project configured or compiled')
        return
    compiler = shutil.which(args.compiler)
    if compiler is None:
        parser.error('C++23 compiler not found: ' + args.compiler)
    build = (args.build_dir or deps / "metadata-build").resolve()
    configure_metadata(build, compiler, args.build_type, args.hudi_bridge, args.compiler_launcher, args.dependency_prefix)
    if not args.configure_only:
        subprocess.run(["cmake", "--build", str(build), "-j", str(args.jobs)], check=True)
    print(f"Pinned iceberg-cpp {REVISION}; metadata build: {build}")


if __name__ == "__main__":
    main()
