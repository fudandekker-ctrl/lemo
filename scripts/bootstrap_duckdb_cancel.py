"""Build the fixed DuckDB/httpfs request-cancellation adapter; no unsigned extensions."""
import hashlib
import json
import os
from pathlib import Path
import platform
import shutil
import subprocess
import sys
import tarfile
import urllib.request

from bootstrap_provenance import write_receipt, verify_receipt
import build_cache
from repository_downloads import copy_archive

HTTPFS_COMMIT = '77392a72077a85897db2519fae11e2c0da972b8a'
HTTPFS_SHA256 = '59ba72ff83edabde5a2d05d9731ac01623d13fe95d3e809c84428a711fb42a16'
SOURCES = ['scripts/bootstrap_duckdb.py', 'scripts/bootstrap_duckdb_cancel.py',
           'scripts/bootstrap_provenance.py', 'scripts/build_cache.py', 'patches/duckdb', 'patches/httpfs']

BASE_PATCHES = {
    'duckdb': ('0001-request-cancellation.patch', '0003-async-write-submission-order.patch',
               '0004-exact-string-partition-statistics.patch',
               '0005-exact-identity-partition-statistics.patch',
               '0006-precise-unary-math.patch', '0007-stable-hypot.patch',
               '0008-decimal-round-bind-state.patch',
               '0009-decimal-round-null-precision.patch',
               '0010-string-predicate-collation-serde.patch',
               '0011-bit-length-blob.patch',
               '0012-native-decimal-sum-primitives.patch',
               '0013-export-json-transform-intrinsic.patch',
               '0014-export-json-writer-intrinsic.patch',
               '0015-generated-factory-exports.patch',
               '0016-export-ungrouped-metrics-state.patch',
               '0017-lambda-comparator-list-sort.patch',
               '0018-collect-list-semantics.patch',
               '0019-collect-set-semantics.patch',
               '0020-population-skewness.patch',
               '0021-last-state-merge-and-null-policy.patch',
               '0022-kurtosis-zero-variance-policy.patch',
               '0023-sample-variance-singleton-policy.patch',
               '0024-paired-statistics-singleton-policy.patch',
               '0025-stable-list-set-operations.patch',
               '0026-map-key-policy-and-construction.patch',
               '0027-exact-parquet-numeric-types.patch',
               '0028-multiple-exact-partition-statistics.patch',
               '0029-revoke-allowed-path.patch'),
    'httpfs': ('0001-request-cancellation.patch',),
}


def toolchain_identity(root):
    identity = build_cache.identity(Path(root), 'Release')
    # This package is independent of gRPC's source recipes.
    identity.pop('sources')
    return identity


def apply_base_patches(root, source, component):
    for patch_file in BASE_PATCHES[component]:
        subprocess.run(['patch', '--batch', '--forward', '-p1', '-i',
                        str((root / 'patches' / component / patch_file).resolve())],
                       cwd=source, check=True)
    if component == 'duckdb':
        # Generate declarations after applying the pinned metadata and generator patches.
        subprocess.run([sys.executable, 'scripts/generate_functions.py'], cwd=source, check=True)


def outputs(library):
    return ['duckdb.h', library, 'source/src/include',
            'source/extension/core_functions/include/core_functions/scalar/generic_functions.hpp',
            'source/extension/core_functions/include/core_functions/aggregate/distributive_functions.hpp',
            'source/extension/json/include/json_functions.hpp',
            'source/extension/json/include/json_common.hpp',
            'source/third_party/yyjson/include/yyjson.hpp',
            'source/third_party/yyjson/include/yyjson_memory.hpp',
            'v2.0.0-source.tar.gz',
            'httpfs-source.tar.gz', 'cancel-build.json']


def verified(root, destination, library):
    try:
        receipt = json.loads((Path(destination) / 'cancel-build.json').read_text())
        return (receipt['httpfs_commit'] == HTTPFS_COMMIT and receipt['httpfs_static'] is True
                and receipt['icu_static'] is True
                and receipt['machine'] == platform.machine()
                and receipt.get('toolchain') == toolchain_identity(root)
                and verify_receipt(root, destination, SOURCES, outputs(library)))
    except (OSError, ValueError, KeyError):
        return False


def extract(archive, destination, prefix):
    with tarfile.open(archive) as bundle:
        for member in bundle:
            if not member.name.startswith(prefix):
                continue
            relative = Path(member.name[len(prefix):])
            if relative.is_absolute() or '..' in relative.parts:
                raise ValueError('unsafe source archive path')
            target = destination / relative
            if member.isdir():
                target.mkdir(parents=True, exist_ok=True)
            elif member.isfile():
                target.parent.mkdir(parents=True, exist_ok=True)
                with bundle.extractfile(member) as source, target.open('wb') as output:
                    shutil.copyfileobj(source, output)
                target.chmod(member.mode & 0o777)
            elif member.issym():
                link = Path(member.linkname)
                if link.is_absolute() or not (target.parent / link).resolve().is_relative_to(destination.resolve()):
                    raise ValueError('unsafe source archive link')
                target.parent.mkdir(parents=True, exist_ok=True)
                if target.is_symlink():
                    target.unlink()
                target.symlink_to(link)
            else:
                raise ValueError('non-regular source archive entry')


def static_extension_config(httpfs):
    return ('duckdb_extension_load(core_functions)\nduckdb_extension_load(json)\n'
            'duckdb_extension_load(parquet)\nduckdb_extension_load(icu)\n'
            f'duckdb_extension_load(httpfs SOURCE_DIR "{httpfs.resolve()}")\n'
            'duckdb_extension_statically_link(core_functions json parquet httpfs icu)\n')


def httpfs_archive(destination):
    destination = Path(destination)
    archive = destination / 'httpfs-source.tar.gz'
    if not archive.exists() or hashlib.sha256(archive.read_bytes()).hexdigest() != HTTPFS_SHA256:
        copy_archive(Path(__file__).resolve().parents[1], archive.name, HTTPFS_SHA256, archive)
    if not archive.exists() or hashlib.sha256(archive.read_bytes()).hexdigest() != HTTPFS_SHA256:
        temporary = archive.with_suffix('.download')
        with urllib.request.urlopen('https://codeload.github.com/duckdb/duckdb-httpfs/tar.gz/' + HTTPFS_COMMIT, timeout=90) as response:
            temporary.write_bytes(response.read())
        if hashlib.sha256(temporary.read_bytes()).hexdigest() != HTTPFS_SHA256:
            temporary.unlink()
            raise ValueError('httpfs source checksum mismatch')
        temporary.replace(archive)
    return archive


def prepare(root, destination, library, jobs):
    root, destination = Path(root), Path(destination)
    if verified(root, destination, library):
        return
    toolchain = toolchain_identity(root)
    archive = httpfs_archive(destination)
    from bootstrap_provenance import fingerprint
    recipe = fingerprint(root, SOURCES)[:16]
    # Patch changes retain incremental objects only within the same toolchain.
    # A fresh CMake tree is required when compiler/SDK/flags change.
    toolchain_key = hashlib.sha256(json.dumps(toolchain, sort_keys=True).encode()).hexdigest()[:16]
    work = destination / 'request-cancellation-build' / toolchain_key
    duckdb, httpfs = work / 'duckdb', work / 'httpfs'
    marker = work / 'patched'
    if not marker.exists() or marker.read_text() != recipe:
        stage = destination / ('request-cancellation-source-' + recipe)
        if stage.exists():
            shutil.rmtree(stage)
        stage.mkdir()
        extract(destination / 'v2.0.0-source.tar.gz', stage / 'duckdb', 'duckdb-2.0.0/')
        extract(archive, stage / 'httpfs', 'duckdb-httpfs-' + HTTPFS_COMMIT + '/')
        for name in BASE_PATCHES:
            apply_base_patches(root, stage / name, name)
            target = work / name
            target.mkdir(parents=True, exist_ok=True)
            for source in (stage / name).rglob('*'):
                output = target / source.relative_to(stage / name)
                if source.is_symlink():
                    if not output.is_symlink() or os.readlink(output) != os.readlink(source):
                        if output.is_symlink(): output.unlink()
                        output.symlink_to(os.readlink(source))
                elif source.is_dir():
                    output.mkdir(parents=True, exist_ok=True)
                elif not output.exists() or output.read_bytes() != source.read_bytes():
                    shutil.copy2(source, output)
        marker.write_text(recipe)
        shutil.rmtree(stage)
    config = work / 'extensions.cmake'
    config.write_text(static_extension_config(httpfs))
    build = work / 'build'
    command = ['cmake', '-S', str(duckdb.resolve()), '-B', str(build.resolve()), '-G', 'Ninja',
               '-DCMAKE_BUILD_TYPE=Release', '-DBUILD_UNITTESTS=OFF', '-DBUILD_SHELL=OFF',
               '-DEXTENSION_STATIC_BUILD=ON', '-DDISABLE_UNITY=ON', '-DENABLE_JEMALLOC=OFF',
               '-DDUCKDB_EXPLICIT_VERSION=v2.0.0', '-DGIT_COMMIT_HASH=d54cbbe3df',
               '-DDUCKDB_EXTENSION_CONFIGS=' + str(config.resolve())]
    if platform.system() == 'Darwin':
        command += ['-DOSX_BUILD_ARCH=' + platform.machine()]
        openssl = Path('/opt/homebrew/opt/openssl@3')
        if openssl.is_dir():command += ['-DOPENSSL_ROOT_DIR=' + str(openssl)]
    subprocess.run(command, check=True)
    subprocess.run(['cmake', '--build', str(build), '--target', 'duckdb', '--parallel', str(jobs)], check=True)
    current_toolchain = toolchain_identity(root)
    if current_toolchain != toolchain or fingerprint(root, SOURCES)[:16] != recipe:
        raise RuntimeError('DuckDB cancellation build inputs changed during compilation; rerun preparation')
    built = build / 'src' / library
    shutil.copy2(built, destination / library)
    shutil.copy2(duckdb / 'src/include/duckdb.h', destination / 'duckdb.h')
    headers = destination / 'source/src/include'
    if headers.exists():shutil.rmtree(headers)
    shutil.copytree(duckdb / 'src/include', headers)
    (headers / 'duckdb/third_party').mkdir(parents=True, exist_ok=True)
    shutil.copy2(duckdb / 'third_party/yyjson/include/yyjson.hpp', headers / 'duckdb/third_party/yyjson.hpp')
    for core_header in (
            Path('extension/core_functions/include/core_functions/scalar/generic_functions.hpp'),
            Path('extension/core_functions/include/core_functions/aggregate/distributive_functions.hpp'),
            Path('extension/json/include/json_functions.hpp'),
            Path('extension/json/include/json_common.hpp'),
            Path('third_party/yyjson/include/yyjson.hpp'),
            Path('third_party/yyjson/include/yyjson_memory.hpp')):
        (destination / 'source' / core_header).parent.mkdir(parents=True, exist_ok=True)
        shutil.copy2(duckdb / core_header, destination / 'source' / core_header)
    (destination / 'cancel-build.json').write_text(json.dumps({
        'toolchain': toolchain,
        'duckdb_version':'2.0.0','httpfs_commit':HTTPFS_COMMIT,'httpfs_static':True,'icu_static':True,
        'machine':platform.machine(),'command':command,'jobs':jobs,
        'compiler':subprocess.check_output([os.environ.get('CXX','c++'),'--version'],text=True).splitlines()[0]
    }, indent=2))
    write_receipt(root, destination, SOURCES, outputs(library))
    print('Fixed DuckDB/httpfs cancellation adapter built and recorded', flush=True)
