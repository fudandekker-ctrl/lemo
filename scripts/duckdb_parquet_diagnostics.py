"""Build/verify an isolated, opt-in diagnostic copy of the pinned DuckDB source."""
import hashlib
import json
import pathlib
import shutil
import subprocess
import tarfile
import os
import ctypes

from bootstrap_duckdb_cancel import BASE_PATCHES, apply_base_patches

ROOT = pathlib.Path(__file__).resolve().parents[1]
PATCH = ROOT / 'patches/duckdb/0001-parquet-diagnostics.patch'
OPTIONS_PATCH = ROOT / 'patches/duckdb/0002-shuffle-parquet-options.patch'


def sha(path):
    return hashlib.sha256(pathlib.Path(path).read_bytes()).hexdigest()


def identity():
    return {'sdk_recipe_sha256': sha(ROOT / 'scripts/bootstrap_duckdb.py'),
            'patch_sha256': sha(PATCH), 'recipe_sha256': sha(__file__), 'options_patch_sha256': sha(OPTIONS_PATCH),
            'cancellation_recipe_sha256': sha(ROOT / 'scripts/bootstrap_duckdb_cancel.py'),
            'base_patch_sha256': {
                f'{component}/{name}': sha(ROOT / 'patches' / component / name)
                for component, names in BASE_PATCHES.items() for name in names
            },
            'build_type': 'Release', 'kind': 'parquet-diagnostics-and-opt-in-shuffle-options'}


def verify(root, library):
    try:
        receipt = json.loads((pathlib.Path(root) / 'parquet-diagnostics.json').read_text())
        root = pathlib.Path(root)
        manifest = root / 'parquet-source-manifest.json'
        return (receipt['identity'] == identity() and receipt['library_sha256'] == sha(root / library)
                and receipt['source_manifest_sha256'] == sha(manifest)
                and all(sha(root / name) == value for name, value in receipt['installed_headers'].items())
                and all(sha(root / 'diagnostic-source' / name) == value
                        for name, value in json.loads(manifest.read_text()).items()))
    except (OSError, ValueError, KeyError):
        return False


def build(root, library, jobs):
    from bootstrap_duckdb import VERSION, SOURCE_SHA256
    from bootstrap_duckdb_cancel import httpfs_archive, extract, HTTPFS_COMMIT
    root = pathlib.Path(root)
    if verify(root, library):
        return
    if (root / 'parquet-diagnostics.json').exists():
        raise RuntimeError('Diagnostic dependency changed; retain it and use a fresh destination')
    archive = root / ('v' + VERSION + '-source.tar.gz')
    if sha(archive) != SOURCE_SHA256:
        raise RuntimeError('Diagnostic source archive checksum mismatch')
    recipe = identity()
    source = root / 'diagnostic-source'
    marker = source / '.lemo-parquet-patch'
    if not marker.exists():
        if source.exists():
            raise RuntimeError('Incomplete diagnostic source retained; choose a fresh destination')
        source.mkdir()
        with tarfile.open(archive) as bundle:
            prefix = 'duckdb-' + VERSION + '/'
            for member in bundle:
                if not member.isfile() or not member.name.startswith(prefix):
                    continue
                relative = pathlib.PurePosixPath(member.name[len(prefix):])
                if relative.is_absolute() or '..' in relative.parts:
                    raise RuntimeError('Unsafe diagnostic source path')
                target = source / relative
                target.parent.mkdir(parents=True, exist_ok=True)
                target.write_bytes(bundle.extractfile(member).read())
        apply_base_patches(ROOT, source, 'duckdb')
        httpfs = source / '.lemo-httpfs'
        extract(httpfs_archive(root), httpfs, 'duckdb-httpfs-' + HTTPFS_COMMIT + '/')
        apply_base_patches(ROOT, httpfs, 'httpfs')
        subprocess.run(['patch', '-p1', '--batch', '--forward', '-i', str(PATCH)], cwd=source, check=True)
        subprocess.run(['patch', '-p1', '--batch', '--forward', '-i', str(OPTIONS_PATCH)], cwd=source, check=True)
        marker.write_text(json.dumps(recipe, sort_keys=True))
        manifest = {str(path.relative_to(source)): sha(path) for path in source.rglob('*') if path.is_file()}
        (root / 'parquet-source-manifest.json').write_text(json.dumps(manifest, sort_keys=True))
    if marker.read_text() != json.dumps(recipe, sort_keys=True):
        raise RuntimeError('Diagnostic source patch differs; choose a fresh destination')
    manifest_path = root / 'parquet-source-manifest.json'
    if not all(sha(source / name) == value for name, value in json.loads(manifest_path.read_text()).items()):
        raise RuntimeError('Diagnostic source content differs; preserve it and choose a fresh destination')
    build_dir = root / 'diagnostic-build'
    with tarfile.open(archive) as bundle:
        commit = bundle.pax_headers['comment']
    config = root / 'diagnostic-extensions.cmake'
    config.write_text('duckdb_extension_load(core_functions)\nduckdb_extension_load(json)\n'
                      'duckdb_extension_load(parquet)\n'
                      'duckdb_extension_load(httpfs SOURCE_DIR "' + str((source / '.lemo-httpfs').resolve()) + '")\n'
                      'duckdb_extension_statically_link(core_functions json parquet httpfs)\n')
    environment = dict(os.environ, CCACHE_BASEDIR=str(root))
    command = ['cmake', '-S', str(source), '-B', str(build_dir), '-G', 'Ninja',
               '-DCMAKE_BUILD_TYPE=Release', '-DBUILD_UNITTESTS=OFF', '-DBUILD_SHELL=OFF',
               '-DDUCKDB_EXPLICIT_VERSION=v' + VERSION, '-DGIT_COMMIT_HASH=' + commit,
               '-DDUCKDB_EXTENSION_CONFIGS=' + str(config.resolve()), '-DEXTENSION_STATIC_BUILD=ON',
               '-DENABLE_JEMALLOC=OFF']
    if os.uname().sysname == 'Darwin':
        command += ['-DOSX_BUILD_ARCH=' + os.uname().machine]
        if pathlib.Path('/opt/homebrew/opt/openssl@3').is_dir():
            command += ['-DOPENSSL_ROOT_DIR=/opt/homebrew/opt/openssl@3']
    if shutil.which('ccache'):
        command += ['-DCMAKE_C_COMPILER_LAUNCHER=ccache', '-DCMAKE_CXX_COMPILER_LAUNCHER=ccache']
    subprocess.run(command, env=environment, check=True)
    subprocess.run(['cmake', '--build', str(build_dir), '--target', 'duckdb', '--parallel', str(jobs)],
                   env=environment, check=True)
    output = build_dir / 'src' / library
    handle = ctypes.CDLL(str(output))
    handle.duckdb_library_version.restype = ctypes.c_char_p
    if handle.duckdb_library_version().decode() != 'v' + VERSION:
        raise RuntimeError('Diagnostic library version differs from pinned release')
    if identity() != recipe:
        raise RuntimeError('Diagnostic recipe changed during compilation; preserve it and use a fresh destination')
    shutil.copy2(output, root / library)
    headers = root / 'source/src/include'
    if headers.exists(): shutil.rmtree(headers)
    shutil.copytree(source / 'src/include', headers)
    (headers / 'duckdb/third_party').mkdir(parents=True, exist_ok=True)
    shutil.copy2(source / 'third_party/yyjson/include/yyjson.hpp', headers / 'duckdb/third_party/yyjson.hpp')
    shutil.copy2(source / 'src/include/duckdb.h', root / 'duckdb.h')
    installed_headers = {str(path.relative_to(root)): sha(path) for path in headers.rglob('*') if path.is_file()}
    for core_header in (
            pathlib.Path('extension/core_functions/include/core_functions/scalar/generic_functions.hpp'),
            pathlib.Path('extension/core_functions/include/core_functions/aggregate/distributive_functions.hpp'),
            pathlib.Path('extension/json/include/json_functions.hpp'),
            pathlib.Path('extension/json/include/json_common.hpp'),
            pathlib.Path('third_party/yyjson/include/yyjson.hpp'),
            pathlib.Path('third_party/yyjson/include/yyjson_memory.hpp')):
        (root / 'source' / core_header).parent.mkdir(parents=True, exist_ok=True)
        shutil.copy2(source / core_header, root / 'source' / core_header)
        installed_headers[str(pathlib.Path('source') / core_header)] = sha(root / 'source' / core_header)
    installed_headers['duckdb.h'] = sha(root / 'duckdb.h')
    (root / 'parquet-diagnostics.json').write_text(json.dumps({
        'identity': recipe, 'source_sha256': SOURCE_SHA256, 'installed_headers': installed_headers,
        'upstream_commit': commit, 'library_version': 'v' + VERSION,
        'source_manifest_sha256': sha(manifest_path),
        'library_sha256': sha(root / library), 'configure': command,
        'scope': 'Default execution unchanged; trace-only independent statistics, Bloom or dictionary experiments'}, indent=2) + '\n')
