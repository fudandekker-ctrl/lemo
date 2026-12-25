"""Immutable C++23 dependency installs; service sources never enter package identity."""
import fcntl
import hashlib
import inspect
from concurrent.futures import ThreadPoolExecutor
import json
import os
from pathlib import Path
import shutil
import platform
import tempfile
import time

import build_cache
import native_package
from bootstrap_iceberg import REVISION, SHA256, pinned_wheel
from bootstrap_provenance import fingerprint
from dependency_reuse import checkouts

RECIPES = ['scripts/bootstrap_iceberg.py',
           'scripts/bootstrap_provenance.py', 'cmake/metadata-dependencies',
           'cmake/MetadataDependencies.cmake', 'cmake/MetadataToolchain.cmake',
           'modules/catalog/service/arrow-package', 'modules/catalog/service/arrow-wheels.json',
           'modules/catalog/service/iceberg_gc_patch.py', 'modules/catalog/service/iceberg_partition_patch.py']


def identity(environment):
    compiler = environment.metadata_configuration()['compiler']
    base = build_cache.identity(environment.root, environment.args.build_type, compiler=compiler, standard=23)
    return {'format': 1, 'toolchain': base, 'cxx_standard': 23,
            'iceberg': [REVISION, SHA256, fingerprint(environment.root, ['modules/catalog/service/iceberg_gc_patch.py', 'modules/catalog/service/iceberg_partition_patch.py'])], 'arrow': pinned_wheel(environment.root),
            'recipe_sha256': fingerprint(environment.root, RECIPES),
            'build_recipe_sha256': hashlib.sha256(inspect.getsource(make_kit).encode()).hexdigest()}


def required_files():
    suffix = '.2500.dylib' if platform.system() == 'Darwin' else '.so.2500'
    return {'include/nlohmann/json.hpp', 'include/nlohmann/json_fwd.hpp',
            'lib/cmake/iceberg/iceberg-config.cmake', 'lib/libiceberg.a',
            'include/iceberg/arrow/arrow_io_internal.h', 'include/iceberg/json_serde_internal.h',
            'arrow/pyarrow/include/arrow/api.h', 'arrow/pyarrow/include/parquet/api/reader.h',
            'arrow/pyarrow/libarrow' + suffix, 'arrow/pyarrow/libparquet' + suffix}


def verify(directory, expected, jobs=1):
    """Read every byte; parallelism never replaces a digest with file metadata."""
    try:
        receipt = json.loads((directory / 'package.json').read_text())
        if receipt['identity'] != expected or not isinstance(receipt['files'], dict) or not receipt['files']:
            return False
        if not required_files().issubset(receipt['files']) or not build_cache.grpc_outputs(directory):
            return False
        actual = {str(p.relative_to(directory)) for p in directory.rglob('*') if p.is_file()}
        if actual != set(receipt['files']) | {'package.json'}:
            return False
        base = directory.resolve()
        def check(item):
            name, record = item
            path = directory / name
            return (not path.is_symlink() and path.resolve().is_relative_to(base)
                    and path.is_file() and path.stat().st_mode & 0o777 == record['mode']
                    and build_cache.sha(path) == record['sha256'])
        with ThreadPoolExecutor(max_workers=max(1, jobs)) as pool:
            valid = all(pool.map(check, receipt['files'].items()))
        if not valid:
            return False
        requirements = json.loads((directory / 'external-inputs.json').read_text())
        if not isinstance(requirements, dict):
            return False
        return all(Path(name).is_absolute() and Path(name).is_file()
                   and build_cache.sha(name) == digest for name, digest in requirements.items())
    except (OSError, ValueError, KeyError, TypeError):
        return False


def workspace_identity(identity):
    # Recipes are Ninja inputs, not compiler ABI. Keep fixed source revisions,
    # compiler bytes, SDK and flags separate from download/configuration policy.
    toolchain = dict(identity['toolchain'])
    sources = toolchain.pop('sources', {})
    return {'toolchain': toolchain, 'iceberg': identity['iceberg'][:2], 'arrow': identity['arrow'],
            'grpc_sources': identity.get('grpc_sources', sources.get('scripts/grpc-sources.json'))}


def build_workspace(environment, expected, key):
    """Reuse this checkout's managed Ninja tree across packaging-only changes."""
    from test_environment import local_path
    abi = workspace_identity(expected)
    base = environment.base / 'metadata-packaging'
    index = base / (native_package.key_for(abi) + '-workspace.json')
    source = environment.root / 'cmake/metadata-dependencies'
    def owned(path):
        path = local_path(environment.root, path)
        cache = path / 'CMakeCache.txt'
        if not cache.is_file():
            return False
        values = {}
        for line in cache.read_text().splitlines():
            if '=' in line and ':' in line.split('=', 1)[0]:
                name, value = line.split('=', 1)
                values[name.split(':', 1)[0]] = value
        return (values.get('CMAKE_HOME_DIRECTORY') == str(source)
                and values.get('CMAKE_C_COMPILER') == abi['toolchain']['compilers']['CC'][0]
                and values.get('CMAKE_CXX_COMPILER') == abi['toolchain']['compilers']['CXX'][0]
                and values.get('CMAKE_BUILD_TYPE') == abi['toolchain']['build_type'])
    for candidate_index in [index, *sorted(base.glob('*-workspace.json'))]:
        if candidate_index.is_file():
            saved = json.loads(candidate_index.read_text())
            candidate = Path(saved['path'])
            if workspace_identity(saved['abi']) == abi and owned(candidate):
                return candidate, index, abi
    # Seed the workspace index from an earlier successful package. Only reuse
    # local build objects; configure/Ninja must apply the new build recipe.
    cache_root = Path(getattr(environment.args, 'metadata_dependency_cache', None) or
                      os.environ.get('LEMO_METADATA_DEPENDENCY_CACHE', Path.home() / '.cache/lemo/metadata-v1'))
    for receipt in cache_root.glob('*/package.json'):
        old = json.loads(receipt.read_text())['identity']
        if workspace_identity(old) == abi:
            candidate = base / receipt.parent.name
            if owned(candidate) and verify(receipt.parent, old, environment.args.build_jobs):
                return candidate, index, abi
    return local_path(environment.root, base / key), index, abi


def make_kit(environment, destination, expected, key):
    from test_environment import local_path
    native_package.preflight()
    environment.bootstrap('bootstrap_iceberg.py', ['--dependencies-only'])
    environment.bootstrap('bootstrap_grpc.py', ['--destination', environment.grpc,
                                               '--jobs', str(environment.args.build_jobs)])
    build, workspace_index, workspace_abi = build_workspace(environment, expected, key)
    cache = build / 'CMakeCache.txt'
    source = environment.root / 'cmake/metadata-dependencies'
    if cache.exists() and ('CMAKE_HOME_DIRECTORY:INTERNAL=' + str(source)) not in cache.read_text().splitlines():
        raise native_package.PackageError('Preserving foreign metadata dependency build: ' + str(build))
    configuration = environment.metadata_configuration()
    configure = ['cmake', '-S', source, '-B', build, '-G', 'Ninja',
                 '-DCMAKE_BUILD_TYPE=' + environment.args.build_type,
                 '-DCMAKE_CXX_COMPILER=' + configuration['compiler'],
                 '-DCMAKE_C_COMPILER=' + expected['toolchain']['compilers']['CC'][0],
                 '-DCMAKE_C_COMPILER_LAUNCHER=' + configuration['compiler_launcher'],
                 '-DCMAKE_CXX_COMPILER_LAUNCHER=' + configuration['compiler_launcher'],
                 '-DCMAKE_INSTALL_PREFIX=' + str(destination),
                 '-DLEMO_GRPC_SOURCE=' + str(environment.grpc)]
    source_environment = dict(os.environ)
    for variable, name in [('ICEBERG_CROARING_URL', 'croaring-v4.7.1.tar.gz'),
                           ('ICEBERG_NANOARROW_URL', 'apache-arrow-nanoarrow-0.9.0.tar.gz'),
                           ('ICEBERG_UTF8PROC_URL', 'utf8proc-2.10.0.tar.gz'),
                           ('ICEBERG_NLOHMANN_JSON_URL', 'nlohmann-json-3.11.3.tar.xz')]:
        source_environment[variable] = (environment.deps / name).resolve().as_uri()
    environment.command(configure, env=source_environment)
    environment.command(['cmake', '--build', build, '-j', str(environment.args.build_jobs), '--target', 'install'])
    workspace_index.write_text(json.dumps({'path': str(build), 'abi': workspace_abi}) + '\n')
    shutil.copytree(environment.deps / 'arrow25', destination / 'arrow')
    # Existing FileIO integration uses pinned exported interfaces. Upstream's
    # install helper filters every '*internal*' header, so carry only the exact
    # headers rather than leaking the producer source tree into consumers.
    for internal_header in (Path('iceberg/arrow/arrow_io_internal.h'), Path('iceberg/json_serde_internal.h')):
        shutil.copy2(environment.deps / 'iceberg-pinned/src' / internal_header,
                     destination / 'include' / internal_header)
    # Upstream exports use prefix-relative targets. Keep pkg-config relocatable too.
    native_package.relocate_pkgconfig(destination, destination)
    # CMake installs SONAME links. Archives contain independent regular files.
    for path in list(destination.rglob('*')):
        if path.is_symlink():
            target = path.resolve()
            if not target.is_relative_to(destination.resolve()) or not target.is_file():
                raise native_package.PackageError('Dependency install contains an escaping/non-file link: ' + str(path))
            mode, content = target.stat().st_mode & 0o777, target.read_bytes()
            path.unlink()
            path.write_bytes(content)
            path.chmod(mode)
    requirements = {}
    paths = (build / 'external-inputs.txt').read_text().splitlines()
    compiler_root = Path(configuration['compiler']).resolve().parent.parent
    for subdir in ('lib/c++', 'lib/unwind'):
        paths.extend(str(p) for p in (compiler_root / subdir).glob('*.dylib'))
    for path in sorted(set(paths)):
        if Path(path).is_file():
            requirements[path] = build_cache.sha(path)
    (destination / 'external-inputs.json').write_text(json.dumps(requirements, indent=2) + '\n')
    native_package.seal(destination, expected)


def acquire(environment, prepare):
    started = time.monotonic()
    expected = identity(environment)
    key = native_package.key_for(expected)
    explicit = getattr(environment.args, 'metadata_dependency_cache', None)
    if getattr(environment.args, 'dependency_reuse', 'auto') == 'off':
        cache = environment.base / 'metadata-packages'
    else:
        cache = Path(explicit or os.environ.get('LEMO_METADATA_DEPENDENCY_CACHE',
                     Path.home() / '.cache/lemo/metadata-v1')).expanduser().resolve()
        if any(cache.is_relative_to(root) for root in checkouts(environment.root)):
            raise native_package.PackageError('Independent metadata package cache must be outside worktrees')
    directory, archive = cache / key, cache / (key + '.tar.gz')
    if directory.exists():
        if not verify(directory, expected, environment.args.build_jobs):
            raise native_package.PackageError('Metadata package or external runtime requirements changed; preserving ' + str(directory))
        status = 'hit'
    else:
        if not prepare:
            raise native_package.PackageError('Metadata dependency package missing; run --environment-only')
        cache.mkdir(parents=True, exist_ok=True)
        with (cache / (key + '.lock')).open('a') as lock:
            fcntl.flock(lock, fcntl.LOCK_EX)
            if directory.exists():
                if not verify(directory, expected, environment.args.build_jobs):
                    raise native_package.PackageError('Metadata package integrity failed: ' + str(directory))
            else:
                with tempfile.TemporaryDirectory(prefix=key + '-preparing-', dir=cache) as temp:
                    target = Path(temp) / 'kit'
                    target.mkdir()
                    imported = getattr(environment.args, 'metadata_dependency_archive', None)
                    imported_copy = None
                    if imported:
                        imported_copy = Path(temp) / 'import.tar.gz'
                        shutil.copyfile(imported, imported_copy)
                    if imported_copy or archive.is_file():
                        native_package.unpack(imported_copy or archive, target, expected)
                    else:
                        make_kit(environment, target, expected, key)
                    if identity(environment) != expected:
                        raise native_package.PackageError('Metadata dependency recipe/toolchain changed during preparation')
                    if not verify(target, expected, environment.args.build_jobs):
                        raise native_package.PackageError('Metadata dependency install failed integrity/compatibility checks')
                    if not archive.exists():
                        if imported_copy:
                            imported_copy.replace(archive)
                            archive.with_suffix(archive.suffix + '.sha256').write_text(build_cache.sha(archive) + '\n')
                        else:
                            native_package.export_archive(target, archive)
                    target.rename(directory)
        status = 'published'
    environment.metadata_package_info = {'key': key, 'root': str(directory), 'archive': str(archive),
                                         'status': status, 'seconds': time.monotonic() - started}
    print('Metadata dependency package %s (%.2fs): %s' % (status, environment.metadata_package_info['seconds'], directory), flush=True)
    return directory
