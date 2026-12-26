"""Immutable, relocatable C++/PG dependency kits outside Git worktrees."""
import fcntl
import hashlib
import json
import os
from pathlib import Path
import platform
import shutil
import subprocess
import tarfile
import tempfile
import time

import build_cache
from bootstrap_provenance import fingerprint
from dependency_reuse import checkouts, find_install, grpc_install
from bootstrap_duckdb import VERSION as DUCKDB_VERSION, SOURCE_SHA256 as DUCKDB_SOURCE_SHA256


class PackageError(build_cache.BuildCacheError):
    pass


def identity(root, build_type):
    return {'format': 1, 'grpc': build_cache.identity(root, build_type),
            'recipe': build_cache.sha(Path(__file__)),
            'pins': {name: fingerprint(root, [name]) for name in (
                'scripts/bootstrap_duckdb.py', 'scripts/bootstrap_duckdb_cancel.py', 'scripts/bootstrap_provenance.py',
                'patches/duckdb', 'patches/httpfs', 'scripts/bootstrap_pg.py',
                'patches/postgresql/0001-portal-engine.patch')}}


def key_for(expected):
    return hashlib.sha256(json.dumps(expected, sort_keys=True).encode()).hexdigest()[:24]


PG_TOOLS = {'install/bin/' + name for name in ('pg_config', 'postgres', 'psql', 'pg_ctl', 'initdb')}
PG_REQUIRED = PG_TOOLS | {'portal-build.json', 'install/include/postgresql/server/postgres.h',
                          'install/include/postgresql/server/tcop/portal_engine.h'}


def pg_outputs(directory):
    return (all((directory / name).is_file() for name in PG_REQUIRED)
            and all(os.access(directory / name, os.X_OK) for name in PG_TOOLS))


def component_outputs(directory, name):
    if name == 'pg':
        return pg_outputs(directory)
    if name == 'grpc':
        return (directory / 'lemo-build-receipt.json').is_file() and build_cache.grpc_outputs(directory)
    if name == 'duckdb':
        library = 'libduckdb.dylib' if platform.system() == 'Darwin' else 'libduckdb.so'
        required = ['duckdb.h', library, 'cancel-build.json', 'source/src/include/duckdb.hpp',
                    *('source/' + path for path in DUCKDB_SOURCE_HEADERS)]
        return all((directory / path).is_file() for path in required)
    return True


def verify(directory, expected):
    """Hash real bytes on every use; never trust timestamps or mere existence."""
    try:
        receipt = json.loads((directory / 'package.json').read_text())
        if receipt['identity'] != expected or not receipt['files']:
            return False
        if 'pins' in expected and 'grpc' in expected:
            if not all(component_outputs(directory / name, name) for name in ('duckdb', 'pg', 'grpc')):
                return False
        elif not component_outputs(directory, 'duckdb' if 'core_headers' in expected else expected.get('component')):
            return False
        actual = {str(p.relative_to(directory)) for p in directory.rglob('*') if p.is_file()}
        if actual != set(receipt['files']) | {'package.json'}:
            return False
        for name, record in receipt['files'].items():
            path = directory / name
            if (path.is_symlink() or not path.resolve().is_relative_to(directory.resolve())
                    or not path.is_file() or path.stat().st_mode & 0o777 != record['mode']
                    or build_cache.sha(path) != record['sha256']):
                return False
        return True
    except (OSError, ValueError, KeyError, TypeError):
        return False


def relocate_pg(install, original, command):
    """Use loader-relative library paths; pg_config already relocates its paths."""
    for path in sorted(install.rglob('*')):
        if not path.is_file():
            continue
        with path.open('rb') as stream:
            magic = stream.read(4)
        if platform.system() == 'Darwin' and magic in (
                b'\xcf\xfa\xed\xfe', b'\xfe\xed\xfa\xcf', b'\xca\xfe\xba\xbe', b'\xbe\xba\xfe\xca'):
            output = command(['otool', '-L', path], capture=True).stdout
            changes = []
            for line in output.splitlines()[1:]:
                dependency = line.strip().split(' (', 1)[0]
                if dependency.startswith(str(original) + '/'):
                    target = install / Path(dependency).relative_to(original)
                    relative = os.path.relpath(target, path.parent)
                    changes += ['-change', dependency, '@loader_path/' + relative]
            if changes:
                if path.suffix == '.dylib':
                    changes = ['-id', '@rpath/' + path.name, *changes]
                command(['install_name_tool', *changes, path])
                command(['codesign', '--force', '--sign', '-', path])
        elif platform.system() == 'Linux' and magic == b'\x7fELF':
            if not shutil.which('patchelf'):
                raise PackageError('Relocatable PG packaging on Linux requires patchelf')
            result = command(['patchelf', '--print-rpath', path], capture=True, allow_failure=True)
            if result.returncode == 0:
                relative = os.path.relpath(install / 'lib', path.parent)
                paths = ['$ORIGIN/' + relative] + [p for p in result.stdout.strip().split(':')
                         if p and not p.startswith(str(original))]
                command(['patchelf', '--set-rpath', ':'.join(dict.fromkeys(paths)), path])


def seal(directory, expected):
    files = {}
    for path in sorted(directory.rglob('*')):
        if path.is_file():
            path.chmod(0o555 if path.stat().st_mode & 0o111 else 0o444)
            files[str(path.relative_to(directory))] = {
                'sha256': build_cache.sha(path), 'mode': path.stat().st_mode & 0o777}
    (directory / 'package.json').write_text(json.dumps({'identity': expected, 'files': files}, sort_keys=True))
    (directory / 'package.json').chmod(0o444)


def unpack(archive, directory, expected):
    """Only regular files/directories; validate identity and bytes before publish."""
    with tarfile.open(archive, 'r:gz') as bundle:
        seen = set()
        for member in bundle:
            path = directory / member.name
            if (member.name in seen or Path(member.name).is_absolute()
                    or '..' in Path(member.name).parts
                    or not path.resolve().is_relative_to(directory.resolve())
                    or not (member.isfile() or member.isdir())):
                raise PackageError('Invalid dependency package archive entry: ' + member.name)
            seen.add(member.name)
            if member.isdir():
                path.mkdir(parents=True, exist_ok=True)
            else:
                path.parent.mkdir(parents=True, exist_ok=True)
                with bundle.extractfile(member) as source, path.open('xb') as output:
                    shutil.copyfileobj(source, output)
                path.chmod(member.mode & 0o777)
    if not verify(directory, expected):
        raise PackageError('Dependency archive identity or file checksum mismatch')


def export_archive(directory, archive):
    temporary = archive.with_suffix('.preparing')
    with tarfile.open(temporary, 'w:gz', compresslevel=1) as bundle:
        for path in sorted(directory.rglob('*')):
            if path.is_file():
                bundle.add(path, arcname=str(path.relative_to(directory)), recursive=False)
    temporary.replace(archive)
    archive.with_suffix(archive.suffix + '.sha256').write_text(build_cache.sha(archive) + '\n')


# Fixed upstream declarations for builtin adapters, relative to the source root. Export
# exact archive bytes, except the explicitly pinned adapter-patched declaration.
# Never synthesize ABI declarations or modify a reused kit/producer.
DUCKDB_SOURCE_HEADERS = {
    'extension/core_functions/include/core_functions/aggregate/distributive_functions.hpp':
        'e47fee727f122a04888240814ff68b2b92e0cb4c9da626b842096115a0732dee',
    'extension/core_functions/include/core_functions/scalar/generic_functions.hpp':
        {'archive': 'faa66912bf74a219a67bf1cc8b41860f63cb98581f57652e230badff7dca7f80',
         # 0012 declares and exports the two native decimal primitives.
         'export': '7e64c5fa345131db835d7ebffe2eaf9fbc04e36f7b98d4db2b3223bfb2740797'},
    'extension/core_functions/include/core_functions/scalar/list_functions.hpp':
        '15c6883391b12fece575cf427f68c602801394bff290a64777212e25156f6c6c',
    'extension/core_functions/include/core_functions/scalar/math_functions.hpp':
        '53aca0f9fb3e02f92be6213cf0bbe0e958162ee322af65b5fe8397710175ced3',
    'extension/core_functions/include/core_functions/scalar/date_functions.hpp':
        '0989930565e7d26eb7c898fdd0de913da636fbb3834791e0ccfd160bb319e92d',
    'extension/core_functions/include/core_functions/scalar/blob_functions.hpp':
        'a42fae289264ece5d5e3ab292198212dcc4958b8ca8787ba413fa12471ac8871',
    'extension/core_functions/include/core_functions/scalar/string_functions.hpp':
        '762fdcb0da6c7fe2f9f1fb064984f0b6633338f729ea4fa7d7e3fbc520484454',
    'extension/json/include/json_functions.hpp':
        {'archive': '9190b79b4d1888cd4966d2f06c72ecda2aef6a2c802712d70d6690b3059cec31',
         # 0013/0014 export the existing JSON transform/writer intrinsics.
         'export': '208180bb34a115bae6d7095dcaa589f09e84993595b6e6819f2250f00d960619'},
    'extension/json/include/json_common.hpp':
        '30affeffc328640468df5fcf5f81f08cf20d7d6f99291fd8e1641ece6aa09f8c',
    'third_party/yyjson/include/yyjson.hpp':
        '43fcfe52cf1a09f2aa077037cb7ccfd4c20ab4063d6df457426c1de635a502fe',
    'third_party/yyjson/include/yyjson_memory.hpp':
        '4a12382e02bbac5b11350f571064d0fef233159cc7457c44486f02562e7192fe',
    'third_party/fmt/include/fmt/format.h':
        'd46b3545a555e6504e67649d251fc9e0d0b73451bc605e8321be6265cabb562b',
    'third_party/fmt/include/fmt/core.h':
        'cf340ee9da54079e1646ae1627edcc186028e806958cd18ebc13f6b593beb416',
}


def stage_duckdb_core_headers(duckdb, target):
    archive = Path(duckdb) / f'v{DUCKDB_VERSION}-source.tar.gz'
    if not archive.is_file() or build_cache.sha(archive) != DUCKDB_SOURCE_SHA256:
        raise PackageError('DuckDB builtin headers require the checksum-pinned source archive')
    staged = []
    with tarfile.open(archive) as bundle:
        members = bundle.getmembers()
        for relative, expected_sha in DUCKDB_SOURCE_HEADERS.items():
            name = f'duckdb-{DUCKDB_VERSION}/{relative}'
            matches = [member for member in members if member.name == name]
            if len(matches) != 1 or not matches[0].isfile():
                raise PackageError('DuckDB builtin header must be one regular source member: ' + relative)
            data = bundle.extractfile(matches[0]).read()
            archive_sha = expected_sha['archive'] if isinstance(expected_sha, dict) else expected_sha
            if hashlib.sha256(data).hexdigest() != archive_sha:
                raise PackageError('DuckDB builtin header source checksum mismatch: ' + relative)
            if isinstance(expected_sha, dict):
                # Callers have already checked the producer's complete recipe
                # receipt. Keep its patched ABI declaration and its receipt bytes.
                producer = Path(duckdb) / 'source' / relative
                if producer.is_symlink() or not producer.is_file():
                    raise PackageError('DuckDB patched builtin header missing: ' + relative)
                data = producer.read_bytes()
                if hashlib.sha256(data).hexdigest() != expected_sha['export']:
                    raise PackageError('DuckDB patched builtin header checksum mismatch: ' + relative)
            staged.append((relative, data))
    # Validate every source before writing any export. The caller publishes the
    # entire sealed package atomically; this helper never touches its producer.
    for relative, data in staged:
        output = Path(target) / 'source' / relative
        output.parent.mkdir(parents=True, exist_ok=True)
        with output.open('xb') as stream:
            stream.write(data)


def preflight(pg_build=False):
    """Check the complete selected packaging path before downloads or builds."""
    system = platform.system()
    tools = {'Linux': ['patchelf'],
             'Darwin': ['otool', 'install_name_tool', 'codesign']}.get(system)
    if tools is None:
        raise PackageError('Unsupported dependency packaging platform: ' + system)
    if pg_build:
        tools = [*tools, 'make', 'patch', 'bison', 'flex']
    missing = [name for name in tools if not shutil.which(name)]
    if missing:
        raise PackageError('Dependency packaging prerequisites missing: ' + ', '.join(missing)
                           + '; install them in the build environment before retrying')


def make_kit(environment, destination, expected):
    from test_environment import verify_duckdb, verify_pg
    root, args = environment.root, environment.args
    roots = checkouts(root)
    duckdb = find_install(roots, ['.deps/test-runner/duckdb-2.0.0', '.deps/duckdb'],
                          lambda path: verify_duckdb(root, path))
    pg = find_install(roots, ['.deps/test-runner/pg-*', '.deps/pg-portal'],
                      lambda path: verify_pg(root, path))
    preflight(pg_build=pg is None)
    # Required cache mode must fail before any dependency compilation too.
    cache_launcher = build_cache.launcher(args.compiler_cache)
    if duckdb is None:
        environment.bootstrap('bootstrap_duckdb.py', ['--cpp', '--request-cancellation', '--jobs', str(args.build_jobs), '--destination', environment.duckdb])
        duckdb = environment.duckdb
    if pg is None:
        environment.bootstrap('bootstrap_pg.py', ['--deps', environment.pg, '--jobs', str(args.build_jobs)])
        pg = environment.pg
    if not verify_duckdb(root, duckdb) or not verify_pg(root, pg):
        raise PackageError('Native dependency provenance failed before packaging')
    grpc = grpc_install(root, roots, args.build_type)
    if grpc is None:
        environment.bootstrap('bootstrap_grpc.py', ['--destination', environment.grpc, '--jobs', str(args.build_jobs)])
        grpc = build_cache.grpc_package(root, environment.grpc, args.build_type, args.build_jobs,
                                       cache_launcher, environment.command, True)
    shutil.copytree(grpc, destination / 'grpc')
    # CMake imported targets are prefix-relative. Make pkg-config metadata
    # prefix-relative too instead of retaining the producer's absolute path.
    relocate_pkgconfig(destination / 'grpc', grpc)
    receipt = destination / 'grpc/lemo-build-receipt.json'
    grpc_files = {str(p.relative_to(receipt.parent)): build_cache.sha(p)
                  for p in receipt.parent.rglob('*') if p.is_file() and p != receipt}
    receipt.write_text(json.dumps({'identity': expected['grpc'], 'files': grpc_files}, sort_keys=True))
    shutil.copytree(pg / 'install', destination / 'pg/install')
    shutil.copy2(pg / 'portal-build.json', destination / 'pg/portal-build.json')
    relocate_pkgconfig(destination / 'pg/install', pg / 'install')
    relocate_pg(destination / 'pg/install', pg / 'install', environment.command)
    target = destination / 'duckdb'
    target.mkdir()
    for path in duckdb.iterdir():
        if path.is_file() and (path.suffix in ('.h', '.so', '.dylib') or path.name.endswith('.tar.gz') or path.suffix == '.json'):
            shutil.copy2(path, target / path.name)
    shutil.copytree(duckdb / 'source/src/include', target / 'source/src/include')
    stage_duckdb_core_headers(duckdb, target)
    seal(destination, expected)


def relocate_pkgconfig(directory, original):
    for path in directory.rglob('*.pc'):
        lines = path.read_text().replace(str(original), '${prefix}').splitlines()
        path.write_text('\n'.join('prefix=${pcfiledir}/../..' if line.startswith('prefix=') else line
                                  for line in lines) + '\n')


def acquire(environment, prepare):
    started = time.monotonic()
    args, root = environment.args, environment.root
    expected = identity(root, args.build_type)
    cache = Path(getattr(args, 'dependency_cache', None) or
                 os.environ.get('LEMO_DEPENDENCY_CACHE', Path.home() / '.cache/lemo/native-v1')).expanduser().resolve()
    if any(cache.is_relative_to(checkout) for checkout in checkouts(root)):
        raise PackageError('Dependency package cache must be outside all worktrees')
    key = key_for(expected)
    directory, archive = cache / key, cache / (key + '.tar.gz')
    if directory.exists():
        if not verify(directory, expected):
            raise PackageError('Dependency package modified; preserving it for diagnosis: ' + str(directory))
        status = 'hit'
    else:
        if not prepare:
            raise PackageError('Independent dependency package missing; run --prepare-only')
        cache.mkdir(parents=True, exist_ok=True)
        with (cache / (key + '.lock')).open('a') as lock:
            fcntl.flock(lock, fcntl.LOCK_EX)
            if directory.exists():
                if not verify(directory, expected):
                    raise PackageError('Dependency package integrity failed: ' + str(directory))
            else:
                with tempfile.TemporaryDirectory(prefix=key + '-preparing-', dir=cache) as staging:
                    target = Path(staging) / 'kit'
                    target.mkdir()
                    imported = getattr(args, 'dependency_archive', None)
                    if imported or archive.is_file():
                        try:
                            unpack(Path(imported) if imported else archive, target, expected)
                        except tarfile.TarError as error:
                            raise PackageError('Unreadable dependency archive: ' + str(error)) from error
                    else:
                        make_kit(environment, target, expected)
                    if not verify(target, expected):
                        raise PackageError('New dependency package failed integrity checks')
                    if not archive.exists():
                        export_archive(target, archive)
                    target.rename(directory)
        status = 'published'
    environment.package_info = {'key': key, 'root': str(directory), 'archive': str(archive),
                                'status': status, 'seconds': time.monotonic() - started}
    print('Independent dependency package %s (%.2fs): %s' %
          (status, environment.package_info['seconds'], directory), flush=True)
    return directory
