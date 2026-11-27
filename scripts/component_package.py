"""Independent immutable native components; compilation remains checkout-owned."""
import fcntl
import json
import os
from pathlib import Path
import shutil
import tempfile
import time

import bootstrap_duckdb_cancel as duckdb_adapter
from bootstrap_provenance import fingerprint
import build_cache
from dependency_reuse import checkouts, grpc_install
import native_package as kit


def identity(root, name, build_type):
    if name == 'grpc':
        inputs = build_cache.identity(root, build_type)
    elif name == 'duckdb':
        inputs = {'toolchain': duckdb_adapter.toolchain_identity(root),
                  'sources': fingerprint(root, [p for p in duckdb_adapter.SOURCES
                                               if p != 'scripts/build_cache.py']),
                  'headers': kit.DUCKDB_SOURCE_HEADERS}
    elif name == 'pg':
        import bootstrap_pg
        inputs = {'toolchain': duckdb_adapter.toolchain_identity(root),
                  'archive': bootstrap_pg.SHA256,
                  'sources': fingerprint(root, ['scripts/bootstrap_pg.py',
                      'patches/postgresql/0001-portal-engine.patch'])}
    else:
        raise kit.PackageError('Unknown native component: ' + name)
    # Explicit component layout revisions: changing this coordinator must not
    # invalidate unrelated compiler outputs.
    return {'format': 1, 'component': name, 'layout': 1, 'inputs': inputs}


def old_component_matches(root, directory, name, expected):
    """Use recorded identities, never stamp an unknown old binary with today's toolchain."""
    try:
        receipt = json.loads((directory / 'package.json').read_text())
        recorded = receipt['identity']
        if recorded.get('format') != 1 or 'grpc' not in recorded:
            return False
        if name == 'grpc':
            compatible = build_cache.matching_identity(recorded['grpc'], expected['inputs'])
        elif name == 'pg':
            # The old aggregate kit recorded gRPC's compiler, not necessarily
            # the compiler that produced this PostgreSQL installation.
            portal = json.loads((directory / 'pg/portal-build.json').read_text())
            compatible = (portal.get('component_identity') == expected and
                recorded['pins'].get('scripts/bootstrap_pg.py') == fingerprint(root, ['scripts/bootstrap_pg.py']) and
                recorded['pins'].get('patches/postgresql/0001-portal-engine.patch') ==
                    fingerprint(root, ['patches/postgresql/0001-portal-engine.patch']))
        else:
            manifest = json.loads((directory / 'duckdb/cancel-build.json').read_text())
            compatible = manifest.get('toolchain') == expected['inputs']['toolchain']
            pins = recorded['pins']
            names = ['scripts/bootstrap_duckdb.py', 'scripts/bootstrap_duckdb_cancel.py',
                     'scripts/bootstrap_provenance.py', 'patches/duckdb', 'patches/httpfs']
            compatible = compatible and all(pins.get(p) == fingerprint(root, [p]) for p in names)
        if not compatible:
            return False
        prefix = name + '/'
        files = {p: r for p, r in receipt['files'].items() if p.startswith(prefix)}
        actual = {str(p.relative_to(directory)) for p in (directory / name).rglob('*') if p.is_file()}
        if ((directory / name).is_symlink() or any(p.is_symlink() for p in (directory / name).rglob('*'))
                or not files or actual != set(files)):
            return False
        for relative, record in files.items():
            path = directory / relative
            if (path.is_symlink() or not path.resolve().is_relative_to(directory.resolve()) or
                    path.stat().st_mode & 0o777 != record['mode'] or build_cache.sha(path) != record['sha256']):
                return False
        return True
    except (OSError, ValueError, KeyError, TypeError):
        return False


def writable_copy(directory):
    # copy2 preserves the read-only modes of old sealed kits. Only the new
    # private staging copy may be edited for relocation; producers stay intact.
    for path in directory.rglob('*'):
        if path.is_file():
            path.chmod(path.stat().st_mode | 0o200)


def copy_component(environment, source, target, name):
    if name == 'grpc':
        shutil.copytree(source, target, dirs_exist_ok=True)
        writable_copy(target)
        kit.relocate_pkgconfig(target, source)
        receipt = target / 'cspark-build-receipt.json'
        recorded = json.loads(receipt.read_text())
        recorded['files'] = {str(p.relative_to(target)): build_cache.sha(p)
                             for p in target.rglob('*') if p.is_file() and p != receipt}
        receipt.write_text(json.dumps(recorded, sort_keys=True))
    elif name == 'pg':
        shutil.copytree(source / 'install', target / 'install')
        shutil.copy2(source / 'portal-build.json', target / 'portal-build.json')
        writable_copy(target)
        kit.relocate_pkgconfig(target / 'install', source / 'install')
        kit.relocate_pg(target / 'install', source / 'install', environment.command)
    else:
        for path in source.iterdir():
            if path.name != 'package.json' and path.is_file() and (path.suffix in ('.h', '.so', '.dylib', '.json') or path.name.endswith('.tar.gz')):
                shutil.copy2(path, target / path.name)
        shutil.copytree(source / 'source/src/include', target / 'source/src/include')
        kit.stage_duckdb_core_headers(source, target)


def pg_producer_matches(source, expected, root):
    from test_environment import verify_pg
    try:
        stamp = json.loads((source / 'component-build.json').read_text())
        files = {str(p.relative_to(source)) for p in (source / 'install').rglob('*') if p.is_file()} | {'portal-build.json'}
        return (stamp['identity'] == expected and files == set(stamp['files']) and
            all((source / p).resolve().is_relative_to(source.resolve()) and
                build_cache.sha(source / p) == digest for p, digest in stamp['files'].items()) and verify_pg(root, source))
    except (OSError, ValueError, KeyError, TypeError):
        return False


def duckdb_source(environment, toolchain):
    """Find a verified install; cache locations never dictate reuse policy."""
    from duckdb_package import source_compatible, cached_source, identity as package_identity
    candidates = [environment.duckdb, *(Path(p) / 'duckdb' for p in (environment.args.cache_from or []))]
    for candidate in candidates:
        if source_compatible(environment.root, candidate, toolchain):
            return candidate
    expected = package_identity(environment.root)
    for cache in environment.args.cache_from or []:
        candidate = cached_source(environment.root, cache, expected)
        if candidate is not None:
            return candidate
    return None


def producer(environment, name, expected):
    root, args = environment.root, environment.args
    roots = [root]  # Never consume another active checkout's writable install.
    if name == 'grpc':
        source = grpc_install(root, roots, args.build_type)
        if source:
            return source
        environment.bootstrap('bootstrap_grpc.py', ['--destination', environment.grpc, '--jobs', str(args.build_jobs)])
        return build_cache.grpc_package(root, environment.grpc, args.build_type, args.build_jobs,
            build_cache.launcher(args.compiler_cache), environment.command, True)
    from test_environment import verify_duckdb
    if name == 'duckdb':
        from duckdb_package import source_compatible
        source = duckdb_source(environment, expected['inputs']['toolchain'])
        if source is None:
            source = environment.duckdb
            environment.bootstrap('bootstrap_duckdb.py', ['--cpp', '--request-cancellation',
                '--jobs', str(args.build_jobs), '--destination', source])
        if not source_compatible(root, source, expected['inputs']['toolchain']) or not verify_duckdb(root, source):
            raise kit.PackageError('DuckDB source/toolchain verification failed')
        return source
    # Legacy PG local receipts do not identify their compiler. Only a verified
    # old kit can supply this evidence; otherwise build in a fresh identity dir.
    source = environment.base / ('pg-component-' + kit.key_for(expected))
    stamp = source / 'component-build.json'
    from test_environment import verify_pg
    if not pg_producer_matches(source, expected, root):
        if (source / 'install').exists():
            raise kit.PackageError('PG producer identity missing or changed: ' + str(source))
        kit.preflight(pg_build=True)
        environment.bootstrap('bootstrap_pg.py', ['--deps', source, '--jobs', str(args.build_jobs)])
        if not verify_pg(root, source):
            raise kit.PackageError('PG producer verification failed')
        if identity(root, name, args.build_type) != expected:
            raise kit.PackageError('PG toolchain changed during construction')
        receipt = source / 'portal-build.json'
        portal = json.loads(receipt.read_text())
        portal['component_identity'] = expected
        receipt.write_text(json.dumps(portal, sort_keys=True))
        files = {str(p.relative_to(source)): build_cache.sha(p) for p in (source / 'install').rglob('*') if p.is_file()}
        files['portal-build.json'] = build_cache.sha(receipt)
        stamp.write_text(json.dumps({'identity': expected, 'files': files}, sort_keys=True))
    return source


def cached_duckdb_source(root, cache, expected):
    """Re-export declarations from a sealed component with identical binary inputs."""
    from duckdb_package import source_compatible
    parent = cache / 'components-v1' / 'duckdb'
    if (parent.parent.is_symlink() or parent.is_symlink() or
            not parent.resolve().is_relative_to(cache.resolve())):
        raise kit.PackageError('DuckDB source component path uses a symlink or escapes cache')
    def binary_inputs(record):
        if not isinstance(record, dict) or not isinstance(record.get('inputs'), dict):
            raise ValueError('Invalid component identity')
        return dict(record, inputs={key: value for key, value in record['inputs'].items()
                                    if key != 'headers'})
    for candidate in sorted(parent.glob('*')):
        if not candidate.is_dir() or candidate.is_symlink():
            continue
        try:
            recorded = json.loads((candidate / 'package.json').read_text())['identity']
            compatible = (candidate.name == kit.key_for(recorded) and
                          binary_inputs(recorded) == binary_inputs(expected))
        except (OSError, ValueError, KeyError, TypeError):
            continue
        if not compatible:
            continue
        if (any(path.is_symlink() for path in candidate.rglob('*')) or
                not kit.verify(candidate, recorded) or
                not source_compatible(root, candidate, expected['inputs']['toolchain'])):
            raise kit.PackageError('Compatible DuckDB component failed integrity checks: ' + str(candidate))
        return candidate
    return None


def acquire(environment, cache, name, prepare):
    started = time.monotonic()
    root, args = environment.root, environment.args
    expected = identity(root, name, args.build_type)
    directory = cache / 'components-v1' / name / kit.key_for(expected)
    if ((cache / 'components-v1').is_symlink() or directory.parent.is_symlink() or
            not directory.resolve().is_relative_to(cache.resolve())):
        raise kit.PackageError('Native component path escapes cache or uses symlink')

    def reusable():
        if not directory.exists() and not directory.is_symlink():
            return False
        if directory.is_symlink() or any(p.is_symlink() for p in directory.rglob('*')) or not kit.verify(directory, expected):
            raise kit.PackageError('Native component modified; preserving it: ' + str(directory))
        return True

    status = 'hit'
    if not reusable():
        if not prepare:
            raise kit.PackageError('Native component missing (' + name + '); run --prepare-only')
        directory.parent.mkdir(parents=True, exist_ok=True)
        with directory.with_suffix('.lock').open('a') as lock:
            fcntl.flock(lock, fcntl.LOCK_EX)
            if not reusable():
                source = cached_duckdb_source(root, cache, expected) if name == 'duckdb' else None
                if source is None:
                    for manifest in sorted(cache.glob('*/package.json')):
                        if old_component_matches(root, manifest.parent, name, expected):
                            source = manifest.parent / name
                            break
                kit.preflight()
                if source is None:
                    source = producer(environment, name, expected)
                    status = 'built'
                else:
                    status = 'imported'
                with tempfile.TemporaryDirectory(prefix=directory.name + '-preparing-', dir=directory.parent) as staging:
                    target = Path(staging) / 'install'
                    target.mkdir()
                    copy_component(environment, source, target, name)
                    if identity(root, name, args.build_type) != expected:
                        raise kit.PackageError('Native component inputs changed during preparation')
                    kit.seal(target, expected)
                    if not kit.verify(target, expected):
                        raise kit.PackageError('Native component failed integrity checks')
                    target.rename(directory)
            else:
                status = 'hit'
    info = {'key': directory.name, 'root': str(directory), 'status': status,
            'seconds': round(time.monotonic() - started, 3)}
    environment.component_package_info[name] = info
    print('Native component %s %s: %s' % (name, status, directory), flush=True)
    return directory


def acquire_all(environment, prepare):
    args = environment.args
    cache = Path(getattr(args, 'dependency_cache', None) or
        os.environ.get('CSPARK_DEPENDENCY_CACHE', Path.home() / '.cache/cspark/native-v1')).expanduser().resolve()
    if any(cache.is_relative_to(checkout) for checkout in checkouts(environment.root)):
        raise kit.PackageError('Native component cache must be outside all worktrees')
    environment.component_package_info = {}
    return {name: acquire(environment, cache, name, prepare) for name in ('duckdb', 'pg', 'grpc')}
