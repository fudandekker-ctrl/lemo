"""Immutable DuckDB installs shared by nightly worktrees; builds stay checkout-owned."""
import fcntl
import json
from pathlib import Path
import shutil
import tempfile
import time

import bootstrap_duckdb_cancel as adapter
from bootstrap_provenance import fingerprint
import build_cache
import native_package as kit
from dependency_reuse import checkouts
from native_package import PackageError, key_for, seal, verify


def identity(root):
    toolchain = adapter.toolchain_identity(root)
    return {'format': 1, 'toolchain': toolchain,
            'recipe': build_cache.sha(Path(__file__)),
            'core_headers': dict(kit.DUCKDB_CORE_HEADERS),
            'sources': fingerprint(root, adapter.SOURCES)}


def source_compatible(root, directory, toolchain):
    from test_environment import verify_duckdb
    try:
        receipt = json.loads((directory / 'cancel-build.json').read_text())
        return receipt.get('toolchain') == toolchain and verify_duckdb(root, directory)
    except (OSError, ValueError):
        return False


def lookup(root, cache):
    cache = Path(cache).expanduser().resolve()
    if any(cache.is_relative_to(checkout) for checkout in checkouts(root)):
        raise PackageError('DuckDB package cache must be outside all worktrees')
    expected = identity(root)
    directory = cache / key_for(expected)
    if directory.exists() or directory.is_symlink():
        if (directory.is_symlink() or any(p.is_symlink() for p in directory.rglob('*'))
                or not verify(directory, expected)):
            raise PackageError('DuckDB package modified; preserving it for diagnosis: ' + str(directory))
        return directory
    return None


def cached_source(root, cache, expected):
    """Read-only migration of a sealed package with unchanged binary inputs."""
    cache = Path(cache).expanduser().resolve()
    if not cache.is_dir():
        return None
    for candidate in sorted(cache.iterdir()):
        if not candidate.is_dir() or candidate.is_symlink():
            continue
        try:
            recorded = json.loads((candidate / 'package.json').read_text())['identity']
        except (OSError, ValueError, KeyError):
            continue
        if (candidate.name != key_for(recorded)
                or recorded.get('toolchain') != expected['toolchain']
                or recorded.get('sources') != expected['sources']):
            continue
        if (any(p.is_symlink() for p in candidate.rglob('*'))
                or not verify(candidate, recorded)
                or not source_compatible(root, candidate, expected['toolchain'])):
            raise PackageError('Compatible DuckDB source package failed integrity checks: ' + str(candidate))
        return candidate
    return None


def acquire(environment, cache, prepare):
    started = time.monotonic()
    root = environment.root
    directory = lookup(root, cache)
    status = 'hit'
    if directory is None:
        if not prepare:
            raise PackageError('Shared DuckDB package missing; run --prepare-only')
        cache = Path(cache).expanduser().resolve()
        expected = identity(root)
        key = key_for(expected)
        directory = cache / key
        cache.mkdir(parents=True, exist_ok=True)
        with (cache / (key + '.lock')).open('a') as lock:
            fcntl.flock(lock, fcntl.LOCK_EX)
            if lookup(root, cache) is None:
                from test_environment import verify_duckdb
                candidates = [environment.duckdb,
                              *(Path(p) / 'duckdb' for p in (environment.args.cache_from or []))]
                def compatible(path):
                    return source_compatible(root, path, expected['toolchain'])
                source = next((p for p in candidates if compatible(p)), None)
                if source is None:
                    source = cached_source(root, cache, expected) or environment.duckdb
                if not compatible(source):
                    environment.bootstrap('bootstrap_duckdb.py', ['--cpp', '--request-cancellation',
                        '--jobs', str(environment.args.build_jobs), '--destination', source])
                if not compatible(source) or identity(root) != expected:
                    raise PackageError('DuckDB provenance changed before publication')
                with tempfile.TemporaryDirectory(prefix=key + '-preparing-', dir=cache) as staging:
                    target = Path(staging) / 'install'
                    target.mkdir()
                    import bootstrap_duckdb
                    library = bootstrap_duckdb.ARTIFACTS[bootstrap_duckdb.native_target()][2]
                    for name in [*adapter.outputs(library), 'bootstrap-provenance.json']:
                        if name in {'source/extension/core_functions/include/' + relative
                                    for relative in kit.DUCKDB_CORE_HEADERS}:
                            continue
                        path = source / name
                        if path.is_dir():
                            shutil.copytree(path, target / name)
                        else:
                            (target / name).parent.mkdir(parents=True, exist_ok=True)
                            shutil.copy2(path, target / name)
                    kit.stage_duckdb_core_headers(source, target)
                    if not verify_duckdb(root, target):
                        raise PackageError('Copied DuckDB failed provenance verification')
                    seal(target, expected)
                    if not verify(target, expected) or not verify_duckdb(root, target):
                        raise PackageError('New DuckDB package failed integrity checks')
                    target.rename(directory)
                status = 'published'
    environment.duckdb_package_info = {'key': directory.name, 'root': str(directory),
                                      'status': status, 'seconds': time.monotonic() - started}
    print('Shared DuckDB package %s: %s' % (status, directory), flush=True)
    return directory
