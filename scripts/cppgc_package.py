"""Immutable standalone cppgc packages; GN builds remain checkout-owned."""
import fcntl
import json
from pathlib import Path
import shutil
import subprocess
import tempfile
import time

import bootstrap_cppgc as adapter
from bootstrap_provenance import fingerprint
from dependency_reuse import checkouts
from native_package import PackageError, key_for, seal, verify


def identity(root, build_type):
    try:
        collector = adapter.identity(root, build_type)
    except (OSError, ValueError, RuntimeError, subprocess.SubprocessError) as error:
        raise PackageError('cppgc toolchain/SDK identity failed: ' + str(error)) from error
    return {'format': 1, 'gc_layout_contract': 'concrete-type-callbacks-v1', 'collector': collector,
            'package_recipe': fingerprint(root, ['scripts/cppgc_package.py'])}


def install_matches(root, directory, expected):
    try:
        manifest = json.loads((Path(directory) / 'cppgc-manifest.json').read_text())
        return manifest['identity'] == expected['collector'] and adapter.verified(root, directory)
    except (OSError, ValueError, KeyError):
        return False


def acquire(environment, prepare):
    started = time.monotonic()
    root, args = environment.root, environment.args
    expected = identity(root, args.build_type)
    explicit = getattr(args, 'cppgc_root', None)
    if explicit:
        directory = Path(explicit).expanduser().absolute()
        if not install_matches(root, directory, expected) or not verify(directory, expected):
            raise PackageError('Read-only --cppgc-root failed source/toolchain/artifact verification: ' + str(directory))
        environment.cppgc_package_info = {'status': 'explicit', 'path': str(directory), 'identity': expected}
        return directory
    if args.dependency_reuse == 'off':
        directory = environment.base / ('cppgc-' + key_for(expected))
        if not install_matches(root, directory, expected):
            if not prepare:
                raise PackageError('Standalone cppgc missing; run --prepare-only')
            environment.bootstrap('bootstrap_cppgc.py', ['--destination', directory,
                '--jobs', str(args.build_jobs), '--build-type', args.build_type])
        if not install_matches(root, directory, expected) or identity(root, args.build_type) != expected:
            raise PackageError('Checkout cppgc source/toolchain/build identity mismatch after preparation')
        environment.cppgc_package_info = {'status': 'checkout', 'path': str(directory), 'identity': expected}
        return directory
    cache = Path(getattr(args, 'cppgc_dependency_cache', None) or '~/.cache/cspark/cppgc-v1').expanduser().resolve()
    if any(cache.is_relative_to(checkout) for checkout in checkouts(root)):
        raise PackageError('cppgc package cache must be outside all worktrees')
    key = key_for(expected)
    directory = cache / key

    def reusable():
        if not directory.exists() and not directory.is_symlink():
            return False
        if directory.is_symlink() or not verify(directory, expected) or not install_matches(root, directory, expected):
            raise PackageError('cppgc package changed; preserving it for diagnosis: ' + str(directory))
        return True

    status = 'hit'
    if not reusable():
        if not prepare:
            raise PackageError('Shared cppgc package missing; run --prepare-only')
        cache.mkdir(parents=True, exist_ok=True)
        with (cache / (key + '.lock')).open('a') as lock:
            fcntl.flock(lock, fcntl.LOCK_EX)
            if not reusable():
                source = environment.base / ('cppgc-' + key)
                if not install_matches(root, source, expected):
                    environment.bootstrap('bootstrap_cppgc.py', ['--destination', source,
                        '--jobs', str(args.build_jobs), '--build-type', args.build_type])
                if not install_matches(root, source, expected) or identity(root, args.build_type) != expected:
                    raise PackageError('cppgc source/toolchain changed during preparation')
                temporary = Path(tempfile.mkdtemp(prefix=key + '.partial-', dir=cache))
                try:
                    shutil.copytree(source, temporary, dirs_exist_ok=True)
                    seal(temporary, expected)
                    if not verify(temporary, expected) or not install_matches(root, temporary, expected):
                        raise PackageError('cppgc package verification failed before publication')
                    temporary.rename(directory)
                finally:
                    if temporary.exists():
                        shutil.rmtree(temporary)
                status = 'built'
    environment.cppgc_package_info = {'status': status, 'path': str(directory),
                                      'seconds': time.monotonic() - started, 'identity': expected}
    return directory
