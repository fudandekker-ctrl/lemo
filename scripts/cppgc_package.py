"""Immutable standalone cppgc packages; GN builds remain checkout-owned."""
import fcntl
import json
from pathlib import Path
import shutil
import subprocess
import tempfile
import time
import os
import tarfile
import uuid

import repository_downloads
from native_package import unpack

import bootstrap_cppgc as adapter
from dependency_reuse import checkouts
from native_package import PackageError, key_for, seal, verify


# Canonical v1 packaging layout, audited at 880cb48f4. Discovery/import
# helpers do not change its bytes or ABI; change this revision for layout changes.
PACKAGE_RECIPE_V1 = '34cdae93b752b2da3fd2241278ee936860a815151aeee5efdf3f0000abb3ba42'


def identity(root, build_type):
    try:
        collector = adapter.identity(root, build_type)
    except (OSError, ValueError, RuntimeError, subprocess.SubprocessError) as error:
        raise PackageError('cppgc toolchain/SDK identity failed: ' + str(error)) from error
    return {'format': 1, 'gc_layout_contract': 'concrete-type-callbacks-v1', 'collector': collector,
            'package_recipe': PACKAGE_RECIPE_V1}


def install_matches(root, directory, expected):
    try:
        manifest = json.loads((Path(directory) / 'cppgc-manifest.json').read_text())
        return manifest['identity'] == expected['collector'] and adapter.verified(root, directory)
    except (OSError, ValueError, KeyError):
        return False


def archive_name(expected):
    return 'cppgc-prebuilt-' + key_for(expected) + '.tar.gz'


def prebuilt_archive(root, expected):
    manifest = repository_downloads.manifest(root, required=False)
    if manifest is None: return None
    name = archive_name(expected)
    if not any(p['name'] == name for p in manifest['files']):
        return None
    return repository_downloads.archive(root, name)


def unpack_prebuilt(archive, directory, expected):
    try:
        unpack(archive, directory, expected)
    except (tarfile.TarError, EOFError) as error:
        raise PackageError('Invalid cppgc prebuilt archive: ' + str(archive)) from error


def check_prebuilt(root, expected):
    archive = prebuilt_archive(root, expected)
    if archive is not None:
        with tempfile.TemporaryDirectory(prefix='cppgc-prebuilt-check-') as temporary:
            unpack_prebuilt(archive, Path(temporary), expected)
            if not install_matches(root, Path(temporary), expected):
                raise PackageError('cppgc prebuilt source/toolchain/ABI mismatch')
    return archive


def import_prebuilt(root, directory, expected):
    archive = prebuilt_archive(root, expected)
    if archive is None:
        return False
    if directory.exists() or directory.is_symlink():
        raise PackageError('Preserving unverified cppgc destination: ' + str(directory))
    directory.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(prefix=directory.name + '.partial-', dir=directory.parent) as temporary:
        target = Path(temporary) / 'install'; target.mkdir()
        unpack_prebuilt(archive, target, expected)
        if not install_matches(root, target, expected) or identity(root, expected['collector']['build_type']) != expected:
            raise PackageError('cppgc prebuilt source/toolchain/ABI mismatch')
        target.rename(directory)
    return True


def export_downloads(environment):
    """Export an already verified install; never prepare or compile one."""
    root, args = environment.root, environment.args
    expected = identity(root, args.build_type)
    source = acquire(environment, False)
    existing = check_prebuilt(root, expected)
    if existing is not None:
        return {'path': str(existing), 'key': key_for(expected), 'status': 'existing'}
    base = repository_downloads.directory(root)
    destination = base / 'cppgc'; destination.mkdir(parents=True, exist_ok=True)
    temporary = destination / (archive_name(expected) + '.' + uuid.uuid4().hex[:8] + '.preparing')
    try:
        with tarfile.open(temporary, 'w:gz', compresslevel=1) as stream:
            for path in sorted(source.rglob('*')):
                if path.is_file(): stream.add(path, arcname=str(path.relative_to(source)), recursive=False)
        with tempfile.TemporaryDirectory(prefix='cppgc-export-check-') as check:
            unpack_prebuilt(temporary, Path(check), expected)
            if not install_matches(root, Path(check), expected):
                raise PackageError('Exported cppgc prebuilt failed artifact validation')
        sha = repository_downloads.sha256(temporary)
        archive = destination / ('cppgc-prebuilt-' + key_for(expected) + '-' + sha[:24] + '.tar.gz')
        if archive.exists():
            if repository_downloads.sha256(archive) != sha: raise PackageError('Existing cppgc archive modified')
        else:
            temporary.replace(archive)
    finally:
        temporary.unlink(missing_ok=True)
    manifest_path = base / 'manifest.json'
    manifest = json.loads(manifest_path.read_text())
    manifest['files'] = [p for p in manifest['files'] if p['name'] != archive_name(expected)]
    manifest['files'].append({'name': archive_name(expected), 'path': 'downloads/cppgc/' + archive.name,
        'sha256': sha, 'size': archive.stat().st_size, 'cppgc_identity': expected,
        'url': 'verified standalone cppgc install; pinned sources in scripts/cppgc-sources.json'})
    manifest['files'].sort(key=lambda p: p['name'])
    updated = manifest_path.with_suffix('.preparing.json')
    updated.write_text(json.dumps(manifest, indent=2) + '\n'); updated.replace(manifest_path)
    return {'path': str(archive), 'key': key_for(expected), 'sha256': sha, 'status': 'exported'}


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
            if not import_prebuilt(root, directory, expected):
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
                imported = not install_matches(root, source, expected) and import_prebuilt(root, directory, expected)
                if imported:
                    status = 'imported'
                    environment.cppgc_package_info = {'status': status, 'path': str(directory),
                        'seconds': time.monotonic() - started, 'identity': expected}
                    return directory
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

if __name__ == '__main__':
    import argparse
    from types import SimpleNamespace
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--export-downloads', action='store_true', required=True)
    parser.add_argument('--build-type', choices=['Debug', 'Release', 'RelWithDebInfo'], default='Debug')
    parser.add_argument('--cppgc-root', type=Path)
    parser.add_argument('--cppgc-dependency-cache', type=Path)
    parser.add_argument('--result', type=Path, required=True)
    args = parser.parse_args(); args.dependency_reuse = 'auto'
    root = Path(__file__).resolve().parents[1]
    environment = SimpleNamespace(root=root, base=root / '.deps/test-runner', args=args)
    result = export_downloads(environment)
    args.result.write_text(json.dumps(result, indent=2) + '\n')
