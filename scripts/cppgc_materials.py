"""Pinned offline Git materials for the existing cppgc build recipe."""
import json
import os
import re
from pathlib import Path
import shutil
import tarfile
import tempfile
import uuid

import repository_downloads
from bootstrap_cppgc import run, checkout, prepare_gn_history, digest

SOURCE_ARCHIVE = 'cppgc-sources.tar.gz'


def source_repositories(pins):
    return [('v8' if p['path'] == '.' else 'v8/' + p['path'], p) for p in pins['sources']] + [('gn', pins['gn'])]


def verify_source_material(material, pins):
    """Read-only source/ancestry check; never fetch, checkout or compile."""
    for relative, pin in source_repositories(pins):
        repository = Path(material) / relative
        if (repository.is_symlink() or (repository / '.git').is_symlink() or
                not repository.resolve().is_relative_to(Path(material).resolve())):
            raise RuntimeError('cppgc source repository escapes material owner: ' + relative)
        if not (repository / '.git').is_dir():
            raise RuntimeError('cppgc source repository missing: ' + relative)
        gitdir = repository / '.git'
        config = (gitdir / 'config').read_text()
        if ((gitdir / 'objects/info/alternates').exists() or list((gitdir / 'objects/pack').glob('*.promisor')) or
                re.search(r'(?im)^\s*(?:partialclone|promisor|worktree)\s*=|^\s*\[include', config)):
            raise RuntimeError('cppgc source must have self-contained Git objects: ' + relative)
        offline = dict(os.environ, GIT_ALLOW_PROTOCOL='', GIT_NO_LAZY_FETCH='1',
                       GIT_CONFIG_NOSYSTEM='1', GIT_CONFIG_GLOBAL=os.devnull)
        run(['git', '-C', repository, 'cat-file', '-e', pin['commit'] + '^{commit}'], env=offline)
        run(['git', '-C', repository, 'fsck', '--no-reflogs', '--no-dangling'], env=offline)
    prepare_gn_history(Path(material) / 'gn', pins['gn'], True)


def extract_source_archive(archive, target):
    target = Path(target)
    with tarfile.open(archive, 'r:gz') as stream:
        for entry in stream:
            path = target / entry.name
            if (Path(entry.name).is_absolute() or '..' in Path(entry.name).parts or
                    not path.resolve().is_relative_to(target.resolve()) or
                    not (entry.isdir() or entry.isfile())):
                raise RuntimeError('Unsafe cppgc source archive entry: ' + entry.name)
            if entry.isdir():
                path.mkdir(parents=True, exist_ok=True)
            else:
                path.parent.mkdir(parents=True, exist_ok=True)
                with stream.extractfile(entry) as source, path.open('xb') as output:
                    shutil.copyfileobj(source, output)
                path.chmod(entry.mode & 0o777)


def check_source_archive(root):
    archive = repository_downloads.archive(root, SOURCE_ARCHIVE)
    pins = json.loads((Path(root) / 'scripts/cppgc-sources.json').read_text())
    with tempfile.TemporaryDirectory(prefix='cppgc-source-check-') as temporary:
        extract_source_archive(archive, temporary)
        verify_source_material(temporary, pins)
    return archive


def ensure_source_material(root, material, pins):
    material = Path(material)
    if material.is_symlink() or not material.resolve().is_relative_to(Path(root).resolve()):
        raise RuntimeError('cppgc material must stay inside its checkout without symlinks')
    if material.exists():
        verify_source_material(material, pins)
        return
    archive = repository_downloads.archive(root, SOURCE_ARCHIVE)
    material.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(prefix='cppgc-source-import-', dir=material.parent) as temporary:
        extract_source_archive(archive, temporary)
        verify_source_material(temporary, pins)
        Path(temporary).rename(material)


def export_source_materials(root):
    """Explicit material acquisition only. No toolchain probe or build command."""
    root = Path(root)
    pins = json.loads((root / 'scripts/cppgc-sources.json').read_text())
    material = root / '.deps/test-runner/cppgc-source-export'
    material.mkdir(parents=True, exist_ok=True)
    for relative, pin in source_repositories(pins):
        print('Acquiring fixed cppgc source: ' + relative, flush=True)
        checkout(pin, material / relative, False)
    prepare_gn_history(material / 'gn', pins['gn'], False)
    verify_source_material(material, pins)
    base = repository_downloads.directory(root)
    destination = base / 'cppgc' / SOURCE_ARCHIVE
    destination.parent.mkdir(parents=True, exist_ok=True)
    temporary = destination.with_name(destination.name + '.' + uuid.uuid4().hex[:8] + '.preparing')
    try:
        with tarfile.open(temporary, 'w:gz') as stream:
            for relative, _ in source_repositories(pins):
                stream.add(material / relative / '.git', arcname=relative + '/.git')
        # Validate the exact exported bytes, including GN's full pinned history.
        with tempfile.TemporaryDirectory(prefix='cppgc-export-check-') as check:
            extract_source_archive(temporary, check)
            verify_source_material(check, pins)
        destination = destination.with_name('cppgc-sources-' + digest(temporary)[:24] + '.tar.gz')
        if destination.exists():
            if digest(destination) != digest(temporary): raise RuntimeError('Existing cppgc material archive changed')
        else:
            temporary.replace(destination)
    finally:
        temporary.unlink(missing_ok=True)
    manifest_path = base / 'manifest.json'
    manifest = json.loads(manifest_path.read_text())
    manifest['files'] = [p for p in manifest['files'] if p['name'] != SOURCE_ARCHIVE]
    manifest['files'].append({'name': SOURCE_ARCHIVE, 'path': 'downloads/cppgc/' + destination.name,
        'sha256': digest(destination), 'size': destination.stat().st_size,
        'url': 'pinned Git objects; commits and upstream URLs in scripts/cppgc-sources.json'})
    manifest['files'].sort(key=lambda p: p['name'])
    updated = manifest_path.with_suffix('.preparing.json')
    updated.write_text(json.dumps(manifest, indent=2) + '\n')
    updated.replace(manifest_path)
    return {'path': str(destination), 'sha256': digest(destination), 'repositories': len(source_repositories(pins))}


if __name__ == '__main__':
    import argparse
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--result', type=Path, required=True)
    args = parser.parse_args()
    result = export_source_materials(Path(__file__).resolve().parents[1])
    args.result.write_text(json.dumps(result, indent=2) + '\n')
