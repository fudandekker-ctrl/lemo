"""Read immutable, checksum-pinned preparation inputs from this Git checkout."""
import hashlib
import json
import os
from pathlib import Path
import shutil
import uuid


class DownloadError(OSError):
    pass


def sha256(path):
    result = hashlib.sha256()
    with Path(path).open('rb') as stream:
        for block in iter(lambda: stream.read(1024 * 1024), b''):
            result.update(block)
    return result.hexdigest()


def configured_directory():
    current = os.environ.get('LEMO_DOWNLOADS_DIR')
    legacy = os.environ.get('CSPARK_DOWNLOADS_DIR')
    if current and legacy and Path(current).expanduser().resolve() != Path(legacy).expanduser().resolve():
        raise DownloadError('conflicting environment settings: LEMO_DOWNLOADS_DIR and CSPARK_DOWNLOADS_DIR')
    return current or legacy


def directory(root):
    configured = configured_directory()
    return Path(configured).expanduser().resolve() if configured else Path(root).resolve() / 'downloads'


def manifest(root, required=True):
    path = directory(root) / 'manifest.json'
    if not path.is_file():
        if required or configured_directory():
            raise DownloadError('Repository downloads manifest missing: ' + str(path))
        return None
    value = json.loads(path.read_text())
    if value.get('format') != 1:
        raise DownloadError('Unsupported downloads manifest: ' + str(path))
    return value


def archive(root, name, expected=None):
    root = Path(root).resolve()
    data = manifest(root)
    if data is None:
        return None
    matches = [item for item in data['files'] if item['name'] == name]
    if len(matches) != 1:
        raise DownloadError('Repository download missing or ambiguous: ' + name)
    item = matches[0]
    if expected is not None and item['sha256'] != expected:
        raise DownloadError('Repository download pin differs from bootstrap: ' + name)
    base = directory(root)
    try:
        relative = Path(item['path']).relative_to('downloads')
    except ValueError as error:
        raise DownloadError('Invalid repository download path: ' + item['path']) from error
    path = base / relative
    if (not path.resolve().is_relative_to(base) or path.is_symlink()
            or not path.is_file()):
        raise DownloadError('Repository download unavailable: ' + name + '; run git lfs pull')
    with path.open('rb') as stream:
        if stream.read(42).startswith(b'version https://git-lfs.github.com/spec/v1'):
            raise DownloadError('Unmaterialized Git LFS download: ' + name + '; run git lfs pull')
    if path.stat().st_size != item['size'] or sha256(path) != item['sha256']:
        raise DownloadError('Repository download checksum/size mismatch: ' + name)
    return path


def copy_archive(root, name, expected, destination):
    source = archive(root, name, expected)
    if source is None:
        raise DownloadError('Repository downloads are required')
    destination = Path(destination)
    if destination.resolve().is_relative_to(directory(root)):
        raise DownloadError('Repository downloads are read-only preparation inputs')
    if destination.exists():
        if not destination.is_file() or sha256(destination) != expected:
            raise DownloadError('Preserving mismatched preparation archive: ' + str(destination))
        return True
    destination.parent.mkdir(parents=True, exist_ok=True)
    temporary = destination.with_name(destination.name + '.repo-copy-' + uuid.uuid4().hex[:8])
    try:
        shutil.copyfile(source, temporary)
        if sha256(temporary) != expected:
            raise DownloadError('Repository download changed while copying: ' + name)
        temporary.replace(destination)
    finally:
        temporary.unlink(missing_ok=True)
    return True


def python_arguments(root):
    data = manifest(root)
    if data is None:
        return None
    for item in data['files']:
        if item['path'].startswith('downloads/python/') and item['path'].endswith('.whl'):
            archive(root, item['name'], item['sha256'])
    wheel_directory = directory(root) / 'python'
    return ['--disable-pip-version-check', '--no-index', '--find-links', str(wheel_directory), '--require-hashes',
            '--requirement', str(wheel_directory / 'requirements-cp312.txt')]


def verify(root):
    data = manifest(root)
    if data is None:
        raise DownloadError('Repository downloads manifest missing')
    for item in data['files']:
        archive(root, item['name'], item['sha256'])
    return {'files': len(data['files']), 'bytes': sum(item['size'] for item in data['files'])}
