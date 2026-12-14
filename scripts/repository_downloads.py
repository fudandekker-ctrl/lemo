"""Read and prepare checksum-pinned materials from this Git checkout."""
from contextlib import contextmanager
import hashlib
import json
import os
from pathlib import Path
import shutil
import subprocess
import tempfile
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
    return os.environ.get('LEMO_DOWNLOADS_DIR')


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


@contextmanager
def material_preparation(enabled):
    # Bootstrap subprocesses use the same policy as the runner's input checks.
    name = 'LEMO_PREPARE_LFS_MATERIALS'
    previous = os.environ.get(name)
    os.environ[name] = '1' if enabled else '0'
    try:
        yield
    finally:
        if previous is None:
            os.environ.pop(name, None)
        else:
            os.environ[name] = previous


def prepare_lfs_archive(root, path, item, pointer):
    relative = item['path']
    try:
        indexed_pointer = subprocess.check_output(
            ['git', 'show', ':' + relative], cwd=root, stderr=subprocess.PIPE, timeout=10)
        if pointer is None:
            pointer = indexed_pointer
        expected = ['version https://git-lfs.github.com/spec/v1',
                    'oid sha256:' + item['sha256'], 'size ' + str(item['size'])]
        if pointer.decode('ascii').splitlines() != expected:
            raise DownloadError('Git LFS pointer disagrees with the downloads manifest: ' + relative)
        if indexed_pointer != pointer:
            raise DownloadError('Preserving changed Git index for material: ' + relative)

        with tempfile.TemporaryDirectory(dir=path.parent, prefix='.lemo-lfs-') as temporary:
            staged = Path(temporary) / 'archive'
            env = dict(os.environ, GIT_TERMINAL_PROMPT='0')
            env.pop('GIT_LFS_SKIP_SMUDGE', None)
            with staged.open('wb') as output:
                result = subprocess.run(
                    ['git-lfs', 'smudge', '--', relative], cwd=root, env=env,
                    input=pointer, stdout=output, stderr=subprocess.PIPE, timeout=120)
            if result.returncode:
                raise DownloadError('Git LFS could not prepare ' + relative + ': ' +
                                    result.stderr.decode(errors='replace').strip())
            if staged.stat().st_size != item['size'] or sha256(staged) != item['sha256']:
                raise DownloadError('Prepared Git LFS archive checksum/size mismatch: ' + relative)
            if path.is_symlink():
                raise DownloadError('Git LFS destination changed during preparation: ' + relative)
            if path.exists():
                with path.open('rb') as current:
                    initial = current.read(len(pointer) + 1)
                if initial != pointer:
                    if path.stat().st_size == item['size'] and sha256(path) == item['sha256']:
                        refresh_material_index(root, relative, pointer)
                        return
                    raise DownloadError('Git LFS destination changed during preparation: ' + relative)
            staged.replace(path)
            refresh_material_index(root, relative, pointer)
    except (subprocess.SubprocessError, FileNotFoundError, UnicodeError) as error:
        raise DownloadError('Could not prepare Git LFS archive ' + relative + ': ' + str(error)) from error


def refresh_material_index(root, relative, pointer):
    # Like Git LFS 3.6.1 singleCheckout.Run: refresh only the checked-out path.
    # Never replace a staged pointer with the manifest's version.
    indexed = subprocess.check_output(
        ['git', 'show', ':' + relative], cwd=root, stderr=subprocess.PIPE, timeout=10)
    if indexed != pointer:
        raise DownloadError('Preserving changed Git index for material: ' + relative)
    subprocess.run(
        ['git', '-c', 'core.filemode=false', 'update-index', '-q', '-z', '--stdin'], cwd=root,
        input=os.fsencode(relative) + b'\0', stdout=subprocess.PIPE,
        stderr=subprocess.PIPE, check=True, timeout=120)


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
            or (path.exists() and not path.is_file())):
        raise DownloadError('Repository download unavailable: ' + name)
    pointer = None
    if path.is_file():
        with path.open('rb') as stream:
            header = stream.read(42)
            if header.startswith(b'version https://git-lfs.github.com/spec/v1'):
                pointer = header + stream.read(1024)
    if pointer is not None or not path.is_file():
        if (os.environ.get('LEMO_PREPARE_LFS_MATERIALS') == '1' and not configured_directory()
                and path.parent.resolve() == path.parent and path.parent.is_dir()):
            prepare_lfs_archive(root, path, item, pointer)
            return path
        elif pointer is not None:
            raise DownloadError('Unmaterialized Git LFS download: ' + name + '; run git lfs pull')
        else:
            raise DownloadError('Repository download unavailable: ' + name + '; run git lfs pull')
    if path.stat().st_size != item['size'] or sha256(path) != item['sha256']:
        raise DownloadError('Repository download checksum/size mismatch: ' + name)
    if (os.environ.get('LEMO_PREPARE_LFS_MATERIALS') == '1' and not configured_directory()
            and (root / '.git').exists()):
        try:
            attributes = subprocess.check_output(
                ['git', 'check-attr', '-z', 'filter', '--', item['path']], cwd=root, timeout=10)
            if attributes.split(b'\0')[-2] == b'lfs':
                pointer = (f'version https://git-lfs.github.com/spec/v1\n'
                           f'oid sha256:{item["sha256"]}\nsize {item["size"]}\n').encode('ascii')
                refresh_material_index(root, item['path'], pointer)
        except subprocess.SubprocessError as error:
            raise DownloadError('Could not refresh Git LFS material: ' + name + ': ' + str(error)) from error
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
