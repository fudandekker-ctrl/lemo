#!/usr/bin/env python3
"""Prepare checksum-pinned gRPC and the gitlink versions of its dependencies."""
import argparse
import concurrent.futures
import hashlib
import json
from pathlib import Path, PurePosixPath
import os
import posixpath
import shutil
import tarfile
import urllib.request
import uuid

VERSION = '1.76.0'
COMMIT = 'f5ffb68d8a2fd603dff16287e90a4ac571e1fec6'
ROOT = Path(__file__).resolve().parents[1]
LOCK = ROOT / 'scripts/grpc-sources.json'


def sha256(path):
    digest = hashlib.sha256()
    with Path(path).open('rb') as source:
        for chunk in iter(lambda: source.read(1024 * 1024), b''):
            digest.update(chunk)
    return digest.hexdigest()


def tar_content_sha256(path):
    """v1: sorted JSON records of name, mode, tar type, link and file SHA256.

    Gitiles archives carry request-time mtimes. Pin source content/permissions,
    ignoring only container metadata (mtime, owner and compression headers).
    """
    entries = []
    names = set()
    with tarfile.open(path) as bundle:
        for member in bundle:
            name = PurePosixPath(member.name)
            if name.is_absolute() or '..' in name.parts or not name.parts or str(name) in names:
                raise ValueError('Unsafe or duplicate source archive path')
            names.add(str(name))
            content = None
            if member.isfile():
                digest = hashlib.sha256()
                with bundle.extractfile(member) as source:
                    for chunk in iter(lambda: source.read(1024 * 1024), b''):
                        digest.update(chunk)
                content = digest.hexdigest()
            elif not (member.isdir() or member.issym() or member.islnk()):
                raise ValueError('Unsupported source archive entry')
            entries.append((str(name), member.mode, member.type.decode('ascii'), member.linkname, content))
    digest = hashlib.sha256()
    for entry in sorted(entries):
        digest.update(json.dumps(entry).encode('utf-8') + b'\n')
    return digest.hexdigest()


def archive_matches(path, pin):
    try:
        if 'tar_content_sha256' in pin:
            return tar_content_sha256(path) == pin['tar_content_sha256']
        return sha256(path) == pin['sha256']
    except (OSError, ValueError, EOFError, tarfile.TarError):
        return False


def verified(directory):
    try:
        receipt = json.loads((directory / 'grpc-source-provenance.json').read_text())
        return (receipt['lock_sha256'] == sha256(LOCK) and receipt['commit'] == COMMIT and
                all(sha256(directory / name) == digest for name, digest in receipt['files'].items()))
    except (OSError, ValueError, KeyError):
        return False


def extract(archive, destination, strip_root=True):
    destination.mkdir(parents=True)
    with tarfile.open(archive) as bundle:
        members = bundle.getmembers()
        links = []
        for member in members:
            name = PurePosixPath(member.name)
            if name.is_absolute() or '..' in name.parts:
                raise RuntimeError('Unsafe source archive path')
            target = destination / str(name)
            if member.issym() or member.islnk():
                link = PurePosixPath(member.linkname)
                resolved = PurePosixPath(posixpath.normpath(str(name.parent / link) if member.issym() else str(link)))
                if (link.is_absolute() or resolved.is_absolute() or '..' in resolved.parts
                        or (strip_root and (not resolved.parts or resolved.parts[0] != name.parts[0]))):
                    raise RuntimeError('Unsafe source archive link')
                links.append((member, target, resolved))
            elif member.isdir():
                target.mkdir(parents=True, exist_ok=True)
            elif member.isfile():
                target.parent.mkdir(parents=True, exist_ok=True)
                with bundle.extractfile(member) as source, target.open('wb') as out:
                    shutil.copyfileobj(source, out)
                target.chmod(member.mode & 0o777)
            else:
                raise RuntimeError('Unsupported source archive entry')
        # Install links last, so no archive write can traverse a symlink.
        for member, target, resolved in links:
            target.parent.mkdir(parents=True, exist_ok=True)
            if member.issym():
                target.symlink_to(member.linkname)
            else:
                original = destination / str(resolved)
                if not original.is_file() or original.is_symlink():
                    raise RuntimeError('Unsupported source hard link')
                os.link(original, target)
    if not strip_root:
        return destination
    roots = list(destination.iterdir())
    if len(roots) != 1 or not roots[0].is_dir():
        raise RuntimeError('Expected one source archive root')
    return roots[0]


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--destination', type=Path, required=True)
    parser.add_argument('--jobs', type=int, default=4)
    parser.add_argument('--check-only', action='store_true')
    args = parser.parse_args()
    directory = args.destination.resolve()
    if verified(directory):
        return
    if args.check_only:
        raise SystemExit('gRPC source provenance/checksum mismatch')
    pins = json.loads(LOCK.read_text())
    cache = directory.parent.parent / 'grpc-downloads'
    cache.mkdir(parents=True, exist_ok=True)

    def acquire(pin):
        archive = cache / pin['archive']
        if archive.is_file() and archive_matches(archive, pin):
            return archive
        temporary = archive.with_name(archive.name + '.download-' + uuid.uuid4().hex[:8])
        url = pin.get('url') or 'https://codeload.github.com/' + pin['repository'] + '/tar.gz/' + pin['commit']
        for attempt in range(3):
            try:
                with urllib.request.urlopen(url, timeout=120) as source, temporary.open('wb') as out:
                    shutil.copyfileobj(source, out)
                if not archive_matches(temporary, pin):
                    raise RuntimeError('Source checksum mismatch: ' + pin['name'])
                temporary.replace(archive)
                return archive
            except OSError:
                if attempt == 2:
                    raise
        raise RuntimeError('Source acquisition failed')

    with concurrent.futures.ThreadPoolExecutor(max_workers=min(args.jobs, 4)) as pool:
        archives = list(pool.map(acquire, pins))
    staging = directory.with_name(directory.name + '-preparing-' + uuid.uuid4().hex[:8])
    staging.mkdir(parents=True)
    root = None
    try:
        for index, (pin, archive) in enumerate(zip(pins, archives)):
            extracted = extract(archive, staging / str(index), pin.get('strip_root', True))
            if pin['name'] == 'grpc':
                root = extracted
            else:
                target = root / 'third_party' / pin['name']
                if target.exists():
                    if any(target.iterdir()):
                        raise RuntimeError('Nonempty gitlink directory in gRPC archive: ' + str(target))
                    target.rmdir()
                target.parent.mkdir(parents=True, exist_ok=True)
                extracted.rename(target)
        files = {str(path.relative_to(root)): sha256(path)
                 for path in sorted(root.rglob('*')) if path.is_file()}
        (root / 'grpc-source-provenance.json').write_text(json.dumps({
            'commit': COMMIT, 'lock_sha256': sha256(LOCK), 'files': files}, sort_keys=True) + '\n')
        if directory.exists():
            directory.rename(directory.with_name(directory.name + '-retained-' + uuid.uuid4().hex[:8]))
        root.rename(directory)
    finally:
        shutil.rmtree(staging)
    if not verified(directory):
        raise SystemExit('gRPC source provenance verification failed')


if __name__ == '__main__':
    main()
