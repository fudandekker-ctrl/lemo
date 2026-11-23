"""Pinned standalone Boost.Multiprecision/Config header snapshot; no SDK build."""
import argparse
import base64
import concurrent.futures
import hashlib
import json
from pathlib import Path
import shutil
import subprocess
import tarfile
import urllib.request
import uuid

from bootstrap_provenance import verify_receipt, write_receipt

ROOT = Path(__file__).resolve().parents[1]
VERSION = '1.84.0'
SOURCES = ['scripts/bootstrap_boost.py', 'scripts/bootstrap_provenance.py', 'scripts/boost-headers.json']
OUTPUTS = ['include', 'licenses']


def git_blob(data):
    return hashlib.sha1(b'blob ' + str(len(data)).encode() + b'\0' + data).hexdigest()


def manifest(root):
    value = json.loads((Path(root) / 'scripts/boost-headers.json').read_text())
    if value['version'] != VERSION:
        raise RuntimeError('Boost header manifest version differs')
    for module in value['modules']:
        if module['repository'] not in ('boostorg/multiprecision', 'boostorg/config', 'boostorg/boost'):
            raise RuntimeError('Unexpected Boost source repository')
        for entry in module['files']:
            path = Path(entry['path'])
            if path.is_absolute() or '..' in path.parts or not (entry['path'].startswith('include/boost/') or entry['path'] == 'LICENSE_1_0.txt'):
                raise RuntimeError('Unsafe Boost header manifest path')
    return value


def verified(root, destination):
    destination = Path(destination)
    try:
        return (not destination.is_symlink() and not any(p.is_symlink() for p in destination.rglob('*'))
                and (destination / 'include/boost/multiprecision/cpp_int.hpp').is_file()
                and (destination / 'include/boost/config.hpp').is_file()
                and verify_receipt(root, destination, SOURCES, OUTPUTS))
    except (OSError, ValueError):
        return False


def download(url, target):
    temporary = target.with_name(target.name + '.' + uuid.uuid4().hex[:8] + '.partial')
    if shutil.which('curl'):
        command = ['curl', '--fail', '--silent', '--show-error', '--location', '--retry', '2',
                   '--connect-timeout', '30', '--max-time', '120', '--output', str(temporary)]
        try:
            subprocess.run([*command, url], check=True)
        except subprocess.CalledProcessError:
            owner, repository, commit, path = url.removeprefix('https://raw.githubusercontent.com/').split('/', 3)
            api = 'https://api.github.com/repos/' + owner + '/' + repository + '/contents/' + path + '?ref=' + commit
            subprocess.run([*command, api], check=True)
            response = json.loads(temporary.read_text())
            if response.get('encoding') != 'base64' or response.get('type') != 'file':
                raise RuntimeError('GitHub API did not return a source file')
            temporary.write_bytes(base64.b64decode(response['content']))
    else:
        with urllib.request.urlopen(url, timeout=120) as source, temporary.open('xb') as output:
            shutil.copyfileobj(source, output)
    return temporary


def validate_bytes(entry, data):
    if len(data) != entry['size'] or git_blob(data) != entry['git_blob']:
        raise RuntimeError('Boost Git blob checksum mismatch: ' + entry['path'])


def prefill(archive, module, cache):
    """Archives are byte sources only: each header is checked against the Git tree.

    Stop after the complete expected set. A truncated source may supply complete
    objects, but can never count as a verified SDK or waive any header check.
    """
    entries = {entry['path']: entry for entry in module['files']}
    pending = set(entries)
    try:
        with tarfile.open(archive, 'r|gz') as source:
            for member in source:
                relative = member.name.split('/', 1)[-1]
                if relative not in pending:
                    continue
                if not member.isfile():
                    raise RuntimeError('Boost source objects must be regular files')
                data = source.extractfile(member).read()
                validate_bytes(entries[relative], data)
                target = cache / relative
                target.parent.mkdir(parents=True, exist_ok=True)
                if not target.exists():
                    target.write_bytes(data)
                else:
                    validate_bytes(entries[relative], target.read_bytes())
                pending.remove(relative)
                if not pending:
                    break
    except (tarfile.ReadError, EOFError):
        pass  # Missing objects still require individually verified downloads.


def install(root, destination, archive_cache, fetch=download):
    root, destination, archive_cache = Path(root), Path(destination), Path(archive_cache)
    if destination.exists():
        if verified(root, destination):
            return
        raise RuntimeError('Preserving unverified Boost destination: ' + str(destination))
    staging = destination.with_name(destination.name + '.preparing-' + uuid.uuid4().hex[:8])
    staging.mkdir(parents=True)
    try:
        for module in manifest(root)['modules']:
            name = module['repository'].split('/')[-1]
            cache = archive_cache / (name + '-' + module['commit'])
            cache.mkdir(parents=True, exist_ok=True)
            archive = archive_cache / (name + '-' + module['commit'] + '.tar.gz')
            if archive.exists():
                prefill(archive, module, cache)

            def obtain(entry):
                source = cache / entry['path']
                if not source.exists():
                    source.parent.mkdir(parents=True, exist_ok=True)
                    url = 'https://raw.githubusercontent.com/' + module['repository'] + '/' + module['commit'] + '/' + entry['path']
                    temporary = fetch(url, source)
                    validate_bytes(entry, temporary.read_bytes())
                    temporary.rename(source)
                data = source.read_bytes()
                validate_bytes(entry, data)
                target = staging / (entry['path'] if entry['path'].startswith('include/') else 'licenses/' + name + '/LICENSE_1_0.txt')
                target.parent.mkdir(parents=True, exist_ok=True)
                if target.exists() and target.read_bytes() != data:
                    raise RuntimeError('Boost modules provide conflicting headers')
                target.write_bytes(data)

            with concurrent.futures.ThreadPoolExecutor(max_workers=8) as pool:
                list(pool.map(obtain, module['files']))
        for name in ('include/boost/multiprecision/cpp_int.hpp', 'include/boost/config.hpp',
                     'licenses/boost/LICENSE_1_0.txt'):
            if not (staging / name).is_file():
                raise RuntimeError('Boost snapshot missing required header/license: ' + name)
        write_receipt(root, staging, SOURCES, OUTPUTS)
        if not verified(root, staging):
            raise RuntimeError('Boost staged header verification failed')
        staging.rename(destination)
    except BaseException:
        shutil.rmtree(staging)
        raise


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--destination', type=Path, required=True)
    args = parser.parse_args()
    destination = args.destination.absolute()
    if not destination.resolve().is_relative_to((ROOT / '.deps').resolve()):
        raise RuntimeError('Boost destination must stay in checkout .deps')
    print('Preparing pinned standalone Boost ' + VERSION, flush=True)
    install(ROOT, destination, ROOT / '.deps/boost-downloads')
    print('Verified Boost headers: ' + str(destination), flush=True)


if __name__ == '__main__':
    main()
