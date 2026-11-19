#!/usr/bin/env python3
"""Install checksum-pinned PostgreSQL 17.4 for the unified frontend."""
import argparse
import hashlib
import os
import json
import shutil
from pathlib import Path
import subprocess
import tarfile
import urllib.request
from repository_downloads import copy_archive

VERSION = '17.4'
SHA256 = 'c4605b73fea11963406699f949b966e5d173a7ee0ccaef8938dec0ca8a995fe7'
URL = f'https://ftp.postgresql.org/pub/source/v{VERSION}/postgresql-{VERSION}.tar.bz2'

def execute(args, **kwargs):
    return subprocess.run([str(x) for x in args], check=True, text=True, **kwargs)

def prepare(deps, jobs=None):
    jobs = jobs if jobs is not None else min(os.cpu_count() or 2, 8)
    if jobs < 1:
        raise ValueError('jobs must be positive')
    deps.mkdir(parents=True, exist_ok=True)
    archive = deps / f'postgresql-{VERSION}.tar.bz2'
    if not archive.exists():
        copy_archive(Path(__file__).resolve().parents[1], archive.name, SHA256, archive)
    if not archive.exists():
        previous = Path(__file__).resolve().parents[1] / '.deps/pg' / archive.name
        if previous.exists():
            shutil.copy2(previous, archive)
        else:
            urllib.request.urlretrieve(URL, archive)
    if hashlib.sha256(archive.read_bytes()).hexdigest() != SHA256:
        raise RuntimeError('PostgreSQL archive checksum mismatch')
    patch = Path(__file__).resolve().parents[1] / 'patches/postgresql/0001-portal-engine.patch'
    patch_sha = hashlib.sha256(patch.read_bytes()).hexdigest()
    manifest = deps / 'portal-build.json'
    if manifest.exists() and json.loads(manifest.read_text()).get('patch_sha256') != patch_sha:
        raise RuntimeError('PG patch changed; use a fresh --deps directory to preserve the previous build')
    installed = deps / 'install/bin/pg_config'
    if installed.exists() and not (deps/'install/include/postgresql/server/tcop/portal_engine.h').exists():
        raise RuntimeError('Existing vanilla PG installation is preserved; use a fresh --deps directory')
    source = deps / f'postgresql-{VERSION}'
    if not source.exists():
        with tarfile.open(archive) as tar:
            for m in tar.getmembers():
                if not (deps / m.name).resolve().is_relative_to(deps.resolve()):
                    raise RuntimeError('unsafe archive member')
            tar.extractall(deps)
    applied = source / '.cspark-portal-patch'
    if not applied.exists():
        execute(['patch', '-p1', '--forward', '--batch', '-i', patch.resolve()], cwd=source)
        applied.write_text(patch_sha+'\n')
    elif applied.read_text().strip() != patch_sha:
        raise RuntimeError('PG source patch digest mismatch; use a fresh --deps directory')
    install = deps / 'install'
    if not (install / 'bin/pg_config').exists():
        commands = [ ['./configure',f'--prefix={install}','--without-icu','--without-readline','--without-zlib'], ['make',f'-j{jobs}'], ['make','install'] ]
        for name, cmd in zip(('configure','build','install'),commands):
            with (deps / f'{name}.log').open('w') as log:
                execute(cmd,cwd=source,stdout=log,stderr=subprocess.STDOUT)
    actual = subprocess.check_output([str(install / 'bin/pg_config'),'--version'],text=True).strip()
    if actual != 'PostgreSQL '+VERSION:
        raise RuntimeError('unexpected PG version: '+actual)
    manifest.write_text(json.dumps({'postgres_version':VERSION,'archive_sha256':SHA256,
                                    'patch_sha256':patch_sha,'portal_abi':2},indent=2)+'\n')
    return install

if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--deps', type=Path, default=Path(__file__).resolve().parents[1]/'.deps/pg-portal')
    parser.add_argument('--jobs', type=int, default=min(os.cpu_count() or 2, 8))
    args = parser.parse_args()
    print(prepare(args.deps.resolve(), args.jobs))
