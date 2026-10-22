#!/usr/bin/env python3
"""Install checksum-pinned PostgreSQL 17.4 for the unified frontend."""
import argparse
import hashlib
import os
from pathlib import Path
import subprocess
import tarfile
import urllib.request

VERSION = '17.4'
SHA256 = 'c4605b73fea11963406699f949b966e5d173a7ee0ccaef8938dec0ca8a995fe7'
URL = f'https://ftp.postgresql.org/pub/source/v{VERSION}/postgresql-{VERSION}.tar.bz2'

def execute(args, **kwargs):
    return subprocess.run([str(x) for x in args], check=True, text=True, **kwargs)

def prepare(deps):
    deps.mkdir(parents=True, exist_ok=True)
    archive = deps / f'postgresql-{VERSION}.tar.bz2'
    if not archive.exists():
        urllib.request.urlretrieve(URL, archive)
    if hashlib.sha256(archive.read_bytes()).hexdigest() != SHA256:
        raise RuntimeError('PostgreSQL archive checksum mismatch')
    source = deps / f'postgresql-{VERSION}'
    if not source.exists():
        with tarfile.open(archive) as tar:
            for m in tar.getmembers():
                if not (deps / m.name).resolve().is_relative_to(deps.resolve()):
                    raise RuntimeError('unsafe archive member')
            tar.extractall(deps)
    install = deps / 'install'
    if not (install / 'bin/pg_config').exists():
        commands = [ ['./configure',f'--prefix={install}','--without-icu','--without-readline','--without-zlib'], ['make',f'-j{min(os.cpu_count() or 2,8)}'], ['make','install'] ]
        for name, cmd in zip(('configure','build','install'),commands):
            with (deps / f'{name}.log').open('w') as log:
                execute(cmd,cwd=source,stdout=log,stderr=subprocess.STDOUT)
    actual = subprocess.check_output([str(install / 'bin/pg_config'),'--version'],text=True).strip()
    if actual != 'PostgreSQL '+VERSION:
        raise RuntimeError('unexpected PG version: '+actual)
    return install

if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--deps', type=Path, default=Path(__file__).resolve().parents[1]/'.deps/pg')
    args = parser.parse_args()
    print(prepare(args.deps.resolve()))
