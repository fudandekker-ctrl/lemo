#!/usr/bin/env python3
"""Install checksum-pinned, signed DuckDB v2.0.0 extensions for supported pinned platforms."""
import argparse
import gzip
import hashlib
import pathlib
import platform
import subprocess
import tempfile
from repository_downloads import copy_archive

ROOT = pathlib.Path(__file__).resolve().parents[1] / '.deps' / 'duckdb_extensions'
PLATFORM_PINS = {'osx_arm64': {'avro': '680ddca413fb5d17169907581a3ca47920fc67d413e9ee54ab3eb6380d3bd1b6',
               'iceberg': '11db9cb14ca5391eb59838055a3c5c5a5d83c827f7b15a255ac5f6d3187bc414',
               'httpfs': '6aea2d728cb7eedb978ca264ce190e31284271e9ea4f68b2424bf20806b46638'},
 'linux_amd64': {'avro': '35447cb42ade2f723f53416ee336dc9ee30ba3584f290e01165398c80f56fd92',
                 'iceberg': 'ddc8e8f4af60e6e3accffa1b38043c328c810db91215d6299f29cc933655bf1a',
                 'httpfs': 'ee6c7d7e60a5da1b6f6bf6156b4298b55ddce0496a5bfe628bd6ab6d47eb8e3e'},
 'linux_arm64': {'avro': '1d240802771737ae14695b9d544ecac170832f38dda9a3edcb674ee1d546c2ca',
                 'iceberg': 'dc5fc010b24a044ec2dc34294d8d251f481560cfbd5819c22f1fb1b6cc0032ae',
                 'httpfs': 'f524888fc7d74cc0c6c4a8f7ed5beedac5b12e71cb426503f882c72ce6afbd43'}}


def native_platform():
    system, machine = platform.system(), platform.machine().lower()
    if system == "Darwin" and machine == "arm64":
        return "osx_arm64"
    if system == "Linux" and platform.libc_ver()[0] == "glibc":
        return {"x86_64": "linux_amd64", "amd64": "linux_amd64", "aarch64": "linux_arm64", "arm64": "linux_arm64"}.get(machine)
    return None


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--platform', choices=PLATFORM_PINS, help='DuckDB extension platform; defaults to host')
    parser.add_argument('--destination', type=pathlib.Path, help='installation/cache directory')
    args = parser.parse_args()
    native = native_platform()
    target = args.platform or native
    if target is None:
        parser.error('host has no extension pins; specify a pinned --platform and independent --destination')
    if target != native and args.destination is None:
        parser.error('cross-platform preparation requires an explicit --destination')
    root = args.destination.resolve() if args.destination else ROOT
    if target != native and root == ROOT.resolve():
        parser.error('cross-platform artifacts cannot replace the default host extensions')
    root.mkdir(parents=True, exist_ok=True)
    for name, digest in PLATFORM_PINS[target].items():
        archive = root / (name + '.gz')
        if not archive.exists() or hashlib.sha256(archive.read_bytes()).hexdigest() != digest:
            copy_archive(pathlib.Path(__file__).resolve().parents[1], 'extensions/'+target+'/'+name+'.gz', digest, archive)
        if not archive.exists() or hashlib.sha256(archive.read_bytes()).hexdigest() != digest:
            with tempfile.TemporaryDirectory(dir=root) as temp:
                downloaded = pathlib.Path(temp) / 'extension.gz'
                subprocess.run(['curl', '-fL', '--max-time', '120',
                    f'https://extensions.duckdb.org/v2.0.0/{target}/{name}.duckdb_extension.gz',
                    '-o', str(downloaded)], check=True)
                if hashlib.sha256(downloaded.read_bytes()).hexdigest() != digest:
                    raise RuntimeError(f'{name} extension checksum mismatch')
                downloaded.replace(archive)
        payload = gzip.decompress(archive.read_bytes())
        destination = root / (name + '.duckdb_extension')
        temporary = destination.with_suffix('.tmp')
        temporary.write_bytes(payload)
        temporary.replace(destination)
        print(f'{target}/{name}: verified {digest}')

if __name__ == '__main__':
    main()
