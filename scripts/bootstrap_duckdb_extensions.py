#!/usr/bin/env python3
"""Install checksum-pinned, signed DuckDB v1.4.3 extensions for supported pinned platforms."""
import argparse
import gzip
import hashlib
import pathlib
import platform
import subprocess
import tempfile

ROOT = pathlib.Path(__file__).resolve().parents[1] / '.deps' / 'duckdb_extensions'
PLATFORM_PINS = {'osx_arm64': {'avro': 'd303c0c81e9c66cfcef9fcb5c9d5660a74b20319954d2d13dd22b0d148c1eec2',
               'iceberg': 'e1a509adfe0307a0241e3b5f5253daef2390325987ec875f336287039ba67569',
               'httpfs': '0bfb6befcc4708d42cf6898e47fe5ea33e983f9490c7da1e9760e8c2a71b60eb'},
 'linux_amd64': {'avro': 'a3ea3e3b2f281c5e69535f309e6cd813b1c554a7e5eb0b818292f6e6d88f736d',
                 'iceberg': '3ada04dc853d106eb8fd2def056d31c6058dd2858810af43f7f05fae11f695e9',
                 'httpfs': '786b8e1aea9b49bb3072dba9f553d84c1a9aa042e9351124bb3ec2753b221227'},
 'linux_arm64': {'avro': 'e226c6ecbd890081ab15bfd3b665e35bcffafbd078fb3348b5ad4eb848d1a555',
                 'iceberg': '014de40480fe171b1982bea409482cd59e6767dfa2dc15bd1972439dbd1dea40',
                 'httpfs': '662e96fe6c39724be7977649314b92eadf3a9a0c6127c3a3e96611480d6ad04b'}}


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
            with tempfile.TemporaryDirectory(dir=root) as temp:
                downloaded = pathlib.Path(temp) / 'extension.gz'
                subprocess.run(['curl', '-fL', '--max-time', '120',
                    f'https://extensions.duckdb.org/v1.4.3/{target}/{name}.duckdb_extension.gz',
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
