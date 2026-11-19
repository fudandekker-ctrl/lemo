"""Install the checksum-pinned upstream binary while building Dockerfile.ccache."""
import hashlib
from pathlib import Path
import tarfile

ARCHIVE_SHA256 = '80cab87bd510eca796467aee8e663c398239e0df1c4800a0b5dff11dca0b4f18'
BINARY_SHA256 = '6ee70bdae1d33d1d2a20b97d6a5632cb78130e93a00ec4158c98e5e23d0e08d9'


def install(archive, prefix):
    if hashlib.sha256(archive.read_bytes()).hexdigest() != ARCHIVE_SHA256:
        raise ValueError('ccache release archive checksum mismatch')
    with tarfile.open(archive) as bundle:
        for name, relative, mode in (
                ('ccache', 'bin/ccache', 0o755),
                ('LICENSE.adoc', 'share/licenses/ccache/LICENSE.adoc', 0o644)):
            member = bundle.getmember('ccache-4.10.2-linux-x86_64/' + name)
            if not member.isfile():
                raise ValueError('ccache release member must be a regular file')
            data = bundle.extractfile(member).read()
            if name == 'ccache' and hashlib.sha256(data).hexdigest() != BINARY_SHA256:
                raise ValueError('ccache executable checksum mismatch')
            target = prefix / relative
            target.parent.mkdir(parents=True, exist_ok=True)
            target.write_bytes(data)
            target.chmod(mode)


if __name__ == '__main__':
    install(Path('/tmp/ccache-4.10.2-linux-x86_64.tar.xz'), Path('/usr/local'))
