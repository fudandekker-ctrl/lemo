"""Disposable console session directories, protected by cooperating process leases."""
from contextlib import contextmanager
import fcntl
import os
from pathlib import Path
import re
import shutil
import subprocess
import uuid

_SESSION = re.compile(r'resident-(?:[a-z0-9_]{8}|[0-9a-f]{32})\Z')


def _open_lock(path):
    return os.fdopen(os.open(path, os.O_RDWR | os.O_CREAT | os.O_NOFOLLOW, 0o600), 'a+b')


@contextmanager
def _namespace(base):
    with _open_lock(base / '.sessions.lock') as guard:
        fcntl.flock(guard, fcntl.LOCK_EX)
        yield


def _legacy_console_running():
    # Old versions did not publish leases. Conservatively leave unmarked
    # directories alone while another official console process may own them.
    result = subprocess.run(['ps', '-axww', '-o', 'pid=,command='], capture_output=True,
                            text=True, check=True, timeout=2)
    for line in result.stdout.splitlines():
        fields = line.strip().split(None, 1)
        if len(fields) != 2 or int(fields[0]) == os.getpid():
            continue
        command = fields[1]
        if '--frontend-dir' in command and ('modules/application/console/server.py' in command or
                                           re.search(r'(?:^|\s)server\.py(?:\s|$)', command)):
            return True
    return False


class SessionWorkspace:
    def __init__(self, base):
        self.base = Path(base).resolve()
        self.base.mkdir(parents=True, exist_ok=True)
        self.root = self.base / ('resident-' + uuid.uuid4().hex)
        self.lock_path = self.base / ('.' + self.root.name + '.lock')
        with _namespace(self.base):
            self.lease = _open_lock(self.lock_path)
            try:
                fcntl.flock(self.lease, fcntl.LOCK_EX | fcntl.LOCK_NB)
                self.root.mkdir()
            except BaseException:
                self.lease.close()
                raise

    def collect_stale(self):
        """Called only by the background cleaner; failed removals remain retryable."""
        errors = []
        legacy_busy = None
        for path in self.base.iterdir():
            if not _SESSION.fullmatch(path.name) or path.is_symlink() or not path.is_dir():
                continue
            if path == self.root:
                continue
            lock_path = self.base / ('.' + path.name + '.lock')
            lease = None
            try:
                if not lock_path.exists() and legacy_busy is None:
                    legacy_busy = _legacy_console_running()
                with _namespace(self.base):
                    if not path.is_dir() or path.is_symlink():
                        continue
                    if not lock_path.exists() and legacy_busy is not False:
                        continue
                    lease = _open_lock(lock_path)
                    try:
                        fcntl.flock(lease, fcntl.LOCK_EX | fcntl.LOCK_NB)
                    except BlockingIOError:
                        lease.close()
                        lease = None
                        continue
                # The external lease survives partial rmtree failure. Never
                # hold the namespace lock across potentially slow deletion.
                shutil.rmtree(path)
                with _namespace(self.base):
                    lock_path.unlink(missing_ok=True)
            except Exception as error:
                errors.append(str(error)[:256])
            finally:
                if lease:
                    lease.close()
        # Recover a crash between lease creation and directory publication, or
        # between successful directory deletion and lease-file retirement.
        for path in self.base.glob('.resident-*.lock'):
            name = path.name[1:-5]
            if not _SESSION.fullmatch(name):
                continue
            try:
                with _namespace(self.base):
                    if (self.base / name).exists() or path.is_symlink() or not path.exists():
                        continue
                    with _open_lock(path) as lease:
                        try:
                            fcntl.flock(lease, fcntl.LOCK_EX | fcntl.LOCK_NB)
                        except BlockingIOError:
                            continue
                        path.unlink()
            except Exception as error:
                errors.append(str(error)[:256])
        return errors

    def remove(self):
        # Caller has fenced new work and drained all query/download users.
        if self.root.exists():
            shutil.rmtree(self.root)
        with _namespace(self.base):
            self.lock_path.unlink(missing_ok=True)
            self.lease.close()
