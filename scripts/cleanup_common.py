"""Safety checks and atomic reporting shared by local cleanup rules."""
from contextlib import contextmanager
import fcntl
import hashlib
import json
import os
from pathlib import Path
import shutil
import stat
import subprocess

ROOT = Path(__file__).resolve().parents[1]
CACHE = Path.home() / '.cache/lemo'
ERRORS = (ValueError, OSError, RuntimeError, subprocess.SubprocessError, KeyError, TypeError, AttributeError)


def output(*args):
    return subprocess.check_output(args, text=True, errors='surrogateescape')


def raise_error(error):
    raise error


def check_idle(path):
    for command in output('ps', '-axo', 'comm=').splitlines():
        if Path(command.strip()).name in {'ccache', 'ninja', 'ninja-build', 'clang', 'clang++',
                                          'cc1', 'cc1plus', 'gcc', 'g++'}:
            raise BlockingIOError('build process present')
    # Ignore our own advisory lock, but protect other processes using the directory itself.
    own = False
    for line in output('lsof', '-nP', '-Fpn').splitlines():
        if line.startswith('p'):
            own = line == f'p{os.getpid()}'
        if not own and (line == f'n{path}' or line.startswith(f'n{path}/')):
            raise BlockingIOError(f'open files under {path}')
    for command in output('ps', '-axo', 'pid=,command=').splitlines():
        pid, _, args = command.strip().partition(' ')
        if pid != str(os.getpid()) and str(path) in args:
            raise BlockingIOError(f'process uses {path}')


def save(path, report):
    if path:
        tmp = path.with_suffix('.tmp')
        tmp.write_text(json.dumps(report, indent=2) + '\n')
        tmp.replace(path)


def git(*args):
    if any(os.environ.get(k) for k in ('GIT_DIR', 'GIT_WORK_TREE', 'GIT_COMMON_DIR',
                                       'GIT_INDEX_FILE', 'GIT_OBJECT_DIRECTORY', 'GIT_NAMESPACE')):
        raise ValueError('Git environment overrides repository selection')
    return subprocess.check_output(
        ['git', '--no-optional-locks', '-C', ROOT, *args], text=True,
        env={**os.environ, 'GIT_NO_LAZY_FETCH': '1', 'GIT_NO_REPLACE_OBJECTS': '1',
             'GIT_TERMINAL_PROMPT': '0'}, timeout=30, stderr=subprocess.DEVNULL).strip()


def read_json(path):
    if path.resolve() != path or not path.is_file():
        raise ValueError(f'missing or redirected evidence: {path}')
    data = json.loads(path.read_bytes())
    if not isinstance(data, dict):
        raise ValueError(f'invalid record: {path}')
    return data


def review(report, path, reason, **evidence):
    report['follow_up'].append(dict(path=str(path), reason=str(reason), **evidence))


def regular(path):
    s = path.lstat()
    if (not stat.S_ISREG(s.st_mode) or s.st_nlink != 1 or s.st_uid != os.getuid()
            or path.resolve() != path):
        raise ValueError(f'foreign, special or linked file: {path}')
    return s


@contextmanager
def locked(path):
    original = regular(path)
    with path.open('rb') as handle:
        fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)

        def validate():
            if not all(os.path.samestat(s, original) for s in (os.fstat(handle.fileno()), regular(path))):
                raise ValueError(f'lock changed: {path}')
        validate()
        yield validate


@contextmanager
def runner_lock(item, root):
    if (not root.is_absolute() or root.resolve() != root or
            f'worktree {root}' not in git('worktree', 'list', '--porcelain', '-z').split('\0')):
        raise ValueError('expected an absolute registered checkout path')
    lock = root / 'runs/.test-runner.lock'
    tip = git('-C', root, 'rev-parse', 'HEAD')
    item.update(lock=str(lock), tip=tip)
    with locked(lock) as validate:
        def check():
            validate()
            if git('-C', root, 'rev-parse', 'HEAD') != tip:
                raise ValueError('checkout changed')
        yield check


def generated(root, paths):
    names = [str(path.relative_to(root)) for path in paths]
    for offset in range(0, len(names), 100):
        batch = names[offset:offset + 100]
        if (git('-C', root, '--literal-pathspecs', 'ls-files', '-z', '--', *batch)
                or set(git('-C', root, 'check-ignore', '--', *batch).splitlines()) != set(batch)):
            raise ValueError('tracked or non-ignored content')


def fingerprint(path):
    """Capture the complete allowed tree, including empty directories, before removal."""
    if path.resolve() != path or (path / '.keep').exists():
        raise ValueError(f'redirected or retained: {path}')
    device = path.parent.stat().st_dev
    digest = hashlib.sha256()
    size = 0

    def entries():
        yield path
        if stat.S_ISDIR(path.lstat().st_mode):
            for directory, dirs, files in os.walk(path, onerror=raise_error):
                dirs.sort()
                for name in dirs + sorted(files):
                    yield Path(directory) / name

    for member in entries():
        s = member.lstat()
        if (s.st_dev != device or s.st_uid != os.getuid()
                or member.name in ('.git', '.keep', 'postmaster.pid')
                or not (stat.S_ISDIR(s.st_mode) or (stat.S_ISREG(s.st_mode) and s.st_nlink == 1))):
            raise ValueError(f'protected or linked content: {member}')
        digest.update(os.fsencode(repr((member, s.st_dev, s.st_ino, s.st_ctime_ns, s.st_size))))
        size += s.st_blocks * 512
    return dict(path=str(path), identity=digest.hexdigest(), allocated_bytes=size)


def reclaim(item, report, log, paths, validate, *, checkout=None, remove=None):
    """Validate and journal one independently removable group under its owner's lock."""
    files = [fingerprint(path) for path in paths]
    if checkout:
        generated(checkout, paths)
    item.update(files=files, allocated_bytes=sum(f['allocated_bytes'] for f in files))
    if not report['apply']:
        return
    save(log, report)
    validate()
    if checkout:
        generated(checkout, paths)
    if files != [fingerprint(path) for path in paths]:
        raise ValueError('candidate changed before removal')
    item.update(state='deleting', removed_allocated_bytes=0)
    save(log, report)
    try:
        if remove:
            remove()
        else:
            for path, before in zip(paths, files):
                if fingerprint(path) != before:
                    raise ValueError(f'candidate changed: {path}')
                if path.is_dir():
                    shutil.rmtree(path)
                else:
                    path.unlink()
    finally:
        for path, entry in zip(paths, files):
            entry['state'] = 'error' if os.path.lexists(path) else 'removed'
            if entry['state'] == 'removed':
                item['removed_allocated_bytes'] += entry['allocated_bytes']
    item['state'] = 'completed' if all(f['state'] == 'removed' for f in files) else 'error'
