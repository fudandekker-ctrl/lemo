"""Reclaim only the dedicated project compiler cache."""
import fcntl
import hashlib
import os
from pathlib import Path
import re
import shutil
import stat
import subprocess
import time

import cleanup_common as core
from cleanup_common import raise_error, save

TAG = b'Signature: 8a477f597d28d172789f06886806bc55'
DAY = 86400


def snapshot(path, cutoff):
    """Estimate by mtime. ccache alone decides which entries are old enough."""
    totals = dict(entries=0, allocated_bytes=0, logical_bytes=0,
                  estimated_old_bytes=0, estimated_old_entries=0)
    device = path.stat().st_dev
    identity = hashlib.sha256()
    tagged = set()
    for directory, dirs, files in os.walk(path, onerror=raise_error):
        dirs.sort()
        parent = Path(directory)
        parts = parent.relative_to(path).parts
        for name in sorted(dirs + files):
            item = parent / name
            s = item.lstat()
            if s.st_uid != os.getuid() or s.st_dev != device:
                raise ValueError(f'foreign owner or filesystem: {item}')
            if stat.S_ISDIR(s.st_mode):
                if not parts and name not in ('tmp', 'lock'):
                    if not re.fullmatch('[0-9a-f]', name):
                        raise ValueError(f'unexpected cache directory: {item}')
                    tag = item / 'CACHEDIR.TAG'
                    # Eviction creates empty stats-only buckets without tags.
                    if not tag.is_symlink() and tag.is_file() and tag.read_bytes().startswith(TAG):
                        tagged.add(name)
                elif parts and parts[0] not in ('tmp', 'lock') and not re.fullmatch('[0-9a-f]', name):
                    raise ValueError(f'unexpected cache subtree: {item}')
                continue
            if not stat.S_ISREG(s.st_mode) or s.st_nlink != 1:
                raise ValueError(f'linked or special file: {item}')
            if not parts or parts[0] in ('tmp', 'lock') or name in ('CACHEDIR.TAG', 'stats'):
                continue
            if parts[0] not in tagged:
                raise ValueError(f'no ccache tag: {item}')
            if not re.fullmatch('[0-9a-f]{40}', ''.join(parts) + name):
                raise ValueError(f'unrecognized entry: {item}')
            identity.update(str((item, s.st_ino, s.st_ctime_ns, s.st_size)).encode())
            totals['entries'] += 1
            totals['allocated_bytes'] += s.st_blocks * 512
            totals['logical_bytes'] += s.st_size
            if s.st_mtime < cutoff:
                totals['estimated_old_entries'] += 1
                totals['estimated_old_bytes'] += s.st_blocks * 512
    totals['identity'] = identity.hexdigest()
    totals['free_bytes'] = shutil.disk_usage(path).free
    return totals


def manage_cache(item, report, log):
    path = Path(item['target'])
    if not path.exists() and not path.is_symlink():
        item['state'] = 'absent'
        return
    if path.resolve() != path or not path.is_dir() or path.stat().st_uid != os.getuid():
        raise ValueError('unsafe cache root')
    identity = path.stat()
    item.update(device=identity.st_dev, inode=identity.st_ino)
    cutoff = time.time() - report['days'] * DAY
    item['before'] = snapshot(path, cutoff)
    if not item['before']['entries']:
        item['state'] = 'empty'
        return
    if not report['apply']:
        item['state'] = 'preview'
        return
    tool = shutil.which('ccache')
    if not tool or '--evict-older-than' not in core.output(tool, '--help'):
        raise ValueError('ccache age eviction unavailable')
    if Path(core.output(tool, '--get-config', 'cache_dir').strip()) != path:
        raise ValueError('active ccache directory differs from project cache')
    fd = os.open(path, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        item.update(lock=str(path), state='planned',
                    command=[tool, '--dir', str(path), '--evict-older-than', f"{report['days']}d"])
        save(log, report)
        core.check_idle(path)
        if not os.path.samestat(os.fstat(fd), identity) or path.resolve() != path:
            raise ValueError('cache root changed')
        if snapshot(path, cutoff)['identity'] != item['before']['identity']:
            raise BlockingIOError('cache changed during scan')
        if not os.path.samestat(path.stat(), identity) or path.resolve() != path:
            raise ValueError('cache root changed')
        item['state'] = 'deleting'
        save(log, report)
        try:
            subprocess.run(item['command'], check=True, stdout=subprocess.DEVNULL)
        finally:
            item['after'] = snapshot(path, cutoff)
            for key in ('allocated_bytes', 'entries'):
                item['removed_' + key] = item['before'][key] - item['after'][key]
        item['state'] = 'completed'
    finally:
        os.close(fd)
