#!/usr/bin/env python3
"""Preview or apply independent local cleanup rules for this repository."""
import argparse
from collections import Counter
from functools import partial, update_wrapper
import json
import os
from pathlib import Path
import shutil
import sys
import tempfile
import time

import cleanup_common as core
import cleanup_build
import cleanup_cache
import cleanup_fixtures
import cleanup_git
import cleanup_packages
from cleanup_common import save


def jobs(report, targeted):
    if targeted:
        for action, key in ((cleanup_git.retired_worktree, 'retired_worktree'),
                            (cleanup_git.branch, 'unused_branch'), (cleanup_build.orphan_objects, 'idle_build')):
            for target in report[key]:
                yield action, target, {}
        return
    yield cleanup_cache.manage_cache, str(core.CACHE / 'ccache'), {}
    if report['ccache_only']:
        return
    try:
        report.update(cleanup_git.inventory(core.CACHE))
        cleanup_git.discover(report)
    except core.ERRORS as exc:
        report['inventory_error'] = str(exc)
        return
    for tree in report['worktrees']:
        root = Path(tree['worktree'])
        if root.resolve() != root or not root.is_dir():
            continue
        try:
            fixtures, binaries = cleanup_fixtures.history(root, report)
            build = root / 'build/test-runner'
            if (build / 'build.ninja').is_file():
                yield cleanup_build.orphan_objects, str(root), {}
                if (build / 'CTestTestfile.cmake').is_file():
                    rule = cleanup_build.executables
                    yield update_wrapper(partial(rule, binaries=binaries), rule), str(root), {}
            if (root / 'runs').is_dir():
                yield from cleanup_fixtures.candidates(root, report, fixtures)
        except core.ERRORS as exc:
            core.review(report, root, exc, kind='checkout')
    yield from cleanup_packages.candidates(report)


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__, allow_abbrev=False)
    parser.add_argument('--apply', action='store_true', help='execute the selected cleanup instead of previewing it')
    parser.add_argument('--days', type=int, default=3, help='keep recently used entries (default 3 days)')
    parser.add_argument('--ccache-only', action='store_true', help='omit Git and directory inventory')
    parser.add_argument('--unused-branch', action='append', default=[], metavar='NAME=TIP',
                        help='local branch independently checked for inactive users, repeatable')
    parser.add_argument('--idle-build', action='append', default=[], metavar='CHECKOUT',
                        help='check orphan Mach-O objects in an idle checkout, repeatable')
    parser.add_argument('--retired-worktree', action='append', default=[], metavar='CHECKOUT=TIP',
                        help='evacuated linked checkout independently checked for archived chats, repeatable')
    args = parser.parse_args(argv)
    targeted = bool(args.unused_branch or args.idle_build or args.retired_worktree)
    if targeted and (args.ccache_only or args.days != 3):
        parser.error('branch/build targets do not include ccache')
    if not 1 <= args.days <= 36500:
        parser.error('--days must be between 1 and 36500')
    report = dict(started=time.time(), pid=os.getpid(), session=os.getsid(0),
                  root=str(core.ROOT), free_before=shutil.disk_usage(core.ROOT).free, items=[], follow_up=[], **vars(args))
    log = None
    if args.apply:
        runs = core.ROOT / 'runs'
        if runs.resolve() != runs:
            parser.error('redirected report directory')
        runs.mkdir(exist_ok=True)
        log = Path(tempfile.mkdtemp(dir=runs, prefix='cleanup-local-')) / 'report.json'
        report['report'] = str(log)
        print(log, file=sys.stderr, flush=True)
    for action, target, options in jobs(report, targeted):
        item = dict(action=action.__name__, target=target, state='planned' if args.apply else 'preview')
        item.update(options)
        report['items'].append(item)
        try:
            action(item, report, log)
            if item['state'] == 'planned':
                item['state'] = 'empty'
        except core.ERRORS as exc:
            state = 'error' if item['state'] == 'deleting' else 'skipped'
            item.update(state=state, reason=str(exc))
            core.review(report, target, exc, kind=item['action'])
        save(log, report)
    report['removed_allocated_bytes'] = sum(i.get('removed_allocated_bytes', 0) for i in report['items'])
    report['summary'] = dict(states=dict(Counter(i['state'] for i in report['items'])),
                             follow_up=dict(Counter(i['kind'] for i in report['follow_up'])))
    report['finished'] = time.time()
    report['free_after'] = shutil.disk_usage(core.ROOT).free
    report['free_change'] = report['free_after'] - report['free_before']
    save(log, report)
    print(json.dumps(report, indent=2))
    return int(any(i['state'] in ('skipped', 'error') for i in report['items']) or 'inventory_error' in report)


if __name__ == '__main__':
    raise SystemExit(main())
