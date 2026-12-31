"""Inventory checkout ownership and check recoverability against live Git refs."""
import os
from pathlib import Path
import re
import subprocess
import time

import cleanup_common as core
from cleanup_common import output, save


def inventory(cache):
    """Separate evidence that needs judgment from automatically managed storage."""
    worktrees = []
    review = []
    targets = {}
    for record in core.git('worktree', 'list', '--porcelain', '-z').strip('\0').split('\0\0'):
        fields = dict(field.partition(' ')[::2] for field in record.split('\0'))
        path = Path(fields['worktree'])
        worktrees.append(fields)
        if not path.is_dir() or path.is_symlink():
            review.append(dict(path=str(path), reason='missing or redirected checkout'))
            continue
        for name, reason in [('build', 'check build targets and consumers'),
                             ('.deps', 'check producer receipts and installation references'),
                             ('runs', 'match fixtures to reports and unresolved failures')]:
            targets[path / name] = reason

    for name, env in [('native-v1', 'LEMO_DEPENDENCY_CACHE'),
                      ('metadata-v1', 'LEMO_METADATA_DEPENDENCY_CACHE'),
                      ('cppgc-v1', None)]:
        targets[cache / name] = 'check direct, transitive and rollback references'
        if env and os.environ.get(env):
            targets[Path(os.environ[env]).expanduser().absolute()] = 'explicit dependency cache'
    for path, reason in targets.items():
        try:
            if path.is_symlink():
                review.append(dict(path=str(path), reason='redirected path'))
            elif path.exists():
                blocks = int(output('du', '-sk', path).split()[0])
                if blocks:
                    review.append(dict(path=str(path), allocated_bytes=blocks * 1024, reason=reason))
        except (ValueError, OSError, subprocess.CalledProcessError) as exc:
            review.append(dict(path=str(path), reason=str(exc)))
    branches = core.git('for-each-ref', '--format=%(refname) %(objectname)', 'refs/heads')
    return dict(worktrees=worktrees, branches=dict(row.split() for row in branches.splitlines()),
                review=sorted(review, key=lambda row: -row.get('allocated_bytes', 0)))


def branch_proof(tip, cache=None):
    if cache is None:
        cache = {}
    for remote in core.git('remote').splitlines():
        try:
            url = core.git('remote', 'get-url', remote)
            # Local remotes and embedded credentials need separate review.
            if not re.fullmatch(r'(?:https://[\w.-]+/|git@[\w.-]+:)[\w./-]+', url):
                continue
            if remote not in cache:
                cache[remote] = ''
                cache[remote] = core.git('ls-remote', '--heads', '--tags', remote)
            refs = cache[remote]
            for line in refs.splitlines():
                sha, name = line.split()
                if not name.startswith(('refs/heads/', 'refs/tags/')):
                    continue
                try:
                    if name.startswith('refs/tags/') and not name.endswith('^{}') and core.git('cat-file', '-t', sha) != 'commit':
                        continue
                    core.git('merge-base', '--is-ancestor', tip, sha)
                except subprocess.CalledProcessError:
                    continue
                return dict(remote=remote, url=url, ref=name, commit=sha, checked=time.time())
        except subprocess.SubprocessError:
            continue
    raise ValueError('no live remote ancestry proof, check other refs or authenticated API')


def check_branch(ref, tip):
    core.git('check-ref-format', ref)
    # A rebase/bisect can detach HEAD without releasing the branch.
    common = Path(core.git('rev-parse', '--path-format=absolute', '--git-common-dir'))
    for directory in [common, *(common / 'worktrees').glob('*')]:
        if any(os.path.lexists(directory / marker) for marker in
               ('rebase-merge', 'rebase-apply', 'BISECT_START', 'sequencer')):
            raise ValueError('unfinished Git operation, check branch ownership')
    row = core.git('for-each-ref', '--format=%(refname) %(objectname) %(worktreepath)%(symref)', ref)
    if row != f'{ref} {tip}' or 'branch ' + ref + '\0' in core.git('worktree', 'list', '--porcelain', '-z'):
        raise ValueError('missing, changed, symbolic or checked-out branch')


def branch(item, report, log):
    name, separator, tip = item['target'].rpartition('=')
    if not separator or not re.fullmatch('[0-9a-f]{40}|[0-9a-f]{64}', tip):
        raise ValueError('expected local NAME=FULL_TIP')
    ref = 'refs/heads/' + name
    check_branch(ref, tip)
    item.update(proof=branch_proof(tip), ref=ref, tip=tip)
    if report['apply']:
        item['state'] = 'deleting'
        save(log, report)
        check_branch(ref, tip)
        core.git('update-ref', '--no-deref', '-d', ref, tip)
        if core.git('for-each-ref', '--format=%(refname)', ref):
            raise RuntimeError('branch still present')
        item['state'] = 'removed'


def discover(report):
    """The CLI cannot observe chat ownership. Never infer it from a clean index."""
    mounted = set()
    refs = {}
    for index, tree in enumerate(report['worktrees']):
        path = Path(tree['worktree'])
        mounted.add(tree.get('branch'))
        try:
            if path.resolve() != path or 'HEAD' not in tree:
                raise ValueError('missing or redirected worktree')
            status = core.git('-C', path, 'status', '--porcelain=v1', '--untracked-files=normal',
                              '--ignored=matching', '-z').split('\0')
            tree['changes'] = [s for s in status if s and not s.startswith('!!')]
            tree['ignored'] = [s[3:] for s in status if s.startswith('!! ')]
            if index == 0 or path == core.ROOT or 'locked' in tree or tree['changes']:
                tree['keep'] = 'primary, current, locked or modified checkout'
                continue
            if report['apply']:
                tree['proof'] = branch_proof(tree['HEAD'], refs)
            core.review(report, path, 'verify archived chats, outstanding work and ignored data',
                        tip=tree['HEAD'], kind='worktree')
        except core.ERRORS as exc:
            core.review(report, path, exc, kind='worktree')
    for ref, tip in report['branches'].items():
        if ref in mounted:
            continue
        evidence = dict(kind='branch', tip=tip)
        try:
            check_branch(ref, tip)
            if report['apply']:
                evidence['proof'] = branch_proof(tip, refs)
            core.review(report, ref, 'check associated chats and tasks before --unused-branch', **evidence)
        except core.ERRORS as exc:
            core.review(report, ref, exc, **evidence)


def retired_worktree(item, report, log):
    """Only explicitly identified, already evacuated linked worktrees. Never force."""
    raw, _, tip = item['target'].rpartition('=')
    root = Path(raw)

    def validate():
        records = core.git('worktree', 'list', '--porcelain', '-z').strip('\0').split('\0\0')
        row = next((r.split('\0') for r in records[1:] if r.startswith(f'worktree {root}\0')), [])
        if (not root.is_absolute() or root.resolve() != root or root == core.ROOT
                or f'HEAD {tip}' not in row or any(x.startswith(('locked', 'prunable')) for x in row)
                or core.git('-C', root, 'rev-parse', 'HEAD') != tip
                or core.git('-C', root, 'status', '--porcelain', '--ignored', '--untracked-files=all')
                or core.git('-C', root, 'ls-files', '--unmerged')
                or any(entry and entry[0] != 'H' for entry in core.git('-C', root, 'ls-files', '-v', '-z').split('\0'))
                or any((Path(core.git('-C', root, 'rev-parse', '--absolute-git-dir')) / marker).exists()
                       for marker in ('rebase-merge', 'rebase-apply', 'BISECT_START', 'sequencer', 'MERGE_HEAD'))):
            raise ValueError('checkout missing, changed, busy or has uncommitted/ignored data')
        core.check_idle(root)

    validate()
    item.update(proof=branch_proof(tip), tip=tip)
    if report['apply']:
        validate()
        item['state'] = 'deleting'
        save(log, report)
        core.git('worktree', 'remove', '--', str(root))
        if os.path.lexists(root) or f'worktree {root}' in core.git('worktree', 'list', '--porcelain', '-z').split('\0'):
            raise RuntimeError('worktree still present')
        item['state'] = 'removed'
