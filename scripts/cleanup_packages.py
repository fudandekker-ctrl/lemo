"""Retire redundant copies only when a full, verified installation survives."""
import hashlib
import os
from pathlib import Path
import re
import tarfile

import build_cache
import cleanup_common as core
import metadata_package
import native_package


def candidates(report):
    for family in ('native-v1', 'metadata-v1'):
        base = core.CACHE / family
        for path in sorted(base.glob('*.tar.gz')):
            if re.fullmatch('[a-f0-9]{24}', path.name[:-7]):
                yield archive, str(path), {}
            else:
                core.review(report, path, 'unknown archive identity', kind='dependency')
    for tree in report['worktrees']:
        root = Path(tree['worktree'])
        for path in (root / '.deps/test-runner/grpc-builds').glob('*/install'):
            if re.fullmatch('[a-f0-9]{20}', path.parent.name):
                yield grpc_duplicate, str(path), dict(checkout=str(root))


def references(report, target):
    """Cover live build/deployment configuration, transitive package inputs and links."""
    roots = [Path(tree['worktree']) for tree in report['worktrees']]
    if set(roots) != {Path(r[9:]) for r in core.git('worktree', 'list', '--porcelain', '-z').split('\0')
                      if r.startswith('worktree ')}:
        raise ValueError('worktree list changed')
    bases = [core.CACHE / family for family in ('native-v1', 'metadata-v1', 'cppgc-v1')]
    for key in ('LEMO_DEPENDENCY_CACHE', 'LEMO_METADATA_DEPENDENCY_CACHE'):
        if os.environ.get(key):
            bases.append(Path(os.environ[key]).expanduser().absolute())
    tokens = [str(target), str(target.relative_to(core.CACHE)) if target.is_relative_to(core.CACHE)
              else str(target.relative_to(target.parents[4]))]
    if target.name.endswith('.tar.gz'):
        tokens.append(target.name)
    commands = core.output('ps', '-axo', 'command=')
    if any(token in text for token in tokens for text in [commands, *os.environ.values()]):
        raise ValueError('explicit environment or process reference')
    if any(not root.is_dir() or root.resolve() != root for root in roots):
        raise ValueError('incomplete checkout inventory')
    needles = [os.fsencode(token) for token in tokens]
    for base in dict.fromkeys(roots + bases):
        if base.resolve() != base:
            raise ValueError(f'redirected search root: {base}')
        if not base.exists():
            continue
        pending = [base]
        while pending:
            folder = pending.pop()
            with os.scandir(folder) as entries:
                for entry in entries:
                    name = entry.name
                    if entry.is_symlink():
                        dest = Path(entry.path).resolve()
                        if dest.is_relative_to(target) or target.is_relative_to(dest):
                            raise ValueError(f'symbolic link reference: {entry.path}')
                    elif entry.is_dir(follow_symlinks=False):
                        if name != '.git' and entry.path != str(target):
                            pending.append(Path(entry.path))
                    elif entry.is_file(follow_symlinks=False) and (name == 'CMakeCache.txt' or name.endswith(
                            ('.ninja', '.cmake', '.conf', '.ini', '.yaml', '.yml', '.toml', '.json'))):
                        if name == 'report.json' and ('test-runner' in folder.parts or folder.name.startswith('cleanup-local-')):
                            continue
                        if name.startswith('cleanup-') and folder.name == 'runs':
                            continue
                        data = Path(entry.path).read_bytes()
                        if any(token in data for token in needles):
                            raise ValueError(f'configuration or package reference: {entry.path}')
    if report['apply']:
        core.check_idle(target)


def matches_archive(path, install, manifest):
    """Compare the sealed files without extracting any archive paths."""
    expected = dict(manifest['files'])
    expected['package.json'] = dict(sha256=build_cache.sha(install / 'package.json'))
    try:
        with tarfile.open(path, 'r:gz') as archive_file:
            for member in archive_file:
                record = expected.pop(member.name, None)
                if (not record or not member.isfile() or member.size != (install / member.name).stat().st_size
                        or member.mode & 0o777 != (install / member.name).stat().st_mode & 0o777):
                    return False
                sha = hashlib.sha256()
                with archive_file.extractfile(member) as stream:
                    for block in iter(lambda: stream.read(1024 * 1024), b''):
                        sha.update(block)
                if sha.hexdigest() != record['sha256']:
                    return False
        return not expected
    except (tarfile.TarError, EOFError):
        return False


def archive(item, report, log):
    path = Path(item['target'])
    key = path.name[:-7]
    install = path.parent / key
    checksum = path.with_name(path.name + '.sha256')
    lock = path.parent / (key + '.lock')
    item.update(lock=str(lock), retained=str(install), key=key)
    with core.locked(lock) as check:
        def validate():
            check()
            for member in (path, checksum, install / 'package.json'):
                core.regular(member)
            manifest = core.read_json(install / 'package.json')
            identity = manifest['identity']
            if (native_package.key_for(identity) != key or (install / '.keep').exists()
                    or (path.parent / (key + '.keep')).exists()):
                raise ValueError('retained or mismatched package')
            if path.parent.name == 'metadata-v1':
                verified = metadata_package.verify(install, identity)
            else:
                verified = 'pins' in identity and 'grpc' in identity and native_package.verify(install, identity)
            if not verified:
                raise ValueError('installation or external inputs failed verification')
            digest = build_cache.sha(path)
            if checksum.read_text().strip() != digest or not matches_archive(path, install, manifest):
                raise ValueError('archive differs from verified install')
            item.update(receipt=build_cache.sha(install / 'package.json'), sha256=digest)
            references(report, path)
        validate()
        core.reclaim(item, report, log, [path, checksum], validate)


def grpc_duplicate(item, report, log):
    source = Path(item['target'])
    root = Path(item['checkout'])
    # A surviving producer build may still need its installation. Check that
    # cheap, local signal before scanning every checkout under the package lock.
    staging = source.parent / 'build/CMakeCache.txt'
    if staging.exists() and os.fsencode(source) in staging.read_bytes():
        item.update(state='retained', reason=f'producer still configured for this install: {staging}')
        core.review(report, source, item['reason'], kind='producer staging')
        return
    receipt = source / 'lemo-build-receipt.json'
    identity = core.read_json(receipt)['identity']
    if native_package.key_for(identity)[:20] != source.parent.name:
        raise ValueError('producer identity mismatch')
    expected = dict(format=1, component='grpc', layout=1, inputs=identity)
    shared = core.CACHE / 'native-v1/components-v1/grpc' / native_package.key_for(expected)
    lock = shared.with_suffix('.lock')
    item.update(retained=str(shared), package_lock=str(lock))
    with core.runner_lock(item, root) as runner, core.locked(lock) as package:
        def validate():
            runner()
            package()
            if (not build_cache.verified(source, identity) or not native_package.verify(shared, expected)
                    or not build_cache.verified(shared, identity) or (source / 'package.json').exists()):
                raise ValueError('producer or retained gRPC component is incomplete')
            original = core.read_json(receipt)['files']
            replacement = core.read_json(shared / 'lemo-build-receipt.json')['files']
            if set(original) != set(replacement):
                raise ValueError('different gRPC exports')
            for name in original:
                if original[name] == replacement[name]:
                    continue
                if not name.endswith('.pc'):
                    raise ValueError(f'different gRPC file: {name}')
                lines = (source / name).read_text().replace(str(source), '${prefix}').splitlines()
                relocated = '\n'.join('prefix=${pcfiledir}/../..' if line.startswith('prefix=') else line
                                      for line in lines) + '\n'
                if (shared / name).read_text() != relocated:
                    raise ValueError(f'non-relocation difference: {name}')
            item.update(receipt=build_cache.sha(receipt), retained_receipt=build_cache.sha(shared / 'package.json'))
            references(report, source)
        validate()
        core.reclaim(item, report, log, [source], validate, checkout=root)
