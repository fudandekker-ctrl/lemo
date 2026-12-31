"""Clean only idle, runner-owned, reproducible build products."""
import os
from pathlib import Path
import re
import stat

import build_cache
import cleanup_common as core
from cleanup_fixtures import unchanged


def graph(build):
    for path in (build / 'build.ninja', build / 'CMakeCache.txt'):
        core.regular(path)
    root = build.parent.parent
    if f'CMAKE_HOME_DIRECTORY:INTERNAL={root}' not in (build / 'CMakeCache.txt').read_text().splitlines():
        raise ValueError('CMake source mismatch')
    files = {}
    for path in build.rglob('*.ninja'):
        core.regular(path)
        files[path] = path.read_bytes()
    if b'# CMAKE generated file' not in files.get(build / 'build.ninja', b''):
        raise ValueError('unrecognized Ninja graph')
    return files


def clean(item, report, log, select):
    root = Path(item['target'])
    build = root / 'build/test-runner'
    with core.runner_lock(item, root) as check:
        files = graph(build)
        paths = list(select(build, files))
        if not paths:
            item['state'] = 'empty'
            return

        def validate():
            check()
            core.check_idle(build)
            current = graph(build)
            if files != current or paths != list(select(build, current)):
                raise ValueError('build graph or approved targets changed')

        core.reclaim(item, report, log, paths, validate, checkout=root)


def orphan_objects(item, report, log):
    def select(build, files):
        referenced = set()
        for body in files.values():
            referenced.update(re.findall(rb'CMakeFiles/[\w.-]+[.]dir/[\w./-]+[.](?:c|cpp|cc)[.]o', body))
        cutoff = (build / 'build.ninja').stat().st_mtime_ns
        for path in sorted((build / 'CMakeFiles').rglob('*.o')):
            rel = str(path.relative_to(build))
            if (not re.fullmatch(r'CMakeFiles/[\w.-]+[.]dir/[\w./-]+[.](?:c|cpp|cc)[.]o', rel)
                    or path.lstat().st_mtime_ns >= cutoff
                    or os.fsencode(rel) in referenced):
                continue
            core.regular(path)
            with path.open('rb') as stream:
                header = stream.read(16)
            if header[:4] == bytes.fromhex('cffaedfe') and header[12:] == b'\x01\0\0\0':
                yield path
    clean(item, report, log, select)


def executables(item, report, log, binaries):
    validating = False

    def select(build, files):
        nonlocal validating
        ctest = build / 'CTestTestfile.cmake'
        core.regular(ctest)
        registered = set(re.findall(r'^add_test\(\S+ "([^"]+)"', ctest.read_text(), re.M))
        ninja = files[build / 'build.ninja'].decode()
        linked = set(re.findall(r'^build ([\w.-]+_test): CXX_EXECUTABLE_LINKER__', ninja, re.M))
        prepared = build / 'test-runner.json'
        retained = core.read_json(prepared).get('artifacts_sha256', {}) if prepared.exists() else {}
        for name in sorted(linked):
            path = build / name
            if str(path) not in registered or not path.is_file() or str(path) in retained:
                continue
            if not core.regular(path).st_mode & stat.S_IXUSR:
                continue
            digest = build_cache.sha(path)
            rows = binaries.get((str(path), digest))
            if not rows or not all(ok for _, _, ok in rows):
                if not validating:
                    core.review(report, path, 'no unambiguous passing runner evidence for this binary',
                                kind='executable', sha256=digest)
                continue
            for source, stamp, _ in rows:
                unchanged(source, stamp)
            item.setdefault('proof', {})[name] = dict(sha256=digest, report=str(rows[-1][0]))
            yield path
        validating = True

    clean(item, report, log, select)
