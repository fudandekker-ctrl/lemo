"""Match private fixture output and test executables to completed runner cases."""
from collections import defaultdict
import os
from pathlib import Path
import re
import shutil
import xml.etree.ElementTree as ET

import cleanup_common as core
from test_fixture_cleanup import cleanup_frontend

FIXTURE = re.compile(r'(?:pg-resident(?:-catalog)?|pg-iceberg|console-resident-test)-[a-z0-9_]{8}')
TEMP = ('tasks', 'disk-cache', 'results', 'spill', 'shuffle-blocks', 'broadcast')


def failed_cases(run, root, report):
    """Interrupted older runs may have final pytest XML but no case rows."""
    prefix = 'artifacts=' + str(root / 'runs') + '/'
    for path in (run / 'pytest').glob('*.xml'):
        try:
            core.regular(path)
            raw = path.read_bytes()
            if os.fsencode(prefix) not in raw or not (b'<failure' in raw or b'<error' in raw):
                continue
            for case in ET.fromstring(raw).iter('testcase'):
                for node in case:
                    if node.tag not in ('failure', 'error'):
                        continue
                    detail = node.get('message', '') + '\n' + (node.text or '')
                    for name in set(re.findall(re.escape(prefix) + r'([a-z0-9_-]+)', detail)):
                        if FIXTURE.fullmatch(name):
                            yield str(root / 'runs' / name), path, case.get('name', '')
        except (ET.ParseError, *core.ERRORS) as exc:
            core.review(report, path, exc, kind='JUnit evidence')


def history(root, report):
    """Index actual case ownership. A newer pass is a lead, never a deletion permit."""
    fixtures = defaultdict(list)
    binaries = defaultdict(list)
    passes = {}
    runs = root / 'runs'
    paths = list((runs / 'test-runner').glob('*/report.json'))
    paths.extend(p for p in runs.glob('*/report.json') if not p.parent.name.startswith('cleanup-'))
    for path in sorted(paths):
        try:
            data = core.read_json(path)
            if data.get('root') != str(root):
                continue
            if path.parent.parent == runs and (data.get('version') != 1 or 'selection' not in data):
                continue
            s = core.regular(path)
            stamp = [s.st_ino, s.st_ctime_ns, s.st_mtime_ns]
            ok = data.get('status') == 'passed'
            for name, digest in data.get('artifacts_sha256', {}).items():
                if name.endswith('_test'):
                    binaries[name, digest].append((path, stamp, ok))
            for result in data.get('results', []):
                for case in result.get('case_results', []):
                    key = (result['name'], case['name'].split('::')[-1])
                    passed = ok and result.get('status') == case.get('status') == 'passed'
                    if passed:
                        passes[key] = max(passes.get(key, (0, '')), (stamp[-1], str(path)))
                    fixture = (case.get('properties') or {}).get('fixture')
                    if fixture and Path(fixture).parent == root / 'runs':
                        fixtures[fixture].append(dict(report=str(path), stamp=stamp, passed=passed,
                                                      test=key[0], case=key[1], source=data.get('source_sha256')))
            if not ok:
                for fixture, xml, name in failed_cases(path.parent, root, report):
                    if not any(r['report'] == str(path) and not r['passed'] for r in fixtures[fixture]):
                        fixtures[fixture].append(dict(report=str(path), stamp=stamp, passed=False,
                                                      test=xml.stem, case=name, junit=str(xml),
                                                      source=data.get('source_sha256')))
        except core.ERRORS as exc:
            core.review(report, path, exc, kind='runner evidence')
    for rows in fixtures.values():
        for row in rows:
            later = passes.get((row['test'], row['case']))
            if not row['passed'] and later and later[0] > row['stamp'][-1]:
                row['later_pass'] = later[1]
    return fixtures, binaries


def unchanged(path, stamp):
    s = core.regular(path)
    if stamp != [s.st_ino, s.st_ctime_ns, s.st_mtime_ns]:
        raise ValueError(f'runner report changed: {path}')


def worker_outputs(fixture):
    for name in ('worker', 'worker-peer', 'native-worker', 'seed-worker'):
        worker = fixture / name
        for session in worker.glob('session-*'):
            if not re.fullmatch('session-[0-9a-f]{32}', session.name):
                continue
            for folder in TEMP:
                path = session / folder
                if path.is_dir() and (path.is_symlink() or any(path.iterdir())):
                    yield path


def candidates(root, report, fixtures):
    for fixture in (root / 'runs').iterdir():
        if not FIXTURE.fullmatch(fixture.name) or fixture.is_symlink() or not fixture.is_dir():
            continue
        try:
            frontend = fixture / 'frontend'
            groups = []
            pg = [p for p in (frontend / 'data', frontend / 'modules') if os.path.lexists(p)]
            if pg == [frontend / 'modules'] and not pg[0].is_symlink() and pg[0].is_dir() and not any(pg[0].iterdir()):
                pg = []
            if pg:
                groups.append((database, pg))
            if os.path.lexists(fixture / 'aggregate-oracle'):
                groups.append((oracle, [fixture / 'aggregate-oracle']))
            outputs = list(worker_outputs(fixture))
            if outputs:
                groups.append((intermediates, outputs))
            if not groups:
                continue
            rows = fixtures.get(str(fixture), [])
            if not rows or not all(r['passed'] for r in rows) or len({r['report'] for r in rows}) != 1:
                reason = ('no matching runner case' if not rows else
                          'failed or interrupted run' if any(not r['passed'] for r in rows)
                          else 'multiple runner reports claim this fixture')
                core.review(report, fixture, reason,
                            kind='fixture', cases=rows, paths=[str(p) for _, paths in groups for p in paths])
                continue
            for action, paths in groups:
                yield action, str(fixture), dict(paths=list(map(str, paths)), evidence=rows)
        except core.ERRORS as exc:
            core.review(report, fixture, exc, kind='fixture')


def clean(item, report, log, remove=None):
    fixture = Path(item['target'])
    root = fixture.parent.parent
    paths = list(map(Path, item['paths']))
    evidence = item['evidence'][0]
    with core.runner_lock(item, root) as check:
        def validate():
            check()
            unchanged(Path(evidence['report']), evidence['stamp'])
            if (fixture.resolve() != fixture or (fixture / '.keep').exists()
                    or any(os.path.lexists(p) for p in (fixture / 'frontend/data/postmaster.pid',
                                                       fixture / 'aggregate-oracle/postmaster.pid'))):
                raise ValueError('protected fixture or PostgreSQL shutdown unconfirmed')
            for path in paths:
                if not path.is_dir() or path.resolve() != path:
                    raise ValueError('missing or redirected private directory')
                for member in (path, *path.rglob('*')):
                    if member.lstat().st_mtime_ns > evidence['stamp'][-1]:
                        raise ValueError(f'fixture changed after the test: {member}')
            if os.path.lexists(fixture / 'result.json'):
                result = core.read_json(fixture / 'result.json')
                if result.get('status') != 'passed' or result.get('artifacts', str(fixture)) != str(fixture):
                    raise ValueError('conflicting fixture result')
            if os.path.lexists(fixture / 'environment-cleanup.json'):
                receipt = core.read_json(fixture / 'environment-cleanup.json')
                if not (receipt.get('cleanup_confirmed') and receipt.get('body_passed')):
                    raise ValueError('shared teardown incomplete')
            if report['apply']:
                core.check_idle(fixture)
        validate()
        core.reclaim(item, report, log, paths, validate, checkout=root, remove=remove)


def database(item, report, log):
    fixture = Path(item['target'])
    frontend = fixture / 'frontend'

    def guard():
        if (not (frontend / 'data/PG_VERSION').is_file()
                or any(os.path.lexists(frontend / name) for name in ('fixture-cleanup.json', 'retained-config'))
                or [str(frontend / name) for name in ('data', 'modules')
                    if os.path.lexists(frontend / name)] != item['paths']):
            raise ValueError('incomplete PG ownership or existing retained evidence')

    def remove():
        guard()
        cleanup_frontend(fixture, frontend, succeeded=True)

    guard()
    clean(item, report, log, remove)


def oracle(item, report, log):
    fixture = Path(item['target'])
    data = fixture / 'aggregate-oracle'
    config = fixture / 'aggregate-oracle-config'
    if not (data / 'PG_VERSION').is_file() or os.path.lexists(config):
        raise ValueError('unrecognized oracle or retained configuration exists')

    def remove():
        config.mkdir()
        for name in ('PG_VERSION', 'postgresql.conf', 'postgresql.auto.conf', 'pg_hba.conf', 'pg_ident.conf'):
            if (data / name).is_file():
                shutil.copy2(data / name, config / name)
        shutil.rmtree(data)
    clean(item, report, log, remove)


def intermediates(item, report, log):
    for path in map(Path, item['paths']):
        marker = path.parent.parent / 'worker-incarnation'
        core.regular(marker)
        lines = marker.read_text().splitlines()
        if (not lines or lines[0] != 'LEMO_RESULT_METADATA 1'
                or path.parent.name[8:] not in lines[-1].split()):
            raise ValueError('unknown worker session')
    clean(item, report, log)
