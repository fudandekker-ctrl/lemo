#!/usr/bin/env python3
"""Local real Workers + native Java writer + independent Spark/Hudi oracle."""
import argparse
import json
import os
import hashlib
import shlex
from pathlib import Path
import subprocess
import tempfile
import time
from collections import Counter

import pyarrow as pa
import pyarrow.parquet as pq
from test_worker_resources import Worker
from hudi_oracle_session import OracleSession

ROOT = Path(__file__).resolve().parents[1]


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('binary', type=Path)
    parser.add_argument('--bridge', type=Path)
    parser.add_argument('--oracle', type=Path)
    parser.add_argument('--plan-fixture', type=Path, required=True)
    parser.add_argument('--oracle-session', action='store_true')
    args = parser.parse_args()
    binary = args.binary.resolve()
    (ROOT / 'runs').mkdir(exist_ok=True)
    root = Path(tempfile.mkdtemp(prefix='open-tables-', dir=ROOT / 'runs'))
    print('artifacts=' + str(root), flush=True)
    env = {k: v for k, v in os.environ.items() if k not in ('CSPARK_PRIVATE_PG_DEBUG', 'CSPARK_PRIVATE_PG_TEST_SOCKET', 'CSPARK_FRONTEND_DSN')}
    if args.bridge:
        env['CSPARK_HUDI_BRIDGE'] = str(args.bridge.resolve())
    logs = 0
    timings = []
    oracle_session = None

    def run(command, ok=True, data='commit\n', error=None):
        nonlocal logs
        logs += 1
        started = time.monotonic()
        if oracle_session is not None and Path(command[0]).resolve() == args.oracle.resolve():
            try:
                reply = oracle_session.run(command[1:])
                (root / f'command-{logs}.log').write_text(json.dumps(reply) + '\n')
                assert ok, 'unexpected oracle success'
                return ''
            finally:
                timings.append({'command': list(map(str, command)), 'seconds': time.monotonic()-started, 'mode': 'session'})
        try:
            result = subprocess.run(list(map(str, command)), input=data, env=env, text=True,
                                    capture_output=True, timeout=100)
        except subprocess.TimeoutExpired as error:
            (root / f'command-{logs}.log').write_bytes((error.stdout or b'') + (error.stderr or b''))
            raise
        finally:
            timings.append({'command': list(map(str, command)), 'seconds': time.monotonic()-started, 'mode': 'process'})
        (root / f'command-{logs}.log').write_text(result.stdout + result.stderr)
        assert (result.returncode == 0) == ok, (command, result.stdout[-2000:], result.stderr[-5000:])
        if error is not None: assert error.lower() in result.stderr.lower(), (command, result.stderr)
        return result.stdout

    def bag(file):
        return Counter(tuple(sorted(row.items())) for row in pq.read_table(file).to_pylist())

    def fixture(name, ids, amounts):
        file = root / name
        pq.write_table(pa.table({'user_id': pa.array(ids, pa.int64()),
                                'amount': pa.array(amounts, pa.int64())}), file)
        return file

    source = fixture('source.parquet', [1, 2, 3], [10, None, 30])
    workers = [Worker(binary, root / f'worker-{i}', '268435456', '1').ready() for i in range(2)]
    try:
        hudi_mode = 'hudi'

        def plan(name, shape='rows', mode=None, native=False):
            path = root / (name + '.bound')
            run([args.plan_fixture.resolve(), shape, mode or hudi_mode, path, *(['--native'] if native else [])])
            return path

        def query(kind, name, *options, ok=True, native=False):
            mode = 'input' if '--input' in options else ('hudi' if '--read-receipt' in options else hudi_mode)
            command = [binary, kind, root / name, '--bound-plan' if native else '--historical-bound-plan', plan(name, mode=mode, native=native)]
            for worker in workers:
                command += ['--worker', worker.endpoint]
            return run(command + list(options), ok)

        if not args.bridge:
            published = root / 'published.parquet'
            query('file-sql', 'raw-write', '--input', source, '--output', published)
            assert bag(published) == bag(source)
            query('file-sql', 'raw-read', '--input', published)
            assert bag(root / 'raw-read/result.parquet') == bag(source)
            query('file-sql', 'raw-native-read', '--input', published, native=True)
            assert bag(root / 'raw-native-read/result.parquet') == bag(source)
            # New plan-input boundaries fail before creating a job or publishing data.
            raw_plan = plan('raw-validation', mode='input')
            run([binary, 'file-sql', root / 'normal-history-refused', '--input', source, '--bound-plan', raw_plan, '--worker', workers[0].endpoint], ok=False, error='native query')
            assert not (root / 'normal-history-refused').exists()
            for name, query_options, error in [
                ('both-query-modes', ['--bound-plan', raw_plan, '--sql', 'SELECT * FROM t'], 'exactly one'),
                ('no-query-mode', [], 'exactly one'),
                ('stale-plan-schema', ['--historical-bound-plan', plan('wrong-schema', mode='scalars')], 'schema')]:
                run([binary, 'file-sql', root / name, '--input', source,
                     '--worker', workers[0].endpoint, *query_options], ok=False, error=error)
                assert not (root / name).exists()
            query('file-sql', 'raw-conflict', '--input', source, '--output', published, ok=False)
            assert bag(published) == bag(source)
            assert not (root / 'raw-conflict').exists()
            assert not list(root.rglob('catalog.db'))
            print('PASS nontransactional read/write and existing-output rejection', flush=True)
            return
        assert args.oracle, 'Hudi verification requires independent native Spark oracle'
        bridge, oracle = args.bridge.resolve(), args.oracle.resolve()
        if args.oracle_session:
            oracle_session = OracleSession(oracle, root / 'oracle-session', env)
        schema = root / 'schema.avsc'
        schema.write_text(json.dumps({'type': 'record', 'name': 'orders', 'fields': [
            {'name': 'user_id', 'type': 'long'}, {'name': 'amount', 'type': ['null', 'long'], 'default': None}]}))
        table = root / 'orders'
        run([binary, 'hudi-create', table, schema, 'user_id'])
        query('hudi-sql', 'empty-read', '--table', table)
        assert bag(root / 'empty-read/result.parquet') == Counter()
        query('hudi-sql', 'hudi-write', '--table', table, '--input', source, '--write', 'bulk-insert', '--operation', 'insert-one')
        opdir = root / 'hudi-write/hudi-operation'
        assert 'committed=' in run([binary, 'hudi-status', table, opdir])
        run([oracle, 'read', table, root / 'native-read'])
        assert bag(root / 'native-read') == bag(source)
        query('hudi-sql', 'read-one', '--table', table)
        assert bag(root / 'read-one/result.parquet') == bag(source)
        receipt = root / 'read-one.source'
        query('hudi-sql', 'read-one-native', '--table', table, '--read-receipt', receipt, native=True)
        assert bag(root / 'read-one-native/result.parquet') == bag(source)
        assert 'native_fragment' in (root / 'read-one-native/plan.txt').read_text()
        wire = Path(str(receipt) + '.wire').read_text().splitlines()
        assert wire[0] == 'CSPARK_HUDI_READ 2'
        native_files = list(map(Path, shlex.split(wire[3])[1:]))
        assert native_files and all(file.is_relative_to(table) for file in native_files)
        assert not Path(str(receipt) + '.data').exists(), 'direct reads must not materialize projected copies'
        saved_plan = (root / 'read-one/execution.plan').read_text()
        assert '_hoodie_record_key' in saved_plan and all(str(file) in saved_plan for file in native_files)
        # Keep old v1 projected receipts readable, without regenerating them.
        legacy = root / 'legacy.source'
        props = receipt.read_text().replace('read.mode=direct', 'read.mode=projected')
        for i, file in enumerate(native_files):
            projected = root / f'legacy-{i}.parquet'
            pq.write_table(pq.read_table(file, columns=['user_id', 'amount']), projected)
            props += f'\nscan.{i}={projected}\nscan.sha.{i}={hashlib.sha256(projected.read_bytes()).hexdigest()}\n'
        legacy.write_text(props)
        query('hudi-sql', 'read-legacy', '--table', table, '--read-receipt', legacy)
        assert bag(root / 'read-legacy/result.parquet') == bag(source)
        # Native Spark updates existing COW file groups; frozen files must remain.
        update = fixture('update.parquet', [1, 4], [99, 40])
        run([oracle, 'upsert', table, update, 'user_id'])
        # Spark writes a nullable user_id in the new native schema; old receipts retain the required key.
        hudi_mode = 'hudi-nullable'
        query('hudi-sql', 'read-two', '--table', table)
        expected = fixture('expected.parquet', [1, 2, 3, 4], [99, None, 30, 40])
        assert bag(root / 'read-two/result.parquet') == bag(expected)
        query('hudi-sql', 'read-old', '--table', table, '--read-receipt', receipt)
        assert bag(root / 'read-old/result.parquet') == bag(source)
        for name, shape in [
            ('direct-filter', 'filter'),
            ('direct-self-join', 'join'),
            ('direct-aggregate', 'aggregate')]:
            run([binary, 'hudi-sql', root / name, '--table', table, '--historical-bound-plan', plan(name, shape), '--worker', workers[0].endpoint,
                 '--worker', workers[1].endpoint])
            rows = pq.read_table(root / name / 'result.parquet').to_pylist()
            reference = pq.read_table(expected).to_pylist()
            if name == 'direct-aggregate':
                assert {row['user_id']: row['total'] for row in rows} == {row['user_id']: row['amount'] for row in reference}
            else:
                if name == 'direct-filter':
                    reference = [row for row in reference if row['amount'] is not None]
                assert Counter(tuple(sorted(row.items())) for row in rows) == Counter(tuple(sorted(row.items())) for row in reference)
        # Fixed sources cannot silently accept changed bytes or switch to latest.
        original = native_files[0].read_bytes()
        try:
            native_files[0].write_bytes(original + b'changed')
            query('hudi-sql', 'reject-mutated-source', '--table', table, '--read-receipt', receipt, ok=False)
            assert not (root / 'reject-mutated-source').exists()
        finally:
            native_files[0].write_bytes(original)
        # Same logical ID cannot be reused from another directory/query.
        run([bridge, 'write', table, root / 'duplicate-operation', 'insert-one', source], ok=False)
        run([binary, 'hudi-resume', table, opdir])
        # Capture the prepared/ready state while the real native client is alive.
        more = fixture('more.parquet', [5], [50])
        pending = root / 'interrupted'
        with (root / 'interrupted.log').open('w') as log:
            child = subprocess.Popen([str(bridge), 'write', str(table), str(pending), 'interrupted', str(more)],
                                     stdin=subprocess.PIPE, stdout=log, stderr=log, env=env)
            try:
                deadline = time.monotonic() + 35
                record = pending / 'operation.properties'
                while time.monotonic() < deadline:
                    if record.exists() and '\nstate=ready\n' in record.read_text():
                        break
                    assert child.poll() is None, (root / 'interrupted.log').read_text()
                    time.sleep(.02)
                else:
                    raise AssertionError('native ready timeout')
                run([oracle, 'read', table, root / 'before-commit'])
                assert bag(root / 'before-commit') == bag(expected)
                # Actual process failure before native commit; no cspark fault hook.
                child.kill(); child.wait(timeout=5)
            finally:
                if child.poll() is None:
                    child.kill(); child.wait(timeout=5)
                child.stdin.close()
        run([binary, 'hudi-resume', table, pending])
        # Lose the local success update: native timeline must settle the result.
        record.write_text(record.read_text().replace('state=committed', 'state=committing'))
        assert 'committed=' in run([binary, 'hudi-status', table, pending])
        run([binary, 'hudi-resume', table, pending])
        run([binary, 'hudi-abort', table, pending], ok=False)
        run([oracle, 'read', table, root / 'after-recovery'])
        assert bag(root / 'after-recovery') == bag(expected) + bag(more)
        # Empty native commits still have authoritative commit evidence.
        empty = fixture('empty.parquet', [], [])
        run([bridge, 'write', table, root / 'empty-operation', 'empty', empty])
        assert 'committed=' in run([bridge, 'status', table, root / 'empty-operation'])
        # Losing the local journal must not turn an old operation into a new one.
        saved = record.read_bytes()
        record.unlink()
        run([bridge, 'write', table, pending, 'interrupted', more], ok=False)
        record.write_bytes(saved)
        changed = fixture('changed.parquet', [6], [60])
        run([bridge, 'write', table, pending, 'interrupted', changed], ok=False)
        # NULL keys fail before any native write begins and can be explicitly abandoned.
        bad = fixture('null-key.parquet', [None], [1])
        run([bridge, 'write', table, root / 'bad-operation', 'bad-key', bad], ok=False)
        run([bridge, 'abort', table, root / 'bad-operation'])
        scalars = root / 'scalars'
        scalar_schema = root / 'scalars.avsc'
        scalar_schema.write_text(json.dumps({'type': 'record', 'name': 'scalars', 'fields': [
            {'name': 'user_id', 'type': 'string'}, {'name': 'flag', 'type': ['null', 'boolean'], 'default': None},
            {'name': 'small', 'type': 'int'}, {'name': 'day', 'type': ['null', {'type': 'int', 'logicalType': 'date'}], 'default': None}]}))
        scalar_input = root / 'scalars.parquet'
        import datetime
        pq.write_table(pa.table({'user_id': ['key-one', '中文'], 'flag': pa.array([True, None], pa.bool_()),
                                'small': pa.array([-2147483648, 2147483647], pa.int32()),
                                'day': pa.array([datetime.date(1969, 12, 31), None], pa.date32())}), scalar_input)
        run([bridge, 'create', scalars, scalar_schema, 'user_id'])
        run([bridge, 'write', scalars, root / 'scalar-operation', 'scalars', scalar_input])
        run([binary, 'hudi-sql', root / 'scalar-read', '--table', scalars, '--historical-bound-plan', plan('scalars', mode='scalars'),
             '--worker', workers[0].endpoint])
        assert bag(root / 'scalar-read/result.parquet') == bag(scalar_input)
        run([oracle, 'read', scalars, root / 'native-scalars'])
        assert bag(root / 'native-scalars') == bag(scalar_input)
        probe = bridge.parent / 'probe.jar'
        assert probe.is_file(), 'provision test probes with bootstrap_hudi.py --with-oracle'

        def terminate_at(arguments, name, phase=None):
            marker = root / (name + '.paused')
            scoped = dict(env)
            if phase:
                scoped['JAVA_TOOL_OPTIONS'] = shlex.quote(f'-javaagent:{probe}={phase}:{marker}')
            directory = Path(arguments[2])
            with (root / (name + '.log')).open('w') as log:
                child = subprocess.Popen([str(bridge), *map(str, arguments)], stdin=subprocess.PIPE,
                                         stdout=log, stderr=log, env=scoped)
                try:
                    if phase:
                        child.stdin.write(b'commit\n'); child.stdin.flush()
                    deadline = time.monotonic() + 45
                    record = directory / 'operation.properties'
                    while time.monotonic() < deadline:
                        if phase and marker.exists():
                            break
                        if not phase and record.exists() and '\nstate=ready\n' in record.read_text():
                            break
                        assert child.poll() is None, (root / (name + '.log')).read_text()
                        time.sleep(.02)
                    else:
                        raise AssertionError('fault boundary timeout: ' + name)
                    child.kill(); child.wait(timeout=5)
                finally:
                    if child.poll() is None:
                        child.kill(); child.wait(timeout=5)
                    child.stdin.close()

        committed_input = fixture('late-commit.parquet', [6], [60])
        late = root / 'late-commit'
        terminate_at(['write', table, late, 'late-commit', committed_input], 'after-native-commit', 'committed')
        assert '\nstate=committing\n' in (late / 'operation.properties').read_text()
        assert 'committed=' in run([bridge, 'status', table, late])
        run([bridge, 'resume', table, late])
        total = bag(expected) + bag(more) + bag(committed_input)
        for i, phase in enumerate(['rolledback', 'rollback-planned']):
            extra = fixture(f'{phase}.parquet', [7 + i], [70 + 10 * i])
            directory = root / phase
            terminate_at(['write', table, directory, phase, extra], phase + '-prepare')
            terminate_at(['resume', table, directory], phase + '-fault', phase)
            if phase == 'rolledback':
                assert 'rolledback=' in run([bridge, 'status', table, directory])
            run([bridge, 'resume', table, directory])
            total += bag(extra)
        run([oracle, 'read', table, root / 'after-faults'])
        assert bag(root / 'after-faults') == total
        initial = next(line.split('=', 1)[1] for line in (opdir / 'operation.properties').read_text().splitlines() if line.startswith('instant='))
        run([oracle, 'archive', table])
        assert not list((table / '.hoodie/timeline').glob(initial + '*.commit')), 'oracle did not actually archive original instant'
        assert 'committed=' in run([bridge, 'status', table, opdir])
        run([bridge, 'resume', table, opdir])
        print('PASS Hudi native bidirectional interoperability, fixed COW view, process failure and native result confirmation', flush=True)
    finally:
        try:
            if oracle_session is not None: oracle_session.close()
        finally:
            for worker in workers: worker.stop()
            (root / 'command-timings.json').write_text(json.dumps({'commands': timings,
                'oracle_startup_seconds': oracle_session.startup_seconds if oracle_session is not None else None,
                'oracle_requests': oracle_session.requests if oracle_session is not None else 0}, indent=2) + '\n')


if __name__ == '__main__':
    main()
