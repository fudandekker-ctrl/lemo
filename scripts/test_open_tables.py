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

ROOT = Path(__file__).resolve().parents[1]


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('binary', type=Path)
    parser.add_argument('--bridge', type=Path)
    parser.add_argument('--oracle', type=Path)
    args = parser.parse_args()
    binary = args.binary.resolve()
    (ROOT / 'runs').mkdir(exist_ok=True)
    root = Path(tempfile.mkdtemp(prefix='open-tables-', dir=ROOT / 'runs'))
    print('artifacts=' + str(root), flush=True)
    env = dict(os.environ, CSPARK_PRIVATE_PG_DEBUG='1')
    if args.bridge:
        env['CSPARK_HUDI_BRIDGE'] = str(args.bridge.resolve())
    logs = 0

    def run(command, ok=True, data='commit\n'):
        nonlocal logs
        logs += 1
        try:
            result = subprocess.run(list(map(str, command)), input=data, env=env, text=True,
                                    capture_output=True, timeout=100)
        except subprocess.TimeoutExpired as error:
            (root / f'command-{logs}.log').write_bytes((error.stdout or b'') + (error.stderr or b''))
            raise
        (root / f'command-{logs}.log').write_text(result.stdout + result.stderr)
        assert (result.returncode == 0) == ok, (command, result.stdout[-2000:], result.stderr[-5000:])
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
        def query(kind, name, *options, ok=True):
            command = [binary, kind, root / name, '--sql', 'SELECT user_id,amount FROM t']
            for worker in workers:
                command += ['--worker', worker.endpoint]
            return run(command + list(options), ok)

        published = root / 'published.parquet'
        query('file-sql', 'raw-write', '--input', source, '--output', published)
        assert bag(published) == bag(source)
        query('file-sql', 'raw-read', '--input', published)
        assert bag(root / 'raw-read/result.parquet') == bag(source)
        query('file-sql', 'raw-conflict', '--input', source, '--output', published, ok=False)
        assert bag(published) == bag(source)
        assert not (root / 'raw-conflict').exists()
        assert not list(root.rglob('catalog.db'))
        print('PASS nontransactional read/write and existing-output rejection', flush=True)
        if not args.bridge:
            return
        assert args.oracle, 'Hudi verification requires independent native Spark oracle'
        bridge, oracle = args.bridge.resolve(), args.oracle.resolve()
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
        query('hudi-sql', 'read-two', '--table', table)
        expected = fixture('expected.parquet', [1, 2, 3, 4], [99, None, 30, 40])
        assert bag(root / 'read-two/result.parquet') == bag(expected)
        query('hudi-sql', 'read-old', '--table', table, '--read-receipt', receipt)
        assert bag(root / 'read-old/result.parquet') == bag(source)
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
        run([binary, 'hudi-sql', root / 'scalar-read', '--table', scalars, '--sql', 'SELECT * FROM t',
             '--worker', workers[0].endpoint])
        assert bag(root / 'scalar-read/result.parquet') == bag(scalar_input)
        run([oracle, 'read', scalars, root / 'native-scalars'])
        assert bag(root / 'native-scalars') == bag(scalar_input)
        print('PASS Hudi native bidirectional interoperability, fixed COW view, process failure and native result confirmation', flush=True)
    finally:
        for worker in workers:
            worker.stop()


if __name__ == '__main__':
    main()
