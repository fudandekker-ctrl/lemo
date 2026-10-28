#!/usr/bin/env python3
"""Real loopback Workers writing native COW files; Spark is the independent oracle."""
import argparse
from collections import Counter
import json
import os
from pathlib import Path
import shlex
import signal
import subprocess
import tempfile
import time
from unittest.mock import patch
import pyarrow as pa
import pyarrow.parquet as pq
from test_worker_resources import Worker
from hudi_oracle_session import OracleSession

ROOT = Path(__file__).resolve().parents[1]


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('binary', type=Path)
    parser.add_argument('bridge', type=Path)
    parser.add_argument('oracle', type=Path)
    parser.add_argument('--oracle-session', action='store_true')
    args = parser.parse_args()
    binary, bridge, oracle = args.binary.resolve(), args.bridge.resolve(), args.oracle.resolve()
    root = Path(tempfile.mkdtemp(prefix='hudi-distributed-', dir=ROOT / 'runs'))
    print('artifacts=' + str(root), flush=True)
    env = {k: v for k, v in os.environ.items() if k not in ('CSPARK_PRIVATE_PG_DEBUG', 'CSPARK_PRIVATE_PG_TEST_SOCKET', 'CSPARK_FRONTEND_DSN')}
    logs = 0
    workers = []
    children = []
    orphan = None
    oracle_session = None
    timings = []

    def run(command, ok=True, child_env=env):
        nonlocal logs
        logs += 1
        started = time.monotonic()
        if oracle_session is not None and Path(command[0]).resolve() == oracle:
            try:
                reply = oracle_session.run(command[1:])
                (root / f'command-{logs}.log').write_text(json.dumps(reply) + '\n')
                assert ok, 'unexpected oracle success'
                return ''
            finally:
                timings.append({'command': list(map(str, command)), 'seconds': time.monotonic()-started, 'mode': 'session'})
        try:
            result = subprocess.run(list(map(str, command)), input='commit\n', text=True, env=child_env,
                                    capture_output=True, timeout=150)
        finally:
            timings.append({'command': list(map(str, command)), 'seconds': time.monotonic()-started, 'mode': 'process'})
        (root / f'command-{logs}.log').write_text(result.stdout + result.stderr)
        assert (result.returncode == 0) == ok, (command, result.stdout[-1000:], result.stderr[-4000:])
        return result.stdout

    def wait_for(predicate, child, seconds=90):
        deadline = time.monotonic() + seconds
        while time.monotonic() < deadline:
            if predicate(): return
            assert child.poll() is None, 'child exited before fault marker; inspect ' + str(root)
            time.sleep(.03)
        raise AssertionError('fault timeout; inspect ' + str(root))

    def bag(file):
        return Counter(tuple(sorted(row.items())) for row in pq.read_table(file).to_pylist())

    source = root / 'input.parquet'
    pq.write_table(pa.table({'user_id': pa.array(range(32), pa.int64()),
                            'amount': pa.array([None if i % 5 == 0 else i * 10 for i in range(32)], pa.int64())}), source)
    schema = root / 'schema.avsc'
    schema.write_text(json.dumps({'type': 'record', 'name': 'orders', 'fields': [
        {'name': 'user_id', 'type': 'long'}, {'name': 'amount', 'type': ['null', 'long'], 'default': None}]}))

    def start_worker(name, marker=None, phase=None):
        extra = {'JAVA_TOOL_OPTIONS': f'-javaagent:{bridge.parent / "probe.jar"}={phase}:{marker}'} if marker else {}
        with patch.dict(os.environ, extra):
            worker = Worker(binary, root / name, '268435456', '1').ready()
        workers.append(worker)
        return worker

    try:
        if args.oracle_session: oracle_session = OracleSession(oracle, root / 'oracle-session', env, timeout=150)
        healthy = start_worker('healthy')
        second = start_worker('second')
        # Successful native output is genuinely produced on both Workers.
        table = root / 'table'
        run([bridge, 'create', table, schema, 'user_id'])
        run([bridge, 'write-distributed', table, root / 'normal', 'normal', source, binary, healthy.endpoint, second.endpoint])
        epochs = list((root / 'normal').glob('[0-9]*'))
        assert len(epochs) == 1
        epoch = epochs[0]
        selected = (epoch / 'selected.txt').read_text().splitlines()
        assert len(selected) == 2 and len(list(table.glob('*.parquet'))) >= 2
        assert all(list(w.root.rglob('execution.task')) == [] for w in (healthy, second)), 'normal cleanup did not finish'
        events = (epoch / 'dispatch/events.log').read_text()
        assert healthy.endpoint in events and second.endpoint in events
        run([oracle, 'read', table, root / 'normal-read'])
        assert bag(root / 'normal-read') == bag(source)
        run([binary, 'hudi-resume', table, root / 'normal'])
        empty = root / 'empty.parquet'
        pq.write_table(pq.read_table(source).slice(0, 0), empty)
        run([bridge, 'write-distributed', table, root / 'empty', 'empty', empty, binary, healthy.endpoint, second.endpoint])
        # Receipt tampering is rejected before it could be used as native stats.
        receipt = next(epoch.glob('*.receipt'))
        saved = receipt.read_bytes()
        try:
            receipt.write_text(receipt.read_text().replace('rows=', 'rows=99'))
            ident, rows = next(line.split() for line in selected if line.startswith(receipt.stem + ' '))
            run([bridge, 'distributed-verify', epoch, ident, rows], ok=False)
        finally:
            receipt.write_bytes(saved)
        print('PASS two native Workers, selected receipts, replay and invalid receipt rejection', flush=True)

        for phase in ('native-receipt', 'native-write'):
            marker = root / (phase + '.paused')
            faulty = start_worker(phase, marker, phase)
            fault_table = root / (phase + '-table')
            operation = root / (phase + '-operation')
            run([bridge, 'create', fault_table, schema, 'user_id'])
            log = (root / (phase + '.log')).open('w')
            child = subprocess.Popen(list(map(str, [bridge, 'write-distributed', fault_table, operation, phase, source,
                                                    binary, faulty.endpoint, healthy.endpoint])), stdin=subprocess.PIPE,
                                     stdout=log, stderr=log, text=True, env=env)
            children.append(child)
            child.stdin.write('commit\n'); child.stdin.flush()
            wait_for(marker.exists, child)
            orphan = int(marker.read_text().splitlines()[0])
            epoch = next(operation.glob('[0-9]*'))
            requests = list((epoch / 'dispatch/tasks').glob('*.remote'))
            # Repeated submit of a running attempt is idempotent in the real Worker.
            # Pick the exact running entry on this Worker; other task could be on healthy.
            for f in requests:
                remote = f.read_text()
                fields = shlex.split(remote)
                spec = shlex.split(fields[2])
                if 'table_output' not in spec:
                    continue
                stage = spec[spec.index('stage') + 1]
                query = spec[spec.index('query') + 1]
                tid = spec[spec.index('task') + 1]
                attempt = spec[spec.index('attempt') + 1]
                key = 'q' + query.encode().hex() + f'-stage-{stage}-task-{tid}-attempt-{attempt}'
                try:
                    status = faulty.call(3, key)
                except AssertionError:
                    continue
                assert status.startswith('running 1 '), status
                faulty.call(2, remote)
                assert faulty.call(3, key).startswith('running 1 ')
                break
            else:
                raise AssertionError('no active native attempt found')
            # Kill actual Worker daemon; the Java writer can outlive it.
            faulty.process.kill(); faulty.process.wait(timeout=5)
            if phase == 'native-receipt':
                os.kill(orphan, signal.SIGKILL); orphan = None
                assert child.wait(timeout=100) == 0, (root / (phase + '.log')).read_text()[-5000:]
                # Native finalize removes complete but unselected old-attempt files.
                selected = (epoch / 'selected.txt').read_text()
                chosen = [line.split()[0] for line in selected.splitlines() if line.strip()]
                assert len(chosen) == 2 and len(set(chosen)) == 2, selected
                base = key.rsplit('-attempt-', 1)[0]
                replacement = [item for item in chosen if item.rsplit('-attempt-', 1)[0] == base]
                assert len(replacement) == 1 and key not in chosen, selected
                assert int(attempt) < int(replacement[0].rsplit('-attempt-', 1)[1]) < 3, selected
                assert all(item.endswith('-attempt-0') for item in chosen if item not in replacement), selected
                prefix = next(line.split('=', 1)[1] for line in (epoch / (key + '.properties')).read_text().splitlines() if line.startswith('file.prefix='))
                assert not list(fault_table.glob(prefix + '*.parquet')), 'native finalize retained rejected Attempt files'
                print('PASS Worker death, new Attempt, native finalize and no duplicate output', flush=True)
            else:
                assert child.wait(timeout=100) != 0, 'active orphan must prevent commit'
                assert 'unresolved=' in run([bridge, 'status', fault_table, operation])
                run([binary, 'hudi-resume', fault_table, operation], ok=False)
                assert not list((fault_table / '.hoodie/timeline').glob('*.commit'))
                os.kill(orphan, signal.SIGKILL); orphan = None
                run([binary, 'hudi-resume', fault_table, operation])
                # Old epoch is now permanently sealed; late write cannot start.
                run([bridge, 'distributed-attempt', epoch, key, source], ok=False)
                assert (epoch / 'epoch.properties').read_text().find('active=false') >= 0
                print('PASS active orphan fence, rollback/rewrite and late old-epoch rejection', flush=True)
            log.close(); child.stdin.close()
            run([oracle, 'read', fault_table, root / (phase + '-read')])
            assert bag(root / (phase + '-read')) == bag(source)

        # Distributed native commit completed, local success reply lost.
        marker = root / 'committed.paused'
        with (root / 'commit-fault.log').open('w') as log:
            child = subprocess.Popen(list(map(str, [bridge, 'write-distributed', table, root / 'commit-fault', 'commit-fault', source,
                                                    binary, healthy.endpoint, second.endpoint])), stdin=subprocess.PIPE,
                                     stdout=log, stderr=log, text=True,
                                     env=dict(env, JAVA_TOOL_OPTIONS=f'-javaagent:{bridge.parent / "probe.jar"}=committed:{marker}'))
            children.append(child); child.stdin.write('commit\n'); child.stdin.flush()
            wait_for(marker.exists, child)
            child.kill(); child.wait(timeout=5); child.stdin.close()
        assert 'committed=' in run([bridge, 'status', table, root / 'commit-fault'])
        run([binary, 'hudi-resume', table, root / 'commit-fault'])
        run([oracle, 'read', table, root / 'commit-fault-read'])
        assert bag(root / 'commit-fault-read') == bag(source) + bag(source)
        print('PASS distributed unknown commit confirmed without rewriting', flush=True)
    finally:
        if orphan is not None:
            try: os.kill(orphan, signal.SIGKILL)
            except ProcessLookupError: pass
        for child in children:
            if child.poll() is None: child.kill(); child.wait(timeout=5)
        try:
            if oracle_session is not None: oracle_session.close()
        finally:
            for worker in workers: worker.stop()
            (root / 'command-timings.json').write_text(json.dumps({'commands': timings,
                'oracle_startup_seconds': oracle_session.startup_seconds if oracle_session is not None else None,
                'oracle_requests': oracle_session.requests if oracle_session is not None else 0}, indent=2) + '\n')


if __name__ == '__main__':
    main()
