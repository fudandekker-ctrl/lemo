#!/usr/bin/env python3
"""Native cspark transactions with real Catalog/Workers and independent Parquet reads."""
import argparse
import os
from pathlib import Path
import shutil
import sqlite3
import subprocess
import tempfile
import time
from collections import Counter
import pyarrow as pa
import pyarrow.parquet as pq
from catalog_fault_proxy import CommitFaultProxy
from test_worker_resources import Worker

ROOT = Path(__file__).resolve().parents[1]


def main():
    p = argparse.ArgumentParser()
    p.add_argument('binary', type=Path)
    p.add_argument('--plan-fixture', type=Path, required=True)
    args = p.parse_args()
    binary = args.binary.resolve()
    root = Path(tempfile.mkdtemp(prefix='internal-tables-', dir=ROOT / 'runs'))
    print('artifacts=' + str(root), flush=True)
    warehouse = root / 'warehouse'
    env = {k: v for k, v in os.environ.items() if k not in ('CSPARK_PRIVATE_PG_DEBUG', 'CSPARK_PRIVATE_PG_TEST_SOCKET', 'CSPARK_FRONTEND_DSN')}
    workers, processes, logs = [], [], []
    seq = 0

    def run(command, ok=True):
        nonlocal seq
        seq += 1
        r = subprocess.run([str(binary), *map(str, command)], env=env, capture_output=True, text=True, timeout=60)
        (root / f'command-{seq}.log').write_text(r.stdout + r.stderr)
        assert (r.returncode == 0) == ok, (command, r.stdout, r.stderr)
        return r.stdout

    def start_catalog():
        session = root / f'catalog-{len(processes)}'
        session.mkdir()
        log = (session / 'log').open('w')
        logs.append(log)
        proc = subprocess.Popen([str(binary), 'catalog-serve', '127.0.0.1:0',
                                 str(root / 'catalog.sqlite'), str(session)], stdout=log, stderr=log)
        processes.append(proc)
        for _ in range(500):
            assert proc.poll() is None, (session / 'log').read_text()
            if (session / 'endpoint').exists():
                return (session / 'endpoint').read_text().split()[0]
            time.sleep(.02)
        raise RuntimeError('Catalog startup deadline')

    def head():
        with sqlite3.connect(root / 'catalog.sqlite') as db:
            return db.execute("SELECT revision FROM tables WHERE name='orders'").fetchone()[0]

    def plan(name, revision=None, input_file=None, native=False):
        path = root / (name + '.bound')
        command = [str(args.plan_fixture.resolve()), ep, 'orders', str(revision) if revision else 'latest',
                   str(input_file) if input_file else '-', str(path), *(['--native'] if native else [])]
        result = subprocess.run(command, env=env, capture_output=True, text=True, timeout=30)
        (root / (name + '-fixture.log')).write_text(result.stdout + result.stderr)
        assert result.returncode == 0, (command, result.stderr)
        return path

    def query(name, mode='', endpoint=None, operation=None, revision=None, success=True, native=False):
        command = ['internal-sql', endpoint or ep, warehouse, root / name,
                   '--table', 'orders', '--bound-plan' if native else '--historical-bound-plan', plan(name, revision, source if mode else None, native=native)]
        if mode:
            command += ['--write', mode, '--operation', operation or name, '--input', source]
        if revision:
            command += ['--revision', str(revision)]
        for worker in workers:
            command += ['--worker', worker.endpoint]
        return run(command, success)

    def bag(result):
        location = next(line[len('result='):] for line in result.splitlines() if line.startswith('result='))
        return Counter(tuple(sorted(row.items())) for row in pq.read_table(location).to_pylist())

    try:
        ep = start_catalog()
        workers = [Worker(binary, root / f'worker-{i}', '268435456', '1').ready() for i in range(2)]
        schema = root / 'schema.txt'
        schema.write_text('2 11 "user_id" 0 0 0 1 29 "amount" 0 0 0 1\n')
        run(['internal-create', ep, warehouse, 'orders', 'create-orders', schema])
        assert head() == 1 and not bag(query('empty-read'))
        source = root / 'source.parquet'
        pq.write_table(pa.table({'user_id': pa.array([1, 2, None], pa.int64()),
                                'amount': pa.array([10, None, 30], pa.int64())}), source)
        expected = Counter(tuple(sorted(row.items())) for row in pq.read_table(source).to_pylist())
        old_plan = plan('fixed-initial')
        query('append-one', 'append')
        assert head() == 2 and bag(query('read-one')) == expected
        run(['internal-sql', ep, warehouse, root / 'reject-stale-plan', '--table', 'orders',
             '--historical-bound-plan', old_plan, '--worker', workers[0].endpoint], False)
        assert 'snapshot' in (root / f'command-{seq}.log').read_text().lower()
        assert not (root / 'reject-stale-plan').exists()
        assert not bag(query('read-empty-history', revision=1))
        # Drop either the commit request or its successful reply. Both resume with original identity.
        for after in [False, True]:
            name = 'unknown-after' if after else 'unknown-before'
            before = head()
            with CommitFaultProxy(ep, after_commit=after) as proxy:
                query(name, 'append', endpoint=proxy.endpoint, success=False)
                assert proxy.dropped
            assert head() == before + int(after)
            # Lose all compute outputs. Resume only uses transaction-owned sealed copies.
            shutil.rmtree(root / name)
            processes[-1].kill()
            processes[-1].wait(timeout=10)
            ep = start_catalog()
            run(['internal-resume', ep, warehouse, name])
            assert head() == before + 1
            run(['internal-resume', ep, warehouse, name])
            assert head() == before + 1
        assert bag(query('read-three')) == expected + expected + expected
        assert bag(query('read-old', revision=2)) == expected
        query('replace', 'overwrite')
        assert bag(query('read-replaced')) == expected
        # A stale overwrite is rejected, remains invisible, and may be explicitly abandoned.
        query('stale-overwrite', 'overwrite', revision=2, success=False)
        revision_before_abort = head()
        run(['internal-abort', ep, warehouse, 'stale-overwrite'])
        assert 'aborted' in run(['internal-status', ep, warehouse, 'stale-overwrite'])
        assert 'removed=0' in run(['internal-reclaim', ep, warehouse, 'stale-overwrite'])
        assert 'removed=0' in run(['internal-reclaim', ep, warehouse, 'stale-overwrite'])
        run(['internal-resume', ep, warehouse, 'stale-overwrite'], False)
        assert head() == revision_before_abort and bag(query('after-reclaim')) == expected
        # Kill the real caller while commit publication is complete but its reply is held.
        with CommitFaultProxy(ep, after_commit=True) as proxy:
            proxy.hold_reply = True
            command = [str(binary), 'internal-sql', proxy.endpoint, str(warehouse), str(root / 'killed-writer'),
                       '--table', 'orders', '--historical-bound-plan', str(plan('killed-writer', input_file=source)), '--write', 'append',
                       '--operation', 'killed-writer', '--input', str(source)]
            for worker in workers:
                command += ['--worker', worker.endpoint]
            log = (root / 'killed-writer.log').open('w')
            logs.append(log)
            caller = subprocess.Popen(command, env=env, stdout=log, stderr=log)
            processes.append(caller)
            assert proxy.reply_ready.wait(30), 'caller did not reach publication'
            caller.kill()
            caller.wait(timeout=10)
            proxy.release_reply.set()
            assert proxy.reply_released.wait(5)
        committed_revision = head()
        shutil.rmtree(root / 'killed-writer')
        run(['internal-resume', ep, warehouse, 'killed-writer'])
        assert head() == committed_revision and bag(query('after-caller-kill')) == expected + expected
        assert 'committed' in run(['internal-status', ep, warehouse, 'killed-writer'])
        run(['internal-abort', ep, warehouse, 'killed-writer'], False)
        run(['internal-reclaim', ep, warehouse, 'killed-writer'], False)
        # Preserve historical samples above; also exercise native dispatch and
        # public output -> persistent target IDs through the same commit chain.
        before_native = head()
        query('native-append', 'append', native=True)
        assert head() == before_native + 1
        assert bag(query('native-read', native=True)) == expected + expected + expected
        assert 'native_fragment' in (root / 'native-append/plan.txt').read_text()
        native_revision = head()
        run(['internal-resume', ep, warehouse, 'native-append'])
        assert head() == native_revision
        query('native-overwrite', 'overwrite', native=True)
        assert head() == native_revision + 1 and bag(query('native-after-overwrite', native=True)) == expected
        assert 'committed' in run(['internal-status', ep, warehouse, 'native-overwrite'])
        print('PASS native internal tables: real Workers, history, lost responses, restart, SIGKILL and reclaim')
    finally:
        for worker in workers:
            worker.stop()
        for proc in processes:
            if proc.poll() is None:
                proc.kill()
                proc.wait(timeout=10)
        for log in logs:
            log.close()


if __name__ == '__main__':
    main()
