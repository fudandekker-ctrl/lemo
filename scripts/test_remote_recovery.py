#!/usr/bin/env python3
"""Crash a local Coordinator using an exclusive external Worker, then resume locally.

With --wait-for-worker-loss, the operator must stop the owned external Worker
only after this harness prints READY_FOR_WORKER_STOP. This harness never kills
an external process itself. Retain separate evidence of the actual termination.
"""
import argparse
import hashlib
import json
import os
from pathlib import Path
import re
import signal
import subprocess
import time

import duckdb


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--binary', type=Path, default=Path('build/cspark'))
    parser.add_argument('--helper', type=Path, default=Path('build/network_test'))
    parser.add_argument('--worker', required=True, help='exclusive external Worker')
    parser.add_argument('--advertise-host', required=True, help='Coordinator address reachable by both Workers')
    parser.add_argument('--output', type=Path, required=True)
    parser.add_argument('--wait-for-worker-loss', action='store_true')
    parser.add_argument('--lose-producer-mirror', action='store_true',
                        help='move this test query producer mirror aside after external Worker loss')
    args = parser.parse_args()
    if args.lose_producer_mirror and not args.wait_for_worker_loss:
        parser.error('--lose-producer-mirror requires --wait-for-worker-loss')
    assert duckdb.__version__ == '1.4.3'
    args.binary, args.helper, root = args.binary.resolve(), args.helper.resolve(), args.output.resolve()
    assert args.binary.is_file() and args.helper.is_file()
    root.mkdir(parents=True, exist_ok=False)
    env = dict(os.environ, CSPARK_PROFILE_TASKS='1')
    processes, handles = [], []
    report = {'status': 'failed', 'external_worker': args.worker, 'checks': [],
              'binary_sha256': hashlib.sha256(args.binary.read_bytes()).hexdigest()}
    def launch(name, command):
        log = (root / (name + '.log')).open('wb')
        handles.append(log)
        process = subprocess.Popen(list(map(str, command)), stdout=log, stderr=log, env=env)
        processes.append(process)
        return process
    def command(parts):
        result = subprocess.run(list(map(str, parts)), env=env, capture_output=True, text=True, timeout=120)
        assert result.returncode == 0, (parts, result.stderr)
        return result.stdout
    try:
        connection = duckdb.connect()
        source = root / 'source.parquet'
        quoted = "'" + str(source).replace("'", "''") + "'"
        connection.execute("COPY (SELECT * FROM (VALUES (1::BIGINT,10::BIGINT),(1,10),(-1,20),"
            "(NULL,30),(3,NULL),(-9223372036854775808,2),(2,9007199254740993)) t(user_id,amount)) TO " + quoted + " (FORMAT PARQUET)")
        job = root / 'job'
        initial_stats = json.loads(command([args.binary, 'worker-stats', args.worker]))
        coordinator = launch('interrupted', [args.helper, '--resume-fixture', job, source, args.worker, args.advertise_host])
        deadline = time.monotonic() + 30
        query = None
        while time.monotonic() < deadline:
            assert coordinator.poll() is None, 'Coordinator exited before crash point'
            if (job / 'execution.context').exists() and (job / 'tasks/stage-1-task-0-attempt-0.remote').exists():
                match = re.search(r'"([0-9a-f]+)"', (job / 'coordinator.lock').read_text())
                if match:
                    query = match.group(1)
                    state = subprocess.run([str(args.helper), '--consumer-state', args.worker, query],
                        env=env, capture_output=True, text=True, timeout=3)
                    if state.returncode == 0 and state.stdout.strip() == 'running':
                        break
            time.sleep(.01)
        else:
            raise TimeoutError('consumer never reached running state')
        selected = job / 'tasks/stage-0-task-0-attempt-0.selected'
        producer_before = selected.read_bytes()
        at_fault = json.loads(command([args.binary, 'worker-stats', args.worker]))
        assert at_fault['incarnation'] == initial_stats['incarnation']
        assert at_fault['executions'] > initial_stats['executions']
        report.update(query_id=query, initial_worker_stats=initial_stats, worker_stats_at_fault=at_fault,
                      observed_consumer_state='running')
        coordinator.kill()
        assert coordinator.wait(timeout=5) == -signal.SIGKILL
        assert not (job / 'result.parquet').exists()
        report['checks'].append('Coordinator SIGKILL after selected producer and observed running consumer')
        if args.wait_for_worker_loss:
            print('READY_FOR_WORKER_STOP', flush=True)
            deadline = time.monotonic() + 60
            while time.monotonic() < deadline:
                probe = subprocess.run([str(args.binary), 'worker-stats', args.worker], capture_output=True, timeout=3)
                if probe.returncode != 0:
                    break
                time.sleep(.1)
            else:
                raise TimeoutError('external Worker remained reachable; operator did not stop it')
            report['checks'].append('external Worker became unreachable before recovery')
        if args.lose_producer_mirror:
            mirrors = [p for p in (job / 'mirror').iterdir()
                       if p.is_dir() and p.name.endswith('-stage-0-task-0-attempt-0')]
            assert len(mirrors) == 1, 'expected one selected producer mirror'
            report['removed_mirror_files'] = {p.name: hashlib.sha256(p.read_bytes()).hexdigest()
                for p in mirrors[0].iterdir() if p.is_file()}
            assert report['removed_mirror_files'], 'producer mirror was already empty'
            mirrors[0].rename(root / 'lost-producer-mirror')
            report['checks'].append('selected producer mirror moved outside query after Worker loss')
        local_root = root / 'survivor'
        survivor = launch('survivor', [args.binary, 'serve', args.advertise_host, '0', local_root])
        deadline = time.monotonic() + 10
        while not (local_root / 'endpoint').is_file():
            assert survivor.poll() is None and time.monotonic() < deadline, 'survivor startup failed'
            time.sleep(.01)
        endpoint = (local_root / 'endpoint').read_text().split()[0]
        output = command([args.binary, 'resume-query', job, query, endpoint])
        (root / 'resume.log').write_text(output)
        actual = "SELECT * FROM read_parquet('" + str(job / 'result.parquet').replace("'", "''") + "')"
        expected = 'SELECT user_id,CAST(SUM(amount) AS DECIMAL(38,0)) AS total FROM read_parquet(' + quoted + ') GROUP BY user_id'
        differences = connection.execute('SELECT COUNT(*) FROM ((' + actual + ' EXCEPT ALL ' + expected +
            ') UNION ALL (' + expected + ' EXCEPT ALL ' + actual + '))').fetchone()[0]
        assert differences == 0
        assert selected.read_bytes() == producer_before
        if args.lose_producer_mirror:
            assert selected.with_suffix('.invalidated').exists()
            assert (job / 'tasks/stage-0-task-0-attempt-1.selected').exists()
        else:
            assert not selected.with_suffix('.invalidated').exists()
            assert not (job / 'tasks/stage-0-task-0-attempt-1.reservation').exists()
        assert not (job / 'tasks/stage-1-task-0-attempt-0.selected').exists()
        assert (job / 'tasks/stage-1-task-0-attempt-1.selected').exists()
        report['selected_attempts'] = sorted(p.name for p in (job / 'tasks').glob('*.selected'))
        report['survivor_stats'] = json.loads(command([args.binary, 'worker-stats', endpoint]))
        report['active_selected_attempts'] = sorted(p.name for p in (job / 'tasks').glob('*.selected')
            if not p.with_suffix('.invalidated').exists())
        if args.lose_producer_mirror:
            assert selected.name not in report['active_selected_attempts']
            assert report['survivor_stats']['executions'] == 3
            assert report['survivor_stats']['source_bytes'] == source.stat().st_size
            report['checks'].append('lost producer invalidated and recomputed as attempt 1; exact DuckDB result')
        else:
            report['checks'].append('same query resumes on local Worker; producer reused, consumer attempt increments, exact DuckDB result')
        report['status'] = 'passed'
        connection.close()
    finally:
        for process in reversed(processes):
            if process.poll() is None:
                process.terminate()
                try:
                    process.wait(timeout=10)
                except subprocess.TimeoutExpired:
                    process.kill()
                    process.wait(timeout=5)
        for handle in handles:
            handle.close()
        (root / 'report.json').write_text(json.dumps(report, indent=2) + '\n')
    print(json.dumps(report, indent=2))


if __name__ == '__main__':
    main()
