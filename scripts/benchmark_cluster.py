#!/usr/bin/env python3
"""Reproducible aggregate/join baseline; optional external Workers, no topology claims."""
import argparse
import hashlib
import json
import os
import pathlib
import platform
import statistics
import subprocess
import time
import duckdb
from summarize_profiles import summarize_job


def positive(value):
    result = int(value)
    if result <= 0:
        raise argparse.ArgumentTypeError('must be positive')
    return result


def quote(value):
    return "'" + str(value).replace("'", "''") + "'"


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--binary', type=pathlib.Path, default=pathlib.Path('build/cspark'))
    parser.add_argument('--output', required=True, type=pathlib.Path, help='fresh directory')
    parser.add_argument('--workload', choices=('aggregate', 'join'), default='aggregate')
    parser.add_argument('--join-strategy', choices=('legacy', 'shuffle', 'broadcast-right', 'auto'), default='legacy')
    parser.add_argument('--expect-join-strategy', choices=('shuffle', 'broadcast-right'), help='assert actual plan choice')
    parser.add_argument('--right-rows', type=int, default=1000, help='join right-side rows, including zero for empty input')
    parser.add_argument('--rows-per-file', type=positive, default=200000)
    parser.add_argument('--files', type=positive, default=4)
    parser.add_argument('--partitions', type=positive, default=4)
    parser.add_argument('--repeats', type=positive, default=3)
    parser.add_argument('--local-workers', type=positive, default=2)
    parser.add_argument('--worker', action='append', default=[], help='existing exclusive Worker HOST:PORT')
    parser.add_argument('--advertise-host', default='127.0.0.1')
    args = parser.parse_args()
    if args.workload != 'join' and (args.join_strategy != 'legacy' or args.expect_join_strategy):
        parser.error('join-strategy requires --workload join')
    if duckdb.__version__ != '1.4.3':
        parser.error('requires Python DuckDB 1.4.3 to match the engine')
    if args.right_rows < 0 or args.right_rows > 1000000 or (args.workload == 'join' and args.files >= 10000):
        parser.error('right-rows must be in 0..1000000; join left files must be <10000')
    if max(args.files, args.partitions) > 10000 or args.repeats > 100 or args.local_workers > 64:
        parser.error('files/partitions <=10000, repeats <=100, local-workers <=64 required')
    if len(set(args.worker)) != len(args.worker):
        parser.error('duplicate Worker endpoint')
    if args.worker and args.advertise_host == '127.0.0.1':
        parser.error('external Workers require an explicit reachable --advertise-host')
    binary = args.binary.resolve(strict=True)
    root = args.output.resolve()
    root.mkdir(parents=True, exist_ok=False)
    binary_digest = hashlib.sha256()
    with binary.open('rb') as binary_file:
        for block in iter(lambda: binary_file.read(1024 * 1024), b''):
            binary_digest.update(block)
    children, logs, workers = [], [], list(args.worker)
    report = {'version': 1, 'status': 'running', 'topology': 'external_unverified' if workers else 'single_host_loopback',
              'host': platform.node(), 'platform': platform.platform(), 'duckdb_version': duckdb.__version__,
              'binary': str(binary), 'binary_sha256': binary_digest.hexdigest(), 'rows_per_file': args.rows_per_file, 'files': args.files,
              'partitions': args.partitions, 'workload': args.workload, 'join_strategy': args.join_strategy, 'right_rows': args.right_rows if args.workload == 'join' else None, 'rounds': [],
              'measurement_notes': [
                  'Both timings include Parquet materialization; distributed timing includes CLI startup, planning, source fingerprinting, transfer, scheduling and cleanup.',
                  'Worker bytes_sent includes shuffle, Coordinator mirrors and final fetches; excludes Coordinator source uploads, S3/HDFS traffic and protocol overhead.',
                  'Worker counters are deltas for exclusive Workers, not query-scoped telemetry.',
                  'Timing fields sum wall-clock nanoseconds of completed attempts, including failures; concurrent time is additive, not elapsed query time.',
                  'input_fetch_ns covers TCP input fetch/fallback/local download writes; task_execute_ns includes DuckDB scans, computation, validation and output writes.',
                  'publication_ns covers Worker recovery copy and remote publication acknowledgement, not table commit; total_ns excludes queue wait and post-execution cleanup.',
                  'Repeated runs use warm OS caches without cache eviction; execution order is baseline then distributed.',
                  'No multi-host topology or performance claim is inferred from endpoint count.'],
              'unmeasured': ['compute-only time', 'storage-only time', 'shuffle-only time',
                             'Catalog/commit time', 'peak memory', 'cold-cache performance']}

    def command(arguments, log=None):
        result = subprocess.run([str(binary), *map(str, arguments)], text=True, capture_output=True, timeout=300)
        if log:
            log.write_text(result.stdout + result.stderr)
        if result.returncode:
            raise RuntimeError(f'command failed ({result.returncode}): {arguments[0]}\n{result.stderr}')
        return result.stdout

    def stats():
        return {worker: json.loads(command(['worker-stats', worker])) for worker in workers}

    try:
        if not workers:
            for index in range(args.local_workers):
                directory = root / f'worker-{index}'
                log = (root / f'worker-{index}.log').open('w')
                logs.append(log)
                child = subprocess.Popen([str(binary), 'serve', '127.0.0.1', '0', str(directory)], stdout=log, stderr=log)
                children.append(child)
                deadline = time.monotonic() + 15
                while not (directory / 'endpoint').exists():
                    if child.poll() is not None or time.monotonic() > deadline:
                        raise RuntimeError('Worker startup failed; see retained logs')
                    time.sleep(.02)
                workers.append((directory / 'endpoint').read_text().split()[0])
        report['workers'] = workers
        connection = duckdb.connect()
        connection.execute('SET threads=1')
        connection.execute("SET memory_limit='256MB'")
        connection.execute('SET temp_directory=' + quote(root / 'baseline-spill'))
        inputs = []
        for index in range(args.files):
            path = root / f'input-{index}.parquet'
            begin = index * args.rows_per_file
            connection.execute(f"COPY (SELECT CASE WHEN i%101=0 THEN NULL ELSE i%1000 END::BIGINT user_id, "
                               f"CASE WHEN i%97=0 THEN NULL ELSE i%97 END::BIGINT amount "
                               f"FROM range({begin},{begin + args.rows_per_file}) t(i)) TO {quote(path)} (FORMAT PARQUET)")
            inputs.append(path)
        right = None
        if args.workload == 'join':
            right = root / 'right.parquet'
            connection.execute(f"COPY (SELECT CASE WHEN i%101=0 THEN NULL WHEN i%17=0 THEN 1000+i "
                               f"ELSE i%500 END::BIGINT user_id, CASE WHEN i%97=0 THEN NULL ELSE i%97 END::BIGINT amount "
                               f"FROM range({args.right_rows}) t(i)) TO {quote(right)} (FORMAT PARQUET)")
        all_inputs = inputs + ([right] if right else [])
        expected_attempts = len(all_inputs) + args.partitions
        report['source_parquet_bytes'] = sum(path.stat().st_size for path in all_inputs)
        source = 'read_parquet([' + ','.join(map(quote, inputs)) + '])'
        query = f'SELECT user_id, CAST(SUM(amount) AS DECIMAL(38,0)) AS total FROM {source} GROUP BY user_id'
        if right:
            query = (f'SELECT l.user_id, l.amount AS left_amount, r.amount AS right_amount FROM {source} l '
                     f'INNER JOIN read_parquet({quote(right)}) r ON l.user_id = r.user_id')
        for iteration in range(args.repeats):
            baseline = root / f'baseline-{iteration}.parquet'
            started = time.perf_counter()
            connection.execute(f'COPY ({query}) TO {quote(baseline)} (FORMAT PARQUET)')
            baseline_seconds = time.perf_counter() - started
            before = stats()
            job = root / f'query-{iteration}'
            arguments = ['run-join' if right else 'run-aggregate', job, '--partitions', args.partitions, '--advertise-host', args.advertise_host]
            for path in inputs:
                arguments.extend(['--left' if right else '--input', path])
            if right:
                arguments.extend(['--right', right])
            if right and args.join_strategy != 'legacy':
                arguments = ['sql', job, '--partitions', args.partitions, '--advertise-host', args.advertise_host,
                             '--join-strategy', args.join_strategy, '--sql',
                             'SELECT l.user_id, l.amount AS left_amount, r.amount AS right_amount '
                             'FROM left_table l INNER JOIN right_table r ON l.user_id = r.user_id']
                for path in inputs:
                    arguments.extend(['--table', 'left_table=' + str(path)])
                arguments.extend(['--table', 'right_table=' + str(right)])
            for worker in workers:
                arguments.extend(['--worker', worker])
            started = time.perf_counter()
            command(arguments, root / f'query-{iteration}.log')
            distributed_seconds = time.perf_counter() - started
            plan_text = (job / 'plan.txt').read_text()
            broadcast = 'rule file_round_robin\n' in plan_text
            if right:
                actual_strategy = 'broadcast-right' if broadcast else 'shuffle'
                if args.expect_join_strategy and actual_strategy != args.expect_join_strategy:
                    raise RuntimeError('actual Join strategy differs from expected strategy')
                expected_attempts = len(all_inputs) + (min(args.files, args.partitions) if broadcast else args.partitions)
                if args.join_strategy == 'broadcast-right' and not broadcast:
                    raise RuntimeError('requested Broadcast plan was not used')
                if args.join_strategy in ('shuffle', 'legacy') and broadcast:
                    raise RuntimeError('unexpected Broadcast plan')
            if sum(line.startswith('  task ') for line in plan_text.splitlines()) != expected_attempts:
                raise RuntimeError('unexpected physical plan task count')
            coordinator = json.loads((job / 'coordinator-timings.json').read_text())
            phases = ('setup_ns', 'stages_ns', 'final_fetch_ns', 'finish_ns', 'cleanup_ns')
            if coordinator.get('version') != 2 or any(type(coordinator.get(k)) is not int or coordinator[k] < 0
                                                      for k in (*phases, 'total_ns')):
                raise RuntimeError('invalid Coordinator timing report')
            if sum(coordinator[k] for k in phases) > coordinator['total_ns'] or coordinator['stages_ns'] == 0:
                raise RuntimeError('inconsistent Coordinator timing boundaries')
            if not coordinator.get('process_cpu_available') or any(
                    type(coordinator.get(k)) is not int or coordinator[k] < 0
                    for k in ('process_user_ns', 'process_system_ns')):
                raise RuntimeError('Coordinator process CPU counters unavailable')
            if coordinator['process_user_ns'] + coordinator['process_system_ns'] <= 0:
                raise RuntimeError('missing Coordinator CPU activity')
            profiles = []
            profile_summary = None
            if os.environ.get('CSPARK_PROFILE_TASKS') == '1':
                profiles = sorted((job / 'profiles').glob('*.json'))
                if len(profiles) != expected_attempts:
                    raise RuntimeError('missing selected attempt profiles after cleanup')
                for profile in profiles:
                    raw = json.loads(profile.read_text())
                    if not raw.get('query_name', '').startswith('CREATE TEMP TABLE computed AS '):
                        raise RuntimeError('profile is not the task compute statement')
                profile_summary = summarize_job(job)
                if not profile_summary['coverage_complete']:
                    raise RuntimeError('incomplete selected profile summary')
            after = stats()
            deltas = {}
            for worker in workers:
                if before[worker]['incarnation'] != after[worker]['incarnation']:
                    raise RuntimeError('Worker restarted; counter delta invalid')
                if not before[worker].get('process_cpu_available') or not after[worker].get('process_cpu_available'):
                    raise RuntimeError('Worker process CPU counters unavailable')
                delta = {key: after[worker][key] - before[worker][key] for key in ('files_sent', 'bytes_sent', 'executions', 'completed_attempts', 'total_ns', 'input_fetch_ns', 'task_execute_ns', 'publication_ns', 'source_fetch_ns', 'exchange_fetch_ns', 'unknown_fetch_ns', 'source_bytes', 'exchange_bytes', 'unknown_bytes', 'process_user_ns', 'process_system_ns')}
                if any(value < 0 for value in delta.values()):
                    raise RuntimeError('Worker counters decreased')
                deltas[worker] = delta
            if sum(delta['executions'] for delta in deltas.values()) != expected_attempts:
                raise RuntimeError('unexpected executions: retries or shared-Worker traffic invalidate this baseline')
            if sum(delta['completed_attempts'] for delta in deltas.values()) != expected_attempts:
                raise RuntimeError('timings incomplete: attempts still active or counter contamination')
            if sum(delta['process_user_ns'] + delta['process_system_ns'] for delta in deltas.values()) <= 0:
                raise RuntimeError('missing Worker process CPU activity')
            if sum(delta['task_execute_ns'] for delta in deltas.values()) <= 0:
                raise RuntimeError('missing task execution timings')
            if sum(delta['source_bytes'] for delta in deltas.values()) != report['source_parquet_bytes']:
                raise RuntimeError('source distribution byte count differs from generated inputs')
            if sum(delta['exchange_bytes'] for delta in deltas.values()) <= 0:
                raise RuntimeError('missing Exchange input bytes')
            if any(delta['unknown_bytes'] or delta['unknown_fetch_ns'] for delta in deltas.values()):
                raise RuntimeError('unclassified input fetch in controlled benchmark')
            actual = f'read_parquet({quote(job / "result.parquet")})'
            expected = f'read_parquet({quote(baseline)})'
            differences = connection.execute(f'SELECT COUNT(*) FROM ((SELECT * FROM {actual} EXCEPT ALL SELECT * FROM {expected}) '
                                             f'UNION ALL (SELECT * FROM {expected} EXCEPT ALL SELECT * FROM {actual}))').fetchone()[0]
            if differences:
                raise RuntimeError('distributed result differs from single-node DuckDB')
            report['rounds'].append({'iteration': iteration, 'correct': True, 'baseline_seconds': baseline_seconds,
                                     'distributed_seconds': distributed_seconds, 'worker_deltas': deltas,
                                     'actual_join_strategy': ('broadcast-right' if broadcast else 'shuffle') if right else None,
                                     'plan': str((job / 'plan.txt').relative_to(root)),
                                     'strategy_reason': next((line[9:] for line in plan_text.splitlines() if line.startswith('strategy ')), None),
                                     'worker_before': before, 'worker_after': after, 'coordinator': coordinator,
                                     'profiles': [str(p.relative_to(root)) for p in profiles], 'profile_summary': profile_summary,
                                     'result_rows': connection.execute(f'SELECT COUNT(*) FROM {actual}').fetchone()[0],
                                     'result_bytes': (job / 'result.parquet').stat().st_size})
        report['median_baseline_seconds'] = statistics.median(row['baseline_seconds'] for row in report['rounds'])
        report['median_distributed_seconds'] = statistics.median(row['distributed_seconds'] for row in report['rounds'])
        report['status'] = 'passed'
        connection.close()
    except BaseException as error:
        report['status'] = 'failed'
        report['error'] = str(error)
        raise
    finally:
        for child in children:
            if child.poll() is None:
                child.terminate()
                try:
                    child.wait(timeout=5)
                except subprocess.TimeoutExpired:
                    child.kill(); child.wait(timeout=5)
        for log in logs:
            log.close()
        (root / 'report.json').write_text(json.dumps(report, indent=2) + '\n')
    print(root / 'report.json')


if __name__ == '__main__':
    main()
