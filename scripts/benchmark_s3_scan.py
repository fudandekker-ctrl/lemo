#!/usr/bin/env python3
"""Native Catalog/Iceberg/S3 aggregate baseline against loopback Moto."""
import argparse
import hashlib
import json
import logging
import os
import pathlib
import socket
import shlex
import struct
import subprocess
import time
import boto3
import duckdb
from moto.server import ThreadedMotoServer
from pyiceberg.catalog.sql import SqlCatalog
from pyiceberg.schema import Schema
from pyiceberg.types import NestedField, LongType
from benchmark_cluster import quote, positive
from summarize_profiles import summarize_job
from http_observer import HttpObserver, counter_delta


def seed_catalog(endpoint, table):
    # Fixture-only CSP1 service call; normal execution uses native CatalogClient.
    payload = (f'CSPARK_CATALOG 1 commit\n"seed" "{table.metadata.table_uuid}" "orders" 0 '
               f'"{table.metadata_location}"\n2\n1 "user_id" 0 0 0 1\n2 "amount" 0 0 0 1\n').encode()
    host, port = endpoint.rsplit(':', 1)
    with socket.create_connection((host, int(port)), timeout=10) as stream:
        stream.sendall(b'CSP1' + bytes([6]) + struct.pack('>Q', len(payload)) + payload)
        def exact(n):
            data = b''
            while len(data) < n:
                part = stream.recv(n - len(data))
                if not part:
                    raise RuntimeError('short Catalog response')
                data += part
            return data
        header = exact(13)
        size = struct.unpack('>Q', header[5:])[0]
        if header[:4] != b'CSP1' or header[4] != 0 or size > 8388608:
            raise RuntimeError('invalid Catalog response')
        if not exact(size).startswith(b'CSPARK_CATALOG 1 ok\n'):
            raise RuntimeError('Catalog fixture registration failed')


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--output', type=pathlib.Path, required=True)
    parser.add_argument('--binary', type=pathlib.Path, default=pathlib.Path('build/cspark'))
    parser.add_argument('--extensions', type=pathlib.Path, default=pathlib.Path('.deps/duckdb_extensions'))
    parser.add_argument('--rows-per-file', type=positive, default=50000)
    parser.add_argument('--files', type=positive, default=3)
    parser.add_argument('--repeats', type=positive, default=3)
    args = parser.parse_args()
    if duckdb.__version__ != '1.4.3' or args.files > 100 or args.repeats > 100:
        parser.error('requires DuckDB 1.4.3; files and repeats <=100')
    root = args.output.resolve(); root.mkdir(parents=True, exist_ok=False)
    binary = args.binary.resolve(strict=True); extensions = args.extensions.resolve(strict=True)
    children, logs = [], []
    report = {'version': 1, 'status': 'running', 'topology': 'single_host_moto', 'rounds': [],
              'binary_sha256': hashlib.sha256(binary.read_bytes()).hexdigest(),
              'rows_per_file': args.rows_per_file, 'files': args.files,
              'notes': ['Local DuckDB baseline reads local fixture Parquet, not S3.',
                        'Distributed wall time includes CLI, Catalog, Iceberg planning and cleanup.',
                        'No physical S3 or multi-host claim; profiling enabled on both Coordinator and Workers.',
                        'S3 physical bytes and network-only time remain unmeasured.']}
    logging.getLogger('werkzeug').setLevel(logging.ERROR)
    server = ThreadedMotoServer(ip_address='127.0.0.1', port=0, verbose=False); server.start()
    observer = HttpObserver(server._server.app, {'cspark-test': 'fixture', 'cspark-coordinator': 'coordinator',
                                               'cspark-worker-0': 'worker-0', 'cspark-worker-1': 'worker-1'})
    server._server.app = observer
    try:
        host, port = server.get_host_and_port(); endpoint = f'http://{host}:{port}'
        env = dict(os.environ, AWS_ACCESS_KEY_ID='cspark-coordinator', AWS_SECRET_ACCESS_KEY='cspark-test-secret',
                   AWS_REGION='us-east-1', CSPARK_S3_ENDPOINT=f'{host}:{port}', CSPARK_S3_USE_SSL='false',
                   CSPARK_S3_URL_STYLE='path', CSPARK_EXTENSION_DIRECTORY=str(extensions), CSPARK_PROFILE_TASKS='1')
        env.pop('AWS_SESSION_TOKEN', None)
        def run(arguments):
            result = subprocess.run([str(binary), *map(str, arguments)], env=env, text=True,
                                    capture_output=True, timeout=180)
            if result.returncode:
                raise RuntimeError(result.stderr)
            return result.stdout
        def start(arguments, directory, client_key=None):
            log = (root / (directory.name + '.log')).open('w'); logs.append(log)
            child_env = dict(env)
            if client_key:
                child_env['AWS_ACCESS_KEY_ID'] = client_key
            child = subprocess.Popen([str(binary), *map(str, arguments)], env=child_env, stdout=log, stderr=log)
            children.append(child); deadline = time.monotonic() + 15
            while not (directory / 'endpoint').exists():
                if child.poll() is not None or time.monotonic() > deadline:
                    raise RuntimeError('service startup failed: ' + directory.name)
                time.sleep(.02)
            return (directory / 'endpoint').read_text().split()[0]
        s3 = boto3.client('s3', endpoint_url=endpoint, region_name='us-east-1',
                          aws_access_key_id='cspark-test', aws_secret_access_key='cspark-test-secret')
        s3.create_bucket(Bucket='cspark-benchmark')
        fixture = SqlCatalog('fixture', uri=f'sqlite:///{root}/fixture.sqlite', warehouse='s3://cspark-benchmark/warehouse',
                             **{'s3.endpoint': endpoint, 's3.access-key-id': 'cspark-test',
                                's3.secret-access-key': 'cspark-test-secret', 's3.region': 'us-east-1'})
        fixture.create_namespace('test')
        table = fixture.create_table('test.orders', schema=Schema(NestedField(1, 'user_id', LongType(), required=False),
                                     NestedField(2, 'amount', LongType(), required=False)), properties={'format-version': '2'})
        with duckdb.connect(config={'threads': '1', 'memory_limit': '256MB'}) as connection:
            inputs = []
            for i in range(args.files):
                begin = i * args.rows_per_file
                query = (f'SELECT CASE WHEN i%101=0 THEN NULL ELSE i%1000 END::BIGINT user_id, '
                         f'CASE WHEN i%97=0 THEN NULL ELSE i%97 END::BIGINT amount '
                         f'FROM range({begin},{begin + args.rows_per_file}) t(i)')
                table.append(connection.execute(query).fetch_arrow_table())
                path = root / f'input-{i}.parquet'; inputs.append(path)
                connection.execute(f'COPY ({query}) TO {quote(path)} (FORMAT PARQUET)')
            catalog = start(['catalog-serve', '127.0.0.1:0', root / 'catalog.sqlite', root / 'catalog'], root / 'catalog')
            seed_catalog(catalog, table)
            workers = [start(['serve', '127.0.0.1', '0', root / f'worker-{i}'], root / f'worker-{i}', f'cspark-worker-{i}') for i in range(2)]
            report.update(metadata_uri=table.metadata_location, snapshot_id=table.current_snapshot().snapshot_id)
            sql = 'SELECT user_id, SUM(amount) AS total FROM orders GROUP BY user_id'
            source = 'read_parquet([' + ','.join(map(quote, inputs)) + '])'
            for i in range(args.repeats):
                baseline = root / f'baseline-{i}.parquet'; started = time.perf_counter()
                connection.execute(f'COPY (SELECT user_id, CAST(SUM(amount) AS DECIMAL(38,0)) total FROM {source} GROUP BY user_id) TO {quote(baseline)} (FORMAT PARQUET)')
                baseline_seconds = time.perf_counter() - started
                before = {w: json.loads(run(['worker-stats', w])) for w in workers}
                http_before = observer.snapshot()
                job = root / f'query-{i}'
                command = ['sql', job, '--catalog', catalog, '--catalog-table', 'orders', '--storage', 's3',
                           '--extensions', extensions, '--partitions', '4', '--sql', sql]
                for worker in workers:
                    command.extend(['--worker', worker])
                started = time.perf_counter(); output = run(command); elapsed = time.perf_counter() - started
                (root / f'query-{i}.log').write_text(output)
                after = {w: json.loads(run(['worker-stats', w])) for w in workers}
                http_after = observer.snapshot()
                http_delta = counter_delta(http_before, http_after)
                if sum(v['body_bytes'] for k, v in http_delta.items() if k.startswith('worker-') and k.endswith('/parquet_GET')) <= 0:
                    raise RuntimeError('no observed Worker Parquet HTTP response bodies')
                if any(k.startswith(('unknown/', 'fixture/')) for k in http_delta):
                    raise RuntimeError('unattributed or fixture HTTP traffic during query')
                deltas = {}
                for w in workers:
                    if not before[w].get('process_cpu_available') or not after[w].get('process_cpu_available'):
                        raise RuntimeError('Worker CPU counters unavailable')
                    if before[w]['incarnation'] != after[w]['incarnation']:
                        raise RuntimeError('Worker restarted')
                    deltas[w] = {key: after[w][key] - before[w][key] for key in
                        ('source_bytes', 'exchange_bytes', 'unknown_bytes', 'executions', 'completed_attempts', 'process_user_ns', 'process_system_ns')}
                    if any(value < 0 for value in deltas[w].values()) or deltas[w]['source_bytes'] or deltas[w]['unknown_bytes']:
                        raise RuntimeError('unexpected TCP source distribution or invalid counters')
                actual = f'read_parquet({quote(job / "result.parquet")})'; expected = f'read_parquet({quote(baseline)})'
                if connection.execute(f'SELECT COUNT(*) FROM ((SELECT * FROM {actual} EXCEPT ALL SELECT * FROM {expected}) UNION ALL (SELECT * FROM {expected} EXCEPT ALL SELECT * FROM {actual}))').fetchone()[0]:
                    raise RuntimeError('S3 aggregate differs from local baseline')
                plan = (job / 'plan.txt').read_text()
                if '    object "s3://' not in plan or 'source_snapshot ' not in plan:
                    raise RuntimeError('missing pinned S3 scan plan')
                snapshots = [shlex.split(line) for line in plan.splitlines() if line.startswith('source_snapshot ')]
                if len(snapshots) != 1 or snapshots[0][3] != str(report['snapshot_id']) or snapshots[0][4] != report['metadata_uri']:
                    raise RuntimeError('query did not use the expected Iceberg snapshot')
                expected_attempts = sum(line.startswith('  task ') for line in plan.splitlines())
                if (sum(v['executions'] for v in deltas.values()) != expected_attempts or
                        sum(v['completed_attempts'] for v in deltas.values()) != expected_attempts or
                        sum(v['exchange_bytes'] for v in deltas.values()) <= 0):
                    raise RuntimeError('incomplete or retried controlled baseline')
                summary = summarize_job(job)
                if not summary['coverage_complete'] or summary['selected_attempts'] != sum(v['executions'] for v in deltas.values()):
                    raise RuntimeError('profile/attempt coverage incomplete')
                report['rounds'].append({'correct': True, 'baseline_seconds': baseline_seconds, 'distributed_seconds': elapsed,
                    'http_before': http_before, 'http_after': http_after, 'http_delta': http_delta,
                    'worker_before': before, 'worker_after': after, 'worker_deltas': deltas, 'profile_summary': summary,
                    'coordinator': json.loads((job / 'coordinator-timings.json').read_text())})
        report['status'] = 'passed'
    except BaseException as error:
        report.update(status='failed', error=str(error)); raise
    finally:
        for child in children:
            if child.poll() is None:
                child.terminate()
                try: child.wait(timeout=5)
                except subprocess.TimeoutExpired: child.kill(); child.wait(timeout=5)
        for log in logs: log.close()
        server.stop()
        (root / 'report.json').write_text(json.dumps(report, indent=2) + '\n')
    print(root / 'report.json')


if __name__ == '__main__':
    main()
