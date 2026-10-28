#!/usr/bin/env python3
"""Probe pinned DuckDB profiling on local Parquet and loopback S3; not a benchmark."""
import argparse
import json
import logging
import pathlib
import boto3
import duckdb
from moto.server import ThreadedMotoServer


def quote(value):
    return "'" + str(value).replace("'", "''") + "'"


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--output', type=pathlib.Path, required=True, help='fresh output directory')
    parser.add_argument('--httpfs', type=pathlib.Path, default=pathlib.Path('.deps/duckdb_extensions/httpfs.duckdb_extension'))
    args = parser.parse_args()
    if duckdb.__version__ != '2.0.0':
        parser.error('requires DuckDB 2.0.0')
    extension = args.httpfs.resolve(strict=True)
    root = args.output.resolve()
    root.mkdir(parents=True, exist_ok=False)
    source = root / 'input.parquet'
    logging.getLogger('werkzeug').setLevel(logging.ERROR)
    server = ThreadedMotoServer(ip_address='127.0.0.1', port=0, verbose=False)
    server.start()
    report = {'version': 1, 'status': 'running', 'duckdb_version': duckdb.__version__,
              'topology': 'single_host_moto', 'profiles': {},
              'limitations': ['Python API probe; native executor integration not verified.',
                              'Only CREATE TABLE AS is profiled; prior binding reads are excluded.',
                              'Scan timing includes decoding and execution; it is not network-only time.',
                              'DuckDB cpu_time is a profiling metric, not measured process CPU usage.',
                              'No physical S3, cold-cache or multi-host performance claim.']}
    try:
        with duckdb.connect() as writer:
            writer.execute(f'COPY (SELECT i%1000 AS k, CASE WHEN i%97=0 THEN NULL ELSE i END AS v '
                           f'FROM range(50000) t(i)) TO {quote(source)} (FORMAT PARQUET)')
        host, port = server.get_host_and_port()
        client = boto3.client('s3', endpoint_url=f'http://{host}:{port}', region_name='us-east-1',
                              aws_access_key_id='probe', aws_secret_access_key='probe')
        client.create_bucket(Bucket='cspark-profile')
        client.upload_file(str(source), 'cspark-profile', 'input.parquet')
        results = []
        for mode, uri in [('local', str(source)), ('s3', 's3://cspark-profile/input.parquet')]:
            with duckdb.connect(config={'threads': '2', 'memory_limit': '256MB'}) as connection:
                if mode == 's3':
                    connection.execute('LOAD ' + quote(extension))
                    connection.execute(f"CREATE SECRET probe (TYPE S3, KEY_ID 'probe', SECRET 'probe', "
                                       f"REGION 'us-east-1', ENDPOINT '{host}:{port}', USE_SSL false, URL_STYLE 'path')")
                connection.execute(f'CREATE TEMP VIEW input AS SELECT * FROM read_parquet({quote(uri)})')
                connection.execute("SET legacy_metrics_format=true")
                connection.execute("PRAGMA enable_profiling='json'")
                connection.execute('SET profiling_output=' + quote(root / f'{mode}.json'))
                connection.execute('CREATE TEMP TABLE computed AS SELECT k, SUM(v) AS total FROM input GROUP BY k')
                connection.execute('PRAGMA disable_profiling')
                results.append(connection.execute('SELECT * FROM computed ORDER BY k').fetchall())
            profile = json.loads((root / f'{mode}.json').read_text())
            scans = []
            def visit(node):
                if node.get('operator_type') == 'TABLE_SCAN':
                    scans.append({key: node.get(key) for key in ('operator_name', 'operator_timing', 'operator_rows_scanned')})
                for child in node.get('children', []):
                    visit(child)
            visit(profile)
            if not scans or sum(s['operator_rows_scanned'] for s in scans) != 50000:
                raise RuntimeError('missing or unexpected scan profile')
            report['profiles'][mode] = {key: profile.get(key) for key in
                ('latency', 'cpu_time', 'total_bytes_read', 'system_peak_buffer_memory')}
            report['profiles'][mode]['scans'] = scans
        if results[0] != results[1] or len(results[0]) != 1000:
            raise RuntimeError('S3 result differs from local baseline')
        report.update(status='passed', result_rows=1000, source_bytes=source.stat().st_size)
    except BaseException as error:
        report.update(status='failed', error=str(error))
        raise
    finally:
        server.stop()
        (root / 'report.json').write_text(json.dumps(report, indent=2) + '\n')
    print(root / 'report.json')


if __name__ == '__main__':
    main()
