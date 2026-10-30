#!/usr/bin/env python3
"""Validate cspark on a private MinIO process; fail qualification on unsafe conditional DELETE."""
import argparse
from collections import Counter
import hashlib
import json
import os
from pathlib import Path
import platform
import secrets
import socket
import sqlite3
import subprocess
import time
import urllib.request

import boto3
from botocore.exceptions import ClientError
import pyarrow as pa
import pyarrow.parquet as pq
from pyiceberg.catalog.sql import SqlCatalog
from pyiceberg.schema import Schema
from pyiceberg.table import StaticTable
from pyiceberg.types import NestedField, LongType
from catalog_fault_proxy import CommitFaultProxy


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--server', type=Path, required=True, help='MinIO executable')
    parser.add_argument('--binary', type=Path, default=Path('build/cspark'))
    parser.add_argument('--extensions', type=Path, default=Path('.deps/duckdb_extensions'))
    parser.add_argument('--output', type=Path, required=True)
    args = parser.parse_args()
    for key in ('server', 'binary', 'extensions', 'output'):
        setattr(args, key, getattr(args, key).resolve())
    seed = args.binary.parent / 's3_table_write_test'
    transport = args.binary.parent / 's3_write_test'
    for path in (args.server, args.binary, seed, transport, args.extensions / 'httpfs.duckdb_extension'):
        if not path.is_file():
            parser.error(f'missing dependency: {path}')
    args.output.mkdir(parents=True, exist_ok=False)
    root = args.output
    env = {k: v for k, v in os.environ.items() if k.lower() not in ('http_proxy', 'https_proxy', 'all_proxy')}
    env.pop('AWS_SESSION_TOKEN', None)
    env.pop('CSPARK_S3_CONDITIONAL_DELETE', None)
    key, secret = 'cspark-' + secrets.token_hex(8), secrets.token_hex(24)
    sockets = [socket.socket(), socket.socket()]
    for sock in sockets:
        sock.bind(('127.0.0.1', 0))
    port, console = [sock.getsockname()[1] for sock in sockets]
    for sock in sockets:
        sock.close()
    endpoint = f'http://127.0.0.1:{port}'
    env.update(MINIO_ROOT_USER=key, MINIO_ROOT_PASSWORD=secret, MINIO_BROWSER='off',
        AWS_ACCESS_KEY_ID=key, AWS_SECRET_ACCESS_KEY=secret, AWS_REGION='us-east-1',
        CSPARK_S3_ENDPOINT=f'127.0.0.1:{port}', CSPARK_S3_USE_SSL='false', CSPARK_S3_URL_STYLE='path',
        CSPARK_EXTENSION_DIRECTORY=str(args.extensions))
    processes, handles = [], []
    report = {'status': 'failed', 'platform': platform.platform(), 'topology': 'single_host_loopback',
        'binary_sha256': hashlib.sha256(args.binary.read_bytes()).hexdigest(),
        'server_sha256': hashlib.sha256(args.server.read_bytes()).hexdigest(), 'checks': [], 'capabilities': {}}
    commands = (root / 'commands.jsonl').open('w')
    handles.append(commands)
    def run(command, expected=0, settings=None):
        command = list(map(str, command))
        result = subprocess.run(command, env=settings or env, capture_output=True, text=True, timeout=60)
        commands.write(json.dumps({'command': command, 'returncode': result.returncode,
                                  'stdout': result.stdout, 'stderr': result.stderr}) + '\n')
        commands.flush()
        assert result.returncode == expected, (command, result.returncode, result.stderr)
        return result
    def start(name, command):
        log = (root / (name + '.log')).open('wb')
        handles.append(log)
        child = subprocess.Popen(list(map(str, command)), env=env, stdout=log, stderr=log)
        processes.append(child)
        return child
    def wait_ready(predicate, child):
        deadline = time.monotonic() + 30
        while time.monotonic() < deadline:
            assert child.poll() is None, 'service exited before readiness'
            try:
                if predicate():
                    return
            except (OSError, ValueError):
                pass
            time.sleep(.05)
        raise TimeoutError('service readiness timed out')
    def rows(table):
        return Counter((r['user_id'], r['amount']) for r in table.to_pylist())
    try:
        report['server_version'] = run([args.server, '--version']).stdout
        server = start('minio', [args.server, 'server', '--address', f'127.0.0.1:{port}',
                                '--console-address', f'127.0.0.1:{console}', root / 'objects'])
        opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
        def health():
            with opener.open(endpoint + '/minio/health/live', timeout=1) as response:
                return response.status == 200
        wait_ready(health, server)
        s3 = boto3.client('s3', endpoint_url=endpoint, region_name='us-east-1',
                         aws_access_key_id=key, aws_secret_access_key=secret)
        bucket = 'cspark-test'
        s3.create_bucket(Bucket=bucket)
        raw = root / 'raw'
        raw.write_bytes(bytes(range(256)) * 1025)
        uri = 's3://cspark-test/conditional-put'
        run([transport, 'publish', raw, uri])
        run([transport, 'publish', raw, uri], 2)
        run([transport, 'verify', raw, uri])
        assert s3.get_object(Bucket=bucket, Key='conditional-put')['Body'].read() == raw.read_bytes()
        bad_env = dict(env, AWS_SECRET_ACCESS_KEY=secret + 'invalid')
        run([transport, 'publish', raw, 's3://cspark-test/bad-signature'], 3, bad_env)
        try:
            s3.head_object(Bucket=bucket, Key='bad-signature')
            raise AssertionError('invalid signature created an object')
        except ClientError as error:
            assert error.response['ResponseMetadata']['HTTPStatusCode'] == 404
        blocked = run([transport, 'remove', raw, uri], 1)
        assert 'conditional DELETE support is not enabled' in blocked.stderr
        assert s3.get_object(Bucket=bucket, Key='conditional-put')['Body'].read() == raw.read_bytes()
        report['checks'].append('native custom-endpoint removal defaults to refusal and preserves object')
        report['capabilities']['conditional_put'] = True
        report['checks'].append('native conditional PUT rejects existing object; real server rejects invalid signature')
        s3.put_object(Bucket=bucket, Key='delete-probe', Body=b'original')
        rejected = False
        try:
            response = s3.delete_object(Bucket=bucket, Key='delete-probe', IfMatch='"wrong-etag"')
            delete_status = response['ResponseMetadata']['HTTPStatusCode']
        except ClientError as error:
            delete_status = error.response['ResponseMetadata']['HTTPStatusCode']
            rejected = delete_status == 412
        preserved = False
        try:
            preserved = s3.get_object(Bucket=bucket, Key='delete-probe')['Body'].read() == b'original'
        except ClientError as error:
            assert error.response['ResponseMetadata']['HTTPStatusCode'] == 404
        report['capabilities']['conditional_delete'] = rejected and preserved
        report['conditional_delete_probe'] = {'http_status': delete_status, 'wrong_etag_rejected_412': rejected, 'original_preserved': preserved}
        # Never exercise cspark orphan reclamation on a backend that ignores its safety precondition.
        if rejected and preserved:
            env['CSPARK_S3_CONDITIONAL_DELETE'] = 'true'
            run([transport, 'remove', raw, uri])
            run([transport, 'absent', raw, uri])
            report['checks'].append('native receipt-verified conditional removal')
        properties = {'s3.endpoint': endpoint, 's3.access-key-id': key, 's3.secret-access-key': secret,
                      's3.region': 'us-east-1'}
        fixture = SqlCatalog('fixture', uri=f'sqlite:///{root}/fixture.sqlite',
                             warehouse='s3://cspark-test/warehouse', **properties)
        fixture.create_namespace('test')
        table = fixture.create_table('test.orders', schema=Schema(
            NestedField(1, 'user_id', LongType(), required=False), NestedField(2, 'amount', LongType(), required=False)),
            properties={'format-version': '2'})
        schema = pa.schema([pa.field('user_id', pa.int64()), pa.field('amount', pa.int64())])
        base = pa.Table.from_pylist([{'user_id': 1, 'amount': 10}, {'user_id': None, 'amount': None}], schema=schema)
        table.append(base)
        base_id = table.current_snapshot().snapshot_id
        database = root / 'catalog.sqlite'
        run([seed, database, table.metadata.table_uuid, table.metadata_location])
        catalog = start('catalog', [args.binary, 'catalog-serve', '127.0.0.1:0', database, root / 'catalog'])
        wait_ready(lambda: (root / 'catalog/endpoint').is_file(), catalog)
        address = (root / 'catalog/endpoint').read_text().split()[0]
        payload = pa.Table.from_pylist([{'user_id': 9, 'amount': 90}, {'user_id': 9, 'amount': 90},
                                       {'user_id': None, 'amount': None}], schema=schema)
        now = int(time.time() * 1000) + 10000
        for case, mode in enumerate(('append-s3', 'overwrite-s3')):
            source, query = root / f'source-{case}.parquet', root / f'query-{case}.sql'
            pq.write_table(payload, source)
            query.write_text("SELECT * FROM read_parquet('" + str(source).replace("'", "''") + "')")
            prefix = f's3://cspark-test/write-{case}'
            command = [args.binary, mode, address, 'orders', case + 1, f'write-{case}', 101 + case,
                       now + case, query, root / f'write-{case}', args.extensions, prefix]
            if case == 1:
                with CommitFaultProxy(address, True) as proxy:
                    uncertain = command.copy()
                    uncertain[2] = proxy.endpoint
                    run(uncertain, 1)
                    assert proxy.dropped
            else:
                run(command)
            source.unlink()  # Replay must use persisted evidence, not rerun the SELECT.
            run(command)
            run(command)
            latest = prefix + '/table.metadata.json'
            current = StaticTable.from_metadata(latest, properties)
            expected = rows(base) + rows(payload) if case == 0 else rows(payload)
            assert rows(current.scan().to_arrow()) == expected
            assert rows(current.scan(snapshot_id=base_id).to_arrow()) == rows(base)
            with sqlite3.connect(database) as db:
                assert db.execute("SELECT revision FROM tables WHERE name='orders'").fetchone()[0] == case + 2
                assert db.execute('SELECT COUNT(*) FROM commits WHERE request_id=?', (f'write-{case}',)).fetchone()[0] == 1
        report['checks'].append('native append/overwrite and old snapshot match PyIceberg; lost commit response replay commits once')
        worker = start('worker', [args.binary, 'serve', '127.0.0.1', '0', root / 'worker'])
        wait_ready(lambda: (root / 'worker/endpoint').is_file(), worker)
        worker_address = (root / 'worker/endpoint').read_text().split()[0]
        bound = root / 'storage-source.bound'
        bound.write_text(run([args.binary, 'catalog-export', address, 'orders', 's3', args.extensions, 'orders']).stdout)
        run([args.binary, 'sql', root / 'query-result', '--catalog', address, '--catalog-table', 'orders',
             '--extensions', args.extensions, '--storage', 's3', '--worker', worker_address, '--historical-bound-plan', str(bound)])
        assert rows(pq.read_table(root / 'query-result/result.parquet')) == rows(payload)
        stats = json.loads(run([args.binary, 'worker-stats', worker_address]).stdout)
        assert stats['executions'] == stats['completed_attempts'] == 1
        assert stats['source_bytes'] == stats['unknown_bytes'] == 0
        (root / 'worker-stats.json').write_text(json.dumps(stats, indent=2))
        report['checks'].append('independent Worker SQL result matches duplicates and NULLs on real object storage')
        report['status'] = 'passed' if report['capabilities']['conditional_delete'] else 'not_qualified_for_reclamation'
    finally:
        for child in reversed(processes):
            if child.poll() is None:
                child.terminate()
                try:
                    child.wait(timeout=10)
                except subprocess.TimeoutExpired:
                    child.kill()
                    child.wait(timeout=5)
        for handle in handles:
            handle.close()
        (root / 'report.json').write_text(json.dumps(report, indent=2) + '\n')
    print(json.dumps(report, indent=2))
    return 0 if report['status'] == 'passed' else 2


if __name__ == '__main__':
    raise SystemExit(main())
