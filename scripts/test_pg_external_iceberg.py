"""Exercise the production SQL reader/writer against an independently published table."""
from collections import Counter
import getpass
import datetime
from decimal import Decimal
import os
import json
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
from unittest.mock import patch
import hashlib
import http.client
from pathlib import Path
import secrets
import sqlite3
import shutil
import subprocess
import sys
import tempfile
from urllib.parse import urlsplit, parse_qs
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import threading

import pyarrow as pa
from pyiceberg.catalog.sql import SqlCatalog
from pyiceberg.schema import Schema
from pyiceberg.types import LongType, NestedField

from spark_sql_cluster_fixture import close_cluster, start, wait_for
from test_pg_custom_scan import Client, packet

ROOT = Path(__file__).resolve().parents[1]
FRONTEND = ROOT / 'modules/frontend/postgres/runtime/pg_frontend.py'


def run(*args):
    result = subprocess.run(list(map(str, args)), capture_output=True, text=True, timeout=60)
    assert result.returncode == 0, (args, result.stdout, result.stderr)
    return result.stdout


def publish(table, values, revision, lake):
    table.append(pa.table({'k': pa.array(values, type=pa.int64())}))
    path = lake / 'sales/orders/metadata' / Path(urlsplit(table.metadata_location).path).name
    shutil.copyfile(path, path.parent / f'v{revision}.metadata.json')
    (path.parent / 'version-hint.text').write_text(str(revision))


def digest(root):
    return {str(p.relative_to(root)): hashlib.sha256(p.read_bytes()).hexdigest()
            for p in root.rglob('*') if p.is_file()}


def publish_real_hdfs(fixture, root):
    # CREATE is a two-step WebHDFS operation. Only send bytes to the fixture's relay.
    host = urlsplit(fixture.endpoint)
    for path in sorted(p for p in root.rglob('*') if p.is_file()):
        uri = '/webhdfs/v1/' + root.name + '/' + path.relative_to(root).as_posix()
        client = http.client.HTTPConnection(host.hostname, host.port, timeout=20)
        try:
            client.request('PUT', uri + '?op=CREATE&overwrite=false&user.name=publisher')
            with client.getresponse() as response:
                assert response.status == 307, (uri, response.status, response.read())
                redirect = urlsplit(response.getheader('Location'))
                assert redirect.netloc == host.netloc and redirect.path.startswith('/relay/')
                response.read()
            client.request('PUT', redirect.path, body=path.read_bytes())
            with client.getresponse() as response:
                assert response.status == 201, (uri, response.status, response.read())
        finally:
            client.close()


def rest_endpoint(stack, table, lake):
    class Handler(BaseHTTPRequestHandler):
        def do_GET(self):
            url = urlsplit(self.path)
            params = parse_qs(url.query)
            if url.path == '/v1/config':
                if self.server.pause:
                    self.server.entered.set()
                    assert self.server.release.wait(12)
                body = {'defaults': {}, 'overrides': {'prefix': 'test'}}
            elif url.path == '/v1/test/namespaces':
                body = {'namespaces': [['sales']]}
            elif url.path == '/v1/test/namespaces/sales/tables':
                if params.get('pageToken') == ['next / +']:
                    body = {'identifiers': [{'namespace': ['sales'], 'name': 'orders'}]}
                else:
                    body = {'identifiers': [], 'next-page-token': 'next / +'}
            elif url.path == '/v1/test/namespaces/sales/tables/orders':
                path = lake / 'sales/orders/metadata' / Path(urlsplit(table.metadata_location).path).name
                body = {'metadata-location': table.metadata_location, 'metadata': json.loads(path.read_text())}
                if self.server.mismatch:
                    body['metadata'][self.server.mismatch] += 1
            else:
                self.send_error(404)
                return
            payload = json.dumps(body).encode()
            self.send_response(200)
            self.send_header('Content-Length', str(len(payload)))
            self.send_header('Content-Type', 'application/json')
            self.end_headers()
            self.wfile.write(payload)

    server = ThreadingHTTPServer(('127.0.0.1', 0), Handler)
    server.pause = True
    server.mismatch = None
    server.entered = threading.Event()
    server.release = threading.Event()
    thread = threading.Thread(target=server.serve_forever)
    thread.start()
    stack.callback(server.server_close)
    stack.callback(thread.join)
    stack.callback(server.shutdown)
    return server


def exercise(stack, binary, deps, module, metadata, mode, extensions):
    root = Path(tempfile.mkdtemp(prefix='external-sql-', dir=ROOT / 'runs')).resolve()
    print('artifacts=' + str(root), flush=True)
    lake = root / 'lake'
    warehouse = lake.as_uri()
    mount = str(lake)
    connector = 'iceberg-hadoop-local'
    if mode != 'local':
        environment = dict(LEMO_EXTENSION_DIRECTORY=extensions)
        if mode in ('hdfs', 'hdfs-real'):
            if mode == 'hdfs-real':
                from hdfs_real_fixture import RealHdfsFixture
                fixture = RealHdfsFixture(root / 'hdfs')
            else:
                from hdfs_fixture import HdfsFixture
                fixture = HdfsFixture(root / 'hdfs')
                lake = fixture.root / 'lake'
            stack.callback(fixture.close)
            warehouse = mount = 'hdfs://warehouse/lake'
            connector = 'iceberg-hadoop-hdfs'
            environment.update(LEMO_STORAGE_HDFS_AUTHORITY='warehouse', LEMO_STORAGE_HDFS_READ_BACKEND='webhdfs',
                               LEMO_STORAGE_HDFS_WEB_ENDPOINT=fixture.endpoint)
        else:
            import boto3
            from moto.server import ThreadedMotoServer
            server = ThreadedMotoServer(ip_address='127.0.0.1', port=0, verbose=False)
            server.start()
            stack.callback(server.stop)
            host, port = server.get_host_and_port()
            environment.update(AWS_ACCESS_KEY_ID='lemo-test', AWS_SECRET_ACCESS_KEY='lemo-test-secret',
                               AWS_SESSION_TOKEN='', AWS_REGION='us-east-1', LEMO_STORAGE_S3_ENDPOINT=f'{host}:{port}',
                               LEMO_STORAGE_S3_SSL_ENABLED='false', LEMO_STORAGE_S3_URL_STYLE='path')
            warehouse = mount = 's3://lemo-external/lake'
            connector = 'iceberg-static'
        stack.enter_context(patch.dict(os.environ, environment))
    if mode in ('hdfs', 'hdfs-real'):
        stack.enter_context(patch.dict(os.environ, LEMO_METADATA_WAREHOUSE_URI='hdfs://warehouse/tables',
                                      LEMO_STORAGE_HDFS_USER='fixture',
                                      LEMO_STORAGE_HDFS_RESULT_WRITE_BACKEND='webhdfs',
                                      LEMO_STORAGE_HDFS_TABLE_WRITE_BACKEND='webhdfs'))
    else:
        from hdfs_fixture import install_warehouse
        install_warehouse(stack, root)
    fixed = mode in ('local', 'hdfs', 'hdfs-real')
    if fixed:
        import pyarrow.parquet as pq
        from nightly.publish_iceberg import publish as publish_dataset, checksum
        from nightly.iceberg_sql import initialize
        data = pa.table({'id': pa.array([2, 3], type=pa.int32()),
                         'price': pa.array([Decimal('2.50'), None], type=pa.decimal128(7, 2)),
                         'day_sold': [datetime.date(2020, 1, 1), None],
                         'region': ['west', None]})
        files = []
        for row in range(len(data)):
            source = root / f'part-{row}.parquet'
            pq.write_table(data.slice(row, 1), source)
            files.append({'file': source.name, 'sha256': checksum(source)})
        fields = [('id', 'INTEGER'), ('price', 'DECIMAL(7,2)'), ('day_sold', 'DATE'), ('region', 'VARCHAR')]
        fixture_manifest = {'tables': [{'name': 'sales', 'rows': 2,
                             'fields': [{'name': n, 'type': t} for n, t in fields],
                             'files': files}]}
        output = (fixture.root if mode == 'hdfs' else root) / 'iceberg'
        fixed_uri = output.as_uri() if mode == 'local' else 'hdfs://warehouse/iceberg'
        publish_dataset(root, output, fixed_uri, fixture_manifest)
        assert len(list(output.rglob('*.parquet'))) == len(files)
        # A subsequent Hadoop head must not change a fixed publication.
        (output / 'tpcds/sales/metadata/v2.metadata.json').write_text('unpublished')
    publisher = SqlCatalog('publisher', uri='sqlite:///' + str(root / 'publisher.db'), warehouse=warehouse,
                           staging=str(lake), **{'py-io-impl': 'nightly.publish_iceberg.StagingIO'})
    publisher.create_namespace('sales')
    table = publisher.create_table('sales.orders', Schema(NestedField(1, 'k', LongType(), required=False)),
                                   properties={'format-version': '2'})
    publish(table, [1, 2, None], 1, lake)
    publish(table, [2, 3], 2, lake)
    if mode == 'hdfs-real':
        publish_real_hdfs(fixture, lake)
        publish_real_hdfs(fixture, output)
    if mode in ('hdfs', 'hdfs-real'):
        published = len(fixture.requests)
    if mode in ('s3', 'rest'):
        s3 = boto3.client('s3', endpoint_url=f'http://{host}:{port}', region_name='us-east-1')
        bucket = 'lemo-external'
        s3.create_bucket(Bucket=bucket)
        (lake / 'catalog.json').write_text(json.dumps({'tables': [
            {'namespace': 'sales', 'name': 'orders', 'metadata-location': table.metadata_location}]}))
        for path in lake.rglob('*'):
            if path.is_file():
                s3.upload_file(str(path), bucket, 'lake/' + str(path.relative_to(lake)))
        def objects():
            return {row['Key']: row['ETag'] for row in s3.list_objects_v2(Bucket=bucket)['Contents']}
        if mode == 'rest':
            connector = 'iceberg-rest'
            rest = rest_endpoint(stack, table, lake)
            stack.enter_context(patch.dict(os.environ,
                LEMO_METADATA_ICEBERG_REST_ENDPOINT=f'http://127.0.0.1:{rest.server_port}'))
        initial = objects()
    children = []
    frontend = root / 'frontend'
    socket = Path(tempfile.mkdtemp(prefix='lemo-ext-'))
    password = root / 'password'
    password.write_text(secrets.token_urlsafe(24) + '\n')
    password.chmod(0o600)
    client = None
    started = succeeded = False
    try:
        subprocess.run([metadata, 'init', root / 'store'], check=True, timeout=30)
        catalog = start(metadata, root, children, 'metadata', '127.0.0.1:0', root / 'store')
        attach = (binary, 'metadata-catalog', catalog, 'attach', 'lake', connector, mount, 'attach-orders')
        if mode == 'rest':
            with ThreadPoolExecutor(max_workers=2) as pool:
                pending = pool.submit(run, *attach)
                try:
                    assert rest.entered.wait(8)
                    pool.submit(run, binary, 'metadata-namespace', catalog, 'create', 'local',
                                'concurrent', 'concurrent-create').result(timeout=6)
                finally:
                    rest.pause = False
                    rest.release.set()
                pending.result()
            for key in ('current-snapshot-id', 'current-schema-id'):
                rest.mismatch = key
                conflict = subprocess.run([binary, 'metadata-describe-v2', catalog, 'lake.sales.orders'],
                                          text=True, capture_output=True, timeout=30)
                assert conflict.returncode and 'identity mismatch' in conflict.stderr, conflict
            rest.mismatch = None
        else:
            run(*attach)
        if mode == 'hdfs':
            fixture.unconfirmed_missing = '/lake/sales/orders/metadata/v3.metadata.json'
            conflict = subprocess.run([binary, 'metadata-describe-v2', catalog, 'lake.sales.orders'],
                                      text=True, capture_output=True, timeout=30)
            assert conflict.returncode and 'unconfirmed external HDFS' in conflict.stderr, conflict
            fixture.unconfirmed_missing = None
        assert 'sales' in run(binary, 'metadata-namespace', catalog, 'list', 'lake')
        assert 'orders' in run(binary, 'metadata-tables', catalog, 'lake', 'sales')
        run(binary, 'metadata-namespace', catalog, 'create', 'local', 'business', 'create-business')
        bindings = []
        if fixed:
            run(binary, 'metadata-catalog', catalog, 'attach', 'external', 'iceberg-static',
                output if mode == 'local' else fixed_uri, 'attach-tpcds')
            bindings = ['--master-catalog-table', 'external_sales=external.tpcds.sales']
        master = start(binary, root, children, 'coordinator', 'master', '127.0.0.1:0', root / 'master',
                       '--master-metadata-endpoint', catalog, '--master-frontend-role', getpass.getuser(),
                       '--master-managed-namespace', 'business=local.business',
                       '--master-catalog-table', 'orders_source=lake.sales.orders', *bindings)
        for i in range(2):
            reader = {'LEMO_STORAGE_HDFS_USER': f'worker-{i}'} if mode in ('hdfs', 'hdfs-real') else {}
            with patch.dict(os.environ, reader):
                start(binary, root, children, 'worker', 'worker', master, '127.0.0.1:0', root / f'worker-{i}')
        wait_for(lambda: run(binary, 'cluster-members', master).count(' alive ') == 2)
        run(sys.executable, FRONTEND, 'init', frontend, '--frontend-pg-dependency-directory', deps,
            '--frontend-pg-module-path', module, '--frontend-pg-master-endpoint', master,
            '--frontend-pg-socket-directory', socket, '--frontend-pg-port', '55439',
            '--frontend-pg-listen-address', '', '--frontend-pg-password-file', password,
            '--frontend-pg-local-auth-method', 'trust')
        run(sys.executable, FRONTEND, 'start', frontend)
        started = True
        run(sys.executable, FRONTEND, 'bind', frontend, '--frontend-pg-binding-schema', 'external_sales',
            '--frontend-pg-binding-relation', 'orders', '--frontend-pg-binding-source', 'orders_source')
        client = Client(socket / '.s.PGSQL.55439')

        tags = []

        def query(sql):
            tags.clear()
            rows, errors, _, _ = client.query(sql, command_tags=tags)
            assert not errors, (sql, errors)
            return rows

        query('SET lemo.query_partitions=2')
        if fixed:
            initialize(client, fixture_manifest['tables'])
            assert query('SELECT * FROM business.sales ORDER BY id') == [
                ['2', '2.50', '2020-01-01', 'west'], ['3', None, None, None]]
        else:
            query('CREATE SCHEMA business')
        query('CREATE TABLE business.orders (k BIGINT)')
        query('CREATE TABLE business.summary (k INTEGER)')
        expected = Counter(['1', '2', None, '2', '3'])
        assert Counter(r[0] for r in query('SELECT k FROM external_sales.orders')) == expected
        query('INSERT INTO business.orders SELECT * FROM external_sales.orders')
        assert tags == ['INSERT 0 5']
        query('INSERT INTO business.summary SELECT CAST(k + 1 AS INTEGER) FROM business.orders WHERE k > 1')
        assert Counter(r[0] for r in query('SELECT k FROM business.summary')) == Counter(['3', '3', '4'])
        query('INSERT INTO business.orders SELECT k FROM external_sales.orders WHERE k > 100')
        assert tags == ['INSERT 0 0']
        if mode == 'hdfs':
            data = next(lake.rglob('*.parquet'))
            def pause_read(sql, action):
                fixture.gc_read_release.clear()
                fixture.gc_read_entered.clear()
                fixture.pause_gc_path = '/' + str(data.relative_to(fixture.root))
                client.socket.sendall(packet(b'Q', sql.encode() + b'\0'))
                try:
                    assert fixture.gc_read_entered.wait(10), 'Worker did not open pinned file'
                    action()
                finally:
                    fixture.gc_read_release.set()
                return client.read_until(b'Z')[:2]

            rows, errors = pause_read('SELECT k FROM external_sales.orders', lambda: publish(table, [7], 3, lake))
            assert not errors and Counter(r[0] for r in rows) == expected, (rows, errors)
            insert = 'INSERT INTO business.orders SELECT * FROM external_sales.orders'
            _, errors = pause_read(insert, client.cancel)
            assert errors and errors[0]['C'] == '08007', errors
            operation = query('SHOW lemo.session_last_write_operation')[0][0]
            assert 'operation=' + operation in errors[0]['M']
            with sqlite3.connect(root / 'store/data/catalog.db') as db:
                wait_for(lambda: db.execute('SELECT state FROM ice_operations WHERE operation=?',
                                            (operation,)).fetchone() == ('aborted',))
            wait_for(lambda: all(row.split()[-2:] == ['0', '0']
                                 for row in run(binary, 'cluster-members', master).splitlines()[1:]))
            assert Counter(r[0] for r in query('SELECT k FROM business.orders')) == expected
            absent = data.with_suffix('.missing')
            data.rename(absent)
            try:
                _, errors, _, _ = client.query(insert)
                assert errors, 'missing source file must abort the append'
            finally:
                absent.rename(data)
            assert Counter(r[0] for r in query('SELECT k FROM business.orders')) == expected
            query('INSERT INTO business.summary SELECT CAST(k AS INTEGER) FROM external_sales.orders WHERE k = 7')
            assert Counter(r[0] for r in query('SELECT k FROM business.summary')) == Counter(['3', '3', '4', '7'])
        elif mode in ('local', 'rest'):
            publish(table, [7], 3, lake)
            if mode == 'rest':
                for path in lake.rglob('*'):
                    key = 'lake/' + str(path.relative_to(lake))
                    if path.is_file() and key not in initial:
                        s3.upload_file(str(path), bucket, key)
                assert initial.items() <= objects().items()
                initial = objects()
        count = '5' if mode in ('s3', 'hdfs-real') else '6'
        before = digest(lake)
        assert query('SELECT count(*) FROM external_sales.orders') == [[count]]
        assert Counter(r[0] for r in query('SELECT k FROM business.orders')) == expected
        _, errors, _, _ = client.query('INSERT INTO external_sales.orders SELECT * FROM business.orders')
        assert errors and errors[0]['C'] == '0A000', errors
        query('DROP TABLE business.orders')
        assert query('SELECT count(*) FROM external_sales.orders') == [[count]]
        run(binary, 'metadata-catalog', catalog, 'detach', 'lake', 'detach-orders')
        assert digest(lake) == before
        if mode in ('s3', 'rest'):
            assert objects() == initial
        if mode in ('hdfs', 'hdfs-real'):
            reads = [item for item in fixture.requests[published:]
                     if not item[1].startswith(('/tables/', '/tables-query-results/'))]
            assert all(method == 'GET' for method, _, _ in reads)
            for directory in (lake, output):
                readers = {user for _, path, params in reads if path.startswith('/' + directory.name + '/')
                           and path.endswith('.parquet') and params['op'] == ['OPEN']
                           for user in params.get('user.name', [])}
                assert readers & {'worker-0', 'worker-1'}, (directory, readers)
                print('Parquet readers', directory.name, sorted(readers), flush=True)
        if mode == 'hdfs-real':
            for directory in (lake, output):
                for name, sha in digest(directory).items():
                    assert checksum(fixture.path(f'hdfs://warehouse/{directory.name}/{name}')) == sha
        succeeded = True
    finally:
        try:
            if client:
                client.close()
            if started:
                run(sys.executable, FRONTEND, 'stop', frontend)
                assert not (frontend/'tmp/data').exists() and not (frontend/'tmp/modules').exists()
        finally:
            close_cluster(root, children)
            password.unlink(missing_ok=True)
            shutil.rmtree(socket)


if __name__ == '__main__':
    with ExitStack() as stack:
        exercise(stack, *sys.argv[1:])
