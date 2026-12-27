"""Common metastore table import, query and fenced purge over a private S3 API."""
import json
import logging
import os
from pathlib import Path
import shlex
import sqlite3
import subprocess
import sys
import tempfile
import threading
from unittest.mock import patch

import boto3
import pyarrow as pa
import pyarrow.parquet as pq
from moto.server import ThreadedMotoServer
from pyiceberg.table import StaticTable

from role_layout_fixture import check_role_layout
from managed_table_fixture import initialize_parquet_table, describe_table_head
from spark_sql_cluster_fixture import start, wait_for, close_cluster


def main():
    binary, metadata, extensions = map(lambda value: Path(value).resolve(), sys.argv[1:])
    root = Path(tempfile.mkdtemp(prefix='managed-s3-', dir=Path(__file__).resolve().parents[1] / 'runs'))
    logging.getLogger('werkzeug').setLevel(logging.ERROR)
    server = ThreadedMotoServer(ip_address='127.0.0.1', port=0, verbose=False)
    children = []
    server.start()
    try:
        host, port = server.get_host_and_port()
        endpoint = f'http://{host}:{port}'
        environment = dict(AWS_ACCESS_KEY_ID='lemo-test', AWS_SECRET_ACCESS_KEY='lemo-test-secret',
            AWS_SESSION_TOKEN='', AWS_REGION='us-east-1', LEMO_STORAGE_S3_ENDPOINT=f'{host}:{port}',
            LEMO_STORAGE_S3_SSL_ENABLED='false', LEMO_STORAGE_S3_URL_STYLE='path',
            LEMO_STORAGE_S3_CONDITIONAL_DELETE_SUPPORTED='true',
            LEMO_METADATA_WAREHOUSE_URI='s3://lemo-managed/warehouse',
            LEMO_QUERY_RESULT_ARCHIVE_RETENTION_MS='12000', LEMO_QUERY_TRACE_ENABLED='1',
            LEMO_EXTENSION_DIRECTORY=str(extensions))
        client = boto3.client('s3', endpoint_url=endpoint, region_name='us-east-1',
            aws_access_key_id='lemo-test', aws_secret_access_key='lemo-test-secret')
        client.create_bucket(Bucket='lemo-managed')
        original = server._server.app
        requests = []
        upload_intents = []
        lock = threading.Lock()
        fault = {'put': True}

        def observe(environ, respond):
            method, path = environ['REQUEST_METHOD'], environ['PATH_INFO']
            candidate = (method == 'PUT' and path.startswith('/lemo-managed/warehouse/')
                         and path.endswith('.parquet') and not environ.get('QUERY_STRING'))
            if candidate:
                # Observe the durable intent before the service can accept the bytes,
                # including the Attempt whose successful response is lost.
                uri = 's3:/' + path
                with sqlite3.connect((warehouse / 'catalog.db').as_uri() + '?mode=ro', uri=True) as db:
                    intent = db.execute('SELECT bytes, length(sha256), done FROM ice_partition_uploads '
                                        'WHERE root=? AND path=?', (uri, uri)).fetchall()
            with lock:
                requests.append((method, path, environ.get('HTTP_IF_MATCH'), environ.get('HTTP_IF_NONE_MATCH')))
                if candidate:
                    upload_intents.append((uri, intent))
                lose = fault['put'] and candidate
                if lose:
                    fault['put'] = False
            if not lose:
                return original(environ, respond)
            captured = []
            result = original(environ, lambda status, headers, exc_info=None: captured.append((status, headers)))
            try:
                list(result)  # Storage accepts the bytes before the response becomes unknown.
            finally:
                if hasattr(result, 'close'):
                    result.close()
            if captured and captured[0][0].startswith('200'):
                fault['accepted_etag'] = next((value for key, value in captured[0][1] if key.lower() == 'etag'), None)
            body = b'<Error><Code>InternalError</Code></Error>'
            respond('500 Internal Server Error', [('Content-Length', str(len(body)))])
            return [body]

        server._server.app = observe
        with patch.dict(os.environ, environment):
            def command(*arguments):
                result = subprocess.run([str(binary), *map(str, arguments)], capture_output=True,
                    text=True, timeout=60)
                assert result.returncode == 0, (arguments, result.stdout, result.stderr)
                return result.stdout.strip()

            warehouse = root / 'metastore/data'
            subprocess.run([metadata, 'init', warehouse.parent], check=True, timeout=30)
            catalog = start(metadata, root, children, 'metadata', '127.0.0.1:0', warehouse.parent)
            assert (warehouse / 'catalog.db').is_file()
            assert (warehouse.parent / 'tmp/warehouse-cache').is_dir()
            command('metadata-namespace', catalog, 'create', 'local', 'default', 'default-namespace')
            master = start(binary, root, children, 'coordinator', 'master', '127.0.0.1:0', root / 'master',
                '--master-metadata-endpoint', catalog, '--master-frontend-role', 'fixture',
                '--master-managed-namespace', 'business=local.default', '--query-source-partition-bytes', '1')
            with patch.dict(os.environ, LEMO_STORAGE_HDFS_TABLE_WRITE_BACKEND='native'):
                worker = start(binary, root, children, 'worker', 'worker', master, '127.0.0.1:0', root / 'worker',
                    '--worker-heartbeat-interval-ms', '250')
            wait_for(lambda: ' alive ' in command('cluster-members', master))
            source = root / 'source.parquet'
            pq.write_table(pa.table({'k': pa.array([1, 1, None], pa.int64()),
                                    'v': pa.array(['one', None, 'null'], pa.string())}), source)
            client.upload_file(str(source), 'lemo-managed', 'seed/source.parquet')
            result = initialize_parquet_table(binary, catalog, master, 'fixture', 'managed:business:sample',
                'local.default.sample', 's3-seed', ['s3://lemo-managed/seed/source.parquet'],
                [('k', 'BIGINT', True), ('v', 'VARCHAR', True)], root, partitions=1)
            assert 'rows=3' in result, result
            assert fault.get('accepted_etag'), 'the injected 500 must follow a successful PUT with an ETag'
            attempts = [uri for uri, _ in upload_intents]
            assert len(attempts) >= 2 and len(set(attempts)) == len(attempts), upload_intents
            for uri, intent in upload_intents:
                assert len(intent) == 1 and intent[0][0] > 0 and intent[0][1:] == (64, 0), (uri, intent)
            table_id, head = describe_table_head(binary, catalog, 'local.default.sample')
            table = StaticTable.from_metadata(head, properties={'s3.endpoint': endpoint,
                's3.access-key-id': 'lemo-test', 's3.secret-access-key': 'lemo-test-secret', 's3.region': 'us-east-1'})
            files = [task.file.file_path for task in table.scan().plan_files()]
            assert files and all(path.startswith('s3://lemo-managed/warehouse/') for path in files), files
            assert attempts[0] not in files and set(files) <= set(attempts), (attempts, files)
            wait_for(lambda: not client.list_objects_v2(Bucket='lemo-managed',
                     Prefix=attempts[0].split('/', 3)[3]).get('Contents'))
            assert any(method == 'DELETE' and 's3:/' + path == attempts[0] and match == fault['accepted_etag']
                       for method, path, match, _ in requests), 'lost PUT was not reclaimed using its original ETag'
            assert sum(task.file.record_count for task in table.scan().plan_files()) == 3
            client.delete_object(Bucket='lemo-managed', Key='seed/source.parquet')
            with patch.dict(os.environ, LEMO_SPARK_SQL_MASTER=master, LEMO_SPARK_SQL_ROLE='fixture',
                            LEMO_SPARK_SQL_READ_SOURCES='managed:business:sample'):
                rows = command('frontend', 'spark-sql', '-e',
                    'SELECT count(*),count(k),sum(k) FROM `managed:business:sample`')
            assert rows == '3\t2\t2', rows
            # The imported object has a single group. It must be probed without splitting.
            probes = [json.loads(line) for line in (root / 'coordinator-1.log').read_text().splitlines()
                      if '"event":"managed_row_groups"' in line]
            assert any(p['attempted_files'] == 1 and p['failed_files'] == p['attached_files'] == 0
                       for p in probes), probes
            check_role_layout(warehouse.parent, 'metadata')
            for role in ('master', 'worker'):
                check_role_layout(root / role, role)
            result_prefix = '/lemo-managed/warehouse-query-results/'
            with lock:
                uploads = [path for method, path, _, _ in requests
                           if method == 'PUT' and path.startswith(result_prefix) and path.endswith('.parquet')]
            assert uploads, 'SELECT did not publish a remote result outside the managed warehouse'
            history, = (warehouse / 'result-journals').glob('master-*/q-*.pb')
            query_id = history.stem[2:]
            assert list((warehouse / 'result-journals').glob('worker-*/a-*.pb'))
            assert not (root / 'master/result-history').exists() and not (root / 'worker/retained-results').exists()
            assert client.list_objects_v2(Bucket='lemo-managed', Prefix='warehouse-query-results/').get('Contents')
            for process in reversed(children[1:]):
                process.kill()
                process.wait(timeout=10)
            for role in ('master', 'worker'):
                (root / role).rename(root / ('retired-' + role))
            assert master == start(binary, root, children, 'coordinator', 'master', master, root / 'master',
                '--master-metadata-endpoint', catalog, '--master-frontend-role', 'fixture',
                '--master-managed-namespace', 'business=local.default', '--query-source-partition-bytes', '1')
            assert worker == start(binary, root, children, 'worker', 'worker', master, worker, root / 'worker',
                '--worker-heartbeat-interval-ms', '250')
            wait_for(lambda: ' alive ' in command('cluster-members', master))
            command('cluster-result', master, query_id, root / 'reopened.parquet')
            assert [col[0].as_py() for col in pq.read_table(root / 'reopened.parquet').columns] == [3, 2, 2]
            for role in ('master', 'worker'):
                check_role_layout(root / role, role)
            command('cluster-release', master, query_id)
            assert history.is_file(), 'consumer release removed retained history before expiry'
            wait_for(lambda: not history.exists() and not list((warehouse / 'result-journals').glob('worker-*/a-*.pb')))
            wait_for(lambda: not client.list_objects_v2(Bucket='lemo-managed',
                     Prefix='warehouse-query-results/').get('Contents'))
            command('metadata-drop', catalog, 'local.default.sample', 'drop-sample', table_id, head, 'purge')
            status = wait_for(lambda: (value if 'done' in shlex.split(value) else None)
                if (value := command('metadata-drop-status', catalog, 'drop-sample')) else None)
            for path in files:
                objects = client.list_objects_v2(Bucket='lemo-managed', Prefix=path.split('/', 3)[3])
                assert not objects.get('Contents'), objects
            deletes = [request for request in requests if request[0] == 'DELETE' and '/warehouse/' in request[1]]
            assert deletes and all(request[2] and request[2] != '*' for request in deletes), deletes
            puts = [request for request in requests if request[0] == 'PUT' and '/warehouse/' in request[1]]
            assert puts and all(request[3] == '*' for request in puts), puts
            (root / 'result.json').write_text(json.dumps({'rows': rows, 'files': files,
                'unknown_put_retried': True, 'drop': status, 'conditional_deletes': len(deletes)}, indent=2) + '\n')
            print('PASS S3 common import, unknown PUT recovery, owned query and conditional purge', flush=True)
    finally:
        close_cluster(root, children)
        server.stop()


if __name__ == '__main__':
    main()
