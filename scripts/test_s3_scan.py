#!/usr/bin/env python3
"""Run the native engine against a real HTTP S3 API emulator and genuine Iceberg files."""
import logging
import json
import os
import pathlib
import subprocess
import sys
import tempfile
import time
import threading
import boto3
import pyarrow as pa
import pyarrow.parquet as pq
from moto.server import ThreadedMotoServer
from pyiceberg.catalog.sql import SqlCatalog
from pyiceberg.schema import Schema
from pyiceberg.table import StaticTable
from pyiceberg.types import NestedField, LongType

logging.getLogger('werkzeug').setLevel(logging.ERROR)
server = ThreadedMotoServer(ip_address='127.0.0.1', port=0, verbose=False)
server.start()
try:
    host, port = server.get_host_and_port()
    endpoint = f'http://{host}:{port}'
    env = dict(os.environ, AWS_ACCESS_KEY_ID='cspark-test', AWS_SECRET_ACCESS_KEY='cspark-test-secret',
               AWS_REGION='us-east-1', CSPARK_S3_ENDPOINT=f'{host}:{port}', CSPARK_S3_USE_SSL='false',
               CSPARK_S3_URL_STYLE='path', CSPARK_EXTENSION_DIRECTORY=str(pathlib.Path(sys.argv[2]).resolve()))
    env.pop('AWS_SESSION_TOKEN', None)
    s3 = boto3.client('s3', endpoint_url=endpoint, region_name='us-east-1',
                      aws_access_key_id='cspark-test', aws_secret_access_key='cspark-test-secret')
    s3.create_bucket(Bucket='cspark-test')
    with tempfile.TemporaryDirectory(prefix='cspark-s3-fixture-') as directory:
        root = pathlib.Path(directory)
        gate = root / 'gate'
        gate.mkdir()
        env['CSPARK_TEST_S3_GATE'] = str(gate)
        original_app = server._server.app
        gate_lock = threading.Lock()
        def gated_app(environ, start_response):
            method = (gate / 'method').read_text().strip() if (gate / 'method').exists() else 'GET'
            parquet = environ.get('PATH_INFO', '').endswith('.parquet')
            def entered():
                path = environ.get('PATH_INFO', '')
                (gate / 'entered').write_text(path)
                if '/cancel-pool/' in path:
                    (gate / ('entered-' + path.rsplit('/', 1)[-1])).touch()
                if path == env.get('CSPARK_TEST_S3_CANCEL_PATH'):
                    (gate / 'entered-cancelled').touch()
                if path.endswith('/cancel-pool/b.parquet'):
                    (gate / 'entered-survivor').touch()
            def wait_gate():
                deadline = time.monotonic() + 15
                while not (gate / 'release').exists() and time.monotonic() < deadline:
                    time.sleep(0.01)
            block = False
            if environ.get('REQUEST_METHOD') == method and parquet:
                with gate_lock:
                    if (gate / 'armed').exists():
                        entered()
                        block = True
            if block:
                wait_gate()
            response = original_app(environ, start_response)
            if method == 'BODY' and environ.get('REQUEST_METHOD') == 'GET' and parquet and (gate / 'armed').exists():
                def stalled_body():
                    try:
                        for chunk in response:
                            if chunk:
                                yield chunk[:1]  # Send headers and partial body, then stop making progress.
                                entered()
                                wait_gate()
                                yield chunk[1:]
                            else:
                                yield chunk
                    finally:
                        if hasattr(response, 'close'):
                            response.close()
                return stalled_body()
            return response
        server._server.app = gated_app
        catalog = SqlCatalog('fixture', uri=f'sqlite:///{root}/fixture.sqlite', warehouse='s3://cspark-test/warehouse',
                             **{'s3.endpoint': endpoint, 's3.access-key-id': 'cspark-test',
                                's3.secret-access-key': 'cspark-test-secret', 's3.region': 'us-east-1'})
        catalog.create_namespace('test')
        schema = Schema(NestedField(1, 'user_id', LongType(), required=False), NestedField(2, 'amount', LongType(), required=False))
        table = catalog.create_table('test.orders', schema=schema, properties={'format-version': '2'})
        initial = table.metadata_location
        arrow_schema = pa.schema([pa.field('user_id', pa.int64()), pa.field('amount', pa.int64())])
        table.append(pa.Table.from_pylist([{'user_id': 1, 'amount': 10}, {'user_id': 2, 'amount': 20},
                     {'user_id': None, 'amount': 30}, {'user_id': 1, 'amount': 10}], schema=arrow_schema))
        first = table.metadata_location
        sample = next(x['Key'] for x in s3.list_objects_v2(Bucket='cspark-test')['Contents'] if x['Key'].endswith('.parquet'))
        env['CSPARK_TEST_S3_CANCEL_PATH'] = '/cspark-test/' + sample
        without_stats = root / 'without-stats.parquet'
        pq.write_table(pa.Table.from_pylist([{'k': 1}, {'k': None}, {'k': 3}],
                       schema=pa.schema([pa.field('k', pa.int64())])), without_stats, write_statistics=False)
        s3.put_object(Bucket='cspark-test', Key='without-stats.parquet', Body=without_stats.read_bytes())
        env['CSPARK_TEST_S3_NO_STATS'] = 's3://cspark-test/without-stats.parquet'
        for name in ('a', 'b'):
            key = 'cancel-pool/' + name + '.parquet'
            s3.copy_object(Bucket='cspark-test', Key=key, CopySource={'Bucket': 'cspark-test', 'Key': sample})
            env['CSPARK_TEST_S3_POOL_' + name.upper()] = 's3://cspark-test/' + key
        table.append(pa.Table.from_pylist([{'user_id': 3, 'amount': 70}], schema=arrow_schema))
        second = table.metadata_location
        table.overwrite(pa.Table.from_pylist([{'user_id': 9, 'amount': 90}], schema=arrow_schema))
        third = table.metadata_location
        table.delete()
        properties = {'s3.endpoint': endpoint, 's3.access-key-id': 'cspark-test',
                      's3.secret-access-key': 'cspark-test-secret', 's3.region': 'us-east-1'}
        def object_json(uri):
            return json.loads(s3.get_object(Bucket='cspark-test', Key=uri.split('/', 3)[3])['Body'].read())
        def references(uri):
            found, visited = set(), set()
            def walk(location):
                found.add(location)
                if location in visited:
                    return
                visited.add(location)
                snapshot_table = StaticTable.from_metadata(location, properties)
                for snapshot in snapshot_table.metadata.snapshots:
                    found.add(snapshot.manifest_list)
                    for manifest in snapshot.manifests(snapshot_table.io):
                        found.add(manifest.manifest_path)
                        for entry in manifest.fetch_manifest_entry(snapshot_table.io, discard_deleted=False):
                            found.add(entry.data_file.file_path)
                raw = object_json(location)
                for old in raw.get('metadata-log', []):
                    walk(old['metadata-file'])
                for field in ('statistics', 'partition-statistics'):
                    for stats in raw.get(field, []):
                        found.add(stats['statistics-path'])
            walk(uri)
            return found
        for label, uri in [('second', second), ('empty', table.metadata_location)]:
            (root / (label + '.references')).write_text('\n'.join(sorted(references(uri))) + '\n')
        # Missing retained metadata, cross-backend references and missing manifests
        # must fail closed, even when the current visible table is empty.
        bad_uris = []
        for name in ('missing-history', 'local-leaf', 'missing-manifest-list'):
            raw = object_json(table.metadata_location)
            if name == 'missing-history':
                raw['metadata-log'].append({'timestamp-ms': 1, 'metadata-file': 's3://cspark-test/absent.metadata.json'})
            elif name == 'local-leaf':
                raw['statistics'] = [{'statistics-path': '/tmp/not-a-remote-object'}]
            else:
                raw['snapshots'][0]['manifest-list'] = 's3://cspark-test/absent-list.avro'
            key = name + '.metadata.json'
            s3.put_object(Bucket='cspark-test', Key=key, Body=json.dumps(raw).encode())
            bad_uris.append('s3://cspark-test/' + key)
        (root / 'bad-references.txt').write_text('\n'.join(bad_uris) + '\n')
        (root / 'fixture.txt').write_text(f'{table.metadata.table_uuid}\n{first}\n{second}\n{third}\n{initial}\n{table.metadata_location}\n')
        subprocess.run([sys.argv[1], str(root), sys.argv[2], sys.argv[3], 's3'], env=env, check=True, timeout=210)
finally:
    server.stop()
