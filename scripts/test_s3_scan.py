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
            block = False
            if environ.get('REQUEST_METHOD') == 'GET' and environ.get('PATH_INFO', '').endswith('.parquet'):
                with gate_lock:
                    if (gate / 'armed').exists():
                        (gate / 'entered').write_text(environ.get('PATH_INFO', ''))
                        block = True
            if block:
                deadline = time.monotonic() + 15
                while not (gate / 'release').exists() and time.monotonic() < deadline:
                    time.sleep(0.01)
            return original_app(environ, start_response)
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
