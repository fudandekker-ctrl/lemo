#!/usr/bin/env python3
"""Native S3 table writes through an independent Catalog, verified by PyIceberg."""
import hashlib
import json
import logging
import os
import pathlib
import sqlite3
import shutil
import shlex
import signal
import subprocess
import sys
import tempfile
import time
import boto3
import pyarrow as pa
import pyarrow.parquet as pq
from moto.server import ThreadedMotoServer
from pyiceberg.catalog.sql import SqlCatalog
from pyiceberg.schema import Schema
from pyiceberg.table import StaticTable
from pyiceberg.types import NestedField, LongType
from catalog_fault_proxy import CommitFaultProxy

logging.getLogger('werkzeug').setLevel(logging.ERROR)
server = ThreadedMotoServer(ip_address='127.0.0.1', port=0, verbose=False)
server.start()
process = None
try:
    host, port = server.get_host_and_port()
    endpoint = f'http://{host}:{port}'
    env = dict(os.environ, AWS_ACCESS_KEY_ID='cspark-test', AWS_SECRET_ACCESS_KEY='cspark-test-secret',
               AWS_REGION='us-east-1', CSPARK_S3_ENDPOINT=f'{host}:{port}', CSPARK_S3_USE_SSL='false', CSPARK_S3_URL_STYLE='path',
               CSPARK_S3_CONDITIONAL_DELETE='true')
    env.pop('AWS_SESSION_TOKEN', None)
    s3 = boto3.client('s3', endpoint_url=endpoint, region_name='us-east-1',
                      aws_access_key_id='cspark-test', aws_secret_access_key='cspark-test-secret')
    s3.create_bucket(Bucket='cspark-test')
    properties = {'s3.endpoint': endpoint, 's3.access-key-id': 'cspark-test',
                  's3.secret-access-key': 'cspark-test-secret', 's3.region': 'us-east-1'}
    original_app = server._server.app
    fault_key = None
    delete_swap = None
    delete_failure = None
    def fault_app(environ, start_response):
        global fault_key, delete_swap, delete_failure
        if environ['REQUEST_METHOD'] == 'PUT' and environ.get('PATH_INFO') == fault_key:
            fault_key = None
            result = original_app(environ, lambda status, headers, exc_info=None: None)
            try:
                b''.join(result)
            finally:
                if hasattr(result, 'close'):
                    result.close()
            start_response('503 Service Unavailable', [('Content-Length', '0')])
            return [b'']
        if environ['REQUEST_METHOD'] == 'DELETE':
            assert environ.get('HTTP_IF_MATCH', '').startswith('"')
            path = environ.get('PATH_INFO')
            if path == delete_swap:
                delete_swap = None
                s3.put_object(Bucket='cspark-test', Key=path[len('/cspark-test/'):], Body=b'replacement')
            if path == delete_failure:
                delete_failure = None
                result = original_app(environ, lambda status, headers, exc_info=None: None)
                try:
                    b''.join(result)
                finally:
                    if hasattr(result, 'close'):
                        result.close()
                start_response('503 Service Unavailable', [('Content-Length', '0')])
                return [b'']
        return original_app(environ, start_response)
    server._server.app = fault_app
    with tempfile.TemporaryDirectory(prefix='cspark-s3-table-') as temp:
        root = pathlib.Path(temp)
        fixture = SqlCatalog('fixture', uri=f'sqlite:///{root}/fixture.sqlite', warehouse='s3://cspark-test/warehouse', **properties)
        fixture.create_namespace('test')
        table = fixture.create_table('test.orders', schema=Schema(NestedField(1, 'user_id', LongType(), required=False),
                                     NestedField(2, 'amount', LongType(), required=False)), properties={'format-version': '2'})
        schema = pa.schema([pa.field('user_id', pa.int64()), pa.field('amount', pa.int64())])
        table.append(pa.Table.from_pylist([{'user_id': 1, 'amount': 10}, {'user_id': None, 'amount': None}], schema=schema))
        base_uri = table.metadata_location
        base_id = table.current_snapshot().snapshot_id
        database = root / 'catalog.sqlite'
        subprocess.run([sys.argv[1], str(database), str(table.metadata.table_uuid), base_uri], check=True)
        def start_catalog(name):
            child = subprocess.Popen([sys.argv[2], 'catalog-serve', '127.0.0.1:0', str(database), str(root / name)],
                                     env=env, stdout=subprocess.DEVNULL, stderr=subprocess.PIPE)
            try:
                for _ in range(500):
                    if child.poll() is not None:
                        raise RuntimeError(child.stderr.read().decode())
                    if (root / name / 'endpoint').exists():
                        return child, (root / name / 'endpoint').read_text().split()[0]
                    time.sleep(.01)
                raise RuntimeError('Catalog startup timeout')
            except BaseException:
                child.kill(); child.wait(); child.stderr.close(); raise
        def stop():
            global process
            if process is not None:
                process.kill(); process.wait(); process.stderr.close(); process = None
        def run(args, success=True, cwd=None):
            result = subprocess.run(args, env=env, cwd=cwd, capture_output=True, text=True, timeout=30)
            assert (result.returncode == 0) == success, (args[1], result.stdout, result.stderr)
            return result
        source = root / 'source.parquet'
        query = root / 'query.sql'
        payload = pa.Table.from_pylist([{'user_id': 9, 'amount': 90}, {'user_id': 9, 'amount': 90},
                                       {'user_id': None, 'amount': None}], schema=schema)
        now = int(time.time() * 1000) + 10000
        objects = ('operation.txt', 'data.parquet', 'manifest.avro', 'list.avro', 'table.metadata.json')
        def body(uri):
            assert uri.startswith('s3://cspark-test/')
            return s3.get_object(Bucket='cspark-test', Key=uri.split('/', 3)[3])['Body'].read()
        def reference_set(uri):
            found, visited = set(), set()
            def walk(location):
                found.add(location)
                if location in visited:
                    return
                visited.add(location)
                current = StaticTable.from_metadata(location, properties)
                for snapshot in current.metadata.snapshots:
                    found.add(snapshot.manifest_list)
                    for manifest in snapshot.manifests(current.io):
                        found.add(manifest.manifest_path)
                        found.update(entry.data_file.file_path for entry in manifest.fetch_manifest_entry(current.io, discard_deleted=False))
                raw = json.loads(body(location))
                for old in raw.get('metadata-log', []):
                    walk(old['metadata-file'])
            walk(uri)
            return found
        base_digests = {uri: hashlib.sha256(body(uri)).hexdigest() for uri in reference_set(base_uri)}
        process, address = start_catalog('catalog-0')
        latest = base_uri
        for case, (mode, failure) in enumerate([('append-s3', None), ('overwrite-s3', 'before-commit'),
                                               ('overwrite-s3', 'after-commit'), ('append-s3', 'metadata-put')]):
            revision = case + 1
            request = 'write-' + str(case)
            prefix = 's3://cspark-test/writes/quoted\' path/' + request
            directory = root / request
            pq.write_table(payload, source)
            selection = "SELECT * FROM read_parquet('" + str(source).replace("'", "''") + "')"
            if case == 2:
                selection += ' WHERE false'
            query.write_text(selection)
            args = [sys.argv[2], mode, address, 'orders', str(revision), request, str(101 + case), str(now + case),
                    str(query), str(directory), sys.argv[3], prefix]
            if failure in ('before-commit', 'after-commit'):
                with CommitFaultProxy(address, failure == 'after-commit') as proxy:
                    args[2] = proxy.endpoint
                    result = run(args, False)
                    assert proxy.dropped and 'socket read' in result.stderr
                args[2] = address
            elif failure == 'metadata-put':
                fault_key = '/cspark-test/' + prefix.split('/', 3)[3] + '/table.metadata.json'
                result = run(args, False)
                assert fault_key is None and 'uncertain' in result.stderr
            else:
                run(args)
            with sqlite3.connect(database) as db:
                state = db.execute('SELECT state FROM write_intents WHERE request_id=?', (request,)).fetchone()[0]
                assert state == ('prepared' if failure in ('before-commit', 'metadata-put') else 'committed')
            source.unlink()  # All remaining invocations must reconcile, not rerun SELECT.
            digests = {name: hashlib.sha256(body(prefix + '/' + name)).hexdigest() for name in objects}
            stop(); process, address = start_catalog('catalog-restart-' + str(case)); args[2] = address
            changed = args.copy(); changed[1] = 'append-s3' if mode == 'overwrite-s3' else 'overwrite-s3'
            assert 'operation parameters changed' in run(changed, False).stderr
            if failure == 'metadata-put':
                key = prefix.split('/', 3)[3] + '/data.parquet'
                original = body(prefix + '/data.parquet')
                s3.put_object(Bucket='cspark-test', Key=key, Body=b'x' * len(original))
                assert 'content differs' in run(args, False).stderr
                with sqlite3.connect(database) as db:
                    assert db.execute('SELECT COUNT(*) FROM commits WHERE request_id=?', (request,)).fetchone()[0] == 0
                s3.put_object(Bucket='cspark-test', Key=key, Body=original)
            if failure == 'before-commit':
                # Construct the sealed-generation/final-name-missing crash state.
                # Original SELECT input is gone; regenerated Avro bytes are forbidden.
                final_metadata = directory / 'table.metadata.json'
                original_metadata = final_metadata.read_bytes()
                final_metadata.unlink()
                manifest = directory / 'manifest.avro'
                original_manifest = manifest.read_bytes()
                manifest.unlink(); manifest.write_bytes(b'x' * len(original_manifest))
                assert 'generated file content changed' in run(args, False).stderr
                assert not final_metadata.exists()
                manifest.unlink(); manifest.write_bytes(original_manifest)
                run(args)
                assert final_metadata.read_bytes() == original_metadata
                assert manifest.read_bytes() == original_manifest
            run(args); run(args)
            latest = prefix + '/table.metadata.json'
            current = StaticTable.from_metadata(latest, properties)
            assert current.scan().to_arrow().num_rows == [5, 3, 0, 3][case]
            if case in (1, 3):
                assert current.scan().to_arrow().to_pydict() == payload.to_pydict()
            assert current.scan(snapshot_id=base_id).to_arrow().num_rows == 2
            assert all(uri.startswith('s3://') for uri in reference_set(latest))
            with sqlite3.connect(database) as db:
                assert db.execute("SELECT revision FROM tables WHERE name='orders'").fetchone()[0] == revision + 1
                assert db.execute('SELECT COUNT(*) FROM commits WHERE request_id=?', (request,)).fetchone()[0] == 1
                recorded = dict(db.execute('SELECT p.uri,p.sha256 FROM published_files p JOIN write_files w ON p.uri=w.uri WHERE w.request_id=?', (request,)))
                assert recorded == {prefix + '/' + name: digest for name, digest in digests.items()}
                refs = {row[0] for row in db.execute('SELECT uri FROM write_references WHERE request_id=?', (request,))}
                indexed = {row[0] for row in db.execute('SELECT uri FROM snapshot_references WHERE revision=?', (revision + 1,))}
                assert refs == indexed == reference_set(latest)
            assert digests == {name: hashlib.sha256(body(prefix + '/' + name)).hexdigest() for name in objects}
        assert base_digests == {uri: hashlib.sha256(body(uri)).hexdigest() for uri in base_digests}
        worker = subprocess.Popen([sys.argv[2], 'serve', '127.0.0.1', '0', str(root / 'worker')],
                                  env=dict(env, CSPARK_EXTENSION_DIRECTORY=sys.argv[3]),
                                  stdout=subprocess.DEVNULL, stderr=subprocess.PIPE)
        try:
            for _ in range(500):
                if worker.poll() is not None:
                    raise RuntimeError(worker.stderr.read().decode())
                if (root / 'worker/endpoint').exists():
                    break
                time.sleep(.01)
            worker_address = (root / 'worker/endpoint').read_text().split()[0]
            bound = root / 'storage-source.bound'
            bound.write_text(run([sys.argv[2], 'catalog-export', address, 'orders', 's3', sys.argv[3], 'orders']).stdout)
            run([sys.argv[2], 'sql', str(root / 'query-result'), '--catalog', address, '--catalog-table', 'orders',
                 '--extensions', sys.argv[3], '--storage', 's3', '--worker', worker_address, '--bound-plan', str(bound)])
            assert sorted(pq.read_table(root / 'query-result/result.parquet').to_pylist(), key=str) == sorted(payload.to_pylist(), key=str)
        finally:
            worker.kill(); worker.wait(); worker.stderr.close()
        # A fresh operation must not adopt a foreign object even at its reserved URI.
        pq.write_table(payload, source); query.write_text(selection)
        foreign_prefix = 's3://cspark-test/foreign'
        s3.put_object(Bucket='cspark-test', Key='foreign/data.parquet', Body=b'foreign')
        args = [sys.argv[2], 'append-s3', address, 'orders', '5', 'foreign', '105', str(now + 4), str(query),
                str(root / 'foreign'), sys.argv[3], foreign_prefix]
        assert 'cannot be adopted' in run(args, False).stderr
        assert body(foreign_prefix + '/data.parquet') == b'foreign'
        assert 'incomplete file generation' in run(args, False).stderr
        with sqlite3.connect(database) as db:
            assert db.execute("SELECT revision FROM tables WHERE name='orders'").fetchone()[0] == 5
        # Two completed writes share the same base revision. The first held
        # commit cannot overwrite the winner by refreshing its base on replay.
        loser_prefix = 's3://cspark-test/loser'
        loser = [sys.argv[2], 'append-s3', address, 'orders', '5', 'loser', '106', str(now + 5), str(query),
                 str(root / 'loser'), sys.argv[3], loser_prefix]
        with CommitFaultProxy(address, False) as proxy:
            loser[2] = proxy.endpoint
            run(loser, False)
            assert proxy.dropped
        loser[2] = address
        loser_digests = {name: hashlib.sha256(body(loser_prefix + '/' + name)).hexdigest() for name in objects}
        winner = [sys.argv[2], 'append-s3', address, 'orders', '5', 'winner', '107', str(now + 6), str(query),
                  str(root / 'winner'), sys.argv[3], 's3://cspark-test/winner']
        run(winner)
        source.unlink()
        assert 'revision conflict' in run(loser, False).stderr
        with sqlite3.connect(database) as db:
            assert db.execute("SELECT revision FROM tables WHERE name='orders'").fetchone()[0] == 6
            assert db.execute("SELECT COUNT(*) FROM commits WHERE request_id='loser'").fetchone()[0] == 0
        assert loser_digests == {name: hashlib.sha256(body(loser_prefix + '/' + name)).hexdigest() for name in objects}
        assert StaticTable.from_metadata('s3://cspark-test/winner/table.metadata.json', properties).scan().to_arrow().num_rows == 6
        reclaim = [sys.argv[2], 'reclaim-s3', address, 'loser', str(root / 'loser'), loser_prefix]
        # Seed revision predates reference indexing. GC must refuse until backfilled.
        assert 'unindexed historical snapshots' in run(reclaim, False).stderr
        with sqlite3.connect(database) as db:
            assert db.execute("SELECT state FROM write_intents WHERE request_id='loser'").fetchone()[0] == 'aborted'
        run([sys.argv[2], 'catalog-backfill-references', address, 'orders', '1', sys.argv[3]])
        data_key = 'loser/data.parquet'
        original_data = body(loser_prefix + '/data.parquet')
        s3.put_object(Bucket='cspark-test', Key=data_key, Body=b'x' * len(original_data))
        assert 'content differs' in run(reclaim, False).stderr
        s3.put_object(Bucket='cspark-test', Key=data_key, Body=original_data)
        delete_swap = '/cspark-test/loser/data.parquet'
        assert 'object changed before deletion' in run(reclaim, False).stderr
        assert delete_swap is None and body(loser_prefix + '/data.parquet') == b'replacement'
        s3.put_object(Bucket='cspark-test', Key=data_key, Body=original_data)
        delete_failure = '/cspark-test/loser/data.parquet'
        assert 'deletion outcome uncertain' in run(reclaim, False).stderr
        assert delete_failure is None
        stop(); process, address = start_catalog('catalog-reclaim-restart'); reclaim[2] = address
        assert 'removed=3 already_absent=1 retained_reservations=1' in run(reclaim).stdout
        assert 'removed=0 already_absent=4 retained_reservations=1' in run(reclaim).stdout
        foreign_reclaim = [sys.argv[2], 'reclaim-s3', address, 'foreign', str(root / 'foreign'), foreign_prefix]
        assert 'removed=0 already_absent=0 retained_reservations=5' in run(foreign_reclaim).stdout
        assert body(foreign_prefix + '/data.parquet') == b'foreign'
        assert body(loser_prefix + '/operation.txt') == (root / 'loser/operation.txt').read_bytes()
        assert all((root / 'loser' / name).exists() for name in objects)
        rejected = [sys.argv[2], 'reclaim-s3', address, 'winner', str(root / 'winner'), 's3://cspark-test/winner']
        assert 'committed write cannot be reclaimed' in run(rejected, False).stderr
        loser[2] = address
        assert 'aborted' in run(loser, False).stderr
        assert StaticTable.from_metadata('s3://cspark-test/winner/table.metadata.json', properties).scan().to_arrow().num_rows == 6
        assert base_digests == {uri: hashlib.sha256(body(uri)).hexdigest() for uri in base_digests}
        # Multiple selected files are imported as-is, including an empty file.
        file_schema = pa.schema([pa.field('user_id', pa.int64(), metadata={b'PARQUET:field_id': b'1'}),
                                 pa.field('amount', pa.int64(), metadata={b'PARQUET:field_id': b'2'})])
        selected_paths = [root / f'selected-{i}.parquet' for i in range(3)]
        selected_rows = [payload.slice(0, 1), payload.slice(1), payload.slice(0, 0)]
        descriptors = root / 'selected-inputs.txt'
        records, selected_bytes = [], []
        for path, rows in zip(selected_paths, selected_rows):
            pq.write_table(pa.Table.from_arrays(rows.columns, schema=file_schema), path)
            raw = path.read_bytes(); selected_bytes.append(raw)
            records.append(f'"{path}" {rows.num_rows} {len(raw)} "{hashlib.sha256(raw).hexdigest()}"')
        descriptors.write_text('\n'.join(records) + '\n')
        multi_prefix = 's3://cspark-test/multi'
        multi = [sys.argv[1], 'files', address, '6', 'multi', '108', str(now + 7), str(root / 'multi'),
                 sys.argv[3], multi_prefix, str(descriptors), 'append']
        with CommitFaultProxy(address, False) as proxy:
            multi[2] = proxy.endpoint
            run(multi, False)
            assert proxy.dropped
        for path in selected_paths:
            path.unlink()
        stop(); process, address = start_catalog('catalog-multi-restart'); multi[2] = address
        # Altered descriptor identity cannot recover a prepared transaction.
        descriptors.write_text('\n'.join(reversed(records)) + '\n')
        assert 'parameters changed' in run(multi, False).stderr
        descriptors.write_text('\n'.join(records) + '\n')
        cached = root / 'multi/data-0.parquet'
        cached.chmod(0o600); cached.write_bytes(b'x' * len(selected_bytes[0]))
        assert 'recovery selected data changed' in run(multi, False).stderr
        cached.write_bytes(selected_bytes[0]); cached.chmod(0o400)
        assert 'revision=7' in run(multi).stdout
        assert 'revision=7' in run(multi).stdout
        multi_table = StaticTable.from_metadata(multi_prefix + '/table.metadata.json', properties)
        assert sorted(multi_table.scan().to_arrow().to_pylist(), key=str) == sorted(payload.to_pylist() * 3, key=str)
        for i, raw in enumerate(selected_bytes):
            assert body(multi_prefix + f'/data-{i}.parquet') == raw
        assert multi_table.current_snapshot().summary.additional_properties['added-data-files'] == '3'
        with sqlite3.connect(database) as db:
            assert db.execute("SELECT COUNT(*) FROM published_files p JOIN write_files w ON p.uri=w.uri WHERE w.request_id='multi'").fetchone()[0] == 7
            assert db.execute("SELECT COUNT(*) FROM commits WHERE request_id='multi'").fetchone()[0] == 1
        # Overwrite carries all old live files as DELETED. Keep its first attempt
        # prepared, then reclaim the complete multi-file set through normal GC.
        for path, raw in zip(selected_paths, selected_bytes):
            path.write_bytes(raw)
        abandoned = [sys.argv[1], 'files', address, '7', 'multi-abandon', '109', str(now + 8), str(root / 'multi-abandon'),
                     sys.argv[3], 's3://cspark-test/multi-abandon', str(descriptors), 'overwrite']
        with CommitFaultProxy(address, False) as proxy:
            abandoned[2] = proxy.endpoint
            run(abandoned, False)
            assert proxy.dropped
        abandoned_table = StaticTable.from_metadata('s3://cspark-test/multi-abandon/table.metadata.json', properties)
        assert sorted(abandoned_table.scan().to_arrow().to_pylist(), key=str) == sorted(payload.to_pylist(), key=str)
        multi_gc = [sys.argv[2], 'reclaim-s3', address, 'multi-abandon', str(root / 'multi-abandon'), 's3://cspark-test/multi-abandon']
        assert 'removed=6 already_absent=0 retained_reservations=1' in run(multi_gc).stdout
        assert 'removed=0 already_absent=6 retained_reservations=1' in run(multi_gc).stdout
        assert multi_table.scan().to_arrow().num_rows == 9
        # Explicit physical write fixture with two real Workers and unknown commit. SQL INSERT is rejected separately.
        insert_workers = []
        try:
            endpoints = []
            for i in range(2):
                work = root / f'insert-worker-{i}'
                child = subprocess.Popen([sys.argv[2], 'serve', '127.0.0.1', '0', str(work)],
                    env=dict(env, CSPARK_EXTENSION_DIRECTORY=sys.argv[3]), stdout=subprocess.DEVNULL, stderr=subprocess.PIPE)
                insert_workers.append(child)
                for _ in range(500):
                    if child.poll() is not None:
                        raise RuntimeError(child.stderr.read().decode())
                    if (work / 'endpoint').exists():
                        break
                    time.sleep(.01)
                endpoints.append((work / 'endpoint').read_text().split()[0])
            # Exercise a relative dependency alias from a different launch directory.
            # Neither the checkout location nor a symlink spelling is an identity.
            extension_alias = root / 'extensions-link'
            extension_alias.symlink_to(pathlib.Path(sys.argv[3]).absolute(), target_is_directory=True)
            insert_args = [str(pathlib.Path(sys.argv[1]).absolute()), 'write-fixture', str(root / 'insert-job'), '--catalog', address,
                '--catalog-table', 'orders', '--storage', 's3', '--extensions', 'extensions-link',
                '--request-id', 'insert-sql', '--snapshot-id', '110', '--timestamp-ms', str(now + 9),
                '--write-directory', str(root / 'insert-write'), '--s3-prefix', 's3://cspark-test/insert-sql',
                '--fixture', 'copy']
            for endpoint in endpoints:
                insert_args += ['--worker', endpoint]
            with CommitFaultProxy(address, False) as proxy:
                insert_args[4] = proxy.endpoint
                failed_write = run(insert_args, False, cwd=root)
                assert proxy.dropped, failed_write.stderr
            context = (root / 'insert-job/insert.context').read_text().splitlines()
            assert context[0] == 'CSPARK_INSERT_CONTEXT 1'
            identity = shlex.split(context[1])
            request = shlex.split(context[2])
            assert identity[1] == insert_args[4] and identity[2]
            assert identity[3:] == ['s3', 's3://cspark-test/insert-sql']
            assert request[0] == 'orders' and int(request[1]) > 0
            assert request[2:] == ['insert-sql', '110', str(now + 9)]
            # Absolute normalized paths must name the intended directories; cwd
            # aliases such as macOS /var versus /private/var need not spell alike.
            directories = shlex.split(context[3])
            assert len(directories) == 2, directories
            for saved, expected in zip(directories, [root / 'insert-write', extension_alias]):
                assert pathlib.Path(saved).is_absolute() and os.path.normpath(saved) == saved, directories
                assert pathlib.Path(saved).samefile(expected), directories
            assert pathlib.Path(directories[1]).samefile(sys.argv[3])
            saved_plan = (root / 'insert-job/execution.plan').read_text()
            assert identity[0] in saved_plan
            assert not (root / 'insert-job/insert.context.tmp').exists()
            assert (root / 'insert-job/table-output/selected-remote.txt').exists()
            assert not list((root / 'insert-job').rglob('*.parquet'))
            assert not list((root / 'insert-write').rglob('*.parquet'))
            with sqlite3.connect(database) as db:
                data_uris = [row[0] for row in db.execute("SELECT uri FROM write_files WHERE request_id='insert-sql' AND uri LIKE '%/data/%'")]
                assert data_uris
                assert all(body(uri)[:4] == b'PAR1' for uri in data_uris)
            assert (root / 'insert-write/table.metadata.json').exists()
        finally:
            for child in insert_workers:
                child.kill(); child.wait(); child.stderr.close()
        shutil.rmtree(root / 'insert-job')
        stop(); process, address = start_catalog('catalog-insert-restart')
        resume = [sys.argv[2], 'resume-write', address, str(root / 'insert-write'), sys.argv[3]]
        journal = root / 'insert-write/operation.txt'
        original_journal = journal.read_bytes()
        journal.chmod(0o600)
        journal.write_bytes(original_journal.replace(b'110\n', b'111\n', 1))
        assert 'acknowledged operation journal' in run(resume, False).stderr
        journal.write_bytes(original_journal); journal.chmod(0o400)
        assert 'revision=8' in run(resume).stdout
        assert 'revision=8' in run(resume).stdout
        final_table = StaticTable.from_metadata('s3://cspark-test/insert-sql/table.metadata.json', properties)
        assert sorted(final_table.scan().to_arrow().to_pylist(), key=str) == sorted(payload.to_pylist() * 6, key=str)
        assert multi_table.scan().to_arrow().num_rows == 9
        with sqlite3.connect(database) as db:
            assert db.execute("SELECT COUNT(*) FROM commits WHERE request_id='insert-sql'").fetchone()[0] == 1
            assert db.execute("SELECT revision FROM tables WHERE name='orders'").fetchone()[0] == 8
        insert_args[4] = address
        assert 'use resume-write' in run(insert_args, False).stderr
        # Published inputs retain Worker URIs, survive missing local inputs and
        # an uncertain commit, and are readable by an independent Iceberg client.
        for path, raw in zip(selected_paths, selected_bytes):
            path.write_bytes(raw)
        direct = [sys.argv[1], 'published', address, '8', 'published', '112', str(now + 11),
                  str(root / 'published'), sys.argv[3], 's3://cspark-test/published', str(descriptors), 'append']
        with CommitFaultProxy(address, False) as proxy:
            direct[2] = proxy.endpoint
            run(direct, False)
            assert proxy.dropped
        assert not list((root / 'published').rglob('*.parquet'))
        for path in selected_paths:
            path.unlink()
        direct[2] = address
        changed = records.copy()
        changed[0] = changed[0].replace(hashlib.sha256(selected_bytes[0]).hexdigest(), '0' * 64)
        descriptors.write_text('\n'.join(changed) + '\n')
        assert 'matching receipt' in run(direct, False).stderr
        descriptors.write_text('\n'.join(records) + '\n')
        direct_resume = [sys.argv[2], 'resume-write', address, str(root / 'published'), sys.argv[3]]
        # Receipt identity does not excuse an object whose bytes were replaced.
        s3.put_object(Bucket='cspark-test', Key='published/worker-0.parquet', Body=b'x' * len(selected_bytes[0]))
        assert 'fingerprint mismatch' in run(direct_resume, False).stderr
        s3.put_object(Bucket='cspark-test', Key='published/worker-0.parquet', Body=selected_bytes[0])
        assert 'revision=9' in run(direct_resume).stdout
        assert 'revision=9' in run(direct).stdout
        direct_table = StaticTable.from_metadata('s3://cspark-test/published/table.metadata.json', properties)
        assert sorted(direct_table.scan().to_arrow().to_pylist(), key=str) == sorted(payload.to_pylist() * 7, key=str)
        for i, raw in enumerate(selected_bytes):
            assert body(f's3://cspark-test/published/worker-{i}.parquet') == raw
        with sqlite3.connect(database) as db:
            refs = {r[0] for r in db.execute('SELECT uri FROM snapshot_references WHERE revision=9')}
            assert all(f's3://cspark-test/published/worker-{i}.parquet' in refs for i in range(3))
            assert db.execute("SELECT COUNT(*) FROM commits WHERE request_id='published'").fetchone()[0] == 1
        for path, raw in zip(selected_paths, selected_bytes):
            path.write_bytes(raw)
        replaced = [sys.argv[1], 'published', address, '9', 'published-overwrite', '113', str(now + 12),
                    str(root / 'published-overwrite'), sys.argv[3], 's3://cspark-test/published-overwrite', str(descriptors), 'overwrite']
        assert 'revision=10' in run(replaced).stdout
        replacement = StaticTable.from_metadata('s3://cspark-test/published-overwrite/table.metadata.json', properties)
        assert sorted(replacement.scan().to_arrow().to_pylist(), key=str) == sorted(payload.to_pylist(), key=str)
        assert not list((root / 'published-overwrite').rglob('*.parquet'))
        assert direct_table.scan().to_arrow().num_rows == 21
        orphan = [sys.argv[1], 'published', address, '10', 'published-orphan', '114', str(now + 13),
                  str(root / 'published-orphan'), sys.argv[3], 's3://cspark-test/published-orphan', str(descriptors), 'append']
        with CommitFaultProxy(address, False) as proxy:
            orphan[2] = proxy.endpoint
            run(orphan, False)
            assert proxy.dropped
        for path in selected_paths:
            path.unlink()
        reclaim = [sys.argv[2], 'reclaim-s3', address, 'published-orphan', str(root / 'published-orphan'),
                   's3://cspark-test/published-orphan']
        assert not list((root / 'published-orphan').rglob('*.parquet'))
        assert 'removed=7 already_absent=0 retained_reservations=2' in run(reclaim).stdout
        assert 'removed=0 already_absent=7 retained_reservations=2' in run(reclaim).stdout
        assert body('s3://cspark-test/published-orphan/operation.txt')
        for i in range(3):
            try:
                body(f's3://cspark-test/published-orphan/worker-{i}.parquet')
                raise AssertionError('orphan data retained')
            except s3.exceptions.NoSuchKey:
                pass
        committed_gc = [sys.argv[2], 'reclaim-s3', address, 'published-overwrite', str(root / 'published-overwrite'),
                        's3://cspark-test/published-overwrite']
        assert 'committed' in run(committed_gc, False).stderr
        assert replacement.scan().to_arrow().num_rows == 3
        for path, raw in zip(selected_paths, selected_bytes):
            path.write_bytes(raw)
        early = [sys.argv[1], 'published-early', address, '10', 'early', '115', str(now + 14),
                 str(root / 'never-created'), sys.argv[3], 's3://cspark-test/early', str(descriptors), 'append']
        run(early)
        assert not (root / 'never-created').exists()
        for path in selected_paths:
            path.unlink()
        # A stored object without a durable acknowledgement cannot be deleted.
        s3.put_object(Bucket='cspark-test', Key='early/unconfirmed.parquet', Body=selected_bytes[0])
        request_gc = [sys.argv[2], 'reclaim-s3-request', address, 'early']
        assert 'removed=3 already_absent=0 retained_reservations=1' in run(request_gc).stdout
        stop(); process, address = start_catalog('catalog-early-restart'); request_gc[2] = address
        assert 'removed=0 already_absent=3 retained_reservations=1' in run(request_gc).stdout
        assert body('s3://cspark-test/early/unconfirmed.parquet') == selected_bytes[0]
        with sqlite3.connect(database) as db:
            assert db.execute("SELECT state FROM write_intents WHERE request_id='early'").fetchone()[0] == 'aborted'
            assert db.execute("SELECT COUNT(*) FROM commits WHERE request_id='early'").fetchone()[0] == 0
        assert 'unknown' in run([sys.argv[2], 'reclaim-s3-request', address, 'missing-request'], False).stderr
        assert 'committed' in run([sys.argv[2], 'reclaim-s3-request', address, 'published-overwrite'], False).stderr
        assert replacement.scan().to_arrow().num_rows == 3

        # A successful INSERT releases its selected recovery copies after commit.
        work = root / 'release-worker'
        child = subprocess.Popen([sys.argv[2], 'serve', '127.0.0.1', '0', str(work)],
            env=dict(env, CSPARK_EXTENSION_DIRECTORY=sys.argv[3]), stdout=subprocess.DEVNULL, stderr=subprocess.PIPE)
        try:
            for _ in range(500):
                if child.poll() is not None:
                    raise RuntimeError(child.stderr.read().decode())
                if (work / 'endpoint').exists():
                    break
                time.sleep(.01)
            worker_endpoint = (work / 'endpoint').read_text().split()[0]
            successful = [sys.argv[1], 'write-fixture', str(root / 'release-job'), '--catalog', address,
                '--catalog-table', 'orders', '--storage', 's3', '--extensions', sys.argv[3],
                '--worker', worker_endpoint, '--request-id', 'release-insert', '--snapshot-id', '116',
                '--timestamp-ms', str(now + 15), '--write-directory', str(root / 'release-write'),
                '--s3-prefix', 's3://cspark-test/release-insert', '--fixture', 'empty']
            success = run(successful)
            assert 'revision=11' in success.stdout and 'cleanup pending' not in success.stderr
            fresh_timing = json.loads((root / 'release-write' / 'commit-timings.json').read_text())
            assert fresh_timing['version'] == 1 and fresh_timing['revision'] == 11
            assert fresh_timing['replay'] is False
            assert fresh_timing['commit_rpc_ns'] > 0 and fresh_timing['prepare_ns'] > 0
            assert fresh_timing['total_ns'] == fresh_timing['prepare_ns'] + fresh_timing['commit_rpc_ns']
            print('COMMIT_TIMING ' + json.dumps({'case': 'fresh', 'timing': fresh_timing}, sort_keys=True), flush=True)
            assert not list(work.glob('session-*/publications/*/data.parquet'))
            released_table = StaticTable.from_metadata('s3://cspark-test/release-insert/table.metadata.json', properties)
            assert released_table.scan().to_arrow().num_rows == 3
        finally:
            child.kill(); child.wait(); child.stderr.close()
        # Kill a real Coordinator after one selected S3 sink, while the other runs.
        for name, amount in [('fast', 1000), ('slow', 100000000)]:
            source = root / f'resume-{name}.parquet'
            pq.write_table(pa.table({'user_id': [0 if name == 'fast' else 1], 'amount': [amount]}), source)
            s3.upload_file(str(source), 'cspark-test', source.name)
        work = root / 'resume-worker'
        child = subprocess.Popen([sys.argv[2], 'serve', '127.0.0.1', '0', str(work)],
            env=dict(env, CSPARK_EXTENSION_DIRECTORY=sys.argv[3]), stdout=subprocess.DEVNULL, stderr=subprocess.PIPE)
        coordinator = None
        recovery_proxy = CommitFaultProxy(address, True)
        recovery_proxy.__enter__()
        try:
            for _ in range(500):
                if child.poll() is not None:
                    raise RuntimeError(child.stderr.read().decode())
                if (work / 'endpoint').exists():
                    break
                time.sleep(.01)
            worker_endpoint = (work / 'endpoint').read_text().split()[0]
            job = root / 'resume-job'
            coordinator = subprocess.Popen([sys.argv[1], 'recovery-fixture', recovery_proxy.endpoint, str(job), worker_endpoint,
                str(root / 'resume-write'), sys.argv[3], str(now + 16)], env=env, stdout=subprocess.DEVNULL, stderr=subprocess.PIPE)
            deadline = time.monotonic() + 30
            while time.monotonic() < deadline:
                if coordinator.poll() is not None:
                    raise RuntimeError('fixture exited before kill: ' + coordinator.stderr.read().decode())
                selected = list((job / 'tasks').glob('*.selected'))
                if len(selected) == 1:
                    break
                time.sleep(.005)
            else:
                raise RuntimeError('no selected sink before deadline')
            coordinator.kill(); coordinator.wait(); coordinator.stderr.close(); coordinator = None
            assert not (job / 'terminal.intent').exists()
            context_path = job / 'insert.context'
            context = context_path.read_text()
            query = shlex.split(context.splitlines()[1])[0]
            selected_before = {p.name: p.read_bytes() for p in (job / 'tasks').glob('*.selected')}
            assert len(selected_before) == 1
            # Invalid transaction identity must fail before quarantine or dispatch.
            context_path.unlink(); context_path.write_text(context.replace('"remote-resume"', '"missing-request"'))
            resume = [sys.argv[2], 'resume-remote-handoff', str(job), query, worker_endpoint]
            assert 'existing Prepared request' in run(resume, False).stderr
            assert not (job / 'terminal.intent').exists()
            context_path.unlink(); context_path.write_text(context)
            commit_recovered = [sys.argv[2], 'commit-recovered-insert', str(job), query]
            assert 'publishing remote handoff' in run(commit_recovered, False).stderr
            assert not (root / 'resume-write').exists()
            assert 'handoff-published=' in run(resume).stdout
            for name, content in selected_before.items():
                assert (job / 'tasks' / name).read_bytes() == content
            marker = (job / 'table-output/selected-remote.txt').read_text().splitlines()
            outputs = [shlex.split(line) for line in marker if line.startswith('task ')]
            assert len(outputs) == 2
            assert sorted(int(row[3]) for row in outputs) == [0, 1]
            assert not list(job.rglob('*.parquet'))
            import duckdb
            # Read actual remote Parquet and compare each partition with single-node SQL.
            rows = [item for row in outputs for item in pq.read_table(pa.BufferReader(body(row[6]))).to_pylist()]
            expected = []
            for user_id, amount in [(0, 1000), (1, 100000000)]:
                value = duckdb.sql(f'SELECT CAST(SUM(sin(i)) AS BIGINT) FROM range({amount}) r(i)').fetchall()[0][0]
                expected.append({'user_id': user_id, 'amount': value})
            assert sorted(rows, key=lambda row: row['user_id']) == expected
            assert 'terminal' in run(resume, False).stderr
            with sqlite3.connect(database) as db:
                assert db.execute("SELECT COUNT(*) FROM commits WHERE request_id='remote-resume'").fetchone()[0] == 0
            task_records = {p.name: p.read_bytes() for p in (job / 'tasks').iterdir() if p.is_file()}
            marker_path = job / 'table-output/selected-remote.txt'
            original_marker = marker_path.read_bytes()
            marker_path.unlink(); marker_path.write_bytes(original_marker + b'corrupt')
            run(commit_recovered, False)
            assert not (root / 'resume-write').exists()
            marker_path.unlink(); marker_path.write_bytes(original_marker)
            selected_copies = [p for p in work.glob('session-*/publications/*/data.parquet')
                               if p.parent.name + '.parquet' in {row[6].rsplit('/', 1)[1] for row in outputs}]
            assert len(selected_copies) == 2
            def kill_writer_at_ack(suffix):
                recovery_proxy.publication_ack = True
                recovery_proxy.publication_suffix = suffix
                recovery_proxy.dropped = False
                recovery_proxy.hold_reply = True
                recovery_proxy.reply_ready.clear()
                recovery_proxy.release_reply.clear()
                recovery_proxy.reply_released.clear()
                writer = subprocess.Popen(commit_recovered, env=env, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
                try:
                    assert recovery_proxy.reply_ready.wait(10), repr(recovery_proxy.errors)
                    assert writer.poll() is None
                    assert 'owned by another coordinator' in run(commit_recovered, False).stderr
                    writer.kill()
                    stdout, stderr = writer.communicate(timeout=5)
                    assert writer.returncode == -signal.SIGKILL, (stdout, stderr)
                    assert recovery_proxy.dropped
                finally:
                    if writer.poll() is None:
                        writer.kill(); writer.communicate(timeout=5)
                    writer.stdout.close(); writer.stderr.close()
                    recovery_proxy.hold_reply = False
                    recovery_proxy.release_reply.set()
                    assert recovery_proxy.reply_released.wait(5)
            # Catalog accepted the journal; kill while its response is held.
            kill_writer_at_ack(b'/operation.txt"')
            recovery_dir = root / 'resume-write'
            assert (recovery_dir / 'operation.txt').exists()
            assert not (recovery_dir / 'manifest.avro').exists()
            journal_bytes = (recovery_dir / 'operation.txt').read_bytes()
            # Simulate the intent-only window, retaining old staging as crash evidence.
            intent_path = recovery_dir / 'operation.intent'
            assert intent_path.read_bytes() == journal_bytes
            (recovery_dir / 'operation.txt').unlink()
            intent_path.unlink(); intent_path.write_bytes(journal_bytes + b'changed')
            assert 'generated file content changed' in run(commit_recovered, False).stderr
            assert not (recovery_dir / 'operation.txt').exists()
            intent_path.unlink(); intent_path.write_bytes(journal_bytes)
            ambiguous = recovery_dir / 'manifest.avro'
            ambiguous.write_bytes(b'unsealed-generation')
            assert 'later generation evidence' in run(commit_recovered, False).stderr
            assert ambiguous.read_bytes() == b'unsealed-generation'
            ambiguous.unlink()  # Remove only test-injected evidence.
            kill_writer_at_ack(b'/operation.txt"')  # Reconstruct the identical journal first.
            assert (recovery_dir / 'operation.txt').read_bytes() == journal_bytes
            (recovery_dir / 'manifest.candidate.avro').write_bytes(b'unsealed-manifest-candidate')
            # Then lose acknowledged manifest/list responses in the same request.
            kill_writer_at_ack(b'/manifest.avro"')
            recovery_dir = root / 'resume-write'
            assert (recovery_dir / 'operation.txt').read_bytes() == journal_bytes
            assert (recovery_dir / 'manifest.receipt').exists()
            quarantined = list(recovery_dir.glob('unsealed-metadata-*/manifest.candidate.avro'))
            assert len(quarantined) == 1 and quarantined[0].read_bytes() == b'unsealed-manifest-candidate'
            assert not (recovery_dir / 'list.avro').exists()
            manifest_path = recovery_dir / 'manifest.avro'
            original_manifest = manifest_path.read_bytes()
            manifest_path.unlink(); manifest_path.write_bytes(b'x' * len(original_manifest))
            assert 'generated file content changed' in run(commit_recovered, False).stderr
            assert not (recovery_dir / 'list.avro').exists()
            manifest_path.unlink()  # Model sealed candidate before final-name publication.
            manifest_candidate = recovery_dir / 'manifest.candidate.avro'
            assert manifest_candidate.read_bytes() == original_manifest
            manifest_candidate.unlink(); manifest_candidate.write_bytes(b'x' * len(original_manifest))
            assert 'generated file content changed' in run(commit_recovered, False).stderr
            assert not manifest_path.exists()
            manifest_candidate.unlink(); manifest_candidate.write_bytes(original_manifest)
            (recovery_dir / 'list.candidate.avro').write_bytes(b'unsealed-list-candidate')
            kill_writer_at_ack(b'/list.avro"')
            quarantined = list(recovery_dir.glob('unsealed-metadata-*/list.candidate.avro'))
            assert len(quarantined) == 1 and quarantined[0].read_bytes() == b'unsealed-list-candidate'
            assert recovery_proxy.dropped and (recovery_dir / 'list.receipt').exists()
            assert not (recovery_dir / 'generation.receipt').exists()
            original_list = (recovery_dir / 'list.avro').read_bytes()
            assert manifest_path.read_bytes() == original_manifest
            (recovery_dir / 'list.avro').unlink()
            list_candidate = recovery_dir / 'list.candidate.avro'
            assert list_candidate.read_bytes() == original_list
            list_candidate.unlink(); list_candidate.write_bytes(b'x' * len(original_list))
            assert 'generated file content changed' in run(commit_recovered, False).stderr
            assert not (recovery_dir / 'list.avro').exists()
            list_candidate.unlink(); list_candidate.write_bytes(original_list)
            recovery_proxy.publication_ack = False
            recovery_proxy.dropped = False
            run(commit_recovered, False)  # Catalog commits; its response is lost.
            assert manifest_path.read_bytes() == original_manifest
            assert (recovery_dir / 'list.avro').read_bytes() == original_list
            assert recovery_proxy.dropped and recovery_proxy.commit_reply
            with sqlite3.connect(database) as db:
                assert db.execute("SELECT COUNT(*) FROM commits WHERE request_id='remote-resume'").fetchone()[0] == 1
            assert all(p.exists() for p in selected_copies)  # Unknown result must retain evidence.
            recovered = run(commit_recovered)
            assert 'revision=12' in recovered.stdout and 'cleanup pending' not in recovered.stderr
            assert not any(p.exists() for p in selected_copies)
            commit_timing = json.loads((recovery_dir / 'commit-timings.json').read_text())
            assert commit_timing['version'] == 1 and commit_timing['revision'] == 12
            assert commit_timing['replay'] is True  # Reconciles the lost successful response.
            assert commit_timing['commit_rpc_ns'] > 0 and commit_timing['prepare_ns'] > 0
            assert commit_timing['total_ns'] == commit_timing['prepare_ns'] + commit_timing['commit_rpc_ns']
            print('COMMIT_TIMING ' + json.dumps({'case': 'replay', 'timing': commit_timing}, sort_keys=True), flush=True)
            replay = run(commit_recovered)
            assert 'revision=12' in replay.stdout and 'cleanup pending' not in replay.stderr
            measured = json.loads(run([sys.argv[2], 'worker-stats', worker_endpoint]).stdout)
            assert measured['publication_ns'] > 0 and measured['task_execute_ns'] > 0
            assert measured['completed_attempts'] == measured['executions']
            assert measured['total_ns'] >= sum(measured[key] for key in ('input_fetch_ns', 'task_execute_ns', 'publication_ns'))
            # An unreachable Worker does not turn an already committed replay into failure.
            child.kill(); child.wait()
            pending = run(commit_recovered)
            assert 'revision=12' in pending.stdout and 'cleanup pending' in pending.stderr
            assert task_records == {p.name: p.read_bytes() for p in (job / 'tasks').iterdir() if p.is_file()}
            recovered_table = StaticTable.from_metadata('s3://cspark-test/remote-resume/table.metadata.json', properties)
            assert recovered_table.scan().to_arrow().num_rows == 5
            assert released_table.scan().to_arrow().num_rows == 3
            with sqlite3.connect(database) as db:
                assert db.execute("SELECT COUNT(*) FROM commits WHERE request_id='remote-resume'").fetchone()[0] == 1
        finally:
            if coordinator is not None:
                coordinator.kill(); coordinator.wait(); coordinator.stderr.close()
            child.kill(); child.wait(); child.stderr.close()
            recovery_proxy.__exit__(*sys.exc_info())
        stop()
    print('PASS S3 append/overwrite/empty, independent reads, historical refs, commit/PUT uncertainty, restart without SELECT, content mismatch and foreign-object rejection')
finally:
    if process is not None:
        process.kill(); process.wait(); process.stderr.close()
    server.stop()
