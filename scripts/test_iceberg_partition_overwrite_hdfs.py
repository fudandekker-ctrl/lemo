"""Small, typed Metadata API contract test against a private real WebHDFS instance."""
from contextlib import ExitStack
import hashlib
from http.client import HTTPConnection
import io
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import time
from urllib.parse import urlsplit

import grpc
import pyarrow as pa
import pyarrow.parquet as pq
from pyiceberg.io.pyarrow import PyArrowFileIO
from pyiceberg.table import StaticTable

from grpc_transport import ProxyServer, call, channel, forward, message_class, method_descriptor
from hdfs_real_fixture import RealHdfsFixture


def request(method, **fields):
    return message_class(method_descriptor('Metadata', method).input_type)(**fields)


def rpc(connection, method, **fields):
    return call(connection, 'Metadata', method, request(method, **fields), timeout=25)


def rejected(action, code):
    try:
        action()
    except grpc.RpcError as error:
        assert error.code() == code, (error.code(), error.details())
        return error.details()
    raise AssertionError(f'RPC unexpectedly succeeded (expected {code})')


def http(method, uri, data=None):
    target = urlsplit(uri)
    connection = HTTPConnection(target.hostname, target.port, timeout=15)
    try:
        connection.request(method, target.path + '?' + target.query, body=data)
        reply = connection.getresponse()
        return reply.status, reply.getheader('Location'), reply.read()
    finally:
        connection.close()


def stop(process):
    if process.poll() is None:
        process.kill()
        process.wait(timeout=10)


def start(binary, root, fixture, stack, endpoint='127.0.0.1:0', label='initial'):
    env = dict(os.environ, CSPARK_METADATA_IO_TRACE='1', CSPARK_HDFS_READ_BACKEND='webhdfs',
               CSPARK_METADATA_WAREHOUSE='hdfs://warehouse/tables', CSPARK_HDFS_ENDPOINT=fixture.endpoint,
               CSPARK_HDFS_AUTHORITY='warehouse', CSPARK_HDFS_USER='metadata-user')
    path = root / f'tm-{label}.log'
    with path.open('w') as log:
        process = subprocess.Popen([binary, endpoint, root / 'store'], stdout=log, stderr=log, env=env)
    stack.callback(stop, process)
    deadline = time.monotonic() + 20
    while time.monotonic() < deadline:
        output = path.read_text()
        assert process.poll() is None, output
        for line in output.splitlines():
            if line.startswith('metadata='):
                return process, line.split()[0].split('=', 1)[1]
        time.sleep(.05)
    raise AssertionError(f'TM startup timed out: {path}')


def version(value):
    return (value.revision, value.snapshot, value.metadata)


def exercise(binary, root, fixture, stack, evidence):
    process, endpoint = start(binary, root, fixture, stack)
    connection = stack.enter_context(channel(endpoint))
    table = dict(catalog='local', ns='default', name='partition_overwrite')
    rpc(connection, 'CreateNamespace', catalog='local', ns='default', operation='partition-namespace')
    columns = [dict(id=i, name=name, type={}, nullable=True)
               for i, name in enumerate(('key', 'payload'), 1)]
    create = request('SchemaControl', table=table, operation='partition-create', origin='partition-fixture',
                     mapping='partition-map', source='managed:business:partition_overwrite', principal='admin',
                     action='prepare', create=dict(namespace_identity=100, owner_identity=10,
                                                   identity_partition_source=1, columns=columns))
    prepared = call(connection, 'Metadata', 'SchemaControl', create, timeout=25)
    assert len(prepared.items) == 1 and prepared.items[0].base.table_id, prepared
    create.action = 'commit'
    create.table_id = prepared.items[0].base.table_id
    create.create.ClearField('columns')
    committed = call(connection, 'Metadata', 'SchemaControl', create, timeout=25)
    assert len(committed.items) == 1 and committed.items[0].state == 'committed', committed

    def head():
        return rpc(connection, 'DescribeTable', **table).table

    definition = head()
    assert definition.location.startswith('hdfs://warehouse/tables/'), definition
    parquet_schema = pa.schema([pa.field(column['name'], pa.int64(),
                                        metadata={b'PARQUET:field_id': str(column['id']).encode()})
                                for column in columns])

    def hdfs_url(uri, operation, user='partition-fixture'):
        return fixture.endpoint + '/webhdfs/v1' + urlsplit(uri).path + f'?op={operation}&user.name={user}'

    def stage(base, operation, rows, target=None):
        write = request('BeginWrite', table=table, operation=operation, query=operation, table_id=base.table_id,
                        base_metadata=base.metadata, schema_id=base.schema_id, schema=base.schema)
        if target is not None:
            write.overwrite = True
            write.partition_overwrite.value = target
            write.partition_overwrite.schema_id = base.schema_id
            write.schema_id = -1
        call(connection, 'Metadata', 'BeginWrite', write)
        uri = definition.location + f'/data/{operation}/stage-0-task-0-attempt-0-file-0.parquet'
        attempt = dict(query=operation, path=uri)
        owner = dict(worker='partition-fixture', partitioned=True, write=write, file=attempt)
        rpc(connection, 'RecordWriteAttempt', **owner)
        output = io.BytesIO()
        pq.write_table(pa.Table.from_pylist(rows, schema=parquet_schema), output)
        data = output.getvalue()
        file = dict(**attempt, bytes=len(data), rows=len(rows), sha256=hashlib.sha256(data).hexdigest())
        rpc(connection, 'RegisterAttemptUploads', root=uri, worker=owner['worker'], files=[file])
        status, redirect, _ = http('PUT', hdfs_url(uri, 'CREATE') + '&overwrite=false')
        assert status == 307 and redirect, status
        status, _, body = http('PUT', redirect, data)
        assert status == 201, (status, body)
        status, _, body = http('GET', hdfs_url(uri, 'GETFILESTATUS'))
        assert status == 200, (status, body)
        rpc(connection, 'BindAttemptUploadInode', root=uri, worker=owner['worker'], path=uri,
            file_id=json.loads(body)['FileStatus']['fileId'])
        rpc(connection, 'RecordWriteAttempt', **owner, closed=True, closed_files=[file])
        rpc(connection, 'SealWrite', write=write, files=[file])
        return write, uri

    def commit(write, peer=None):
        return call(connection if peer is None else peer, 'Metadata', 'CommitWrite', write, timeout=25)

    def append(operation, key, payload):
        write, uri = stage(head(), operation, [dict(key=key, payload=payload)])
        return commit(write), uri

    def pin(transaction_id, revision=0):
        return rpc(connection, 'BeginReadTransaction', table=table, transaction_id=transaction_id,
                   revision=revision, expected_table_id=definition.table_id)

    def release(transaction_id):
        rpc(connection, 'CommitReadTransaction', table=table, transaction_id=transaction_id)

    def rows(read):
        records = StaticTable.from_metadata(read.metadata).scan().to_arrow().to_pylist()
        return sorted((row['key'], row['payload']) for row in records)

    def reclaimed(uri):
        deadline = time.monotonic() + 30
        while True:
            status, _, body = http('GET', hdfs_url(uri, 'GETFILESTATUS'))
            if status == 404:
                return
            assert status == 200 and time.monotonic() < deadline, (uri, status, body)
            time.sleep(.2)

    base, original = append('seed-one', 1, 10)
    old = pin('old-read', base.revision)
    assert list(old.files) == [original] and rows(old) == [(1, 10)]
    conflict, _ = stage(base, 'same-partition-conflict', [dict(key=1, payload=90)], 1)
    same, _ = append('append-same', 1, 11)
    reason = rejected(lambda: commit(conflict), grpc.StatusCode.ALREADY_EXISTS)
    assert version(head()) == version(same)
    call(connection, 'Metadata', 'AbortWrite', conflict)
    evidence['same_partition_conflict'] = reason

    replace, replacement = stage(same, 'replace-one', [dict(key=1, payload=12)], 1)
    disjoint, other = append('append-other', 2, 20)
    replaced = commit(replace)
    assert replaced.revision == disjoint.revision + 1
    current = pin('after-replace')
    assert set(current.files) == {replacement, other} and rows(current) == [(1, 12), (2, 20)]
    release('after-replace')
    evidence['disjoint_append_preserved'] = version(replaced)
    assert pin('old-read', base.revision) == old and rows(old) == [(1, 10)]
    evidence['old_snapshot_read'] = version(old)

    clear, unused = stage(replaced, 'clear-one', [], 1)
    intercepted = []

    def drop_commit_reply(incoming, context, upstream):
        reply = forward(upstream, incoming, timeout=25)
        if incoming.service == 'Metadata' and incoming.method == 'CommitWrite' and incoming.message == clear:
            intercepted.append(reply)
            context.abort(grpc.StatusCode.UNAVAILABLE, 'fixture dropped the successful commit reply')
        return reply

    proxy = ProxyServer(endpoint, drop_commit_reply)
    proxy.start()
    try:
        with channel(proxy.endpoint) as peer:
            reason = rejected(lambda: commit(clear, peer), grpc.StatusCode.UNAVAILABLE)
        assert reason == 'fixture dropped the successful commit reply' and len(intercepted) == 1, reason
    finally:
        proxy.close()
    cleared, = intercepted
    assert cleared.revision == replaced.revision + 1 and cleared.snapshot != replaced.snapshot
    assert rows(cleared) == [(2, 20)]
    reclaimed(unused)
    empty, unused_noop = stage(cleared, 'empty-target', [], 1)
    unchanged = commit(empty)
    assert version(unchanged) == version(cleared)
    assert call(connection, 'Metadata', 'WriteStatus', empty).state == 'committed'
    reclaimed(unused_noop)
    evidence['zero_rows_and_candidate_gc'] = dict(cleared=version(cleared), unchanged=version(unchanged),
                                                   reclaimed=[unused, unused_noop])

    later, _ = append('append-later', 3, 30)
    assert later.revision == cleared.revision + 1
    stop(process)
    connection.close()
    _, restarted = start(binary, root, fixture, stack, endpoint, 'restarted')
    connection = stack.enter_context(channel(restarted))
    assert commit(clear) == cleared and commit(empty) == unchanged
    assert version(head()) == version(later) and rows(head()) == [(2, 20), (3, 30)]
    assert pin('old-read', base.revision) == old and rows(old) == [(1, 10)]
    release('old-read')
    evidence['reply_loss_and_restart_replay'] = dict(replayed=version(cleared), current=version(later))

def main():
    binary = Path(sys.argv[1]).resolve()
    os.environ['CSPARK_GRPC_PYTHON'] = str(binary.parent / 'generated')
    runs = Path(__file__).resolve().parents[1] / 'runs'
    root = Path(tempfile.mkdtemp(prefix='iceberg-partition-overwrite-hdfs-', dir=runs))
    print(f'artifacts={root}', flush=True)
    evidence = {}
    try:
        with ExitStack() as stack:
            fixture = RealHdfsFixture(root / 'hdfs')
            stack.callback(fixture.close)
            parse_location = PyArrowFileIO.parse_location

            def localize_hdfs(uri, properties=None):
                if uri.startswith('hdfs://'):
                    return 'file', '', str(fixture.path(uri))
                return parse_location(uri, properties or {})

            PyArrowFileIO.parse_location = staticmethod(localize_hdfs)
            exercise(binary, root, fixture, stack, evidence)
        evidence['status'] = 'passed'
    except Exception as error:
        evidence.update(status='failed', error=str(error))
        raise
    finally:
        (root / 'result.json').write_text(json.dumps(evidence, indent=2) + '\n')


if __name__ == '__main__':
    main()
