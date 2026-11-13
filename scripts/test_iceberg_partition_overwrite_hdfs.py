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


def create_partitioned_table(connection, table, create_namespace=True, columns=None):
    if create_namespace:
        rpc(connection, 'CreateNamespace', catalog='local', ns='default', operation='partition-namespace')
    columns = columns or [dict(id=i, name=name, type={}, nullable=True)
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
    create.action = 'ack'
    acknowledged = call(connection, 'Metadata', 'SchemaControl', create, timeout=25)
    assert not acknowledged.HasField('error'), acknowledged
    return columns


def exercise(binary, root, fixture, stack, evidence):
    process, endpoint = start(binary, root, fixture, stack)
    connection = stack.enter_context(channel(endpoint))
    table = dict(catalog='local', ns='default', name='partition_overwrite')
    columns = create_partitioned_table(connection, table)

    def head():
        return rpc(connection, 'DescribeTable', **table).table

    definition = head()
    assert definition.location.startswith('hdfs://warehouse/tables/'), definition
    parquet_schema = pa.schema([pa.field(column['name'], pa.int64(),
                                        metadata={b'PARQUET:field_id': str(column['id']).encode()})
                                for column in columns])

    def hdfs_url(uri, operation, user='partition-fixture'):
        return fixture.endpoint + '/webhdfs/v1' + urlsplit(uri).path + f'?op={operation}&user.name={user}'

    def stage(base, operation, groups, target=None, seal_error=None):
        write = request('BeginWrite', table=table, operation=operation, query=operation, table_id=base.table_id,
                        base_metadata=base.metadata, schema_id=base.schema_id, schema=base.schema)
        if target is not None:
            write.overwrite = True
            if isinstance(target, int):
                write.partition_overwrite.value = target
                write.partition_overwrite.schema_id = base.schema_id
            else:
                write.partition_set_overwrite.values.extend(target)
                write.partition_set_overwrite.schema_id = base.schema_id
            write.schema_id = -1
        call(connection, 'Metadata', 'BeginWrite', write)
        prefix = definition.location + f'/data/{operation}/stage-0-task-0-attempt-0-file-'
        uri = prefix + '0.parquet'
        owner = dict(worker='partition-fixture', partitioned=True, write=write,
                     file=dict(query=operation, path=uri))
        rpc(connection, 'RecordWriteAttempt', **owner)
        uploads = []
        for ordinal, rows in enumerate(groups):
            output = io.BytesIO()
            pq.write_table(pa.Table.from_pylist(rows, schema=parquet_schema), output)
            data = output.getvalue()
            file = dict(query=operation, path=f'{prefix}{ordinal}.parquet', bytes=len(data), rows=len(rows),
                        sha256=hashlib.sha256(data).hexdigest())
            uploads.append((file, data))
        files = [file for file, _ in uploads]
        rpc(connection, 'RegisterAttemptUploads', root=uri, worker=owner['worker'], files=files)
        for file, data in uploads:
            path = file['path']
            status, redirect, _ = http('PUT', hdfs_url(path, 'CREATE') + '&overwrite=false')
            assert status == 307 and redirect, status
            status, _, body = http('PUT', redirect, data)
            assert status == 201, (status, body)
            status, _, body = http('GET', hdfs_url(path, 'GETFILESTATUS'))
            assert status == 200, (status, body)
            rpc(connection, 'BindAttemptUploadInode', root=uri, worker=owner['worker'], path=path,
                file_id=json.loads(body)['FileStatus']['fileId'])
        rpc(connection, 'RecordWriteAttempt', **owner, closed=True, closed_files=files)
        if seal_error:
            rejected(lambda: rpc(connection, 'SealWrite', write=write, files=files), seal_error)
        else:
            rpc(connection, 'SealWrite', write=write, files=files)
        return write, uri

    def commit(write, peer=None):
        return call(connection if peer is None else peer, 'Metadata', 'CommitWrite', write, timeout=25)

    def append(operation, key, payload):
        write, uri = stage(head(), operation, [[dict(key=key, payload=payload)]])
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
    conflict, _ = stage(base, 'same-partition-conflict', [[dict(key=1, payload=90)]], 1)
    same, _ = append('append-same', 1, 11)
    reason = rejected(lambda: commit(conflict), grpc.StatusCode.ALREADY_EXISTS)
    assert version(head()) == version(same)
    call(connection, 'Metadata', 'AbortWrite', conflict)
    evidence['same_partition_conflict'] = reason

    replace, replacement = stage(same, 'replace-one', [[dict(key=1, payload=12)]], 1)
    disjoint, other = append('append-other', 2, 20)
    replaced = commit(replace)
    assert replaced.revision == disjoint.revision + 1
    current = pin('after-replace')
    assert set(current.files) == {replacement, other} and rows(current) == [(1, 12), (2, 20)]
    release('after-replace')
    evidence['disjoint_append_preserved'] = version(replaced)
    assert pin('old-read', base.revision) == old and rows(old) == [(1, 10)]
    evidence['old_snapshot_read'] = version(old)

    def commit_without_reply(write):
        intercepted = []

        def drop_commit_reply(incoming, context, upstream):
            reply = forward(upstream, incoming, timeout=25)
            if incoming.service == 'Metadata' and incoming.method == 'CommitWrite' and incoming.message == write:
                intercepted.append(reply)
                context.abort(grpc.StatusCode.UNAVAILABLE, 'fixture dropped the successful commit reply')
            return reply

        proxy = ProxyServer(endpoint, drop_commit_reply)
        proxy.start()
        try:
            with channel(proxy.endpoint) as peer:
                reason = rejected(lambda: commit(write, peer), grpc.StatusCode.UNAVAILABLE)
            assert reason == 'fixture dropped the successful commit reply' and len(intercepted) == 1, reason
        finally:
            proxy.close()
        return intercepted[0]

    def restart(label):
        nonlocal process, connection
        stop(process)
        connection.close()
        process, restarted = start(binary, root, fixture, stack, endpoint, label)
        connection = stack.enter_context(channel(restarted))

    clear, unused = stage(replaced, 'clear-one', [[]], 1)
    cleared = commit_without_reply(clear)
    assert cleared.revision == replaced.revision + 1 and cleared.snapshot != replaced.snapshot
    assert rows(cleared) == [(2, 20)]
    reclaimed(unused)
    empty, unused_noop = stage(cleared, 'empty-target', [[]], 1)
    unchanged = commit(empty)
    assert version(unchanged) == version(cleared)
    assert call(connection, 'Metadata', 'WriteStatus', empty).state == 'committed'
    reclaimed(unused_noop)
    evidence['zero_rows_and_candidate_gc'] = dict(cleared=version(cleared), unchanged=version(unchanged),
                                                   reclaimed=[unused, unused_noop])

    later, _ = append('append-later', 3, 30)
    assert later.revision == cleared.revision + 1
    restart('single-replay')
    assert commit(clear) == cleared and commit(empty) == unchanged
    assert version(head()) == version(later) and rows(head()) == [(2, 20), (3, 30)]
    assert pin('old-read', base.revision) == old and rows(old) == [(1, 10)]
    release('old-read')
    evidence['reply_loss_and_restart_replay'] = dict(replayed=version(cleared), current=version(later))


    # A conflicting append in any target member blocks the entire operation.
    multi_conflict, _ = stage(later, 'set-conflict', [[dict(key=2, payload=21)]], [3, 2])
    conflict_head, _ = append('append-set-member', 3, 31)
    rejected(lambda: commit(multi_conflict), grpc.StatusCode.ALREADY_EXISTS)
    assert version(head()) == version(conflict_head)
    call(connection, 'Metadata', 'AbortWrite', multi_conflict)

    minimum = -(2**63)
    maximum = 2**63 - 1
    target = [3, maximum, 2, minimum]
    outputs = [[dict(key=2, payload=22)], [dict(key=minimum, payload=99)],
               [dict(key=maximum, payload=100)]]
    multi, _ = stage(conflict_head, 'replace-set', outputs, target)
    out_of_scope, _ = stage(conflict_head, 'set-out-of-scope', [[dict(key=1, payload=1)]], target,
                            seal_error=grpc.StatusCode.INVALID_ARGUMENT)
    call(connection, 'Metadata', 'AbortWrite', out_of_scope)
    for index, invalid in enumerate(([], [2, 2], target)):
        bad = request('BeginWrite', table=table, operation=f'invalid-set-{index}', query='invalid-set',
                      table_id=definition.table_id, base_metadata=conflict_head.metadata, overwrite=True,
                      schema_id=-1, schema=definition.schema, partition_set_overwrite=dict(values=invalid))
        if index == 2:
            bad.partition_overwrite.value = 2
        rejected(lambda: call(connection, 'Metadata', 'BeginWrite', bad), grpc.StatusCode.INVALID_ARGUMENT)

    disjoint, _ = append('append-set-disjoint', 0, 40)
    multi.partition_set_overwrite.values[:] = reversed(target)
    overwritten = commit_without_reply(multi)
    assert overwritten.revision == disjoint.revision + 1
    assert rows(overwritten) == [(minimum, 99), (0, 40), (2, 22), (maximum, 100)]
    after_overwrite, _ = append('append-after-set-overwrite', 4, 41)
    assert after_overwrite.revision == overwritten.revision + 1
    multi.partition_set_overwrite.values[:] = target
    restart('set-overwrite-replay')
    assert commit(multi) == overwritten
    assert version(head()) == version(after_overwrite)
    assert rows(head()) == [(minimum, 99), (0, 40), (2, 22), (4, 41), (maximum, 100)]
    evidence['multi_partition_overwrite_restart_replay'] = dict(
        replayed=version(overwritten), current=version(after_overwrite))
    changed = request('CommitWrite')
    changed.CopyFrom(multi)
    changed.partition_set_overwrite.values.append(0)
    rejected(lambda: commit(changed), grpc.StatusCode.INVALID_ARGUMENT)
    evidence['multi_partition_atomic_overwrite'] = version(overwritten)

    clear_set, unused_set = stage(after_overwrite, 'clear-set', [[]], target)
    cleared_set = commit(clear_set)
    assert cleared_set.revision == after_overwrite.revision + 1 and rows(cleared_set) == [(0, 40), (4, 41)]
    reclaimed(unused_set)
    empty_set, unused_empty_set = stage(cleared_set, 'empty-set', [[]], target)
    empty_receipt = commit_without_reply(empty_set)
    assert version(empty_receipt) == version(cleared_set)
    restart('set-noop-replay')
    empty_set.partition_set_overwrite.values[:] = reversed(target)
    assert commit(empty_set) == empty_receipt
    assert call(connection, 'Metadata', 'WriteStatus', empty_set).state == 'committed'
    assert version(head()) == version(cleared_set) and rows(head()) == [(0, 40), (4, 41)]
    reclaimed(unused_empty_set)
    assert commit(multi) == overwritten and version(head()) == version(cleared_set)
    evidence['multi_partition_noop_restart_replay'] = dict(
        replayed=version(empty_receipt), current=version(head()))
    evidence['multi_partition_clear_and_noop'] = dict(cleared=version(cleared_set),
                                                       reclaimed=[unused_set, unused_empty_set])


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
