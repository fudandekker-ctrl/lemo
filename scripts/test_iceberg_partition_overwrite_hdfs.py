"""Small, typed Metadata API contract test against a private real WebHDFS instance."""
from contextlib import ExitStack
import hashlib
from http.client import HTTPConnection
import io
import json
import os
from pathlib import Path
import shlex
import sqlite3
import subprocess
import sys
import tempfile
import time
from urllib.parse import quote, urlsplit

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
    env = dict(os.environ, LEMO_METADATA_IO_TRACE_ENABLED='1', LEMO_STORAGE_HDFS_READ_BACKEND='webhdfs',
               LEMO_METADATA_WAREHOUSE_URI='hdfs://warehouse/tables', LEMO_STORAGE_HDFS_WEB_ENDPOINT=fixture.endpoint,
               LEMO_STORAGE_HDFS_AUTHORITY='warehouse', LEMO_STORAGE_HDFS_USER='metadata-user')
    if label == 'initial':
        subprocess.run([binary, 'init', root / 'store'], env=env, check=True, timeout=30)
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


def create_partitioned_table(connection, table, create_namespace=True, columns=None, operation='partition-create'):
    if create_namespace:
        rpc(connection, 'CreateNamespace', catalog='local', ns='default', operation='partition-namespace')
    columns = columns or [dict(id=i, name=name, type={}, nullable=True)
               for i, name in enumerate(('key', 'payload'), 1)]
    create = request('SchemaControl', table=table, operation=operation, origin='partition-fixture',
                     mapping='partition-map-' + operation, source='managed:business:' + table['name'], principal='admin',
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
                        base_metadata=base.metadata, schema_id=base.schema_id, schema=base.schema,
                        pg_receipt=operation.startswith('pg-receipt-'))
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

    def seal_state(write):
        database = root / 'store/data' / 'catalog.db'
        with sqlite3.connect(database.as_uri() + '?mode=ro', uri=True) as db:
            state, payload, selected = db.execute(
                'SELECT state,payload,selected FROM ice_operations WHERE operation=?',
                (write.operation,)).fetchone()
        name = hashlib.sha256(payload.encode()).hexdigest() + '.txt'
        return state, selected.split(), root / 'store/data' / 'sealed-writes' / name

    def validation_paths(uri):
        directory = root / 'store/data' / 'validated-writes'
        proof = next(path for path in directory.glob('*.txt')
                     if shlex.split(path.read_text().splitlines()[1])[0] == uri)
        manifest = directory / shlex.split(proof.read_text().splitlines()[0])[3]
        assert manifest.is_file()
        return proof, manifest

    base, original = append('seed-one', 1, 10)
    old = pin('old-read', base.revision)
    assert list(old.files) == [original] and rows(old) == [(1, 10)]
    conflict, conflict_uri = stage(base, 'same-partition-conflict', [[dict(key=1, payload=90)]], 1)
    _, _, abort_log = seal_state(conflict)
    abort_proof = validation_paths(conflict_uri)
    assert abort_log.is_file()
    same, _ = append('append-same', 1, 11)
    reason = rejected(lambda: commit(conflict), grpc.StatusCode.ALREADY_EXISTS)
    assert version(head()) == version(same)
    call(connection, 'Metadata', 'AbortWrite', conflict)
    state, summary, _ = seal_state(conflict)
    assert state == 'aborted' and summary[0] == 'seal_summary_v1'
    assert not any(path.exists() for path in (abort_log, *abort_proof))
    evidence['aborted_seal_cleanup'] = dict(operation=conflict.operation, seal_log_removed=True,
                                           validation_material_removed=True)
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
    multi, first_selected = stage(conflict_head, 'pg-receipt-' + 'b' * 64, outputs, target)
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

    disjoint, disjoint_uri = append('append-set-disjoint', 0, 40)
    state, summary, log = seal_state(multi)
    assert state == 'ready' and summary[0] == 'seal_log_v1' and summary[2] == '3'
    log_bytes = log.read_bytes()
    selection = log_bytes.split(b'\n', 2)[2]
    assert hashlib.sha256(selection).hexdigest() == summary[1]
    selection_fields = shlex.split(selection.decode())
    assert selection_fields[0] == '3'
    selected_paths = selection_fields[5::8]
    assert len(selected_paths) == 3 and selected_paths[0] == first_selected
    proof, manifest = validation_paths(first_selected)
    restart('ready-set-recovery')
    assert version(head()) == version(disjoint)
    assert seal_state(multi) == (state, summary, log) and log.read_bytes() == log_bytes
    assert proof.is_file() and manifest.is_file()
    multi.partition_set_overwrite.values[:] = reversed(target)
    overwritten = commit_without_reply(multi)
    assert overwritten.revision == disjoint.revision + 1
    assert rows(overwritten) == [(minimum, 99), (0, 40), (2, 22), (maximum, 100)]
    visible = pin('recovered-set')
    assert set(visible.files) == {*selected_paths, disjoint_uri}
    release('recovered-set')
    assert seal_state(multi) == ('committed', ['seal_summary_v1', *summary[1:]], log)
    assert not any(path.exists() for path in (log, proof, manifest))
    receipt = rpc(connection, 'LookupWriteReceipt', operation=multi.operation)
    assert receipt.state == 'committed' and receipt.receipt.rows == 3
    assert receipt.receipt.metadata == overwritten.metadata and receipt.receipt.revision == overwritten.revision
    after_overwrite, _ = append('append-after-set-overwrite', 4, 41)
    assert after_overwrite.revision == overwritten.revision + 1
    multi.partition_set_overwrite.values[:] = target
    restart('set-overwrite-replay')
    assert commit(multi) == overwritten
    assert rpc(connection, 'LookupWriteReceipt', operation=multi.operation) == receipt
    assert version(head()) == version(after_overwrite)
    assert rows(head()) == [(minimum, 99), (0, 40), (2, 22), (4, 41), (maximum, 100)]
    evidence['multi_partition_overwrite_restart_replay'] = dict(
        replayed=version(overwritten), current=version(after_overwrite))
    evidence['sealed_write_recovery'] = dict(operation=multi.operation, selected_paths=selected_paths,
        selection_sha256=summary[1], ready_survived_sigkill=True, commit_reply_dropped=True,
        receipt_rows=receipt.receipt.rows, original_receipt_replayed=True,
        seal_log_removed=True, validation_material_removed=True)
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

    def new_table(name, operation):
        nonlocal table, definition
        table = dict(catalog='local', ns='default', name=name)
        create_partitioned_table(connection, table, create_namespace=False, operation=operation)
        definition = head()

    def wait_for(probe, predicate):
        deadline = time.monotonic() + 30
        while True:
            value = probe()
            if predicate(value):
                return value
            assert time.monotonic() < deadline, value
            time.sleep(.2)

    def file_status(uri):
        code, _, body = http('GET', hdfs_url(uri, 'GETFILESTATUS'))
        if code == 404:
            return None
        assert code == 200, (uri, code, body)
        return json.loads(body)['FileStatus']

    def put_file(uri, data):
        code, redirect, _ = http('PUT', hdfs_url(uri, 'CREATE') + '&overwrite=false')
        assert code == 307 and redirect, (uri, code)
        code, _, body = http('PUT', redirect, data)
        assert code == 201, (uri, code, body)
        return file_status(uri)['fileId']

    def rename_file(source, destination):
        code, _, body = http('PUT', hdfs_url(source, 'RENAME') + '&destination=' + quote(urlsplit(destination).path))
        assert code == 200 and json.loads(body)['boolean'], (source, destination, code, body)

    def alias(inode):
        return 'hdfs://warehouse/.reserved/.inodes/' + str(inode)

    def deletes(uri):
        path = urlsplit(uri).path
        return [event for event in fixture.access if event['method'] == 'DELETE' and event['path'] == path
                and event['user'] == ['metadata-user']]

    def inode_record(uri):
        with sqlite3.connect(root / 'store/data' / 'catalog.db') as db:
            return db.execute('SELECT gc_identity,bytes,sha256 FROM ice_objects WHERE path=?', (uri,)).fetchone()

    new_table('expiry_identity', 'create-expiry-identity')
    old_expiry, expiry_uri = stage(head(), 'expiry-source', [[dict(key=1, payload=10)], [dict(key=2, payload=20)]])
    old_expiry = commit(old_expiry)
    legacy_uri = expiry_uri.removesuffix('0.parquet') + '1.parquet'
    legacy_bytes = fixture.path(legacy_uri).read_bytes()
    old_inode = file_status(expiry_uri)['fileId']
    old_alias = alias(old_inode)
    original_bytes = fixture.path(expiry_uri).read_bytes()
    assert inode_record(expiry_uri)[0].endswith(':' + str(old_inode))
    # Model an existing row from before the additive migration while retaining its original proof.
    with sqlite3.connect(root / 'store/data' / 'catalog.db') as db:
        db.execute('UPDATE ice_objects SET gc_identity=NULL WHERE path=?', (legacy_uri,))
    _, legacy_size, legacy_sha = inode_record(legacy_uri)
    assert legacy_size > 0 and len(legacy_sha) == 64
    expiry_pin = pin('expiry-pin', old_expiry.revision)
    replacement, _ = stage(old_expiry, 'expiry-replacement', [[dict(key=1, payload=11)]], [1, 2])
    replacement = commit(replacement)
    assert rows(replacement) == [(1, 11)]
    operation = 'expire-inode-identity'
    rpc(connection, 'ExpireSnapshots', table=table, operation=operation, expected_metadata=replacement.metadata,
        older_than_ms=int(time.time() * 1000) + 1000, retain_last=1, retain_metadata=2)

    def expiry_status():
        return rpc(connection, 'MaintenanceStatus', table=table, operation=operation)

    wait_for(expiry_status, lambda result: result.state == 'published')
    assert rows(expiry_pin) == [(1, 10), (2, 20)] and not deletes(old_alias)
    legacy_moved = legacy_uri + '.moved'
    rename_file(legacy_uri, legacy_moved)
    legacy_changed = bytes([legacy_bytes[0] ^ 1]) + legacy_bytes[1:]
    put_file(legacy_uri, legacy_changed)
    fixture.bare_not_found_path = urlsplit(old_alias).path
    fixture.pause_delete_path = urlsplit(old_alias).path
    fixture.fail_delete_path = urlsplit(old_alias).path
    release('expiry-pin')
    try:
        assert fixture.delete_entered.wait(25), expiry_status()
        assert file_status(old_alias) is None and file_status(expiry_uri) is None
        with sqlite3.connect(root / 'store/data' / 'catalog.db') as db:
            assert db.execute('SELECT done FROM ice_gc_items WHERE operation=? AND path=?',
                              (operation, expiry_uri)).fetchone() == (0,)
        stop(process)
        new_inode = put_file(expiry_uri, original_bytes)
        assert new_inode != old_inode
    finally:
        fixture.delete_release.set()
    replay_begin = len(fixture.access)
    restart('expiry-delete-replay')
    wait_for(expiry_status, lambda result: result.state == 'published' and 'GC object identity changed' in result.error)
    wait_for(lambda: deletes(old_alias), lambda events: any(
        event['upstream_status'] == 200 and event['delivered_status'] == 503 for event in events))
    assert any(event['path'] == urlsplit(old_alias).path and event['operation'] == ['GETFILESTATUS']
               and event['upstream_status'] == 200 and event['delivered_status'] == 404 for event in fixture.access)
    assert len(deletes(old_alias)) == 1 and not deletes(expiry_uri)
    assert file_status(expiry_uri)['fileId'] == new_inode and fixture.path(expiry_uri).read_bytes() == original_bytes
    assert file_status(legacy_uri) is not None and not deletes(legacy_uri)
    code, _, body = http('DELETE', hdfs_url(legacy_uri, 'DELETE') + '&recursive=false')
    assert code == 200 and json.loads(body)['boolean']
    rename_file(legacy_moved, legacy_uri)
    done = wait_for(expiry_status, lambda result: result.state == 'done')
    assert file_status(legacy_uri) is None and deletes(legacy_uri)
    assert any(event['path'] == urlsplit(legacy_uri).path and event['operation'] == ['OPEN']
               and event['user'] == ['metadata-user'] for event in fixture.access[replay_begin:])
    assert inode_record(legacy_uri) == (None, legacy_size, legacy_sha)
    assert rows(head()) == [(1, 11)]
    evidence['expiration_inode_gc'] = dict(operation=operation, metadata=done.metadata, original_inode=old_inode,
        replacement_inode=new_inode, delete_target=old_alias, lost_reply_recovered=True,
        bare_404_rejected=True, pinned_snapshot_preserved=True, legacy_sha_path=legacy_uri,
        legacy_same_length_changed_content_rejected=True)

    new_table('purge_identity', 'create-purge-identity')
    old_purge, race_uri = stage(head(), 'purge-source', [[dict(key=1, payload=30)], [dict(key=2, payload=40)]])
    old_purge = commit(old_purge)
    changed_uri = race_uri.removesuffix('0.parquet') + '1.parquet'
    old_id = definition.table_id
    purge_pin = pin('purge-pin', old_purge.revision)
    purge_operation = 'purge-inode-identity'
    rpc(connection, 'DropTable', table=table, operation=purge_operation, expected_table_id=old_id,
        expected_metadata=old_purge.metadata, mode='purge')

    def purge_status():
        return rpc(connection, 'DropTableStatus', operation=purge_operation)

    assert purge_status().state == 'waiting_readers' and rows(purge_pin) == [(1, 30), (2, 40)]
    new_table('purge_identity', 'recreate-purge-identity')
    assert definition.table_id != old_id
    new_head, current_uri = append('purge-new-table', 3, 50)
    changed_inode = file_status(changed_uri)['fileId']
    changed_bytes = fixture.path(changed_uri).read_bytes()
    moved_changed = changed_uri + '.moved'
    rename_file(changed_uri, moved_changed)
    new_changed = put_file(changed_uri, changed_bytes)
    assert new_changed != changed_inode
    race_inode = file_status(race_uri)['fileId']
    race_alias = alias(race_inode)
    race_bytes = fixture.path(race_uri).read_bytes()
    fixture.pause_before_delete_path = urlsplit(race_alias).path
    release('purge-pin')
    try:
        assert fixture.before_delete_entered.wait(25), purge_status()
        rename_file(race_uri, race_uri + '.moved')
        new_race = put_file(race_uri, race_bytes)
        assert new_race != race_inode
    finally:
        fixture.before_delete_release.set()
    pending = wait_for(purge_status, lambda result: 'identity changed' in result.error)
    assert pending.state == 'deleting'
    assert file_status(race_alias) is None and file_status(race_uri)['fileId'] == new_race and not deletes(race_uri)
    assert file_status(changed_uri)['fileId'] == new_changed and file_status(moved_changed)['fileId'] == changed_inode
    assert not deletes(changed_uri) and not deletes(alias(changed_inode))
    assert fixture.path(race_uri).read_bytes() == race_bytes and fixture.path(changed_uri).read_bytes() == changed_bytes
    assert version(head()) == version(new_head) and rows(head()) == [(3, 50)] and not deletes(current_uri)
    evidence['purge_inode_gc'] = dict(operation=purge_operation, table_id=old_id, recreated_table_id=definition.table_id,
        raced_inode=race_inode, raced_replacement_inode=new_race, delete_target=race_alias,
        moved_inode=changed_inode, replaced_inode=new_changed, changed_candidate_preserved=True,
        recreated_table_rows=rows(head()))


def main():
    binary = Path(sys.argv[1]).resolve()
    os.environ['LEMO_RPC_PYTHON_MODULE_DIRECTORY'] = str(binary.parent / 'generated')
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
