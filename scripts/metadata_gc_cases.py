"""End-to-end managed Iceberg maintenance, using real TM APIs and storage."""
import hashlib
from http.client import HTTPConnection
import json
from pathlib import Path
import shlex
import sqlite3
import subprocess
import time
import urllib.parse
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from pyiceberg.table import StaticTable
import pyarrow as pa
import pyarrow.parquet as pq


def exercise(binary, metadata, endpoint, store, root, source, schema, fixture, env, service, start, run, object_path,
             expected, before_drop=None, after_recreate=None, read_recovery=None, *, case=None):
    if case not in (None, 'snapshot_expiration_gc', 'table_drop_and_recreate', 'read_restart_gc'):
        raise ValueError(f'Unknown Iceberg GC case: {case}')
    if case == 'read_restart_gc' and read_recovery is None:
        raise ValueError('Read restart GC requires a real WebHDFS reader')

    table = '"local" "default" "gc_orders"'
    original_source = source
    source = root / 'gc-input.parquet'
    def rpc(text, peer=endpoint):
        return run([binary, 'metadata-rpc', peer, text]).strip()
    def fail(text, reason=None):
        result = subprocess.run([str(binary), 'metadata-rpc', endpoint, text], capture_output=True, timeout=40)
        assert result.returncode, ('unexpected success', text)
        if reason:
            assert reason.encode() in result.stderr, (text, result.stderr)
    def head():
        with sqlite3.connect(store / 'catalog.db') as db:
            return db.execute("SELECT metadata FROM ice_tables WHERE name='gc_orders'").fetchone()[0]
    def http(method, uri, data=None):
        target = urllib.parse.urlsplit(uri)
        connection = HTTPConnection(target.hostname, target.port, timeout=20)
        try:
            connection.request(method, target.path + '?' + target.query, body=data)
            reply = connection.getresponse()
            return reply.status, reply.getheader('Location'), reply.read()
        finally:
            connection.close()
    def exists(uri):
        if not fixture:
            return Path(uri).is_file()
        path = urllib.parse.urlsplit(uri).path
        status, _, _ = http('GET', fixture.endpoint + '/webhdfs/v1' + path + '?op=GETFILESTATUS&user.name=gc-test')
        assert status in (200, 404), status
        return status == 200
    def inode_alias(uri):
        with sqlite3.connect(store / 'catalog.db') as db:
            binding, = db.execute('SELECT gc_identity FROM ice_objects WHERE path=?', (uri,)).fetchone()
        assert binding, ('missing committed HDFS inode binding', uri)
        return '/.reserved/.inodes/' + binding.rsplit(':', 1)[1]
    def upload(uri):
        if not fixture:
            return str(source)
        path = urllib.parse.urlsplit(uri).path
        status, redirect, _ = http('PUT', fixture.endpoint + '/webhdfs/v1' + path + '?op=CREATE&overwrite=false&user.name=gc-test')
        assert status == 307 and redirect
        status, _, _ = http('PUT', redirect, source.read_bytes())
        assert status == 201, status
        return uri
    def write(op, overwrite=False, seal_only=False, file_count=1):
        description = shlex.split(run([binary, 'metadata-describe', endpoint, 'local.default.gc_orders']))
        metadata_json = json.loads(object_path(description[6]).read_text())
        request = table + ' ' + ' '.join(json.dumps(v) for v in (op, op + '-query', description[3], description[6]))
        fields = description[11:]
        encoded_schema = [fields[0]]
        for index in range(int(fields[0])):
            column = fields[1 + index * 6:7 + index * 6]
            encoded_schema.extend([column[0], json.dumps(column[1]), *column[2:]])
        request += f' {int(overwrite)} {metadata_json["current-schema-id"]} ' + ' '.join(encoded_schema)
        values = pq.read_table(original_source)
        arrow_schema = pa.schema([field.with_metadata({b'PARQUET:field_id': fields[1 + index * 6].encode()})
                                  for index, field in enumerate(values.schema)])
        pq.write_table(pa.Table.from_arrays(values.columns, schema=arrow_schema), source)

        rpc('begin ' + request)
        candidate = metadata_json['location'] + f'/data/{op}/stage-0-task-0-attempt-0.parquet'
        path = upload(candidate)
        digest = hashlib.sha256(source.read_bytes()).hexdigest()
        if file_count == 1:
            paths = [path]
        else:
            assert not fixture
            contents = source.read_bytes()
            paths = []
            for index in range(file_count):
                extra_source = root / f'{op}-input-{index}.parquet'
                extra_source.write_bytes(contents)
                paths.append(str(extra_source))
        descriptors = [f'"{op}-query" 0 {index} 0 {json.dumps(path)} 3 {source.stat().st_size} "{digest}"'
                       for index, path in enumerate(paths)]
        descriptor = f'{len(paths)} ' + ' '.join(descriptors)
        rpc('seal ' + request + ' ' + descriptor)
        if file_count != 1:
            for path in paths:
                Path(path).unlink()
        if seal_only:
            return request, candidate if fixture else metadata_json["location"] + f"/data/{op}/0.parquet"
        result = rpc('commit ' + request)
        fixed = shlex.split(rpc('begin-read ' + table + f' "inspect-{op}" 0'))
        rpc('commit-read ' + table + f' "inspect-{op}"')
        return request, result, fixed[5], candidate if fixture else metadata_json["location"] + f"/data/{op}/0.parquet"
    def status(op):
        return shlex.split(rpc('maintenance-status ' + table + ' ' + json.dumps(op)))
    def wait_state(op, desired):
        deadline = time.monotonic() + 10
        while True:
            value = status(op)
            if value[0] in desired:
                return value
            assert time.monotonic() < deadline, ('maintenance did not converge', op, value)
            time.sleep(.05)
    def stop(process):
        process.terminate()
        process.wait(timeout=10)
    run([binary, 'metadata-create', endpoint, 'local.default.gc_orders', 'gc-create', schema])
    real_delete_gate = fixture is not None and hasattr(fixture, 'pause_delete_path')
    if case in (None, 'snapshot_expiration_gc'):
        a, a_receipt, a_metadata, a_data = write('gc-a', file_count=1 if fixture else 31)
        held = shlex.split(rpc('begin-read ' + table + ' "gc-long-read" 0'))
        revision = int(held[8])
        if not fixture:
            protected_data = sorted(Path(a_data).parent.glob('*.parquet'))
            assert len(protected_data) == 31
            rpc('begin-read ' + table + ' "gc-page-read" 0')
        _, _, _, b_data = write('gc-b')
        if not fixture:
            _, _, _, later_data = write('gc-b2')
            assert str(protected_data[-1]) < b_data < later_data
        # A real admitted write retains its old base until it reaches a durable terminal state.
        pending = a.replace('"gc-a" "gc-a-query"', '"gc-pending" "gc-pending-query"').replace(json.dumps(shlex.split(a)[6]), json.dumps(head()))
        rpc('begin ' + pending)
        c_request, c_receipt, c_metadata, c_data = write('gc-c', True)
        stale_overwrite, aborted_data = write('gc-stale-overwrite', True, seal_only=True)
        duplicate = subprocess.run([str(binary), 'metadata-create', endpoint, 'local.default.gc_orders', 'gc-duplicate-create', str(schema)], capture_output=True, timeout=40)
        assert duplicate.returncode, 'duplicate table creation unexpectedly succeeded'
        before = head()
        cutoff = int(time.time() * 1000) + 10000
        preview = shlex.split(rpc(f'preview-expiration {table} {cutoff} 1'))
        assert preview[0] == before and int(preview[1]) == (2 if fixture else 3), preview
        if fixture:
            old_table = StaticTable.from_metadata(a_metadata)
            old_manifest = old_table.current_snapshot().manifests(old_table.io)[0].manifest_path
            fixture.fail_status_path = urllib.parse.urlsplit(old_manifest).path
        # Crash the service immediately after durable CAS: candidates must already be recoverable.
        stop(service)
        fault, peer = start([metadata.parent / 'metadata_fault_worker', store.parent, 'after'], 'metadata', env)
        operation = f'expire {table} "gc-expire" {json.dumps(before)} {cutoff} 1 2'
        try:
            rpc(operation, peer)
        except AssertionError:
            pass  # The fault may win the enqueue response race.
        assert fault.wait(timeout=10) == 74, 'publication crash was not reached'
        assert exists(a_data) and exists(b_data), 'unknown publication deleted protected files'
        if fixture:
            assert fixture.fail_status_path is None and fixture.failed_status_paths, 'expired-manifest planning failure was not injected'
            with sqlite3.connect(store / 'catalog.db') as db:
                attempts = db.execute("SELECT count(*) FROM ice_objects WHERE operation='gc-expire' AND path LIKE '%.metadata.json'").fetchone()[0]
            assert attempts >= 2, 'an incomplete expired-manifest scan was published instead of retried'
        service, _ = start([metadata, endpoint, store], 'metadata', env)
        wait_state('gc-expire', {'published'})
        expired_head = head()
        assert expired_head != before
        assert StaticTable.from_metadata(expired_head).current_snapshot().snapshot_id == \
            StaticTable.from_metadata(before).current_snapshot().snapshot_id
        fail('commit ' + stale_overwrite, 'overwrite conflict: base head changed')
        assert head() == expired_head
        with sqlite3.connect(store / 'catalog.db') as db:
            assert not db.execute("SELECT 1 FROM ice_commits WHERE operation='gc-stale-overwrite'").fetchone()
        if real_delete_gate:
            fixture.pause_delete_path = urllib.parse.urlsplit(aborted_data).path
        try:
            rpc('abort ' + stale_overwrite)
            if real_delete_gate:
                assert fixture.delete_entered.wait(10), 'aborted-file GC did not reach HDFS DELETE'
                service.kill()
                service.wait(timeout=10)
                with sqlite3.connect(store / 'catalog.db') as db:
                    assert db.execute('SELECT done FROM ice_aborted_gc WHERE path=?', (aborted_data,)).fetchone() == (0,)
        finally:
            if real_delete_gate:
                fixture.pause_delete_path = None
                fixture.delete_release.set()
        if real_delete_gate:
            service, _ = start([metadata, endpoint, store], 'metadata', env)
        deadline = time.monotonic() + 10
        while True:
            with sqlite3.connect(store / 'catalog.db') as db:
                collected = db.execute('SELECT done FROM ice_aborted_gc WHERE path=?', (aborted_data,)).fetchone()
            if collected == (1,):
                break
            assert time.monotonic() < deadline, 'aborted overwrite file cleanup did not converge'
            time.sleep(.05)
        assert not exists(aborted_data), 'aborted overwrite file remained after cleanup'
        deadline = time.monotonic() + 10
        while True:
            with sqlite3.connect(store / 'catalog.db') as db:
                progress = db.execute("SELECT count(*) FROM ice_gc_items WHERE operation='gc-expire' AND done=1").fetchone()[0]
            if progress:
                break
            assert time.monotonic() < deadline, ('GC made no progress around protected files', status('gc-expire'))
            time.sleep(.05)
        fail(f'begin-read {table} "gc-late-reader" {revision}', 'expired')
        assert shlex.split(rpc('begin-read ' + table + ' "gc-long-read" 0')) == held
        rpc('commit-read ' + table + ' "gc-long-read"')
        assert exists(a_data) and exists(b_data), 'in-flight write lost its base files'
        # A second restart must retain the same published plan and protection roots.
        stop(service)
        service, _ = start([metadata, endpoint, store], 'metadata', env)
        wait_state('gc-expire', {'published'})
        if fixture:
            fixture.fail_after_delete = True
            if real_delete_gate:
                fixture.pause_gc_path = inode_alias(a_data)
                fixture.pause_gc_operation = 'GETFILESTATUS'
            else:
                fixture.pause_gc_path = urllib.parse.urlsplit(a_data).path
        else:
            # Thirty-one files remain pinned by a read. Corrupt the next file
            # while the admitted write still protects it in this local fixture.
            failed_candidate = Path(b_data)
            original = failed_candidate.with_suffix('.gc-test-backup')
            contents = failed_candidate.read_bytes()
            failed_candidate.rename(original)
            failed_candidate.write_bytes(contents[:-1] + bytes([contents[-1] ^ 1]))
        rpc('abort ' + pending)
        if fixture:
            try:
                assert fixture.gc_read_entered.wait(10), 'GC data verification never reached isolation gate'
                # A blocked background identity check may not hold the foreground HDFS
                # connection lock. Two seconds is below the ten-second fault gate.
                commands = [[str(binary), 'metadata-describe', endpoint, 'local.default.gc_orders'],
                            [str(binary), 'metadata-rpc', endpoint, f'preview-expiration {table} {cutoff} 1']]
                with ThreadPoolExecutor(max_workers=2) as pool:
                    replies = list(pool.map(lambda command: subprocess.run(command, capture_output=True, timeout=2), commands))
                assert all(reply.returncode == 0 for reply in replies), [reply.stderr for reply in replies]
            finally:
                fixture.gc_read_release.set()
        else:
            def gc_progress(db):
                return dict(db.execute("SELECT path, done FROM ice_gc_items WHERE operation='gc-expire' "
                                       "AND metadata=?", (expired_head,)))

            deadline = time.monotonic() + 10
            expected_pending = [str(path) for path in protected_data] + [b_data]
            with sqlite3.connect(store / 'catalog.db') as db:
                while True:
                    state, _, error = status('gc-expire')
                    assert state == 'published' and failed_candidate.is_file(), (state, error)
                    progress = gc_progress(db)
                    if progress.get(later_data) == 1 and b_data in error and 'GC object identity changed' in error:
                        break
                    assert time.monotonic() < deadline, ('GC stalled before a later page', error, progress)
                    time.sleep(.05)
            assert not exists(later_data) and all(path.is_file() for path in protected_data)
            stop(service)
            with sqlite3.connect(store / 'catalog.db') as db:
                saved = db.execute("SELECT state, error FROM ice_maintenance WHERE operation='gc-expire'").fetchone()
                assert saved == ('published', error), ('GC error was not durable', saved)
                progress = gc_progress(db)
                assert progress[later_data] == 1 and all(progress[path] == 0 for path in expected_pending)
                assert db.execute("SELECT path FROM ice_gc_progress WHERE operation='gc-expire' AND metadata=?",
                                  (expired_head,)).fetchone(), 'GC page cursor was not durable'
            service, _ = start([metadata, endpoint, store], 'metadata', env)
            state, _, error = status('gc-expire')
            assert state == 'published' and b_data in error and 'GC object identity changed' in error
            assert failed_candidate.is_file() and not exists(later_data) and all(path.is_file() for path in protected_data)
            original.replace(failed_candidate)
            rpc('commit-read ' + table + ' "gc-page-read"')
        wait_state('gc-expire', {'done'})
        assert not exists(a_data) and not exists(b_data), 'unreachable committed data retained'
        if not fixture:
            assert not any(path.exists() for path in protected_data), 'previously protected files were not revisited'
            with sqlite3.connect(store / 'catalog.db') as db:
                assert not db.execute("SELECT 1 FROM ice_gc_progress WHERE operation='gc-expire'").fetchone()
        assert not exists(a_metadata), 'retired unlogged metadata JSON retained'
        assert rpc('commit ' + a) == a_receipt, 'historical JSON deletion broke original receipt'
        rows = StaticTable.from_metadata(head()).scan().to_arrow().to_pylist()
        assert Counter((r['user_id'], r['amount']) for r in rows) == expected
        if fixture:
            assert not fixture.fail_after_delete, 'lost DELETE acknowledgement was not injected'
        assert status('gc-expire')[0] == 'done'
        fail(operation.replace(f'{cutoff} 1 2', f'{cutoff} 2 2'))
        (root / 'gc-result.json').write_text(json.dumps({'status': 'passed', 'native_expiration': True,
            'active_read_and_write_protection': True, 'crash_after_publication_recovered': True,
            'restart_idempotent': True, 'old_receipt_without_json': True,
            'single_file_failure_isolated': not fixture, 'gc_rotates_past_protected_page': not fixture,
            'lost_delete_reply': bool(fixture)}, indent=2) + '\n')
        if case is not None:
            return service
    else:
        c_request, c_receipt, c_metadata, c_data = write('gc-c')
    if read_recovery:
        c_request, c_receipt, c_metadata, c_data = read_recovery(
            rpc=rpc, table=table, old_metadata=head(), old_data=c_data, exists=exists,
            publish_replacement=lambda: write('gc-read-replacement', True))
        if case == 'read_restart_gc':
            return service
    # Drop the actual data-bearing table after its earlier expiration has finished.
    description = shlex.split(run([binary, 'metadata-describe', endpoint, 'local.default.gc_orders']))
    old_id, old_head = description[3], description[6]
    old_uuid = StaticTable.from_metadata(old_head).metadata.table_uuid
    if before_drop:
        before_drop()
    if not fixture:
        _, _, old_head, first_file = write('gc-bulk-drop', file_count=32)
        blocked_paths = sorted(Path(first_file).parent.glob('*.parquet'))
        assert len(blocked_paths) == 32 and str(blocked_paths[-1]) < c_data
    held_drop = rpc('begin-read ' + table + ' "drop-held" 0 ' + json.dumps(old_id))
    args = [binary, 'metadata-drop', endpoint, 'local.default.gc_orders', 'drop-orders', old_id, old_head, 'purge']
    stop(service)
    for boundary in ('before', 'after'):
        fault, peer = start([metadata.parent / 'metadata_fault_worker', store.parent, boundary], 'metadata', env)
        lost = subprocess.run(list(map(str, [*args[:2], peer, *args[3:]])), capture_output=True, timeout=40)
        assert lost.returncode and fault.wait(timeout=10) == 74, ('drop commit crash not reached', boundary)
        with sqlite3.connect(store / 'catalog.db') as db:
            visible = db.execute("SELECT table_id FROM ice_tables WHERE name='gc_orders'").fetchone()
            recorded = db.execute("SELECT table_id FROM ice_drops WHERE operation='drop-orders'").fetchone()
        assert (visible == (old_id,) and recorded is None) if boundary == 'before' else (visible is None and recorded == (old_id,)), (boundary, visible, recorded)
        assert exists(old_head) and exists(c_data), 'drop publication deleted a held snapshot'
    service, _ = start([metadata, endpoint, store], 'metadata', env)
    dropped = shlex.split(run(args))
    assert dropped[1] == old_id and dropped[4] == 'waiting_readers', dropped
    assert run([binary, 'metadata-exists', endpoint, 'local.default.gc_orders']).strip() == '0'
    run([binary, 'metadata-create', endpoint, 'local.default.gc_orders', 'drop-recreate', schema])
    replacement = shlex.split(run([binary, 'metadata-describe', endpoint, 'local.default.gc_orders']))
    new_id, new_head = replacement[3], replacement[6]
    assert new_id != old_id and StaticTable.from_metadata(new_head).metadata.table_uuid != old_uuid
    assert StaticTable.from_metadata(new_head).metadata.location != StaticTable.from_metadata(old_head).metadata.location
    rpc('begin-read ' + table + ' "drop-new-reader" 0 ' + json.dumps(new_id))
    assert rpc('begin-read ' + table + ' "drop-held" 0 ' + json.dumps(old_id)) == held_drop
    assert shlex.split(run(args))[1] == old_id
    fail('begin-read ' + table + ' "drop-late-reader" 0 ' + json.dumps(old_id), 'identity')
    assert rpc('commit ' + c_request) == c_receipt, 'old write replay followed replacement'
    if after_recreate:
        after_recreate(new_id)
    stop(service)
    service, _ = start([metadata, endpoint, store], 'metadata', env)
    assert exists(c_data) and exists(old_head), 'restart forgot old read protection'
    if real_delete_gate:
        purge_alias = inode_alias(c_data)
        fixture.delete_entered.clear()
        fixture.delete_release.clear()
        fixture.pause_delete_path = purge_alias
        fixture.fail_delete_path = purge_alias
    elif fixture:
        fixture.fail_after_delete = True
    else:
        for path in blocked_paths:
            contents = path.read_bytes()
            path.rename(path.with_suffix('.purge-test-backup'))
            path.write_bytes(contents[:-1] + bytes([contents[-1] ^ 1]))
    rpc('commit-read ' + table + ' "drop-held"')
    if real_delete_gate:
        try:
            assert fixture.delete_entered.wait(10), 'purge did not reach inode DELETE'
            assert not exists(c_data), 'NameNode did not remove the purged inode'
            with sqlite3.connect(store / 'catalog.db') as db:
                assert db.execute('SELECT done FROM ice_drop_items WHERE operation=? AND path=?',
                                  ('drop-orders', c_data)).fetchone() == (0,)
            service.kill()
            service.wait(timeout=10)
        finally:
            fixture.delete_release.set()
        service, _ = start([metadata, endpoint, store], 'metadata', env)
    elif fixture:
        deadline = time.monotonic() + 10
        while fixture.fail_after_delete:
            assert time.monotonic() < deadline, 'drop did not reach lost DELETE acknowledgement'
            time.sleep(.02)
        # Kill during durable cleanup, after a real deletion with a lost reply.
        service.kill()
        service.wait(timeout=10)
        service, _ = start([metadata, endpoint, store], 'metadata', env)
    else:
        def drop_progress():
            with sqlite3.connect(store / 'catalog.db') as db:
                state, error = db.execute("SELECT state,error FROM ice_drops WHERE operation='drop-orders'").fetchone()
                items = dict(db.execute("SELECT path,done FROM ice_drop_items WHERE operation='drop-orders'"))
                cursor = db.execute("SELECT path FROM ice_drop_progress WHERE operation='drop-orders'").fetchone()
                return state, error, items, cursor

        deadline = time.monotonic() + 10
        while True:
            state, error, items, cursor = drop_progress()
            assert state != 'done' and all(path.is_file() for path in blocked_paths)
            if items.get(c_data, 0):
                break
            assert time.monotonic() < deadline, ('PURGE starved later candidates', state, error)
            time.sleep(.05)
        assert not exists(c_data) and exists(new_head)
        stop(service)
        state, error, items, cursor = drop_progress()
        assert state == 'deleting' and 'drop object identity changed' in error
        assert items[c_data] == 1 and cursor
        assert all(items[str(path)] == 0 for path in blocked_paths)
        service, _ = start([metadata, endpoint, store], 'metadata', env)
        assert drop_progress()[0] == 'deleting' and exists(new_head)
        assert all(path.is_file() for path in blocked_paths) and not exists(c_data)
        for path in blocked_paths:
            path.with_suffix('.purge-test-backup').replace(path)
    deadline = time.monotonic() + 10
    while True:
        value = shlex.split(run([binary, 'metadata-drop-status', endpoint, 'drop-orders']))
        if value[4] == 'done':
            break
        assert time.monotonic() < deadline, ('drop did not converge', value)
        time.sleep(.05)
    assert not exists(old_head) and not exists(c_data), 'dropped committed files retained'
    if not fixture:
        assert not any(path.exists() for path in blocked_paths), 'repaired PURGE objects were not retried'
        assert drop_progress()[3] is None, 'completed PURGE still has a cursor'
    assert exists(new_head) and rpc('commit ' + c_request) == c_receipt
    if real_delete_gate:
        assert any(event['method'] == 'DELETE' and event['path'] == purge_alias
                   and event['upstream_status'] == 200 and event['delivered_status'] == 503
                   for event in fixture.access), 'purge inode DELETE reply loss was not injected'
    rpc('commit-read ' + table + ' "drop-new-reader"')
    retained = shlex.split(run([binary, 'metadata-drop', endpoint, 'local.default.gc_orders',
                               'drop-retain', new_id, new_head, 'retain']))
    assert retained[4] == 'retained' and exists(new_head)
    (root / 'drop-result.json').write_text(json.dumps({'status': 'passed', 'held_reader_survives_drop': True,
        'same_name_identity_and_location_isolated': True, 'crash_after_drop_commit_recovered': True,
        'crash_during_cleanup_recovered': bool(fixture), 'purge_delete_target': purge_alias if real_delete_gate else None,
        'old_commit_receipt_after_json_deletion': True, 'purge_rotates_past_failed_batch': not fixture,
        'retain_preserves_files': True, 'pg_binding_identity_fenced': bool(after_recreate)}, indent=2) + '\n')
    return service
