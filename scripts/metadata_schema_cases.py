"""Nullable-column evolution through native metadata transactions and real PG/Workers."""
from iceberg_ddl_admission_cases import ADD_COLUMN_ADMISSION_CASES
from collections import Counter
from datetime import date
from decimal import Decimal
import json
import hashlib
from http.client import HTTPConnection
import urllib.parse
import pyarrow as pa
import pyarrow.parquet as pq
import shlex
import sqlite3
import struct
import subprocess
import sys
from threading import Event
import time
from pyiceberg.table import StaticTable
from test_pg_custom_scan import packet


def check_optional_column_values(query, client, location, reads_drained, root):
    """Check SQL and Iceberg null semantics across two generations of files."""
    query("INSERT INTO business.orders SELECT user_id,amount,'before'::text FROM business.input")
    assert client.tags == ['INSERT 0 3'], client.tags
    before = StaticTable.from_metadata(location())
    query('ALTER TABLE business.orders ADD COLUMN note text NULL')
    assert client.tags == ['ALTER TABLE'], client.tags
    evolved = StaticTable.from_metadata(location())
    assert evolved.current_snapshot().snapshot_id == before.current_snapshot().snapshot_id
    assert evolved.schema().fields[:-1] == before.schema().fields
    note = evolved.schema().fields[-1]
    assert note.name == 'note' and not note.required
    assert query('SELECT COUNT(*),COUNT(note) FROM business.orders') == [['3', '0']]

    query("INSERT INTO business.orders SELECT user_id,amount,'after'::text,"
          "CASE WHEN user_id=1 THEN ''::text WHEN user_id=2 THEN 'value'::text ELSE NULL::text END "
          "FROM business.input")
    assert client.tags == ['INSERT 0 3'], client.tags
    expected = Counter([
        (1, 'before', None), (2, 'before', None), (None, 'before', None),
        (1, 'after', ''), (2, 'after', 'value'), (None, 'after', None),
    ])
    sql = Counter((None if key is None else int(key), generation, value)
                  for key, generation, value in query('SELECT user_id,empty_note,note FROM business.orders'))
    assert sql == expected, sql
    rows = StaticTable.from_metadata(location()).scan().to_arrow().to_pylist()
    actual = Counter((row['user_id'], row['empty_note'], row['note']) for row in rows)
    assert actual == expected, actual
    reads_drained()
    (root / 'schema-result.json').write_text(json.dumps({
        'status': 'passed', 'existing_fields_preserved': True, 'snapshot_preserved_on_add': True,
        'old_rows_read_as_null': True, 'null_and_empty_text_distinct': True,
    }, indent=2) + '\n')


def check_add_column_admission(case, store, query, client, head):
    sql_after = head()
    for case_id, ddl, state in ADD_COLUMN_ADMISSION_CASES:
        if case not in (None, case_id):
            continue
        rows, errors, description, _ = client.query('ALTER TABLE business.schema_orders ' + ddl)
        assert errors and errors[0]['C'] == state, (ddl, errors)
        assert not rows and description is None and client.tags == [], (ddl, rows, description, client.tags)
        assert head() == sql_after, ddl
    # Inspect the same plain BIGINT column contract directly: information_schema
    # invokes non-pg_catalog helpers outside the current local execution guard.
    assert query("SELECT a.attname,CASE WHEN a.attnotnull THEN 'NO' ELSE 'YES' END,"
                 "pg_catalog.format_type(a.atttypid,NULL),pg_catalog.pg_get_expr(d.adbin,d.adrelid) "
                 "FROM pg_catalog.pg_attribute a LEFT JOIN pg_catalog.pg_attrdef d "
                 "ON d.adrelid=a.attrelid AND d.adnum=a.attnum "
                 "WHERE a.attrelid='business.schema_orders'::pg_catalog.regclass "
                 "AND a.attnum>0 AND NOT a.attisdropped "
                 "AND a.attname IN ('extra','forbidden','another')") == [['extra', 'YES', 'bigint', None]]
    if case in (None, 'add_column_missing_table'):
        missing = 'ALTER TABLE business.missing_schema_orders ADD COLUMN extra bigint'
        rows, errors, description, _ = client.query(missing)
        assert [error['C'] for error in errors] == ['42P01'], (missing, errors)
        assert not rows and description is None and client.tags == [], (missing, rows, description, client.tags)
        assert head() == sql_after
    if case in (None, 'add_column_if_exists_missing_table'):
        sql = 'ALTER TABLE IF EXISTS business.missing_schema_orders ADD COLUMN extra bigint'
        for attempt in range(2):
            rows, errors, description, _ = client.query(sql)
            assert not errors and rows == [] and description is None, (attempt, rows, errors, description)
            assert client.tags == ['ALTER TABLE'], (attempt, client.tags)
            assert query("SELECT to_regclass('business.missing_schema_orders') IS NULL") == [['t']], attempt
            with sqlite3.connect(store / 'catalog.db') as db:
                assert db.execute("SELECT name FROM ice_tables WHERE name='missing_schema_orders'").fetchall() == [], attempt
            assert head() == sql_after, attempt
    if case in (None, 'add_column_reject_transaction'):
        query('BEGIN')
        try:
            _, errors, _, _ = client.query('ALTER TABLE business.schema_orders ADD COLUMN transactional bigint')
            assert errors and errors[0]['C'] == '25001', errors
        finally:
            query('ROLLBACK')


def check_add_column_session(case, store, query, client, head, new_client):
    if case in (None, 'add_column_reject_reader', 'add_column_suspended_portal_lock'):
        with sqlite3.connect(store / 'catalog.db') as db:
            admitted = db.execute('SELECT count(*) FROM ice_schema_clients').fetchone()[0]
    if case in (None, 'add_column_reject_reader'):
        query('CREATE ROLE ddl_reader')
        query('GRANT USAGE ON SCHEMA business TO ddl_reader')
        query('GRANT SELECT ON business.schema_orders TO ddl_reader')
        query('SET ROLE ddl_reader')
        _, errors, _, _ = client.query('ALTER TABLE business.schema_orders ADD COLUMN unauthorized bigint')
        assert errors and errors[0]['C'] == '42501', errors
        query('RESET ROLE')
        with sqlite3.connect(store / 'catalog.db') as db:
            assert db.execute('SELECT count(*) FROM ice_schema_clients').fetchone()[0] == admitted
    if case in (None, 'add_column_suspended_portal_lock'):
        # PostgreSQL relation locks remain authoritative for its local mappings.
        client.socket.sendall(packet(b'P', b'lock_stmt\0SELECT user_id FROM business.schema_orders\0' + struct.pack('!H', 0)) +
                              packet(b'B', b'lock_portal\0lock_stmt\0' + struct.pack('!HHH', 0, 0, 0)) +
                              packet(b'E', b'lock_portal\0' + struct.pack('!I', 1)) + packet(b'H'))
        first, errors, _, kind = client.read_until(b's');assert not errors and kind == b's' and len(first) == 1
        blocked = new_client()
        try:
            _, errors, _, _ = blocked.query("SET lock_timeout='100ms'");assert not errors
            _, errors, _, _ = blocked.query('ALTER TABLE business.schema_orders ADD COLUMN locked_column bigint')
            assert errors and errors[0]['C'] == '55P03', errors
            with sqlite3.connect(store / 'catalog.db') as db:
                assert db.execute('SELECT count(*) FROM ice_schema_clients').fetchone()[0] == admitted
        finally:
            blocked.close()
        client.socket.sendall(packet(b'E', b'lock_portal\0' + struct.pack('!I', 0)) + packet(b'H'))
        rest, errors, _, kind = client.read_until(b's');assert not errors and kind == b'C' and len(first + rest) == 6
        client.socket.sendall(packet(b'S'));client.read_until(b'Z')
    if case in (None, 'add_column_owner_search_path'):
        query('CREATE ROLE ddl_owner')
        query('GRANT USAGE ON SCHEMA business TO ddl_owner')
        query('ALTER FOREIGN TABLE business.schema_orders OWNER TO ddl_owner')
        query("CREATE FUNCTION public.ddl_equal_trap(text,text) RETURNS boolean LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'untrusted DDL lookup executed'; END $$")
        query('CREATE OPERATOR public.= (LEFTARG=text, RIGHTARG=text, FUNCTION=public.ddl_equal_trap)')
        query('SET ROLE ddl_owner')
        query('SET search_path=public,pg_catalog')
        query('ALTER TABLE business.schema_orders ADD COLUMN owner_column bigint')
        assert query('SHOW search_path') == [['public, pg_catalog']]
        assert query('SELECT current_user') == [['ddl_owner']]
        query('RESET ROLE');query('RESET search_path')
    if case in (None, 'add_column_prepared_plan_invalidation'):
        query('PREPARE schema_sql_explicit AS SELECT user_id FROM business.schema_orders')
        query('PREPARE schema_sql_star AS SELECT * FROM business.schema_orders')
        sql_before = head()
        add_extra = 'ALTER TABLE IF EXISTS business.schema_orders ADD COLUMN extra bigint NULL'
        rows, errors, description, _ = client.query(add_extra)
        assert not errors and rows == [] and description is None, (add_extra, rows, errors, description)
        assert client.tags == ['ALTER TABLE'], (add_extra, client.tags)
        assert head() != sql_before
        assert query('SELECT COUNT(*),COUNT(extra) FROM business.schema_orders') == [['6', '0']]
        assert len(query('EXECUTE schema_sql_explicit')) == 6
        rows, errors, description, _ = client.query('EXECUTE schema_sql_star')
        assert [error['C'] for error in errors] == ['0A000'], errors
        assert 'cached plan must not change result type' in errors[0]['M'], errors
        assert rows == [] and description is None and client.tags == [], (rows, description, client.tags)
        query('DEALLOCATE schema_sql_star')
        query('PREPARE schema_sql_star AS SELECT * FROM business.schema_orders')
        try:
            rows, errors, description, _ = client.query('EXECUTE schema_sql_star')
            assert not errors and len(rows) == 6 and all(row[-1] is None for row in rows), (rows, errors)
            assert client.tags == ['SELECT 6'], client.tags
            _, errors, direct_description, _ = client.query('SELECT * FROM business.schema_orders LIMIT 0')
            assert not errors and description and description == direct_description, (
                errors, description, direct_description
            )
        finally:
            query('DEALLOCATE schema_sql_star')
            query('DEALLOCATE schema_sql_explicit')


def check_add_column_recovery(case, store, query, client, head, new_client, faults, restart_frontend):
    # Kill a dedicated PG backend at both remote publication boundaries. The
    # ordinary client remains available to observe automatic recovery.
    for case_id, boundary in (('add_column_abort_before_publication', 'before'), ('add_column_recover_after_publication', 'after')):
        if case not in (None, case_id):
            continue
        ddl = new_client();killer = new_client()
        pid_rows, errors, _, _ = ddl.query('SELECT pg_backend_pid()');assert not errors
        pid = int(pid_rows[0][0])
        def terminate():
            rows, errors, _, _ = killer.query('SELECT pg_terminate_backend(' + str(pid) + ')')
            assert not errors and rows == [['t']], (rows, errors)
        faults['ddl_' + boundary] = terminate
        original = head()
        name = 'recover_' + boundary
        try:
            _, errors, _, _ = ddl.query('ALTER TABLE business.schema_orders ADD COLUMN ' + name + ' bigint')
            assert errors, 'faulted DDL was acknowledged'
        except RuntimeError as error:
            assert str(error) == 'PG connection closed', error
        except (EOFError, ConnectionError, OSError, struct.error):
            pass
        finally:
            ddl.socket.close();killer.close()
        assert faults['ddl_' + boundary] is None, 'DDL publication fault not reached'
        assert (head() == original) == (boundary == 'before'), boundary
        deadline = time.monotonic() + 10
        while True:
            with sqlite3.connect(store / 'catalog.db') as db:
                pending = db.execute("SELECT count(*) FROM ice_schema_clients WHERE acknowledged=0").fetchone()[0]
            if pending == 0: break
            assert time.monotonic() < deadline, ('SQL DDL recovery did not converge', boundary, pending)
            time.sleep(.05)
        if boundary == 'after':
            assert query('SELECT COUNT(*),COUNT(' + name + ') FROM business.schema_orders') == [['6', '0']]
        else:
            _, errors, _, _ = client.query('SELECT ' + name + ' FROM business.schema_orders')
            assert errors and errors[0]['C'] == '42703', errors

    def drained_ddl():
        deadline = time.monotonic() + 10
        while True:
            with sqlite3.connect(store / 'catalog.db') as db:
                pending = db.execute("SELECT count(*) FROM ice_schema_clients WHERE acknowledged=0").fetchone()[0]
            if not pending: return
            assert time.monotonic() < deadline, ('restarted DDL recovery did not converge', pending)
            time.sleep(.05)
    if case in (None, 'add_column_recover_after_frontend_restart'):
        # Restart the full PG instance with the remote commit durable and its
        # local catalog transaction still uncommitted.
        ddl = new_client()
        frontend_stopped = Event()

        def stop_before_restart():
            restart_frontend('stop')
            frontend_stopped.set()

        faults['ddl_after'] = stop_before_restart
        original = head()
        try:
            _, errors, _, _ = ddl.query('ALTER TABLE business.schema_orders ADD COLUMN restart_column bigint')
            assert errors, 'stopped frontend acknowledged DDL'
        except RuntimeError as error:
            assert str(error) == 'PG connection closed', error
        except (EOFError, ConnectionError, OSError, struct.error):
            pass
        finally:
            ddl.socket.close()
        assert faults['ddl_after'] is None and head() != original
        assert frontend_stopped.wait(10), 'frontend did not finish stopping before restart'
        client = restart_frontend('start')
        drained_ddl()
        assert query('SELECT COUNT(*),COUNT(restart_column) FROM business.schema_orders') == [['6', '0']]
    if case in (None, 'add_column_replay_receipt_after_restart'):
        # This time PG commits too, but no application acknowledgement reaches the
        # metadata service. Restart must consume the local receipt, not add again.
        faults['ddl_block_ack'] = True
        query('ALTER TABLE business.schema_orders ADD COLUMN acknowledged_column bigint')
        committed_head = head()
        restart_frontend('stop')
        faults['ddl_block_ack'] = False
        client = restart_frontend('start')
        drained_ddl()
        assert head() == committed_head
        assert query('SELECT COUNT(*),COUNT(acknowledged_column) FROM business.schema_orders') == [['6', '0']]
    return client


def prepare_add_column_environment(binary, endpoint, store, root, schema, run, query, frontend, reads_drained,
                                   *, operation="schema-create"):
    table = 'local.default.schema_orders'
    quoted = '"local" "default" "schema_orders"'
    run([binary, 'metadata-create', endpoint, table, operation, schema])
    run([sys.executable, root.parents[1] / 'modules/frontend/postgres/runtime/pg_frontend.py', 'bind', frontend,
         '--frontend-pg-binding-schema', 'business', '--frontend-pg-binding-relation', 'schema_orders', '--frontend-pg-binding-source', 'schema_orders'])
    query('INSERT INTO business.schema_orders SELECT user_id,amount FROM business.input')
    query('PREPARE schema_prepared AS SELECT COUNT(*) FROM business.schema_orders')
    reads_drained()

    def head():
        with sqlite3.connect(store / 'catalog.db') as db:
            return db.execute("SELECT metadata FROM ice_tables WHERE name='schema_orders'").fetchone()[0]
    return head


def exercise(binary, metadata, endpoint, store, root, schema, env, service, start, run,
             object_path, query, client, frontend, reads_drained, new_client, faults, restart_frontend, enable_sql=True, *, case=None, admission_runner=None):
    table = 'local.default.schema_orders'
    quoted = '"local" "default" "schema_orders"'
    head = prepare_add_column_environment(binary, endpoint, store, root, schema, run, query, frontend, reads_drained)
    if case in ('add_column_reject_reader', 'add_column_suspended_portal_lock', 'add_column_owner_search_path', 'add_column_prepared_plan_invalidation'):
        if case in ('add_column_suspended_portal_lock', 'add_column_prepared_plan_invalidation'):
            query('INSERT INTO business.schema_orders SELECT user_id,amount FROM business.input')
            reads_drained()
        check_add_column_session(case, store, query, client, head, new_client)
        return service

    if case in ('add_column_abort_before_publication', 'add_column_recover_after_publication', 'add_column_recover_after_frontend_restart', 'add_column_replay_receipt_after_restart'):
        query('INSERT INTO business.schema_orders SELECT user_id,amount FROM business.input')
        reads_drained()
        check_add_column_recovery(case, store, query, client, head, new_client, faults, restart_frontend)
        return service

    if case and case.startswith('add_column_'):
        query('ALTER TABLE IF EXISTS business.schema_orders ADD COLUMN extra bigint NULL')
        if admission_runner is None:
            check_add_column_admission(case, store, query, client, head)
        else:
            baseline = head()
            def check(selected):
                assert head() == baseline, "shared admission fixture metadata changed"
                check_add_column_admission(selected, store, query, client, head)
                assert head() == baseline, "shared admission fixture metadata changed"
            admission_runner(check)
        return service

    before = head()
    old = json.loads(object_path(before).read_text())
    info = shlex.split(run([binary, 'metadata-describe', endpoint, table]))
    column = root / 'nullable-column.txt'
    column.write_text('1 1 "note" 3 0 0 1\n')
    args = [binary, 'metadata-add-column', endpoint, table, 'schema-add', info[3], before,
            str(old['current-schema-id']), column]
    old_request = quoted + ' ' + ' '.join(json.dumps(v) for v in
        ('schema-old-write', 'schema-old-query', info[3], before)) + ' 0 ' + str(old['current-schema-id']) + ' ' + ' '.join([info[11]] + [json.dumps(v) if (i % 6) == 1 else v for i, v in enumerate(info[12:])])
    run([binary, 'metadata-rpc', endpoint, 'begin ' + old_request])
    # Seal a real old-Schema candidate before DDL; commit must conflict without
    # silently rebasing it or substituting a new NULL column.
    values = pq.read_table(root / 'source.parquet')
    fields = next(s for s in old['schemas'] if s['schema-id'] == old['current-schema-id'])['fields']
    physical = pa.schema([field.with_metadata({b'PARQUET:field_id': str(fields[i]['id']).encode()})
                          for i, field in enumerate(values.schema)])
    candidate_file = root / 'schema-old-candidate.parquet'
    pq.write_table(pa.Table.from_arrays(values.columns, schema=physical), candidate_file)
    candidate = str(candidate_file)
    if before.startswith('hdfs://'):
        candidate = old['location'] + '/data/schema-old-write/stage-0-task-0-attempt-0.parquet'
        target = urllib.parse.urlsplit(env['LEMO_STORAGE_HDFS_WEB_ENDPOINT'])
        conn = HTTPConnection(target.hostname, target.port, timeout=20)
        conn.request('PUT', '/webhdfs/v1' + urllib.parse.urlsplit(candidate).path + '?op=CREATE&overwrite=false&user.name=schema-test')
        reply = conn.getresponse();redirect = reply.getheader('Location');reply.read();assert reply.status == 307 and redirect
        conn.close();target = urllib.parse.urlsplit(redirect);conn = HTTPConnection(target.hostname, target.port, timeout=20)
        conn.request('PUT', target.path + '?' + target.query, body=candidate_file.read_bytes())
        reply = conn.getresponse();reply.read();assert reply.status == 201;conn.close()
    descriptor = '1 "schema-old-query" 0 0 0 ' + json.dumps(candidate) + ' 3 ' + str(candidate_file.stat().st_size) + ' "' + hashlib.sha256(candidate_file.read_bytes()).hexdigest() + '"'
    run([binary, 'metadata-rpc', endpoint, 'seal ' + old_request + ' ' + descriptor])
    held = shlex.split(run([binary, 'metadata-rpc', endpoint, 'begin-read ' + quoted + ' "schema-held" 0']))

    # Suspend an already executing Portal while a different process publishes the Schema.
    client.socket.sendall(packet(b'P', b'schema_portal_stmt\0SELECT user_id,amount FROM business.schema_orders\0' + struct.pack('!H', 0)) +
                          packet(b'B', b'schema_portal\0schema_portal_stmt\0' + struct.pack('!HHH', 0, 0, 0)) +
                          packet(b'E', b'schema_portal\0' + struct.pack('!I', 1)) + packet(b'H'))
    first, errors, _, kind = client.read_until(b's')
    assert not errors and kind == b's' and len(first) == 1, (first, errors, kind)
    service.terminate(); service.wait(timeout=10)
    for boundary in ('before', 'after'):
        fault, peer = start([metadata.parent / 'metadata_fault_worker', store.parent, boundary], 'metadata', env)
        result = subprocess.run(list(map(str, [*args[:2], peer, *args[3:]])), capture_output=True, timeout=40)
        assert result.returncode and fault.wait(timeout=10) == 74, ('Schema crash gate not reached', boundary, result.stderr)
        assert (head() == before) == (boundary == 'before'), ('non-atomic Schema publication', boundary)
    service, _ = start([metadata, endpoint, store], 'metadata', env)
    receipt = run(args)
    after = head()
    current = json.loads(object_path(after).read_text())
    assert current['current-schema-id'] != old['current-schema-id']
    assert current['current-snapshot-id'] == old['current-snapshot-id'], 'Schema update created a snapshot'
    assert current['last-column-id'] > old['last-column-id']
    assert len(current['schemas']) == len(old['schemas']) + 1
    assert [f.name for f in StaticTable.from_metadata(before).schema().fields] == ['user_id', 'amount']
    assert [f.name for f in StaticTable.from_metadata(after).schema().fields] == ['user_id', 'amount', 'note']
    assert all(row['note'] is None for row in StaticTable.from_metadata(after).scan().to_arrow().to_pylist())
    client.socket.sendall(packet(b'E', b'schema_portal\0' + struct.pack('!I', 0)) + packet(b'H'))
    rest, errors, _, kind = client.read_until(b's')
    assert not errors and kind == b'C' and len(first + rest) == 3, (rest, errors, kind)
    client.socket.sendall(packet(b'S')); client.read_until(b'Z')
    for sql in ('EXECUTE schema_prepared', 'SELECT COUNT(*) FROM business.schema_orders'):
        _, errors, _, _ = client.query(sql)
        assert errors, ('stale PG mapping silently followed new Schema', sql)
    conflict = subprocess.run(list(map(str, [binary, 'metadata-rpc', endpoint, 'begin ' + old_request])), capture_output=True, timeout=40)
    assert conflict.returncode and b'concurrent schema change' in conflict.stderr.lower(), conflict.stderr
    conflict = subprocess.run(list(map(str, [binary, 'metadata-rpc', endpoint, 'commit ' + old_request])), capture_output=True, timeout=40)
    assert conflict.returncode and b'concurrent schema change' in conflict.stderr.lower(), conflict.stderr
    run([binary, 'metadata-rpc', endpoint, 'abort ' + old_request])
    historical = shlex.split(run([binary, 'metadata-rpc', endpoint,
                                  'begin-read ' + quoted + ' "schema-historical" ' + held[8]]))
    assert historical[5] == before and historical[7] == str(old['current-schema-id'])
    query('ALTER FOREIGN TABLE business.schema_orders ADD COLUMN note text')
    query('DEALLOCATE schema_prepared')
    assert query('SELECT COUNT(*),COUNT(note) FROM business.schema_orders') == [['3', '0']]
    assert query('SELECT COUNT(*) FROM business.schema_orders WHERE note IS NULL') == [['3']]
    query("INSERT INTO business.schema_orders SELECT user_id,amount,'fresh'::text FROM business.input")
    assert query('SELECT COUNT(*),COUNT(note) FROM business.schema_orders') == [['6', '3']]
    assert query("SELECT COUNT(*) FROM business.schema_orders WHERE note='fresh'") == [['3']]
    latest = head()
    assert run(args) == receipt and head() == latest, 'Schema receipt replay changed head'
    for read in ('schema-held', 'schema-historical'):
        run([binary, 'metadata-rpc', endpoint, 'commit-read ' + quoted + ' ' + json.dumps(read)])
    reads_drained()
    # Expiration must preserve the metadata revision's current Schema, even when
    # the retained snapshot was originally written under the old Schema.
    run([binary, 'metadata-rpc', endpoint,
         'expire ' + quoted + ' "schema-expire" ' + json.dumps(latest) + ' 2000000000000 1 2'])
    deadline = time.monotonic() + 10
    while shlex.split(run([binary, 'metadata-rpc', endpoint, 'maintenance-status ' + quoted + ' "schema-expire"']))[0] != 'done':
        assert time.monotonic() < deadline, 'Schema expiration failed to converge'
        time.sleep(.05)
    assert query('SELECT COUNT(*),COUNT(note) FROM business.schema_orders') == [['6', '3']]
    assert run(args) == receipt
    if not enable_sql:
        (root / 'schema-result.json').write_text(json.dumps({'status': 'passed', 'field_ids': True,
            'historical_schema': True, 'running_portal_fixed': True, 'stale_pg_mapping_rejected': True,
            'old_writer_conflict': True, 'new_worker_write': True, 'crash_before_and_after_cas': True,
            'receipt_replay': True, 'expiration_keeps_current_schema': True}, indent=2) + '\n')
        return service
    check_add_column_session(case, store, query, client, head, new_client)
    check_add_column_admission(case, store, query, client, head)
    client = check_add_column_recovery(case, store, query, client, head, new_client, faults, restart_frontend)
    def drained_ddl():
        deadline = time.monotonic() + 10
        while True:
            with sqlite3.connect(store / 'catalog.db') as db:
                pending = db.execute("SELECT count(*) FROM ice_schema_clients WHERE acknowledged=0").fetchone()[0]
            if not pending: return
            assert time.monotonic() < deadline, ('restarted DDL recovery did not converge', pending)
            time.sleep(.05)
    # A removed mapping must not let an old operation target a new same-name
    # PG relation, even when both mappings refer to the same business table.
    faults['ddl_block_recover'] = True
    ddl = new_client();killer = new_client()
    rows, errors, _, _ = ddl.query('SELECT pg_backend_pid()');assert not errors
    pid = int(rows[0][0])
    def terminate_replaced():
        rows, errors, _, _ = killer.query('SELECT pg_terminate_backend(' + str(pid) + ')')
        assert not errors and rows == [['t']]
    faults['ddl_after'] = terminate_replaced
    try:
        _, errors, _, _ = ddl.query('ALTER TABLE business.schema_orders ADD COLUMN replaced_column bigint')
        assert errors
    except RuntimeError as error:
        assert str(error) == 'PG connection closed', error
    except (EOFError, ConnectionError, OSError, struct.error):
        pass
    finally:
        ddl.socket.close();killer.close()
    assert faults['ddl_after'] is None
    with sqlite3.connect(store / 'catalog.db') as db:
        pending = db.execute('SELECT operation,mapping FROM ice_schema_clients WHERE acknowledged=0').fetchall()
    assert len(pending) == 1, pending
    old_operation, old_mapping = pending[0]
    # Add inheritance after the remote commit but before recovery. Both normal
    # execution and recovery must retain the single-table boundary.
    run([sys.executable, root.parents[1] / 'modules/frontend/postgres/runtime/pg_frontend.py', 'bind', frontend,
         '--frontend-pg-binding-schema', 'business', '--frontend-pg-binding-relation', 'ddl_child', '--frontend-pg-binding-source', 'schema_orders'])
    query('ALTER FOREIGN TABLE business.ddl_child INHERIT business.schema_orders')
    inherited_head = head()
    with sqlite3.connect(store / 'catalog.db') as db:
        admitted = db.execute('SELECT count(*) FROM ice_schema_clients').fetchone()[0]
    for target in ('schema_orders', 'ddl_child'):
        _, errors, _, _ = client.query('ALTER TABLE business.' + target + ' ADD COLUMN inherited_forbidden bigint')
        assert errors and errors[0]['C'] == '0A000', errors
    assert head() == inherited_head
    with sqlite3.connect(store / 'catalog.db') as db:
        assert db.execute('SELECT count(*) FROM ice_schema_clients').fetchone()[0] == admitted
    faults['ddl_block_recover'] = False
    deadline = time.monotonic() + 10
    while True:
        diagnostics = json.loads(query('SELECT pg_catalog.lemo_ddl_status()')[0][0])
        if any(d['operation'] == old_operation and d['message'] and 'without inheritance' in d['message'] for d in diagnostics): break
        assert time.monotonic() < deadline, ('inheritance recovery was not rejected', diagnostics)
        time.sleep(.05)
    faults['ddl_block_recover'] = True
    query('ALTER FOREIGN TABLE business.ddl_child NO INHERIT business.schema_orders')
    query('DROP FOREIGN TABLE business.ddl_child')
    query('DROP FOREIGN TABLE business.schema_orders')
    run([sys.executable, root.parents[1] / 'modules/frontend/postgres/runtime/pg_frontend.py', 'bind', frontend,
         '--frontend-pg-binding-schema', 'business', '--frontend-pg-binding-relation', 'schema_orders', '--frontend-pg-binding-source', 'schema_orders'])
    faults['ddl_block_recover'] = False
    deadline = time.monotonic() + 10
    while True:
        diagnostics = json.loads(query('SELECT pg_catalog.lemo_ddl_status()')[0][0])
        if any(d['operation'] == old_operation and d['mapping'] == old_mapping and d['message'] and 'removed' in d['message'] for d in diagnostics): break
        assert time.monotonic() < deadline, ('mapping replacement was not diagnosed', diagnostics)
        time.sleep(.05)
    # The blocked old identity must not prevent a new operation from completing.
    query('ALTER TABLE business.schema_orders ADD COLUMN replacement_new bigint')
    deadline = time.monotonic() + 10
    while True:
        with sqlite3.connect(store / 'catalog.db') as db:
            pending = db.execute('SELECT operation FROM ice_schema_clients WHERE acknowledged=0').fetchall()
        if not pending: break
        assert time.monotonic() < deadline, ('old mapping blocked independent recovery', pending)
        time.sleep(.05)
    assert query('SELECT COUNT(*),COUNT(replacement_new) FROM business.schema_orders') == [['6', '0']]
    assert query('SELECT COUNT(*) FROM business.schema_orders WHERE replacement_new = 1::bigint') == [['0']]
    diagnostics = json.loads(query('SELECT pg_catalog.lemo_ddl_status()')[0][0])
    assert any(d['operation'] == old_operation and d['outcome'] == 'mapping_removed' for d in diagnostics)
    for name, kind in (('flag', 'boolean'), ('day_value', 'date'), ('exact_value', 'numeric(38,6)'),
                       ('int_value', 'integer'), ('text_value', 'text')):
        query('ALTER TABLE business.schema_orders ADD COLUMN ' + name + ' ' + kind)
    assert query('SELECT COUNT(*),COUNT(flag),COUNT(day_value),COUNT(exact_value),COUNT(int_value),COUNT(text_value) FROM business.schema_orders') == [['6', '0', '0', '0', '0', '0']]
    current_schema = StaticTable.from_metadata(head()).schema()
    expressions = []
    for field in current_schema.fields:
        if field.name in ('user_id', 'amount'): value = field.name
        elif field.name in ('note', 'text_value'): value = "'sql-written'::text"
        elif field.name == 'flag': value = 'true'
        elif field.name == 'day_value': value = "'2026-11-11'::date"
        elif field.name == 'exact_value': value = '12345678901234567890123456789012.123456::numeric(38,6)'
        elif field.name == 'int_value': value = '7::integer'
        else: value = 'NULL::bigint'
        expressions.append(value)
    assert query('INSERT INTO business.schema_orders SELECT ' + ','.join(expressions) + ' FROM business.input') == []
    assert client.tags == ['INSERT 0 3'], client.tags
    assert query('SELECT COUNT(*),COUNT(flag),COUNT(exact_value) FROM business.schema_orders') == [['9', '3', '3']]
    oracle_rows = StaticTable.from_metadata(head()).scan().to_arrow().to_pylist()
    added_columns = ('flag', 'day_value', 'exact_value', 'int_value', 'text_value')
    projection = ','.join(added_columns)
    sql_rows, errors, description, _ = client.query(f'SELECT {projection} FROM business.schema_orders')
    assert not errors and description, errors
    assert struct.unpack_from('!H', description)[0] == len(added_columns), description
    offset = 2
    for name, oid in zip(added_columns, (16, 1082, 1700, 23, 25)):
        end = description.index(b'\0', offset)
        assert description[offset:end].decode() == name, (name, description)
        assert struct.unpack_from('!I', description, end + 7)[0] == oid, (name, description)
        if oid == 1700:
            assert struct.unpack_from('!i', description, end + 13)[0] == (38 << 16) + 6 + 4, description
        offset = end + 19
    sql_values = Counter(
        (flag, day_value, None if exact_value is None else Decimal(exact_value), int_value, text_value)
        for flag, day_value, exact_value, int_value, text_value in sql_rows
    )
    assert sql_values == Counter({
        (None, None, None, None, None): 6,
        ('t', '2026-11-11', Decimal('12345678901234567890123456789012.123456'), '7', 'sql-written'): 3,
    }), sql_rows
    actual = Counter(tuple(row[name] for name in added_columns) for row in oracle_rows)
    expected = Counter({
        (None, None, None, None, None): 6,
        (True, date(2026, 11, 11), Decimal('12345678901234567890123456789012.123456'), 7, 'sql-written'): 3,
    })
    assert actual == expected, actual
    reads_drained()
    (root / 'schema-result.json').write_text(json.dumps({
        'status': 'passed', 'field_ids': True, 'historical_schema': True,
        'running_portal_fixed': True, 'stale_pg_mapping_rejected': True,
        'old_writer_conflict': True, 'new_worker_write': True,
        'crash_before_and_after_cas': True, 'receipt_replay': True,
        'expiration_keeps_current_schema': True, 'sql_ddl_mapping_and_plan_invalidation': True, 'sql_backend_crash_recovery': True, 'sql_postmaster_crash_recovery': True, 'sql_local_commit_receipt_replay': True, 'sql_mapping_generation_fenced': True, 'sql_retired_mapping_terminal': True, 'sql_inheritance_refused_before_prepare_and_recovery': True, 'sql_scalar_types_and_new_schema_write': True, 'sql_owner_control_scope_isolated': True}, indent=2) + '\n')
    return service
