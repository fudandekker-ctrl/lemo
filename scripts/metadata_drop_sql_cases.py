"""Exercise SQL DROP through PostgreSQL, Master and the managed Iceberg service."""
import json
import sqlite3
import struct
import sys
import time
import urllib.error
import urllib.parse
import urllib.request

from grpc_transport import call, channel, message_class, method_descriptor
from pyiceberg.table import StaticTable
from test_pg_custom_scan import packet


def exercise(binary, endpoint, store, root, schema, run, object_path, query, client,
             frontend, reads_drained, new_client, faults, restart_frontend, fixture, *, case=None, prepared=False, prepare_only=False):
    table = 'local.default.gc_orders'
    relation = 'business.gc_orders'
    drop = 'DROP TABLE ' + relation + ' RESTRICT'
    quoted = '"local" "default" "gc_orders"'

    def exists(uri):
        if not fixture:
            return object_path(uri).is_file()
        path = urllib.parse.quote(urllib.parse.urlsplit(uri).path, safe='/')
        try:
            with urllib.request.urlopen(fixture.endpoint + '/webhdfs/v1' + path +
                                        '?op=GETFILESTATUS&user.name=gc-test', timeout=20) as response:
                assert response.status == 200
                return True
        except urllib.error.HTTPError as error:
            if error.code != 404:
                raise
            return False

    def catalog_rows(sql, args=()):
        with sqlite3.connect(store / 'catalog.db') as db:
            return db.execute(sql, args).fetchall()

    def wait_until(predicate, message):
        deadline = time.monotonic() + 10
        while not predicate():
            assert time.monotonic() < deadline, message
            time.sleep(.05)

    def failed(sql, code, connection=None):
        _, errors, _, _ = (connection or client).query(sql)
        assert errors and errors[0]['C'] == code, (sql, code, errors)

    def create(operation, write=False, held_ids=()):
        run([binary, 'metadata-create', endpoint, table, operation, schema])
        run([sys.executable, root.parents[1] / 'modules/frontend/postgres/runtime/pg_frontend.py', 'bind', frontend,
             '--frontend-pg-binding-schema', 'business', '--frontend-pg-binding-relation', 'gc_orders', '--frontend-pg-binding-source', 'gc_orders'])
        if write:
            query('INSERT INTO ' + relation + ' SELECT user_id,amount FROM business.input')
            reads_drained(held_ids)
        return catalog_rows("SELECT table_id,metadata FROM ice_tables WHERE name='gc_orders'")[0]

    def latest():
        return catalog_rows("SELECT operation,acknowledged FROM ice_schema_clients WHERE length(base)=0 ORDER BY rowid DESC LIMIT 1")[0]

    def wait_ack(operation):
        wait_until(lambda: catalog_rows('SELECT acknowledged FROM ice_schema_clients WHERE operation=?', (operation,)) == [(1,)],
                   ('DROP acknowledgement did not converge', operation))

    def faulted_drop(boundary):
        ddl, killer = new_client(), new_client()
        pid_rows, errors, _, _ = ddl.query('SELECT pg_backend_pid()')
        assert not errors
        pid = int(pid_rows[0][0])

        def terminate():
            result, errors, _, _ = killer.query(f'SELECT pg_terminate_backend({pid})')
            assert not errors and result == [['t']], (result, errors)

        faults['ddl_' + boundary] = terminate
        try:
            _, errors, _, _ = ddl.query(drop)
            assert errors, 'faulted DROP was acknowledged'
        except RuntimeError as error:
            assert str(error) == 'PG connection closed', error
        except (EOFError, ConnectionError, OSError, struct.error):
            pass
        finally:
            ddl.socket.close()
            killer.close()
        assert faults['ddl_' + boundary] is None, 'DROP publication gate not reached'
        return latest()[0]

    if case != 'drop_held_read_and_recreate':
        if isinstance(prepared, dict) and 'table' in prepared:
            first_id, first_head = prepared['table']
        elif prepared is True:
            first_id, first_head = catalog_rows("SELECT table_id,metadata FROM ice_tables WHERE name='gc_orders'")[0]
        else:
            first_id, first_head = create('sql-drop-first', write=True)
        if not isinstance(prepared, dict) or 'table' not in prepared:
            query('PREPARE drop_plan AS SELECT COUNT(*) FROM ' + relation)
        if isinstance(prepared, dict):
            prepared['table'] = (first_id, first_head)
        assert query('EXECUTE drop_plan') == [['3']]
        assert catalog_rows("SELECT table_id,metadata FROM ice_tables WHERE name='gc_orders'") == [(first_id, first_head)]
    if prepare_only:
        return
    if case in (None, 'drop_reject_view_dependency'):
        query('CREATE VIEW business.drop_dependency AS SELECT user_id FROM ' + relation)
        failed(drop, '2BP01')
        query('DROP VIEW business.drop_dependency')

    if case in (None, 'drop_reject_event_trigger'):
        query("CREATE FUNCTION business.drop_event() RETURNS event_trigger LANGUAGE plpgsql AS $$ BEGIN RETURN; END $$")
        query('CREATE EVENT TRIGGER drop_event ON sql_drop EXECUTE FUNCTION business.drop_event()')
        failed(drop, '0A000')
        query('DROP EVENT TRIGGER drop_event')
        query('DROP FUNCTION business.drop_event()')

    if case in (None, 'drop_reject_not_owner'):
        query('CREATE ROLE drop_denied')
        query('GRANT USAGE ON SCHEMA business TO drop_denied')
        query('SET ROLE drop_denied')
        try:
            failed(drop, '42501')
        finally:
            query('RESET ROLE')

    if case in (None, 'drop_reject_transaction'):
        query('BEGIN')
        try:
            failed(drop, '25001')
        finally:
            query('ROLLBACK')

    if case in (None, 'drop_reject_cascade', 'drop_reject_if_exists', 'drop_reject_managed_then_local', 'drop_reject_local_then_managed'):
        # An independent FDW provides a real unmanaged relation without executing
        # local user data or requiring a second storage implementation.
        query('CREATE FOREIGN DATA WRAPPER drop_control_fdw NO HANDLER')
        query('CREATE SERVER drop_control_server FOREIGN DATA WRAPPER drop_control_fdw')
        query('CREATE FOREIGN TABLE public.drop_local_control (id integer) SERVER drop_control_server')
        try:
            for case_id, sql in (
                ('drop_reject_cascade', 'DROP TABLE ' + relation + ' CASCADE'),
                ('drop_reject_if_exists', 'DROP TABLE IF EXISTS ' + relation),
                ('drop_reject_managed_then_local', 'DROP TABLE ' + relation + ', public.drop_local_control'),
                ('drop_reject_local_then_managed', 'DROP TABLE public.drop_local_control, ' + relation),
            ):
                if case not in (None, case_id):
                    continue
                rows, errors, description, _ = client.query(sql)
                assert [error['C'] for error in errors] == ['0A000'], (sql, errors)
                assert rows == [] and description is None and client.tags == [], (
                    sql, rows, description, client.tags,
                )
                assert query('EXECUTE drop_plan') == [['3']], sql
                assert query("SELECT c.relkind,pg_catalog.format_type(a.atttypid,NULL),w.fdwname "
                             "FROM pg_catalog.pg_class c JOIN pg_catalog.pg_attribute a ON a.attrelid=c.oid "
                             "JOIN pg_catalog.pg_foreign_table f ON f.ftrelid=c.oid "
                             "JOIN pg_catalog.pg_foreign_server s ON s.oid=f.ftserver "
                             "JOIN pg_catalog.pg_foreign_data_wrapper w ON w.oid=s.srvfdw "
                             "WHERE c.oid='public.drop_local_control'::pg_catalog.regclass "
                             "AND a.attname='id' AND NOT a.attisdropped") == [['f','integer','drop_control_fdw']], sql
                assert catalog_rows("SELECT table_id,metadata FROM ice_tables WHERE name='gc_orders'") == [
                    (first_id, first_head)
                ], sql
        finally:
            query('DROP FOREIGN TABLE IF EXISTS public.drop_local_control')
            query('DROP SERVER drop_control_server')
            query('DROP FOREIGN DATA WRAPPER drop_control_fdw')

    if case in (None, 'drop_suspended_portal_lock'):
        previous_drop_clients = catalog_rows(
            "SELECT operation FROM ice_schema_clients WHERE length(base)=0 ORDER BY operation")
        client.socket.sendall(packet(b'P', ('drop_stmt\0SELECT user_id FROM ' + relation + '\0').encode() + struct.pack('!H', 0)) +
                              packet(b'B', b'drop_portal\0drop_stmt\0' + struct.pack('!HHH', 0, 0, 0)) +
                              packet(b'E', b'drop_portal\0' + struct.pack('!I', 1)) + packet(b'H'))
        first, errors, _, kind = client.read_until(b's')
        assert not errors and kind == b's' and len(first) == 1, (first, errors, kind)
        other = new_client()
        try:
            assert not other.query("SET lock_timeout='100ms'")[1]
            failed(drop, '55P03', other)
        finally:
            other.close()
        client.socket.sendall(packet(b'E', b'drop_portal\0' + struct.pack('!I', 0)) + packet(b'H'))
        rest, errors, _, kind = client.read_until(b's')
        assert not errors and kind == b'C' and len(first + rest) == 3
        client.socket.sendall(packet(b'S'))
        client.read_until(b'Z')
        reads_drained()
        assert catalog_rows("SELECT operation FROM ice_schema_clients WHERE length(base)=0 ORDER BY operation") == previous_drop_clients, \
            'blocked DROP admitted a new remote operation'

    if case in (None, 'drop_abort_before_publication', 'drop_recover_after_gc'):
        aborted = faulted_drop('before')
        wait_ack(aborted)
        if case in (None, 'drop_abort_before_publication'):
            assert catalog_rows('SELECT operation FROM ice_sql_drop_aborts WHERE operation=?', (aborted,)) == [(aborted,)]
            assert catalog_rows("SELECT table_id,metadata FROM ice_tables WHERE name='gc_orders'") == [(first_id, first_head)]
            assert query('EXECUTE drop_plan') == [['3']]

    if case in (None, 'drop_recover_after_gc'):
        if case is not None:
            run([binary, 'metadata-create', endpoint, 'local.default.schema_orders', 'schema-create', schema])
        # Hold recovery until the old files have already been reclaimed, then
        # introduce a local dependency during the PG rollback window.
        faults['ddl_block_recover'] = True
        # A previously admitted ADD from a removed Master registration must not
        # block this DROP in the shared origin recovery queue.
        origin = catalog_rows("SELECT DISTINCT origin FROM ice_schema_clients")[0][0]
        other_table = catalog_rows("SELECT table_id FROM ice_tables WHERE name='schema_orders'")[0][0]
        descriptor = method_descriptor('Metadata', 'SchemaControl')
        stale = message_class(descriptor.input_type)(principal='test', source='removed-source',
            action='prepare', origin=origin, mapping='removed-mapping', operation='stale-add',
            table_id=other_table, column_name='never_added',
            table={'catalog': 'local', 'ns': 'default', 'name': 'schema_orders'})
        with channel(endpoint) as connection:
            assert call(connection, 'Metadata', 'SchemaControl', stale).items[0].state == 'prepared'

        committed = faulted_drop('after')
        assert catalog_rows('SELECT table_id FROM ice_drops WHERE operation=?', (committed,)) == [(first_id,)]
        assert not catalog_rows("SELECT table_id FROM ice_tables WHERE name='gc_orders'")
        wait_until(lambda: catalog_rows("SELECT state FROM ice_drops WHERE operation=?", (committed,)) == [('done',)],
                   'old files did not drain before PG recovery')
        assert not exists(first_head)
        query("CREATE FUNCTION business.drop_dependency() RETURNS " + relation +
              " LANGUAGE plpgsql AS $$ BEGIN RETURN NULL; END $$")
        faults['ddl_block_recover'] = False
        wait_until(lambda: any(d['operation'] == committed and d['message'] and 'depend' in d['message']
                               for d in json.loads(query('SELECT pg_catalog.lemo_ddl_status()')[0][0])),
                   'recovery skipped native RESTRICT')
        assert latest() == (committed, 0)
        faults['ddl_block_recover'] = True
        query('DROP FUNCTION business.drop_dependency()')
        query("CREATE FUNCTION business.drop_event() RETURNS event_trigger LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'unexpected DROP event trigger'; END $$")
        query('BEGIN ISOLATION LEVEL REPEATABLE READ')
        query("ALTER FOREIGN TABLE " + relation + " OPTIONS (SET source 'gc_orders')")
        trigger_owner = new_client()
        try:
            errors = trigger_owner.query("CREATE EVENT TRIGGER drop_event ON sql_drop WHEN TAG IN ('DROP FOREIGN TABLE') EXECUTE FUNCTION business.drop_event()")[1]
            assert not errors, errors
            faults['ddl_block_recover'] = False
            query('SELECT pg_catalog.lemo_recover_ddl()')
            diagnostics = json.loads(query('SELECT pg_catalog.lemo_ddl_status()')[0][0])
            assert any(d['operation'] == committed and d['message'] and 'triggers' in d['message']
                       for d in diagnostics), diagnostics
            assert query("SELECT to_regclass('business.gc_orders') IS NOT NULL") == [['t']]
            faults['ddl_block_recover'] = True
            query('ROLLBACK')
            errors = trigger_owner.query('DROP EVENT TRIGGER drop_event')[1]
            assert not errors, errors
        finally:
            trigger_owner.close()
        query('DROP FUNCTION business.drop_event()')

        query('BEGIN')
        query("ALTER FOREIGN TABLE " + relation + " OPTIONS (SET source 'gc_orders')")
        faults['ddl_block_recover'] = False
        query('SELECT pg_catalog.lemo_recover_ddl()')
        query('SELECT pg_catalog.lemo_recover_ddl()')
        assert latest() == (committed, 0), 'uncommitted local receipt acknowledged'
        diagnostics = json.loads(query('SELECT pg_catalog.lemo_ddl_status()')[0][0])
        assert any(item['operation'] == stale.operation and item['message'] for item in diagnostics)
        assert query("SELECT to_regclass('business.gc_orders') IS NULL") == [['t']]
        query('ROLLBACK')
        wait_ack(committed)
        failed('EXECUTE drop_plan', '42P01')
        with channel(endpoint) as connection:
            stale.action = 'recover'
            assert call(connection, 'Metadata', 'SchemaControl', stale).items[0].state == 'aborted'
            stale.action = 'ack'
            call(connection, 'Metadata', 'SchemaControl', stale)

    if case in (None, 'drop_held_read_and_recreate'):
        old_id, old_head = create('sql-drop-held', write=True)
        if case is not None:
            query('CREATE ROLE ddl_owner')
            query('GRANT USAGE ON SCHEMA business TO ddl_owner')
            query('PREPARE drop_plan AS SELECT COUNT(*) FROM ' + relation)
            assert query('EXECUTE drop_plan') == [['3']]
        old_table = StaticTable.from_metadata(old_head)
        old_data = [task.file.file_path for task in old_table.scan().plan_files()]
        held_request = f'begin-read {quoted} "sql-drop-held-read" 0 ' + json.dumps(old_id)
        held = run([binary, 'metadata-rpc', endpoint, held_request])
        faults['ddl_block_ack'] = True
        query("SET synchronous_commit=off")
        query('ALTER FOREIGN TABLE ' + relation + ' OWNER TO ddl_owner')
        query('SET ROLE ddl_owner')
        failed("ALTER FOREIGN TABLE " + relation + " OPTIONS (SET source 'orders')", '42501')
        query(drop)
        query('RESET ROLE')
        operation, acknowledged = latest()
        assert acknowledged == 0
        assert catalog_rows('SELECT state FROM ice_drops WHERE operation=?', (operation,)) == [('waiting_readers',)]
        assert not catalog_rows("SELECT table_id FROM ice_tables WHERE name='gc_orders'")
        assert exists(old_head) and all(exists(path) for path in old_data)
        failed('SELECT COUNT(*) FROM ' + relation, '42P01')

        new_id, new_head = create('sql-drop-recreated', write=True, held_ids=('sql-drop-held-read',))
        new_table = StaticTable.from_metadata(new_head)
        assert new_id != old_id and new_table.metadata.table_uuid != old_table.metadata.table_uuid
        assert new_table.metadata.location != old_table.metadata.location
        assert query('EXECUTE drop_plan') == [['3']]
        assert run([binary, 'metadata-rpc', endpoint, held_request]) == held
        assert len(old_table.scan().to_arrow()) == 3
        run([binary, 'metadata-rpc', endpoint, f'commit-read {quoted} "sql-drop-held-read"'])
        wait_until(lambda: catalog_rows('SELECT state FROM ice_drops WHERE operation=?', (operation,)) == [('done',)],
                   'SQL DROP GC did not finish')
        assert not exists(old_head) and not any(exists(path) for path in old_data)
        assert exists(new_head) and len(new_table.scan().to_arrow()) == 3
        restart_frontend('crash')
        faults['ddl_block_ack'] = False
        client = restart_frontend('start')
        wait_ack(operation)
        assert query('SELECT COUNT(*) FROM ' + relation) == [['3']]
        assert catalog_rows("SELECT table_id,metadata FROM ice_tables WHERE name='gc_orders'") == [(new_id, new_head)]

    if case in (None, 'drop_recover_after_mapping_replacement'):
        if case is not None:
            new_id = first_id
        # Lose the PG transaction after publication, then replace its still
        # visible mapping before recovery can acquire it.
        faults['ddl_block_recover'] = True
        replaced = faulted_drop('after')
        query('DROP FOREIGN TABLE ' + relation)
        final_id, final_head = create('sql-drop-replace-before-recovery')
        faults['ddl_block_recover'] = False
        wait_ack(replaced)
        assert query('SELECT COUNT(*) FROM ' + relation) == [['0']]
        assert catalog_rows("SELECT table_id,metadata FROM ice_tables WHERE name='gc_orders'") == [(final_id, final_head)]
        assert final_id != new_id
        diagnostics = json.loads(query('SELECT pg_catalog.lemo_ddl_status()')[0][0])
        assert any(item['operation'] == replaced and item['outcome'] == 'mapping_removed' for item in diagnostics)
        reads_drained()

    if case is not None:
        return

    (root / 'sql-drop-result.json').write_text(json.dumps({
        'status': 'passed', 'restrict_and_portal_lock': True, 'unpublished_aborted': True,
        'published_recovery_after_gc': True, 'recovery_respects_dependencies': True,
        'held_read_and_same_name_rebuild': True, 'pg_plan_invalidation': True,
        'durable_local_receipt_replayed_after_pg_restart': True,
        'replacement_before_recovery_isolated': True, 'manual_recovery_rollback_isolated': True,
        'stale_schema_operation_isolated': True
    }, indent=2) + '\n')
