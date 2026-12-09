"""CREATE and discovery through the regular PG, Master and Iceberg endpoints."""
from concurrent.futures import ThreadPoolExecutor
import json
import sqlite3
import struct
import time

from pyiceberg.table import StaticTable
import grpc
from grpc_transport import call, channel, message_class, method_descriptor
from rpc_fixture import Tokens, schema as parse_schema


def exercise(binary, endpoint, store, root, schema, run, query, client, new_client, faults,
             restart_pg, restart_metadata, restart_master, reads_drained):
    def rows(sql, args=()):
        with sqlite3.connect(store / 'catalog.db') as db:
            return db.execute(sql, args).fetchall()

    def wait_for(predicate, context):
        deadline = time.monotonic() + 10
        while not predicate():
            assert time.monotonic() < deadline, context
            time.sleep(.05)

    def failed(sql, code):
        _, errors, _, _ = client.query(sql)
        assert errors and errors[0]['C'] == code, (sql, errors)

    def latest(name):
        return rows("SELECT c.operation,c.acknowledged,o.state FROM ice_schema_clients c JOIN ice_operations o "
                    "ON c.catalog=o.catalog AND c.operation=o.operation WHERE c.base='create' AND o.name=? "
                    "ORDER BY c.rowid DESC LIMIT 1", (name,))[0]

    def wait_done(name, state):
        wait_for(lambda: latest(name)[1:] == (1, state), (name, state, 'CREATE did not converge'))

    def table(name):
        return rows("SELECT table_id,metadata FROM ice_tables WHERE ns='sql_created' AND name=?", (name,))

    query('CREATE SCHEMA created')
    query('SET search_path=created,pg_catalog')
    query('CREATE TABLE lifecycle (user_id bigint, amount numeric(38,6))')
    query('RESET search_path')
    old_id, old_head = table('lifecycle')[0]
    metadata = StaticTable.from_metadata(old_head).metadata
    assert metadata.format_version == 2 and not metadata.partition_specs[0].fields
    assert query('SELECT COUNT(*) FROM created.lifecycle') == [['0']]
    query('INSERT INTO created.lifecycle SELECT user_id,amount FROM business.input')
    assert query('SELECT COUNT(*) FROM created.lifecycle') == [['3']]
    assert len(StaticTable.from_metadata(table('lifecycle')[0][1]).scan().to_arrow()) == 3
    query('ALTER TABLE created.lifecycle ADD COLUMN note text')
    assert query('SELECT COUNT(*),COUNT(note) FROM created.lifecycle') == [['3', '0']]
    query('DROP TABLE created.lifecycle RESTRICT')
    failed('SELECT COUNT(*) FROM created.lifecycle', '42P01')
    query('CREATE TABLE created.lifecycle (user_id bigint NOT NULL, amount numeric(38,6))')
    new_id, new_head = table('lifecycle')[0]
    new_metadata = StaticTable.from_metadata(new_head).metadata
    assert new_id != old_id and new_metadata.location != metadata.location
    assert new_metadata.table_uuid != metadata.table_uuid
    assert new_metadata.schema().fields[0].required
    reads_drained()
    restart_master()
    assert query('SELECT COUNT(*) FROM created.lifecycle') == [['0']]

    query('SET ROLE ddl_owner')
    failed('CREATE TABLE created.unauthorized (x bigint)', '42501')
    query('RESET ROLE')
    failed('CREATE TABLE business.unmapped (x bigint)', '0A000')
    failed('CREATE TABLE created.unsupported (x bigint DEFAULT 1)', '0A000')
    failed('CREATE TABLE created.conflicting (x bigint NOT NULL NULL)', '42601')
    failed('CREATE TABLE created.conflicting (x bigint NULL NOT NULL)', '42601')
    assert not table('conflicting')
    query('BEGIN')
    failed('CREATE TABLE created.transactional (x bigint)', '25001')
    query('ROLLBACK')

    def compete():
        peer = new_client()
        try:
            return peer.query('CREATE TABLE created.competing (x bigint)')[1]
        finally:
            peer.close()
    with ThreadPoolExecutor(max_workers=2) as threads:
        results = list(threads.map(lambda _: compete(), range(2)))
    assert sum(not result for result in results) == 1, results
    assert [result[0]['C'] for result in results if result] == ['42P07'], results
    assert len(table('competing')) == 1
    wait_done('competing', 'committed')

    create = method_descriptor('Metadata', 'CreateTable')
    request = message_class(create.input_type)(operation='sql-create-cli-wins')
    request.table.catalog = 'local'
    request.table.ns = 'sql_created'
    request.table.name = 'external_race'
    fields = Tokens(schema.read_text())
    request.schema.extend(parse_schema(fields))
    fields.end()
    # Only the competing publication belongs inside the PG commit RPC.
    with channel(endpoint) as peer:
        grpc.channel_ready_future(peer).result(timeout=5)
        faults['ddl_before_forward'] = lambda: call(peer, 'Metadata', 'CreateTable', request)
        failed('CREATE TABLE created.external_race (x bigint)', '40001')
    assert faults['ddl_before_forward'] is None
    failed('SELECT * FROM created.external_race', '42P01')
    assert table('external_race')[0][0].endswith('-sql-create-cli-wins')
    wait_done('external_race', 'aborted')

    def fault_create(name, boundary):
        peer, killer = new_client(), new_client()
        pid_rows, errors, _, _ = peer.query('SELECT pg_backend_pid()')
        assert not errors
        def terminate():
            result, errors, _, _ = killer.query('SELECT pg_terminate_backend(' + pid_rows[0][0] + ')')
            assert not errors and result == [['t']]
        faults['ddl_' + boundary] = terminate
        try:
            _, errors, _, _ = peer.query(f'CREATE TABLE created.{name} (x bigint)')
            assert errors, 'faulted CREATE was acknowledged'
        except RuntimeError as error:
            assert str(error) == 'PG connection closed', error
        except (EOFError, ConnectionError, OSError, struct.error):
            pass
        finally:
            peer.socket.close()
            killer.close()
        assert faults['ddl_' + boundary] is None, 'CREATE did not reach fault boundary'

    fault_create('unpublished', 'before')
    wait_done('unpublished', 'aborted')
    assert not table('unpublished')
    failed('SELECT * FROM created.unpublished', '42P01')

    faults['ddl_block_recover'] = True
    fault_create('published', 'after')
    committed_id, committed_head = table('published')[0]
    assert query("SELECT to_regclass('created.published') IS NULL") == [['t']]
    # Rename the original schema and create a different schema of the same
    # name. Recovery must use the original namespace identity.
    query('ALTER SCHEMA created RENAME TO original_created')
    query('CREATE SCHEMA created')
    faults['ddl_block_recover'] = False
    op = latest('published')[0]
    wait_for(lambda: any(item['operation'] == op and item['message'] and 'schema changed' in item['message']
                         for item in json.loads(query('SELECT pg_catalog.lemo_ddl_status()')[0][0])),
             'namespace replacement was not diagnosed')
    assert query("SELECT to_regclass('created.published') IS NULL") == [['t']]
    faults['ddl_block_recover'] = True
    query('DROP SCHEMA created RESTRICT')
    query('ALTER SCHEMA original_created RENAME TO created')
    # Make a local name conflict while the remote receipt exists.
    query('CREATE VIEW created.published AS SELECT 1 AS x')
    faults['ddl_block_recover'] = False
    wait_for(lambda: any(item['operation'] == op and item['message'] and 'conflicts' in item['message']
                         for item in json.loads(query('SELECT pg_catalog.lemo_ddl_status()')[0][0])),
             'PG name conflict was not diagnosed')
    query('DROP VIEW created.published')
    faults['ddl_block_recover'] = True
    restart_pg('crash')
    restart_metadata()
    faults['ddl_block_recover'] = False
    client = restart_pg('start')
    wait_done('published', 'committed')
    assert table('published') == [(committed_id, committed_head)]
    assert query('SELECT COUNT(*) FROM created.published') == [['0']]
    query('DROP TABLE created.published')

    faults['ddl_block_recover'] = True
    fault_create('retired', 'after')
    retired_id, retired_head = table('retired')[0]
    run([binary, 'metadata-drop', endpoint, 'local.sql_created.retired',
         'sql-create-retire-before-recovery', retired_id, retired_head, 'purge'])
    run([binary, 'metadata-create', endpoint, 'local.sql_created.retired',
         'sql-create-replace-before-recovery', schema])
    replacement = table('retired')
    assert replacement and replacement[0][0] != retired_id
    faults['ddl_block_recover'] = False
    wait_done('retired', 'committed')
    assert query("SELECT to_regclass('created.retired') IS NULL") == [['t']]
    assert table('retired') == replacement
    wait_for(lambda: rows("SELECT state FROM ice_drops WHERE table_id=?", (old_id,)) == [('done',)],
             'dynamic DROP did not finish GC after same-name CREATE')
    reads_drained()
    (root / 'sql-create-result.json').write_text(json.dumps({
        'status': 'passed', 'dynamic_sql_lifecycle': True, 'stable_identity_on_recreate': True,
        'pg_and_metadata_name_conflicts': True, 'unpublished_aborted': True,
        'pg_schema_replacement_fenced': True, 'pg_and_metadata_restart_recovered': True,
        'iceberg_v2_oracle': True, 'dynamic_discovery_after_master_restart': True,
        'retired_create_did_not_attach_replacement': True, 'dynamic_drop_gc_done': True,
    }, indent=2) + '\n')
