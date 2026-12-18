"""One local SQL-DDL service base with checked seeds and owned terminal history."""
from collections import Counter
import hashlib
import json
from pathlib import Path, PurePosixPath
import sqlite3
import time
from urllib.parse import urlsplit

from e2e_shared_environment import serve_shared_cases
from iceberg_ddl_admission_cases import ADD_SHARED_CASES, DROP_SHARED_CASES, LOCAL_DDL_SHARED_CASES
from iceberg_read_environment import catalog_state, close_connection
from resident_fixture_state import snapshot as pg_snapshot


def owned_names(case):
    """Exact durable targets of mutating cases, not an entire allowed namespace."""
    if case in ('add_column_owner_search_path', 'add_column_prepared_plan_invalidation'):
        return {('default', 'schema_orders')}
    names = {
        'create_search_path_isolation': {('sql_created', 'same_name'), ('sql_created_peer', 'same_name')},
        'create_basic_column_lifecycle': {('sql_created', 'basic_column_types')},
        'create_extended_column_roundtrip': {('sql_created', 'additional_column_types')},
        'create_concurrent_same_name': {('sql_created', 'competing')},
        'create_external_publication_conflict': {('sql_created', 'external_race')},
        'create_reject_inherits': {('sql_created', 'lifecycle')},
    }
    if case in ('create_numeric_minimum_precision', 'create_numeric_maximum_scale',
                'create_decimal_alias', 'create_dec_alias', 'create_numeric_default_scale'):
        return {('sql_created', 'decimal_column')}
    return names.get(case, set())


def validate_ddl_transition(before, after, columns, allowed):
    """Protect old rows; new history must belong to exact case-owned targets."""
    assert before.keys() == after.keys() == columns.keys(), 'DDL changed Catalog schema'
    records = lambda state, name: [dict(zip(columns[name], row)) for row in state.get(name, ())]
    local_catalogs = [row['id'] for row in records(before, 'ice_catalogs') if row['name'] == 'local']
    assert len(local_catalogs) == 1, 'Local DDL requires its fixed Catalog identity'
    local_catalog = local_catalogs[0]
    operations, identities = set(), set()
    existing_operations = {row['operation'] for name in before
                           if 'operation' in columns[name] for row in records(before, name)}
    for name in ('ice_operations', 'ice_commits', 'ice_drops', 'ice_maintenance'):
        for row in records(after, name):
            if (row.get('catalog') == local_catalog and row['operation'] not in existing_operations
                    and (row.get('ns'), row.get('name')) in allowed):
                operations.add(row['operation'])
                if row.get('table_id'):
                    identities.add(row['table_id'])

    def owned_path(value):
        parts = PurePosixPath(urlsplit(value).path).parts if isinstance(value, str) else ()
        return any(part == '.tables' and i + 1 < len(parts) and parts[i + 1] in identities
                   for i, part in enumerate(parts))

    def owned(row):
        if row.get('catalog', local_catalog) != local_catalog:
            return False
        if 'ns' in row and 'name' in row:
            return ((row['ns'], row['name']) in allowed
                    and ('table_id' not in row or row['table_id'] in identities))
        if 'operation' in row:
            return row['operation'] in operations
        if 'table_id' in row:
            return row['table_id'] in identities
        paths = [row[key] for key in ('metadata', 'path', 'base', 'root') if row.get(key)]
        return bool(paths) and all(owned_path(value) for value in paths)

    read_tables = {'ice_reads', 'ice_read_transactions', 'ice_read_identity'}
    sources = {(row['ns'], row['name']) for row in records(before, 'ice_tables')} | allowed
    for name in read_tables:
        for row in records(after, name):
            if name == 'ice_reads':
                assert row['released'] == 1, 'DDL leaked a read pin'
            elif name == 'ice_read_transactions':
                assert row['state'] in ('committed', 'aborted'), 'DDL leaked an active read'
    for name in before:
        old, new = Counter(before[name]), Counter(after[name])
        for row in (old - new):
            # Read pin release/history reclamation retains the existing read fence.
            if name == 'ice_reads':
                value = dict(zip(columns[name], row))
                retained = [item for item in records(after, name)
                            if (item['catalog'], item['read_id']) == (value['catalog'], value['read_id'])]
                assert not retained, 'Existing read pin changed'
                continue
            raise AssertionError(('DDL changed existing history', name))
        for row in (new - old):
            value = dict(zip(columns[name], row))
            if name in read_tables:
                assert value['catalog'] == local_catalog, 'Read history escaped the local Catalog'
                if name != 'ice_read_identity':
                    assert (value['ns'], value['name']) in sources, 'New read escaped known tables'
                if name == 'ice_read_identity':
                    heads = {(r['catalog'], r['table_id'], r['metadata']) for table in ('ice_tables', 'ice_commits')
                             for r in records(after, table)}
                    assert (value['catalog'], value['table_id'], value['metadata']) in heads, 'Read escaped known table heads'
                continue
            assert owned(value), ('DDL added unowned history', name, value)
    for name in ('ice_operations', 'ice_drops', 'ice_schema_clients'):
        for row in records(after, name):
            if name == 'ice_operations':
                assert row['state'] in ('committed', 'aborted'), 'DDL operation is not terminal'
            elif name == 'ice_drops':
                assert row['state'] == 'done', 'DDL drop did not finish GC'
            else:
                assert row['acknowledged'] == 1, 'DDL receipt is not acknowledged'


def serve_ddl_cases(*, root, store, binary, endpoint, schema, frontend, run, query,
                    new_client, activate, reads_drained, faults, children, workers,
                    shared_workers, master_endpoint, object_path, restart_frontend,
                    restart_metadata, restart_master, fixture):
    from metadata_schema_cases import (prepare_add_column_environment,
        check_add_column_admission, check_add_column_session)
    from metadata_create_sql_cases import exercise as create_case
    from metadata_drop_sql_cases import exercise as drop_case
    from test_worker_resources import rpc

    assert fixture is None, 'Unified SQL-DDL host is local-only'
    seed, head, seed_sequence = None, None, 0
    drop_ready = False

    def health():
        assert all(process.poll() is None for process in children), 'Shared DDL service exited'
        assert len(workers) == len(shared_workers) == 2
        assert not any(faults.get(key) for key in ('drop', 'lost', 'fail', 'drop_read_begin',
            'drop_read_end', 'block_read_end', 'read_end_blocked', 'ddl_before', 'ddl_after',
            'ddl_before_forward', 'ddl_block_ack', 'ddl_block_recover')), 'DDL fault remains armed'

    def settled():
        reads_drained()
        deadline = time.monotonic() + 10
        while True:
            health()
            diagnostics = rpc(master_endpoint, 6, 'LEMO_CLUSTER 1 diagnostics')
            capacities = [list(map(int, rpc(address, 7, json.dumps(incarnation)).split()))
                          for address, incarnation in shared_workers]
            with sqlite3.connect(store / 'catalog.db') as db:
                pending = (db.execute('SELECT count(*) FROM ice_schema_clients WHERE acknowledged=0').fetchone()[0]
                    + db.execute("SELECT count(*) FROM ice_drops WHERE state!='done'").fetchone()[0]
                    + db.execute("SELECT count(*) FROM ice_operations WHERE state NOT IN ('committed','aborted')").fetchone()[0]
                    + db.execute('SELECT count(*) FROM ice_reads WHERE released=0').fetchone()[0]
                    + db.execute('SELECT count(*) FROM ice_aborted_gc WHERE done=0').fetchone()[0]
                    + db.execute('SELECT count(*) FROM ice_rewrite_probes').fetchone()[0])
            if (not pending and 'LEMO_QUERIES 1 0' in diagnostics.splitlines()
                    and all(running == queued == 0 for _, running, queued in capacities)):
                return
            assert time.monotonic() < deadline, ('DDL cleanup did not converge', pending)
            time.sleep(.02)

    def checked(peer, sql):
        rows, errors, _, _ = peer.query(sql)
        assert not errors, (sql, errors)
        return rows

    def peer():
        value = new_client()
        activate(value)
        return value

    def pg_state(value):
        state = pg_snapshot(value)
        state['operators'] = checked(value, "SELECT oid,oprname,oprnamespace,oprowner,oprleft,oprright,oprcode "
            "FROM pg_operator WHERE oprnamespace IN (SELECT oid FROM pg_namespace WHERE nspname !~ '^pg_' "
            "AND nspname<>'information_schema') ORDER BY oid")
        return state

    def prepare_add(value, kind):
        nonlocal head, seed_sequence
        seed_sequence += 1
        head = prepare_add_column_environment(binary, endpoint, store, root, schema, run,
            query, frontend, reads_drained, operation='shared-ddl-seed-' + str(seed_sequence))
        if kind in ('portal', 'prepared'):
            query('INSERT INTO business.schema_orders SELECT user_id,amount FROM business.input')
        if kind == 'admission':
            query('ALTER TABLE IF EXISTS business.schema_orders ADD COLUMN extra bigint NULL')
        assert query('SELECT COUNT(*) FROM business.schema_orders') == [
            ['6' if kind in ('portal', 'prepared') else '3']], 'DDL seed changed case data size'

    def retire_add(value):
        nonlocal seed, head
        if seed is not None:
            checked(value, 'DROP TABLE business.schema_orders')
            settled()
            seed, head = None, None

    initial = peer()
    try:
        query('CREATE SCHEMA created')
    finally:
        close_connection(initial)

    def execute(case):
        nonlocal seed, head, drop_ready
        assert case in LOCAL_DDL_SHARED_CASES, case
        phases = {}
        began, phase = time.monotonic(), 'case_preparation'
        value = None
        passed = False

        def mark(next_phase):
            nonlocal began, phase
            now = time.monotonic()
            phases[phase] = phases.get(phase, 0.0) + now - began
            began, phase = now, next_phase

        try:
            health()
            value = peer()
            kind = ('admission' if case in ADD_SHARED_CASES else 'reader' if case == 'add_column_reject_reader'
                    else 'portal' if case == 'add_column_suspended_portal_lock' else None)
            mutable_add = case in ('add_column_owner_search_path', 'add_column_prepared_plan_invalidation')
            if (kind is not None and seed != kind) or mutable_add:
                retire_add(value)
            if kind is not None and seed is None:
                prepare_add(value, kind)
                seed = kind
            if case in DROP_SHARED_CASES and not drop_ready:
                drop_case(binary, endpoint, store, root, schema, run, object_path, query, value,
                    frontend, reads_drained, new_client, faults, restart_frontend, fixture,
                    case='drop_reject_transaction', prepare_only=True)
                drop_ready = True
                query('DEALLOCATE drop_plan')
            settled()
            objects, before = pg_state(value), catalog_state(store)
            with sqlite3.connect(store / 'catalog.db') as db:
                columns = {name: [row[1] for row in db.execute('PRAGMA table_info("' + name + '")')]
                           for name in before}
            fixed = {row[3]: row[4] for row in before['ice_tables']}
            files = {}
            for identity, metadata in fixed.items():
                folder = object_path(metadata).parent.parent
                files.update({str(path): hashlib.sha256(path.read_bytes()).hexdigest()
                              for path in folder.rglob('*') if path.is_file()})
            if mutable_add:
                prepare_add(value, 'prepared' if case.endswith('invalidation') else 'owner')
            mark('case_execution')
            if case in ADD_SHARED_CASES:
                check_add_column_admission(case, store, query, value, head)
            elif kind is not None or mutable_add:
                check_add_column_session(case, store, query, value, head, new_client)
            elif case in DROP_SHARED_CASES:
                drop_case(binary, endpoint, store, root, schema, run, object_path, query, value,
                    frontend, reads_drained, new_client, faults, restart_frontend, fixture,
                    case=case, prepared=True)
            else:
                create_case(binary, endpoint, store, root, schema, run, query, value, new_client,
                    faults, restart_frontend, restart_metadata, restart_master, reads_drained,
                    case=case, schema_ready=True)
            mark('case_cleanup')
            if case == 'add_column_owner_search_path':
                query('DROP OPERATOR public.= (text,text)')
                query('DROP FUNCTION public.ddl_equal_trap(text,text)')
            if mutable_add:
                query('DROP TABLE business.schema_orders')
            if case in ('add_column_reject_reader', 'add_column_owner_search_path'):
                role = 'ddl_reader' if case == 'add_column_reject_reader' else 'ddl_owner'
                query('DROP OWNED BY ' + role + '; DROP ROLE ' + role)
            if case == 'drop_reject_not_owner':
                query('DROP OWNED BY drop_denied; DROP ROLE drop_denied')
            if case == 'create_reject_inherits':
                query('DROP TABLE created.lifecycle')
            if case == 'create_concurrent_same_name':
                query('DROP TABLE created.competing')
            if case.startswith('create_') and case.endswith('privilege'):
                query('DROP OWNED BY ddl_owner; DROP ROLE ddl_owner')
            if case == 'create_external_publication_conflict':
                with sqlite3.connect(store / 'catalog.db') as db:
                    identity, metadata = db.execute("SELECT table_id,metadata FROM ice_tables "
                        "WHERE ns='sql_created' AND name='external_race'").fetchone()
                run([binary, 'metadata-drop', endpoint, 'local.sql_created.external_race',
                     'shared-ddl-retire-external-race', identity, metadata, 'purge'])
            close_connection(value)
            value = None
            settled()
            value = peer()
            assert pg_state(value) == objects, ('DDL left PG objects or permissions', case)
            after = catalog_state(store)
            assert before['ice_tables'] == after['ice_tables'], ('DDL changed live seeds', case)
            assert all(Path(path).is_file() and hashlib.sha256(Path(path).read_bytes()).hexdigest() == digest
                       for path, digest in files.items()), ('DDL changed fixed seed bytes', case)
            validate_ddl_transition(before, after, columns, owned_names(case))
            passed = True
            return phases
        finally:
            if value is not None:
                close_connection(value)
            mark('finished')
            directory = root / 'shared-cases' / case
            directory.mkdir(parents=True, exist_ok=True)
            (directory / 'timing.json').write_text(json.dumps({'case': case,
                'status': 'passed' if passed else 'failed', 'seconds_by_phase': phases}, indent=2) + '\n')

    serve_shared_cases(root, execute, LOCAL_DDL_SHARED_CASES)
