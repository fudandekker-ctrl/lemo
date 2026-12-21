"""Verify that Master enumerates the exact snapshot protected by its read lease."""
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
import hashlib
import json
import os
from pathlib import Path
from threading import Event
import time
from urllib.error import HTTPError

from grpc_transport import channel
from nightly_compare import compare, normalize
from pyiceberg.table import StaticTable
from metadata_scan_evidence import assert_hash_join_plan, assert_hash_join_routes
from test_iceberg_partition_overwrite_hdfs import rpc


def prepare_master_read_seed(query, reads_drained, location):
    assert query('SELECT count(*) FROM business.orders') == [['0']]
    for _ in range(3):
        query('INSERT INTO business.orders SELECT user_id,amount FROM business.input')
    reads_drained()
    return StaticTable.from_metadata(location())


def check_legacy_master_read(query, faults):
    faults['legacy_master_read'] = True
    assert query('SELECT count(*) FROM business.orders') == [['9']] and 'legacy_master_read' not in faults


def exercise(root, endpoint, new_client, query, reads_drained, location, object_path, faults, *, case=None):
    def exists(uri):
        try:
            return object_path(uri).is_file()
        except HTTPError as error:
            if error.code == 404:
                return False
            raise

    select = 'SELECT count(*) FROM business.orders'
    original = prepare_master_read_seed(query, reads_drained, location)
    old_snapshot = original.current_snapshot()
    old_files = {task.file.file_path for task in original.scan().plan_files()}
    old_metadata = {old_snapshot.manifest_list}
    old_metadata.update(m.manifest_path for m in old_snapshot.manifests(original.io))
    assert len(old_files) == 3
    if case in (None, 'legacy_master_read_fallback'):
        check_legacy_master_read(query, faults)
        if case is not None:
            reads_drained()
            return

    reader = new_client()
    entered, release = Event(), Event()
    faults['hold_snapshot'] = entered, release
    ref = dict(catalog='local', ns='default', name='orders')
    try:
        with ThreadPoolExecutor(max_workers=1) as executor:
            pending = executor.submit(reader.query, select)
            try:
                assert entered.wait(10), 'Master did not request a snapshot-only transaction'
                reply = faults['pinned_reply']
                assert reply.metadata == original.metadata_location and reply.snapshot == old_snapshot.snapshot_id
                query('DELETE FROM business.orders WHERE user_id = 1')
                latest = StaticTable.from_metadata(location())
                retired = old_files - {task.file.file_path for task in latest.scan().plan_files()}
                assert retired
                with channel(endpoint) as peer:
                    operation = 'expire-with-master-reader'
                    request = rpc(peer, 'ExpireSnapshots', table=ref, operation=operation,
                                  expected_metadata=latest.metadata_location,
                                  older_than_ms=int(time.time() * 1000) + 1000, retain_last=1, retain_metadata=2)
                    deadline = time.monotonic() + 10
                    while request.state != 'published':
                        assert request.state == 'queued' and time.monotonic() < deadline, request
                        time.sleep(.05)
                        request = rpc(peer, 'MaintenanceStatus', table=ref, operation=operation)
                assert len(StaticTable.from_metadata(location()).snapshots()) == 1
                assert all(exists(uri) for uri in old_metadata | retired)
            finally:
                release.set()
            rows, errors, _, _ = pending.result(timeout=15)
            assert not errors and rows == [['9']], (rows, errors)
    finally:
        reader.close()
    reads_drained()
    assert query(select) == [['6']]
    deadline = time.monotonic() + 10
    while any(exists(uri) for uri in retired):
        assert time.monotonic() < deadline, retired
        time.sleep(.05)
    (root / 'master-snapshot-scan.json').write_text(json.dumps({
        'pinned_snapshot': old_snapshot.snapshot_id, 'old_rows': 9, 'latest_rows': 6,
        'protected_metadata_objects': len(old_metadata), 'retired_data_files_reclaimed': len(retired),
    }, indent=2) + '\n')
    if case is None:
        partition_cases(root, query)


def trace_events(path, offset=0):
    with path.open() as log:
        log.seek(offset)
        return [json.loads(line) for line in log if line.startswith('{') and line.endswith('\n')]


def exercise_uuid_partition_hash_join(root, query, endpoint):
    from metadata_partition_sql_cases import UUID_KEYS

    sql = 'SELECT a.part_key, b.part_key FROM dates.uuids a JOIN dates.uuids b ON a.part_key = b.part_key'
    expected = Counter({(key, key): 4 if index == 0 else 1
                        for index, key in enumerate(UUID_KEYS)})
    return verify_partition_hash_join(root, query, sql, expected, endpoint)


def exercise_timestamptz_partition_hash_join(root, query, location, endpoint):
    from metadata_partition_sql_cases import TIMESTAMPTZ_KEYS, exercise_day

    exercise_day(query, location)
    query("CREATE TABLE dates.instants (part_key TIMESTAMPTZ, v BIGINT) WITH (lemo_partition_by = 'part_key')")
    first, second = TIMESTAMPTZ_KEYS
    previous = "TIMESTAMPTZ '1969-12-31 23:59:59.999999+00'"
    query(f'INSERT INTO dates.instants SELECT {first}, user_id FROM business.input WHERE user_id = 1')
    query(f'INSERT INTO dates.instants SELECT CASE WHEN user_id = 1 THEN {previous} '
          f'WHEN user_id = 2 THEN {second} END, user_id FROM business.input')
    query(f'INSERT INTO dates.day_instants SELECT {previous}, user_id '
          'FROM business.input WHERE user_id = 1')
    query("SET TimeZone='UTC'")
    query('SET lemo.query_partitions=3')
    sql = ('SELECT a.part_key, b.part_key FROM dates.instants a JOIN dates.day_instants b '
           'ON a.part_key = b.part_key')
    instant = '1969-12-31 23:59:59.999999+00'
    return verify_partition_hash_join(root, query, sql, Counter({(instant, instant): 4}), endpoint)


def verify_partition_hash_join(root, query, sql, expected, endpoint):
    coordinator, = root.glob('coordinator-*.log')
    coordinator_offset = coordinator.stat().st_size
    worker_offsets = {log: log.stat().st_size for log in root.glob('worker-*.log')}
    rows = query(sql)
    assert Counter(map(tuple, rows)) == expected, (rows, expected)
    worker_events = [event for log, offset in worker_offsets.items() for event in trace_events(log, offset)]
    inputs = [event for event in worker_events if event.get('event') == 'shuffle_input_link']
    query_id, = {event['query_id'] for event in inputs}
    join_stage, = {event['stage_id'] for event in inputs}
    assert {event['input_port'] for event in inputs} == {1, 2}, inputs
    blocks = [event for event in worker_events if event.get('event') == 'shuffle_block_link'
              and event['query_id'] == query_id and event['stage_id'] == join_stage]
    producers = {event['producer_stage'] for event in blocks}
    from rpc_fixture import observe_queries
    observation, = [value for value in observe_queries(endpoint).values()
                    if f'query "{query_id}" ' in value.stage_statistics]
    partition_rows = {}
    for line in observation.stage_statistics.splitlines():
        fields = line.split()
        if line.startswith('stage '):
            stage = int(fields[1])
            partition_rows[stage] = {}
        elif line.startswith('partition '):
            partition_rows[stage][int(fields[1])] = int(fields[fields.index('rows') + 1])
    consumers = assert_hash_join_routes(inputs, blocks, partition_rows=partition_rows)
    assert 1 <= len(producers) <= 2, blocks
    for producer in producers:
        assert any(event.get('event') == 'shuffle_writer_timing' and event['buckets'] == 3
                   and event['hash_ns'] > 0 and f'-stage-{producer}-task-' in event['output_path']
                   for event in worker_events), producer
    completed = [event for event in trace_events(coordinator, coordinator_offset)
                 if event.get('event') == 'stage_state' and event.get('query_id') == query_id
                 and event['stage_id'] == join_stage and event['state'] == 'completed']
    assert completed and completed[-1]['round_selected_tasks'] == len(consumers), completed
    return {'rows': rows, 'inputs': inputs, 'blocks': blocks, 'join_stage': completed[-1]}


def exercise_partition_key_operations(root, query, location, client, case=None, *, prepared=False, prepare_only=False, fixture_root=None):
    from metadata_partition_sql_cases import (
        BINARY_KEYS, DECIMAL_KEYS, TEXT_KEYS, TIMESTAMP_KEYS, TIMESTAMPTZ_KEYS, UUID_KEYS,
        binary_sql, exercise_boolean_decimal, exercise_date, exercise_day, exercise_integer,
        exercise_temporal_binary_float, exercise_text, exercise_time_uuid_smallint,
    )

    # Group cardinalities exclude NULL so we can check ordinary equality joins
    # and NULL grouping independently. Floating-point zero has two encodings.
    duplicate = (2, 1)
    groups = {
        'bigints': duplicate, 'integers': duplicate, 'shortints': duplicate,
        'events': duplicate, 'booleans': duplicate,
        'decimals9': duplicate, 'decimals18': duplicate, 'decimals38': duplicate,
        'timestamps': duplicate, 'instants': duplicate,
        'strings': (2, 1, 1), 'blobs': (2, 1, 1), 'times': (2, 1, 1),
        'uuids': (2, 1, 1, 1),
        'reals': (2, 1, 1, 1, 1), 'doubles': (2, 1, 1, 1, 1),
        'day_timestamps': (1, 1, 1), 'day_instants': (2, 1, 1),
    }
    targets = {
        'bigints': "'-2147483648'::bigint", 'integers': "'-2147483648'::integer",
        'shortints': "'-32768'::integer", 'events': "DATE '1969-12-31'",
        'booleans': 'false', 'decimals9': "'-99999.9999'::numeric(9,4)",
        'decimals18': "'-99999999999999.9999'::numeric(18,4)",
        'decimals38': f"'{DECIMAL_KEYS[0]}'::numeric(38,6)",
        'timestamps': TIMESTAMP_KEYS[0], 'instants': TIMESTAMPTZ_KEYS[0],
        'strings': f"'{TEXT_KEYS[0]}'::text", 'blobs': binary_sql(BINARY_KEYS[0]),
        'times': "TIME '00:00:00'", 'uuids': f"'{UUID_KEYS[0]}'::uuid",
        'reals': "'0'::real", 'doubles': "'0'::double precision",
        'day_timestamps': TIMESTAMP_KEYS[0], 'day_instants': TIMESTAMPTZ_KEYS[0],
    }
    table_cases = {
        f'{table}_{operation}': (table, operation)
        for table in groups
        for operation in ('join', 'group', 'expression', 'join_plan')
    }
    table_cases.update({
        'uuids_group_keys_and_plan': ('uuids', 'group_keys_and_plan'),
        'instants_group_keys_and_plan': ('instants', 'group_keys_and_plan'),
        'day_instants_group_keys_and_plan': ('day_instants', 'group_keys_and_plan'),
        'uuids_join_keys': ('uuids', 'join_keys'),
    })
    if case is not None and case not in table_cases:
        raise ValueError(f'Unknown Iceberg partition key operation: {case}')
    table_filter, operation_filter = table_cases.get(case, (None, None))

    if not prepared:
        if table_filter in (None, 'events'):
            exercise_date(query, location)
        else:
            query('CREATE SCHEMA dates')
        if table_filter in (None, 'day_timestamps', 'day_instants'):
            exercise_day(query, location)
        if table_filter in (None, 'integers', 'bigints'):
            exercise_integer(query, location)
        if table_filter in (None, 'strings'):
            exercise_text(query, location)
        if table_filter in (None, 'booleans', 'decimals9', 'decimals18', 'decimals38'):
            exercise_boolean_decimal(query, location)
        if table_filter in (None, 'timestamps', 'instants', 'blobs', 'reals', 'doubles'):
            exercise_temporal_binary_float(query, location)
        if table_filter in (None, 'times', 'uuids', 'shortints'):
            exercise_time_uuid_smallint(query, location, client)
        if table_filter in (None, 'bigints'):
            query("CREATE TABLE dates.bigints (part_key BIGINT, v BIGINT) WITH (lemo_partition_by = 'part_key')")
            query('INSERT INTO dates.bigints SELECT part_key::bigint, v FROM dates.integers')
        if table_filter in (None, 'day_instants'):
            query("INSERT INTO dates.day_instants SELECT TIMESTAMPTZ '1969-12-31 23:59:59.999999+00', "
                  "user_id FROM business.input WHERE user_id = 1")
    if prepare_only:
        return
    query("SET TimeZone='UTC'")
    query('SET lemo.query_partitions=3')
    coordinator_log, = (root if fixture_root is None else fixture_root).glob('coordinator-*.log')
    evidence = {}
    failures = []
    for table, sizes in groups.items():
        if table_filter not in (None, table):
            continue
        key = 'biz_date' if table == 'events' else 'part_key'
        source = f'dates.{table}'
        join = f'SELECT count(*) FROM {source} a JOIN {source} b ON a.{key}=b.{key}'
        expression = f'CASE WHEN {key} = {targets[table]} THEN 7 ELSE 0 END'
        operations = [
            ('join', join, [[str(sum(size * size for size in sizes))]]),
            ('group', f'SELECT count(*) FROM {source} GROUP BY {key}',
             [[str(size)] for size in (*sizes, 1)]),
            ('expression', f'SELECT {expression} FROM {source} WHERE ({expression}) = 7',
             [['7']] * sizes[0]),
        ]
        evidence[table] = {}
        for operation, sql, expected in operations:
            if operation_filter not in (None, operation):
                continue
            offset = coordinator_log.stat().st_size
            try:
                rows = query(sql)
                assert Counter(map(tuple, rows)) == Counter(map(tuple, expected)), (rows, expected)
                evidence[table][operation] = {'rows': rows}
                if operation == 'expression':
                    events = [event for event in trace_events(coordinator_log, offset)
                              if event.get('event') == 'iceberg_partition_pruning'
                              and event['source'] == f'managed:dates:{table}']
                    assert events, sql
                    evidence[table][operation]['scan'] = [
                        {key: event[key] for key in ('applied', 'files_selected', 'manifests_read')}
                        for event in events
                    ]
            except AssertionError as error:
                evidence[table][operation] = {'error': str(error)}
                failures.append((table, operation, str(error)))
        if operation_filter in (None, 'join_plan'):
            try:
                plan = [line for line, in query('EXPLAIN ' + join)]
                evidence[table]['join_plan'] = plan
                evidence[table]['hash_exchanges'] = assert_hash_join_plan(plan)
            except AssertionError as error:
                failures.append((table, 'join_plan', str(error)))
        print(f'PARTITION KEY OPERATIONS {table}: ' + json.dumps({
            key: value for key, value in evidence[table].items() if key != 'join_plan'
        }), flush=True)
    group_keys = {
        'uuids': [(UUID_KEYS[0], '2'), (UUID_KEYS[1], '1'), (UUID_KEYS[2], '1'),
                  (UUID_KEYS[3], '1'), (None, '1')],
        'instants': [('1969-12-31 23:59:59.999999+00', '2'),
                     ('1970-01-01 00:00:00.000001+00', '1'), (None, '1')],
        'day_instants': [('1969-12-31 23:59:59.999999+00', '2'),
                         ('1969-12-31 12:00:00+00', '1'),
                         ('1970-01-01 00:00:00+00', '1'), (None, '1')],
    }
    for table, expected in group_keys.items():
        if table_filter not in (None, table) or operation_filter not in (None, 'group_keys_and_plan'):
            continue
        group_sql = f'SELECT part_key, count(*) FROM dates.{table} GROUP BY part_key'
        try:
            rows = query(group_sql)
            assert Counter(map(tuple, rows)) == Counter(expected), (rows, expected)
            plan = [line for line, in query('EXPLAIN ' + group_sql)]
            assert any(line.startswith('output_summary ') and ' layout 1 buckets 3 ' in line
                       for line in plan), plan
            assert any(line.startswith('input_summary ') and ' kind 2 exchange ' in line
                       for line in plan), plan
            evidence[table]['group_keys_and_plan'] = {'rows': rows, 'plan': plan}
        except AssertionError as error:
            failures.append((table, 'group_keys_and_plan', str(error)))
    if operation_filter in (None, 'join_keys'):
        try:
            rows = query('SELECT a.part_key, b.part_key FROM dates.uuids a JOIN dates.uuids b '
                         'ON a.part_key = b.part_key')
            expected = Counter({(key, key): 4 if index == 0 else 1
                                for index, key in enumerate(UUID_KEYS)})
            assert Counter(map(tuple, rows)) == expected, (rows, expected)
            evidence['uuids']['join_keys'] = rows
        except AssertionError as error:
            failures.append(('uuids', 'join_keys', str(error)))
    (root / 'partition-key-operations.json').write_text(json.dumps(evidence, indent=2) + '\n')
    assert not failures, failures


def typed_partition_cases(log, query, case=None):
    date_cases = [
        ('typed_pruning_events__epoch_eve', "biz_date = DATE '1969-12-31'", 2, 2, False),
        ('typed_pruning_events__epoch_or_later', "biz_date >= DATE '1970-01-01'", 1, 1, True),
        ('typed_pruning_events__in_dates', "biz_date IN (DATE '1970-01-02', DATE '1970-01-03')", 1, 1, True),
        ('typed_pruning_events__is_null', "biz_date IS NULL", 1, 1, True),
        ('typed_pruning_events__or_payload', "biz_date = DATE '1969-12-31' OR v = 2", 3, 4, False),
    ]
    integer_cases = [
        ('typed_pruning_integers__maximum', 'part_key = 2147483647', 1, 1, True),
        ('typed_pruning_integers__negative', 'part_key < 0', 2, 2, False),
        ('typed_pruning_integers__in_maximum_or_null', 'part_key IN (2147483647, NULL)', 1, 1, True),
        ('typed_pruning_integers__is_null', 'part_key IS NULL', 1, 1, True),
        ('typed_pruning_integers__out_of_range_bigint', 'part_key = 2147483648::bigint', 0, 4, False),
    ]
    from metadata_partition_sql_cases import TEXT_KEYS
    first, second = TEXT_KEYS
    text_cases = [
        ('typed_pruning_strings__first', f"part_key = '{first}'", 2, 2, False),
        ('typed_pruning_strings__second', f"part_key = '{second}'", 1, 1, True),
        ('typed_pruning_strings__empty', "part_key = ''", 1, 1, True),
        ('typed_pruning_strings__in_empty_second_null', f"part_key IN ('', '{second}', NULL)", 2, 2, True),
        ('typed_pruning_strings__is_null', "part_key IS NULL", 1, 1, True),
        ('typed_pruning_strings__contradictory_keys', f"part_key = '{first}' AND part_key = '{second}'", 0, 0, True),
        ('typed_pruning_strings__key_or_null', f"part_key = '{first}' OR part_key IS NULL", 3, 3, False),
        ('typed_pruning_strings__key_or_payload', f"part_key = '{first}' OR v = 2", 3, 5, False),
        ('typed_pruning_strings__less_than_second', f"part_key < '{second}'", 3, 5, False),
    ]
    from metadata_partition_sql_cases import DECIMAL_KEYS
    decimal_first, decimal_second = DECIMAL_KEYS
    boolean_cases = [
        ('typed_pruning_booleans__true', 'part_key = true', 1, 1, True),
        ('typed_pruning_booleans__false', 'part_key = false', 2, 2, False),
        ('typed_pruning_booleans__is_null', 'part_key IS NULL', 1, 1, True),
    ]
    decimal_cases = [
        ('typed_pruning_decimals38__first', f"part_key = '{decimal_first}'::numeric(38,6)", 2, 2, False),
        ('typed_pruning_decimals38__second', f"part_key = '{decimal_second}'::numeric(38,6)", 1, 1, True),
        ('typed_pruning_decimals38__negative', "part_key < 0::numeric(38,6)", 2, 2, False),
        ('typed_pruning_decimals38__is_null', "part_key IS NULL", 1, 1, True),
        ('typed_pruning_decimals38__in_second_or_null', f"part_key IN ('{decimal_second}'::numeric(38,6), NULL)", 1, 1, True),
    ]
    from metadata_partition_sql_cases import BINARY_KEYS, TIMESTAMP_KEYS, TIMESTAMPTZ_KEYS, binary_sql
    timestamps = [
        ('typed_pruning_timestamps__less_than_second', f'part_key < {TIMESTAMP_KEYS[1]}', 2, 2, False),
        ('typed_pruning_timestamps__second', f'part_key = {TIMESTAMP_KEYS[1]}', 1, 1, True),
        ('typed_pruning_timestamps__is_null', 'part_key IS NULL', 1, 1, True),
    ]
    instants = [
        ('typed_pruning_instants__in_second_or_null', f'part_key IN ({TIMESTAMPTZ_KEYS[1]}, NULL)', 1, 1, True),
        ('typed_pruning_instants__first', f'part_key = {TIMESTAMPTZ_KEYS[0]}', 2, 2, False),
    ]
    blobs = [
        ('typed_pruning_blobs__second', f'part_key = {binary_sql(BINARY_KEYS[1])}', 1, 1, True),
        ('typed_pruning_blobs__empty_or_null', "part_key IN (''::bytea, NULL)", 1, 1, True),
        ('typed_pruning_blobs__is_null', 'part_key IS NULL', 1, 1, True),
    ]
    numeric = [
        (table, [
            (f'typed_pruning_{table}__signed_zero', f"part_key = '0'::{sql_type}", 2, 2, False),
            (f'typed_pruning_{table}__nan', f"part_key = 'NaN'::{sql_type}", 1, 1, False),
            (f'typed_pruning_{table}__nan_or_infinity', f"part_key IN ('NaN'::{sql_type}, 'Infinity'::{sql_type})", 2, 2, False),
            (f'typed_pruning_{table}__is_null', 'part_key IS NULL', 1, 1, False),
        ]) for table, sql_type in [('reals', 'real'), ('doubles', 'double precision')]
    ]
    from metadata_partition_sql_cases import UUID_KEYS
    times = [
        ('typed_pruning_times__first_microsecond', "part_key = TIME '00:00:00.000001'", 1, 1, True),
        ('typed_pruning_times__before_first_microsecond', "part_key < TIME '00:00:00.000001'", 2, 2, True),
        ('typed_pruning_times__in_last_or_null', "part_key IN (TIME '23:59:59.999999', NULL)", 1, 1, True),
        ('typed_pruning_times__is_null', 'part_key IS NULL', 1, 1, True),
        ('typed_pruning_times__is_not_null', 'part_key IS NOT NULL', 4, 4, False),
    ]
    uuids = [
        ('typed_pruning_uuids__first', f"part_key = '{UUID_KEYS[0]}'::uuid", 2, 2, True),
        ('typed_pruning_uuids__second', f"part_key = '{UUID_KEYS[1]}'::uuid", 1, 1, True),
        ('typed_pruning_uuids__uppercase_third_or_null', f"part_key IN ('{UUID_KEYS[2].upper()}'::uuid, NULL)", 1, 1, True),
        ('typed_pruning_uuids__fourth', f"part_key = '{UUID_KEYS[3]}'::uuid", 1, 1, True),
        ('typed_pruning_uuids__is_null', 'part_key IS NULL', 1, 1, True),
    ]
    shorts = [
        ('typed_pruning_shortints__maximum', 'part_key = 32767', 1, 1, True),
        ('typed_pruning_shortints__negative', 'part_key < 0', 2, 2, False),
        ('typed_pruning_shortints__is_null', 'part_key IS NULL', 1, 1, True),
    ]
    day_cases = [
        ('typed_pruning_day_timestamps__before_epoch', "part_key < TIMESTAMP '1970-01-01 00:00:00'", 2, 1, True),
        ('typed_pruning_day_timestamps__epoch_eve_last_microsecond', "part_key = TIMESTAMP '1969-12-31 23:59:59.999999'", 1, 1, True),
        ('typed_pruning_day_timestamps__epoch_or_later', "part_key >= TIMESTAMP '1970-01-01 00:00:00'", 1, 1, True),
        ('typed_pruning_day_timestamps__is_null', "part_key IS NULL", 1, 1, True),
    ]
    day_instants = [
        ('typed_pruning_day_instants__epoch_or_later', "part_key >= TIMESTAMPTZ '1970-01-01 00:00:00+00'", 1, 1, True),
        ('typed_pruning_day_instants__epoch_eve_last_microsecond', "part_key = TIMESTAMPTZ '1969-12-31 23:59:59.999999+00'", 1, 1, True),
    ]
    matched = False
    for table, cases in [('day_timestamps', day_cases), ('day_instants', day_instants),
                         ('events', date_cases), ('integers', integer_cases), ('strings', text_cases),
                         ('booleans', boolean_cases), ('decimals38', decimal_cases),
                         ('timestamps', timestamps), ('instants', instants), ('blobs', blobs),
                         ('times', times), ('uuids', uuids), ('shortints', shorts), *numeric]:
        for case_id, predicate, count, selected, skips_manifest in cases:
            if case not in (None, case_id):
                continue
            matched = True
            offset = log.stat().st_size
            assert query(f'SELECT count(*) FROM dates.{table} WHERE {predicate}') == [[str(count)]], predicate
            events = [event for event in trace_events(log, offset)
                      if event.get('event') == 'iceberg_partition_pruning' and event['source'] == f'managed:dates:{table}']
            assert events and all(event['files_selected'] == selected for event in events), (predicate, events)
            if skips_manifest:
                assert all(event['manifests_read'] < event['manifest_count'] for event in events), (predicate, events)
    if not matched:
        raise ValueError(f'Unknown typed partition pruning case: {case}')


def seed_partition_cases(query):
    query('CREATE SCHEMA prune')
    query("""CREATE TABLE prune.events (part_key BIGINT, v BIGINT) WITH (lemo_partition_by = 'part_key')""")
    query('INSERT INTO prune.events SELECT -1::bigint,user_id FROM business.input WHERE user_id = 1')
    query('INSERT INTO prune.events SELECT user_id,user_id FROM business.input WHERE user_id = 2 OR user_id IS NULL')


def partition_cases(root, query, case=None, *, prepared=False, fixture_root=None):
    if not prepared:
        seed_partition_cases(query)
    log, = (root if fixture_root is None else fixture_root).glob('coordinator-*.log')
    # Counts, selected files, whether a domain was applied, and whether a
    # complete manifest must also be skipped for this fixture.
    cases = [
        ('static_pruning_equality_hit', 'SELECT count(*) FROM prune.events WHERE part_key = -1', 1, 1, True, True),
        ('static_pruning_equality_miss', 'SELECT count(*) FROM prune.events WHERE part_key = -10', 0, 0, True, True),
        ('static_pruning_reversed_range', 'SELECT count(*) FROM prune.events WHERE -2 < part_key AND part_key < 2', 1, 1, True, True),
        ('static_pruning_between', 'SELECT count(*) FROM prune.events WHERE part_key BETWEEN -1 AND 2', 2, 2, True, False),
        ('static_pruning_in_duplicates_and_null', 'SELECT count(*) FROM prune.events WHERE part_key IN (-1, -1, 99, NULL)', 1, 1, True, True),
        ('static_pruning_is_null', 'SELECT count(*) FROM prune.events WHERE part_key IS NULL', 1, 1, True, True),
        ('static_pruning_is_not_null', 'SELECT count(*) FROM prune.events WHERE part_key IS NOT NULL', 2, 2, True, False),
        ('static_pruning_contradictory_equalities', 'SELECT count(*) FROM prune.events WHERE part_key = -1 AND part_key = 2', 0, 0, True, True),
        ('static_pruning_above_bigint_max', 'SELECT count(*) FROM prune.events WHERE part_key > 9223372036854775807', 0, 0, True, True),
        ('static_pruning_below_bigint_min', "SELECT count(*) FROM prune.events WHERE part_key < '-9223372036854775808'::bigint", 0, 0, True, True),
        ('static_pruning_key_or_null', 'SELECT count(*) FROM prune.events WHERE part_key = -1 OR part_key IS NULL', 2, 2, True, False),
        ('static_pruning_disjunction_with_residual', 'SELECT count(*) FROM prune.events WHERE (part_key = -1 AND v = 9) OR (part_key = 2 AND v = 2)',
         1, 2, True, False),
        ('static_pruning_key_or_payload', 'SELECT count(*) FROM prune.events WHERE part_key = -1 OR v = 2', 2, 3, False, False),
        ('static_pruning_payload_only', 'SELECT count(*) FROM prune.events WHERE v = 1', 1, 3, False, False),
        ('static_pruning_inner_join_predicate', 'SELECT count(*) FROM prune.events p JOIN business.input i ON p.v=i.user_id AND p.part_key = -1',
         1, 1, True, True),
        ('static_pruning_cross_join_shared_source', 'SELECT count(*) FROM prune.events a CROSS JOIN prune.events b WHERE a.part_key = -1',
         3, 3, False, False),
        ('static_pruning_left_join_predicate', 'SELECT count(*) FROM business.input i LEFT JOIN prune.events p ON p.v=i.user_id AND p.part_key = -1',
         3, 3, False, False),
    ]
    if case is not None and case not in {row[0] for row in cases}:
        raise ValueError(f'Unknown Iceberg partition pruning case: {case}')
    for case_id, sql, count, selected, applied, skips_manifest in cases:
        if case not in (None, case_id):
            continue
        offset = log.stat().st_size
        assert query(sql) == [[str(count)]], sql
        events = [event for event in trace_events(log, offset)
                  if event.get('event') == 'iceberg_partition_pruning' and event['source'] == 'managed:prune:events']
        assert events and all(event['files_selected'] == selected and event['applied'] == applied
                              for event in events), (sql, events)
        if skips_manifest:
            assert all(event['manifests_read'] < event['manifest_count'] for event in events), (sql, events)


def join_partition_cases(root, log, query, reads_drained, metadata_uri, enabled, case=None):
    join = 'SELECT p.part_key, p.v FROM prune.events p JOIN business.input i ON '
    keys = 'p.part_key = i.user_id'
    range_queries = (
        join + keys + ' WHERE i.user_id BETWEEN 2 AND 4',
        'SELECT p.part_key, p.v FROM prune.events p, business.input i WHERE '
        + keys + ' AND i.user_id BETWEEN 2 AND 4',
    )
    cases = [
        (case_id, sql, [['2', '2']], 1, 3, False)
        for case_id, sql in zip(('join_pruning_explicit_range', 'join_pruning_implicit_range'), range_queries)
    ] + [
        ('join_pruning_null_right_key', join + keys + ' WHERE i.user_id IS NULL', [], 0, 3, False),
        ('join_pruning_explicit_partition_filter', join + keys + ' WHERE i.user_id = 2 AND p.part_key IN (-1, 2)', [['2', '2']], 1, 2, True),
        ('join_pruning_on_clause_equality', join + keys + ' AND i.user_id = 2', [['2', '2']], 1, 3, False),
        ('join_pruning_transitive_inner_chain', 'SELECT p.part_key, p.v FROM prune.events p JOIN prune.keys d ON p.part_key = d.k '
         'JOIN business.input i ON d.k = i.user_id WHERE i.user_id = 2', [['2', '2']], 1, 3, False),
        ('join_pruning_transitive_cross_chain', 'SELECT p.part_key, p.v FROM prune.events p JOIN prune.keys d ON p.part_key = d.k '
         'CROSS JOIN business.input i WHERE d.k = i.user_id AND i.user_id = 2', [['2', '2']], 1, 3, False),
        ('join_pruning_disjunctive_on', join + keys + ' OR p.v = i.user_id WHERE i.user_id = 1', [['-1', '1']], 3, 3, False),
        ('join_pruning_disjunctive_where', 'SELECT p.part_key, p.v FROM prune.events p, business.input i WHERE (' + keys +
         ' OR p.v = i.user_id) AND i.user_id = 1', [['-1', '1']], 3, 3, False),
        ('join_pruning_cast_join_key', join + 'p.part_key = i.user_id::integer WHERE i.user_id = 2', [['2', '2']], 3, 3, False),
        ('join_pruning_null_safe_null', join + 'p.part_key IS NOT DISTINCT FROM i.user_id WHERE i.user_id IS NULL', [[None, None]], 3, 3, False),
        ('join_pruning_left_join_on', 'SELECT p.part_key, p.v FROM prune.events p LEFT JOIN business.input i ON '
         'p.part_key = i.user_id AND i.user_id = 2', [['-1', '1'], ['2', '2'], [None, None]], 3, 3, False),
        ('join_pruning_left_join_where', 'SELECT p.part_key, p.v FROM prune.events p LEFT JOIN business.input i ON ' + keys +
         ' WHERE i.user_id = 2', [['2', '2']], 3, 3, False),
    ]
    table = StaticTable.from_metadata(metadata_uri)
    paths = {task.file.file_path.removeprefix('file://'): task.file.partition[0]
             for task in table.scan().plan_files()}
    worker_logs = list(root.glob('worker-*.log'))
    if case is not None and case not in {row[0] for row in cases}:
        raise ValueError(f'Unknown Iceberg partition pruning case: {case}')
    for case_id, sql, expected, on_files, off_files, direct in cases:
        if case not in (None, case_id):
            continue
        offset = log.stat().st_size
        worker_offsets = {path: path.stat().st_size for path in worker_logs}
        assert Counter(map(tuple, query(sql))) == Counter(map(tuple, expected)), sql
        reads_drained()
        events = [event for event in trace_events(log, offset)
                  if event.get('event') == 'iceberg_partition_pruning' and event['source'] == 'managed:prune:events']
        selected = on_files if enabled else off_files
        assert events and all(event['files_selected'] == selected and
                              event['applied'] == (direct or (enabled and on_files < off_files))
                              for event in events), (sql, enabled, events)
        if sql in range_queries:
            observed = set()
            for path, pos in worker_offsets.items():
                events = trace_events(path, pos)
                hdfs_uris = {event['path']: event['uri'] for event in events
                             if event.get('event') == 'managed_hdfs_scan_location'}
                observed.update(hdfs_uris.get(event['path'], event['path']).removeprefix('file://')
                                for event in events if event.get('event') == 'managed_parquet_footer')
            expected_paths = {path for path, key in paths.items() if not enabled or key == 2}
            assert observed.intersection(paths) == expected_paths, (sql, enabled, observed, expected_paths)


def independent_pruning_cost(root, query, location, reads_drained, restart):
    query("CREATE TABLE prune.dpp_events (part_key BIGINT, v BIGINT) WITH (lemo_partition_by = 'part_key')")
    query('CREATE TABLE prune.dpp_keys (k BIGINT, keep BIGINT)')
    query('SET lemo.query_partitions=1')
    try:
        query('INSERT INTO prune.dpp_events SELECT (i - 1) % 12 + 1, i '
              'FROM generate_series(1::bigint, 24576::bigint) AS seed(i)')
        query('INSERT INTO prune.dpp_keys SELECT i, i FROM generate_series(1::bigint, 12::bigint) AS seed(i)')
    finally:
        query('RESET lemo.query_partitions')

    def snapshots():
        return [location('dpp_events'), location('dpp_keys')]

    fixed = snapshots()
    files = {task.file.file_path.removeprefix('file://'): (task.file.partition[0], task.file.file_size_in_bytes)
             for task in StaticTable.from_metadata(fixed[0]).scan().plan_files()}
    assert sorted(key for key, _ in files.values()) == list(range(1, 13)), files
    samples = []
    for index, reuse in enumerate(('on', 'off', 'off', 'on')):
        log = restart(f'cost-{index}', [
            '--query-aqe-enabled', 'on', '--query-exchange-reuse-enabled', 'off',
            '--query-auto-broadcast-enabled', 'off', '--query-dpp-reuse-broadcast-only', reuse,
            '--query-iceberg-partition-pruning-enabled', 'on', '--query-iceberg-join-partition-pruning-enabled', 'on'])
        assert snapshots() == fixed
        query('SET lemo.query_partitions=2')
        for limit in ((1, 12) if index < 2 else (12, 1)):
            sql = ('SELECT p.part_key, p.v FROM prune.dpp_events p JOIN prune.dpp_keys i '
                   f'ON p.part_key = i.k WHERE i.keep <= {limit}')
            expected = Counter((str((i - 1) % 12 + 1), str(i)) for i in range(1, 24577)
                               if (i - 1) % 12 < limit)
            query('SET trace = off')
            requests = []
            for run in range(6):
                if run == 5:
                    query('SET trace = on')
                    workers = {p: p.stat().st_size for p in root.glob('worker-*.log')}
                offset = log.stat().st_size
                start = time.monotonic_ns()
                rows = query(sql)
                elapsed = time.monotonic_ns() - start
                reads_drained()
                assert Counter(map(tuple, rows)) == expected, (index, limit, len(rows))
                events = trace_events(log, offset)
                publications = [e for e in events if e.get('event') == 'independent_dpp_keys_published']
                assert [e['keys'] for e in publications] == ([limit] if reuse == 'off' else []), (sql, publications)
                stages = [e for e in events if e.get('event') == 'stage_state' and e['state'] == 'completed']
                assert stages and all(s['failed_attempts'] == s['retried_attempts'] == 0 for s in stages), stages
                done, = [e for e in events if e.get('event') == 'query_state' and e['state'] == 'succeeded']
                assert all(s['query_id'] == done['query_id'] for s in stages), stages
                # The publication event has no query id. This isolated Master runs one request at a time.
                preparation_ms = None
                main = stages
                if publications:
                    before = events[:events.index(publications[0])]
                    first = next(e for e in before if e.get('event') == 'stage_state' and e['state'] == 'running')
                    preparation_ms = publications[0]['timestamp_ms'] - first['timestamp_ms']
                    main = [s for s in stages if s not in before]
                probe_rows = 24576 if reuse == 'on' else 2048 * limit
                assert sorted(s['round_output_rows'] for s in main[:-1]) == [limit, probe_rows], main
                assert main[-1]['round_output_rows'] == 2048 * limit, main
                requests.append(dict(elapsed_ns=elapsed, preparation_ms=preparation_ms,
                                     publications=publications, stages=stages))
            policy, = [e for e in events if e.get('event') == 'dynamic_pruning_policy']
            assert (policy['query_dpp_reuse_broadcast_only'], policy['query_exchange_reuse_enabled'],
                    policy['file_selectors']) == (reuse, 'off', 1), policy
            observed = {e['path'].removeprefix('file://') for p, pos in workers.items()
                        for e in trace_events(p, pos) if e.get('event') == 'managed_parquet_footer'} & files.keys()
            assert observed == {p for p, (key, _) in files.items() if reuse == 'on' or key <= limit}, observed
            samples.append(dict(master=log.name, reuse=reuse, limit=limit, sql=sql, policy=policy,
                                files=sorted(observed), warmup=requests[0], measured=requests[1:5],
                                diagnostic=requests[5]))
    assert snapshots() == fixed
    (root / 'dpp-cost.json').write_text(json.dumps(dict(snapshots=fixed, files=files, samples=samples),
                                                  indent=2) + '\n')


def independent_partition_case(root, log, query, reads_drained, metadata_uri, enabled, *, static, join, reuse_only):
    sql = ('SELECT p.part_key, p.v FROM prune.dpp_events p JOIN prune.dpp_keys i '
           'ON p.part_key = i.k WHERE i.keep = 1')
    files = {task.file.file_path.removeprefix('file://'): task.file.partition[0]
             for task in StaticTable.from_metadata(metadata_uri).scan().plan_files()}
    assert len(files) == 3, files

    def read(sql, expected):
        workers = {path: path.stat().st_size for path in root.glob('worker-*.log')}
        rows = Counter(map(tuple, query(sql)))
        reads_drained()
        assert rows == Counter({('2', '2'): 1}), (sql, rows)
        deadline = time.monotonic() + 3
        while True:
            observed = {event['path'].removeprefix('file://')
                        for path, start in workers.items() for event in trace_events(path, start)
                        if event.get('event') == 'managed_parquet_footer'} & files.keys()
            if expected.issubset(observed) or time.monotonic() >= deadline:
                break
            time.sleep(.02)
        assert observed == expected, (sql, observed, expected)
        return sorted(observed), list(rows.elements())

    hit = {path for path, key in files.items() if key == 2}
    assert len(hit) == 1, files
    direct, _ = read('SELECT part_key,v FROM prune.dpp_events WHERE part_key = 2',
                     hit if static == 'on' else set(files))
    residual, _ = read('SELECT part_key,v FROM prune.dpp_events WHERE part_key = 2 OR v = 99', set(files))
    offset = log.stat().st_size
    observed, rows = read(sql, hit if enabled else set(files))
    master_events = trace_events(log, offset)
    policies = [e for e in master_events if e.get('event') == 'iceberg_pruning_policy']
    assert policies and all((e['query_iceberg_partition_pruning_enabled'],
                             e['query_iceberg_join_partition_pruning_enabled']) == (static, join)
                            for e in policies), policies
    dynamic = [e for e in master_events if e.get('event') == 'dynamic_pruning_policy']
    assert dynamic and all((e['dynamic_partition_pruning'], e['query_dpp_reuse_broadcast_only'],
                            e['query_exchange_reuse_enabled'], e['use_stats'], float(e['fallback_filter_ratio']),
                            e['file_selectors']) == ('on', reuse_only, 'off', 'on', 0.5, int(static == join == 'on'))
                           for e in dynamic), dynamic
    published = [event for event in master_events if event.get('event') == 'independent_dpp_keys_published']
    assert not any(event.get('event') == 'iceberg_partition_pruning' and
                   event.get('source') == 'managed:prune:dpp_events' and event.get('phase') == 'dispatch'
                   for event in master_events), (sql, master_events)
    assert len(published) == int(enabled) and (not enabled or published[0]['keys'] == 1), (sql, published)
    return {'worker_files': observed, 'direct_files': direct, 'residual_files': residual,
            'published': len(published), 'rows': rows}


def q55(root, previous, dataset, client, query, reads_drained, location, faults):
    mode = os.environ['LEMO_ICEBERG_PRUNING_BENCHMARK']
    layout = json.loads((previous / 'store-sales-layout.json').read_text())
    reference = json.loads((previous / 'oracle/q55.json').read_text())
    assert layout['metadata'] == location('store_sales', 'tpcds') and layout['files'] == 62
    sql = (dataset / 'queries/q55.sql').read_bytes()
    repo = Path(__file__).resolve().parents[1]
    manifest = json.loads((repo / 'scripts/nightly/dataset.json').read_text())
    assert hashlib.sha256(sql).hexdigest() == manifest['query_sha256']['q55.sql']
    table = StaticTable.from_metadata(layout['metadata'])
    files = [task.file for task in table.scan().plan_files()]
    sizes = {file.file_path: file.file_size_in_bytes for file in files}
    month = {file.file_path for file in files if file.partition[0] == 199911}
    assert len(sizes) == 62 and len(month) == 1
    query("SET statement_timeout='300s'; SET timezone='UTC'; SET lemo.query_partitions=16")
    query('SET search_path TO bench,business,pg_catalog,public')
    aggregate = 'SELECT count(*), sum(ss_ext_sales_price) FROM store_sales'
    q55_sql = sql.decode().replace('WHERE d_date_sk', 'WHERE store_sales.sale_month = 199911 AND d_date_sk', 1)
    assert q55_sql != sql.decode()
    cases = [('single_month', aggregate + ' WHERE sale_month = 199911'),
             ('q55_with_month', q55_sql), ('full_scan', aggregate)]
    coordinator_log, = root.glob('coordinator-*.log')
    worker_logs = sorted(root.glob('worker-*.log'))
    assert len(worker_logs) == 2
    report = {'mode': mode, 'snapshot': layout['snapshot'], 'cases': {}}
    for name, statement in cases:
        offset = coordinator_log.stat().st_size
        worker_offsets = {log: log.stat().st_size for log in worker_logs}
        read_offset = len(faults.get('q55_reads', []))
        start = time.perf_counter()
        rows, errors, _, _ = client.query(statement)
        elapsed = time.perf_counter() - start
        assert not errors, (name, errors)
        reads_drained()
        pinned, = faults['q55_reads'][read_offset:]
        assert pinned.snapshot == layout['snapshot']
        expected = month if mode == 'on' and name != 'full_scan' else set(sizes)
        deadline = time.monotonic() + 3
        while True:
            observed = {event['path'].removeprefix('file://')
                        for log, pos in worker_offsets.items() for event in trace_events(log, pos)
                        if event.get('event') == 'managed_parquet_footer'}
            if expected.issubset(observed) or time.monotonic() >= deadline:
                break
            time.sleep(.02)
        observed &= sizes.keys()
        assert observed == expected, (name, mode, len(expected), len(observed), expected - observed, observed - expected)
        picked, = [x for x in trace_events(coordinator_log, offset)
                   if x.get('event') == 'iceberg_partition_pruning' and x['source'] == 'managed:bench:store_sales']
        assert picked['files_selected'] == len(expected)
        assert picked['applied'] == (mode == 'on' and name != 'full_scan')
        if name == 'q55_with_month':
            check = compare(normalize(rows, reference['types'], True),
                            normalize(reference['rows'], reference['types'], True),
                            reference['ordered'], reference['order_keys'])
            assert check['comparison_ok'], check
        else:
            assert int(rows[0][0]) == sum(file.record_count for file in files
                                        if name == 'full_scan' or file.file_path in month)
        report['cases'][name] = {'seconds': elapsed, 'rows': rows,
                                 'files_opened': len(observed), 'file_bytes': sum(sizes[path] for path in observed),
                                 'manifests': picked['manifest_count'], 'manifests_read': picked['manifests_read']}
        print(f'{mode} {name}: {len(observed)} files, {elapsed:.3f} seconds', flush=True)
    (root / 'iceberg-partition-pruning.json').write_text(json.dumps(report, indent=2) + '\n')


def prepare_q55_daily(repo, root, dataset):
    import duckdb

    manifest = json.loads((repo / 'scripts/nightly/dataset.json').read_text())
    sales = next(table for table in manifest['tables'] if table['name'] == 'store_sales')
    fields = ', '.join('s."' + field['name'] + '"' for field in sales['fields'])
    with duckdb.connect(config={'threads': '2', 'memory_limit': '2GB'}) as db:
        db.read_parquet(str(dataset / 'store_sales/*.parquet')).create_view('sales_input')
        db.read_parquet(str(dataset / 'date_dim/*.parquet')).create_view('date_input')
        sample = db.sql(f"""
            SELECT {fields}
            FROM sales_input s JOIN date_input d ON s.ss_sold_date_sk = d.d_date_sk
            WHERE d.d_year = 1999 AND d.d_moy BETWEEN 10 AND 12
            QUALIFY row_number() OVER (
                PARTITION BY s.ss_sold_date_sk ORDER BY s.ss_ticket_number, s.ss_item_sk
            ) <= 500
        """)
        sample.write_parquet(str(root / 'q55-sales.parquet'))
        keys = [row[0] for row in db.sql(
            'SELECT d_date_sk FROM date_input WHERE d_year = 1999 AND d_moy = 11'
        ).fetchall()]
    (root / 'q55-daily-input.json').write_text(json.dumps(keys) + '\n')


def load_q55_daily(repo, root, query, reads_drained, location):
    manifest = json.loads((repo / 'scripts/nightly/dataset.json').read_text())
    sales = next(table for table in manifest['tables'] if table['name'] == 'store_sales')
    columns = ', '.join(f"{field['name']} {field['type']}" for field in sales['fields'])
    query("SET statement_timeout='300s'; SET lemo.query_partitions=16")
    query('CREATE SCHEMA bench')
    query(f"CREATE TABLE bench.store_sales ({columns}) WITH (lemo_partition_by = 'ss_sold_date_sk')")
    query('INSERT INTO bench.store_sales SELECT * FROM business.q55_sales')
    reads_drained()
    metadata = location('store_sales', 'tpcds')
    table = StaticTable.from_metadata(metadata)
    assert [field.name for field in table.spec().fields] == ['ss_sold_date_sk']
    fixture = {
        'metadata': metadata, 'snapshot': table.current_snapshot().snapshot_id,
        'matching_keys': json.loads((root / 'q55-daily-input.json').read_text()),
    }
    (root / 'q55-daily-fixture.json').write_text(json.dumps(fixture, indent=2) + '\n')


def q55_daily(root, previous, dataset, client, query, reads_drained, location, faults):
    fixture = json.loads((previous / 'q55-daily-fixture.json').read_text())
    assert fixture['metadata'] == location('store_sales', 'tpcds')
    table = StaticTable.from_metadata(fixture['metadata'])
    files = {task.file.file_path.removeprefix('file://'): task.file for task in table.scan().plan_files()}
    keys = set(fixture['matching_keys'])
    assert 0 < sum(file.partition[0] in keys for file in files.values()) < len(files)
    mode = os.environ['LEMO_ICEBERG_PRUNING_BENCHMARK']
    expected = {path for path, file in files.items() if mode == 'off' or file.partition[0] in keys}

    sql = (dataset / 'queries/q55.sql').read_bytes()
    repo = Path(__file__).resolve().parents[1]
    manifest = json.loads((repo / 'scripts/nightly/dataset.json').read_text())
    assert hashlib.sha256(sql).hexdigest() == manifest['query_sha256']['q55.sql']
    query("SET statement_timeout='300s'; SET timezone='UTC'; SET lemo.query_partitions=16")
    query('SET search_path TO bench,business,pg_catalog,public')
    coordinator_log, = root.glob('coordinator-*.log')
    offset = coordinator_log.stat().st_size
    workers = {log: log.stat().st_size for log in root.glob('worker-*.log')}
    assert len(workers) == 2
    read_offset = len(faults.get('q55_reads', []))
    start = time.perf_counter()
    rows, errors, _, _ = client.query(sql.decode())
    elapsed = time.perf_counter() - start
    assert not errors and rows, errors
    reads_drained()
    pinned, = faults['q55_reads'][read_offset:]
    assert pinned.snapshot == fixture['snapshot'] and pinned.metadata == fixture['metadata']
    observed = {event['path'].removeprefix('file://')
                for log, pos in workers.items() for event in trace_events(log, pos)
                if event.get('event') == 'managed_parquet_footer'} & files.keys()
    picked = [event for event in trace_events(coordinator_log, offset)
              if event.get('event') == 'iceberg_partition_pruning' and event['source'] == 'managed:bench:store_sales']
    report = {
        'mode': mode, 'snapshot': pinned.snapshot, 'metadata': pinned.metadata,
        'sql_sha256': hashlib.sha256(sql).hexdigest(), 'seconds': elapsed, 'rows': rows,
        'files_opened': len(observed), 'partitions_opened': len({files[path].partition[0] for path in observed}),
        'table_files': len(files), 'table_partitions': len({file.partition[0] for file in files.values()}),
        'input_rows': sum(file.record_count for file in files.values()), 'manifest_scans': picked,
        'expected_files_opened': len(expected),
    }
    (root / 'q55-daily-report.json').write_text(json.dumps(report, indent=2) + '\n')
    assert observed == expected, (mode, len(observed), len(expected), sorted(observed ^ expected)[:5])
    assert bool(any(event['applied'] for event in picked)) == (mode == 'on'), picked
    if mode == 'off':
        other = json.loads((previous / 'q55-daily-report.json').read_text())
        assert other['mode'] == 'on' and other['snapshot'] == report['snapshot']
        from collections import Counter
        assert Counter(map(tuple, other['rows'])) == Counter(map(tuple, rows))
    print(f'Q55 {mode}: {report["partitions_opened"]} partitions, {len(observed)} files, '
          f'{len(rows)} result rows, {elapsed:.3f}s, report={root / "q55-daily-report.json"}', flush=True)


@dataclass(frozen=True)
class DailyQuery:
    name: str
    facts: dict[str, str]
    dimensions: tuple[str, ...]
    sample_dates: str
    matching_dates: str
    order_keys: tuple[int, ...]
    keep_matching_rows: bool = False
    require_pruning: bool = True
    pruning_dispatches: int = 1
    date_column: str = "sold_date_sk"
    date_columns: dict[str, str] | None = None
    rows_per_day: int = 500


DAILY_QUERIES = {
    'q12': DailyQuery(
        'q12', {'web_sales': 'ws'}, ('date_dim', 'item'),
        "d.d_date BETWEEN DATE '1999-02-01' AND DATE '1999-04-15'",
        "d.d_date BETWEEN DATE '1999-02-22' AND DATE '1999-03-24'",
        (2, 3, 0, 1, 6)),
    'q77': DailyQuery(
        'q77', {'store_sales': 'ss', 'store_returns': 'sr',
                'catalog_sales': 'cs', 'catalog_returns': 'cr',
                'web_sales': 'ws', 'web_returns': 'wr'},
        ('date_dim', 'store', 'web_page'),
        "d.d_date BETWEEN DATE '2000-08-01' AND DATE '2000-10-15'",
        "d.d_date BETWEEN DATE '2000-08-23' AND DATE '2000-09-22'",
        (0, 1, 3),
        date_columns={'store_returns': 'returned_date_sk',
                      'catalog_returns': 'returned_date_sk',
                      'web_returns': 'returned_date_sk'}),
    'q56': DailyQuery(
        'q56', {'store_sales': 'ss', 'catalog_sales': 'cs', 'web_sales': 'ws'},
        ('date_dim', 'item', 'customer_address'),
        'd.d_year = 2001 AND d.d_moy BETWEEN 1 AND 3',
        'd.d_year = 2001 AND d.d_moy = 2', (1, 0)),
    'q57': DailyQuery(
        'q57', {'catalog_sales': 'cs'}, ('date_dim', 'item', 'call_center'),
        "d.d_date BETWEEN DATE '1998-11-01' AND DATE '2000-02-29'",
        'd.d_year = 1999 OR (d.d_year = 1998 AND d.d_moy = 12) OR (d.d_year = 2000 AND d.d_moy = 1)',
        ()),
    'q58': DailyQuery(
        'q58', {'store_sales': 'ss', 'catalog_sales': 'cs', 'web_sales': 'ws'},
        ('date_dim', 'item'),
        "d.d_date BETWEEN DATE '1999-12-20' AND DATE '2000-01-23'",
        "d.d_week_seq = (SELECT d_week_seq FROM date_dim WHERE d_date = DATE '2000-01-03')",
        (0, 1), keep_matching_rows=True),
    'q59': DailyQuery(
        'q59', {'store_sales': 'ss'}, ('date_dim', 'store'),
        'd.d_month_seq IN (1211, 1212, 1213, 1224, 1225, 1236)',
        'd.d_week_seq IN (SELECT d_week_seq FROM date_dim WHERE d_month_seq BETWEEN 1212 AND 1235)',
        (0, 1, 2), require_pruning=False),
    'q60': DailyQuery(
        'q60', {'store_sales': 'ss', 'catalog_sales': 'cs', 'web_sales': 'ws'},
        ('date_dim', 'item', 'customer_address'),
        'd.d_year = 1998 AND d.d_moy BETWEEN 8 AND 10',
        'd.d_year = 1998 AND d.d_moy = 9', (0, 1)),
    'q61': DailyQuery(
        'q61', {'store_sales': 'ss'},
        ('date_dim', 'store', 'promotion', 'customer', 'customer_address', 'item'),
        'd.d_year = 1998 AND d.d_moy BETWEEN 10 AND 12',
        'd.d_year = 1998 AND d.d_moy = 11', (), pruning_dispatches=2, rows_per_day=2500),
    'q62': DailyQuery(
        'q62', {'web_sales': 'ws'}, ('date_dim', 'warehouse', 'ship_mode', 'web_site'),
        'd.d_month_seq IN (1199, 1200, 1205, 1211, 1212)',
        'd.d_month_seq BETWEEN 1200 AND 1211', (0, 1, 2),
        require_pruning=False, date_column='ship_date_sk'),
}


def daily_inputs(repo, dataset, case):
    manifest = json.loads((repo / 'scripts/nightly/dataset.json').read_text())
    sql_file = f'{case.name}.sql'
    sql = (dataset / 'queries' / sql_file).read_bytes()
    digest = hashlib.sha256(sql).hexdigest()
    assert digest == manifest['query_sha256'][sql_file]
    tables = {table['name']: table['fields'] for table in manifest['tables']}
    return sql.decode(), digest, tables


def daily_date_key(case, table, prefix):
    return f'{prefix}_{(case.date_columns or {}).get(table, case.date_column)}'


def prepare_daily(repo, root, dataset, case):
    import duckdb

    sql, digest, schemas = daily_inputs(repo, dataset, case)
    sources = {}
    with duckdb.connect(config={'threads': '2', 'memory_limit': '2GB'}) as db:
        for name in case.dimensions:
            db.read_parquet(str(dataset / name / '*.parquet')).create_view(name)
        for table, prefix in case.facts.items():
            order_key = next(field['name'] for field in schemas[table]
                             if field['name'] in (f'{prefix}_ticket_number', f'{prefix}_order_number'))
            fields = ', '.join('s."' + field['name'] + '"' for field in schemas[table])
            date_key = daily_date_key(case, table, prefix)
            db.read_parquet(str(dataset / table / '*.parquet')).create_view('raw_' + table)
            keep_matching = f'({case.matching_dates}) OR ' if case.keep_matching_rows else ''
            sample = db.sql(f"""
                SELECT {fields}
                FROM raw_{table} s JOIN date_dim d ON s.{date_key} = d.d_date_sk
                WHERE {case.sample_dates}
                QUALIFY {keep_matching}row_number() OVER (
                    PARTITION BY s.{date_key} ORDER BY s.{order_key}, s.{prefix}_item_sk
                ) <= {case.rows_per_day}
            """)
            source = f'{case.name}_{table}'
            sources[source] = root / f'{source}.parquet'
            sample.write_parquet(str(sources[source]))
            db.read_parquet(str(sources[source])).create_view(table)
        oracle = db.sql(sql)
        rows = oracle.fetchall()
        assert rows, f'{case.name} sample returned no DuckDB rows'
        keys = db.sql(f'SELECT d_date_sk FROM date_dim d WHERE {case.matching_dates}').fetchall()
        reference = {'sql_sha256': digest, 'types': [str(typ) for typ in oracle.types],
                     'rows': rows, 'keys': [row[0] for row in keys]}
    (root / f'{case.name}-daily-oracle.json').write_text(json.dumps(reference, default=str, indent=2) + '\n')
    return sources


def load_daily(repo, root, case, query, reads_drained, location):
    manifest = json.loads((repo / 'scripts/nightly/dataset.json').read_text())
    schemas = {table['name']: table['fields'] for table in manifest['tables']}
    query("SET statement_timeout='300s'; SET lemo.query_partitions=16")
    query('CREATE SCHEMA bench')
    snapshots = {}
    for name, prefix in case.facts.items():
        date_key = daily_date_key(case, name, prefix)
        columns = ', '.join(f"{field['name']} {field['type']}" for field in schemas[name])
        query(f"CREATE TABLE bench.{name} ({columns}) WITH (lemo_partition_by = '{date_key}')")
        query(f'INSERT INTO bench.{name} SELECT * FROM business.{case.name}_{name}')
        reads_drained()
        metadata = location(name, 'tpcds')
        table = StaticTable.from_metadata(metadata)
        assert [field.name for field in table.spec().fields] == [date_key]
        snapshots[name] = {'metadata': metadata, 'snapshot': table.current_snapshot().snapshot_id}
    (root / f'{case.name}-daily-fixture.json').write_text(json.dumps(snapshots, indent=2) + '\n')


def run_daily(root, previous, dataset, case, client, query, reads_drained, location, faults):
    snapshots = json.loads((previous / f'{case.name}-daily-fixture.json').read_text())
    reference = json.loads((previous / f'{case.name}-daily-oracle.json').read_text())
    sql, digest, _ = daily_inputs(Path(__file__).resolve().parents[1], dataset, case)
    assert digest == reference['sql_sha256']
    for name, snapshot in snapshots.items():
        assert snapshot['metadata'] == location(name, 'tpcds')
    query("SET statement_timeout='300s'; SET timezone='UTC'; SET lemo.query_partitions=16")
    query('SET search_path TO bench,business,pg_catalog,public')
    coordinator, = root.glob('coordinator-*.log')
    offset = coordinator.stat().st_size
    workers = {log: log.stat().st_size for log in root.glob('worker-*.log')}
    assert len(workers) == 2
    read_offset = len(faults.get('daily_reads', []))
    client.socket.settimeout(150)
    start = time.perf_counter()
    rows, errors, _, _ = client.query(sql)
    seconds = time.perf_counter() - start
    reads_drained()
    mode = os.environ['LEMO_ICEBERG_PRUNING_BENCHMARK']
    report = {'mode': mode, 'sql_sha256': digest, 'snapshots': snapshots, 'seconds': seconds,
              'rows': rows, 'errors': errors, 'tables': {}}
    path = root / f'{case.name}-daily-report.json'
    if errors:
        path.write_text(json.dumps(report, indent=2) + '\n')
        raise AssertionError(errors)

    pinned = faults['daily_reads'][read_offset:]
    assert {name for name, _ in pinned} == snapshots.keys()
    for name, reply in pinned:
        assert snapshots[name] == {'metadata': reply.metadata, 'snapshot': reply.snapshot}
    observed = {event['path'].removeprefix('file://')
                for log, pos in workers.items() for event in trace_events(log, pos)
                if event.get('event') == 'managed_parquet_footer'}
    events = trace_events(coordinator, offset)
    keys = set(reference['keys'])
    valid_scans = True
    for name, snapshot in snapshots.items():
        table = StaticTable.from_metadata(snapshot['metadata'])
        files = {task.file.file_path.removeprefix('file://'): task.file for task in table.scan().plan_files()}
        before = {file.partition[0] for file in files.values()}
        matching = {path for path, file in files.items() if file.partition[0] in keys}
        assert 0 < len(matching) < len(files)
        opened = observed & files.keys()
        scans = [e for e in events if e.get('event') == 'iceberg_partition_pruning'
                 and e['source'] == f'managed:bench:{name}']
        applied = any(e['applied'] for e in scans)
        expected = matching if applied else files.keys()
        initial = [e for e in scans if e.get('phase') != 'dispatch']
        dispatch = [e for e in scans if e.get('phase') == 'dispatch']
        valid_scans &= opened == expected and (mode == 'on' or not applied)
        valid_scans &= not (mode == 'on' and case.require_pruning) or applied
        valid_scans &= len(initial) == 1 and initial[0]['files_selected'] == len(files)
        valid_scans &= len(dispatch) == (case.pruning_dispatches if applied else 0) and all(
            e['manifests_read'] == 0 and e['files_selected'] == len(matching) for e in dispatch)
        report['tables'][name] = {
            'input_rows': sum(file.record_count for file in files.values()),
            'files_opened': len(opened), 'partitions_opened': len({files[p].partition[0] for p in opened}),
            'table_files': len(files), 'table_partitions': len(before),
            'matching_files': len(matching), 'matching_partitions': len(before & keys),
            'pruning_applied': applied, 'manifest_scans': scans,
        }
    report['comparison'] = compare(normalize(rows, reference['types'], True),
                                   normalize(reference['rows'], reference['types'], True),
                                   True, case.order_keys)
    if mode == 'off':
        on_report = Path(os.environ.get('LEMO_MASTER_SCAN_DAILY_ON_REPORT',
                                        previous / f'{case.name}-daily-report.json'))
        other = json.loads(on_report.read_text())
        assert other['mode'] == 'on' and other['snapshots'] == snapshots and other['sql_sha256'] == digest
        report['on_off_equal'] = other['rows'] == rows
    path.write_text(json.dumps(report, indent=2) + '\n')
    assert report['comparison']['comparison_ok'] and report.get('on_off_equal', True), report['comparison']
    assert valid_scans, report['tables']
    if case.name == 'q58':
        scalar = "SELECT d_week_seq\n             FROM date_dim\n             WHERE d_date = '2000-01-03'"
        assert sql.count(scalar) == 3
        empty_sql = sql.replace("'2000-01-03'", "'2500-01-03'")
        empty_rows, empty_errors, _, _ = client.query(empty_sql)
        reads_drained()
        assert not empty_rows and not empty_errors, ('empty scalar domain', empty_rows, empty_errors)
        null_sql = sql.replace(scalar, 'SELECT CAST(NULL AS BIGINT)')
        null_rows, null_errors, _, _ = client.query(null_sql)
        reads_drained()
        assert not null_rows and not null_errors, ('NULL scalar domain', null_rows, null_errors)
        multi_sql = sql.replace("d_date = '2000-01-03'",
                                "d_date IN ('2000-01-03', '2000-01-04')")
        multi_rows, multi_errors, _, _ = client.query(multi_sql)
        reads_drained()
        assert not multi_rows and any('More than one row' in str(error) for error in multi_errors), (
            'multi-row scalar domain', multi_rows, multi_errors)
        report['boundary_checks'] = {'empty_domain_rows': len(empty_rows), 'null_domain_rows': len(null_rows),
                                     'scalar_multirow_error': True}
        path.write_text(json.dumps(report, indent=2) + '\n')
    print(f'{case.name.upper()} {mode}: {len(rows)} result rows, {seconds:.3f}s, report={path}', flush=True)
