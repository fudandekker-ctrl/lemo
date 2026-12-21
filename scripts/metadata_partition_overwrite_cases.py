"""Typed partition overwrite through PG, Worker Parquet and the native Iceberg TM."""
import json
import struct
import time
from collections import Counter

from pyiceberg.table import StaticTable


def identity_cases():
    prefix = '共同前缀' * 150
    cases = [
        ('bigints', 'bigint', '1::bigint', '2::bigint'),
        ('integers', 'integer', "'-2147483648'::integer", '2147483647::integer'),
        ('dates', 'date', "DATE '1969-12-31'", "DATE '1970-01-02'"),
        ('strings', 'text', f"'{prefix}a'::text", f"'{prefix}b'::text"),
        ('empty_strings', 'text', "''::text", "'nonempty'::text"),
        ('booleans', 'boolean', 'false', 'true'),
        ('decimals', 'numeric(38,6)', "'-90000000000000000000000000000000.000001'::numeric(38,6)",
         "'90000000000000000000000000000000.000001'::numeric(38,6)"),
        ('timestamps', 'timestamp', "TIMESTAMP '1969-12-31 23:59:59.999999'",
         "TIMESTAMP '1970-01-01 00:00:00.000001'"),
        ('instants', 'timestamptz', "TIMESTAMPTZ '1970-01-01 01:59:59.999999+02'",
         "TIMESTAMPTZ '1970-01-01 00:00:00.000001+00'"),
        ('times', 'time', "TIME '00:00:00'", "TIME '23:59:59.999999'"),
        ('uuids', 'uuid', "'80000000-0000-0000-0000-000000000001'::uuid",
         "'00000000-0000-0000-8000-000000000000'::uuid"),
        ('blobs', 'bytea', "'\\x0000ff'::bytea", "'\\x0000fe'::bytea"),
        ('empty_blobs', 'bytea', "'\\x'::bytea", "'\\x00'::bytea"),
        ('floats', 'real', "'-0'::real", "'0'::real"),
        ('doubles', 'double precision', "'-0'::double precision", "'0'::double precision"),
    ]
    return cases


def exercise_types(query, failed, location, concurrent, restart, case=None):
    cases = identity_cases()
    if case is not None and case not in ('shortints', *(row[0] for row in cases)):
        raise ValueError(f'Unknown typed overwrite case: {case}')
    query('CREATE SCHEMA dates')
    receipts = {}
    evidence = {}
    for index, (name, kind, first, second) in enumerate(cases):
        if case not in (None, name):
            continue
        target = 'dates.' + name
        query(f"CREATE TABLE {target} (part_key {kind}, v BIGINT) WITH (lemo_partition_by = 'part_key')")
        query(f'INSERT INTO {target} SELECT (CASE WHEN user_id=1 THEN {first} '
              f'WHEN user_id=2 THEN {second} END)::{kind}, COALESCE(user_id,3::bigint) FROM business.input')
        assert query(f'SELECT v FROM {target} ORDER BY v') == [['1'], ['2'], ['3']], name

        def append(value, payload):
            return f'INSERT INTO {target} SELECT {value}, {payload}::bigint FROM business.input WHERE user_id=1'

        def overwrite(values, value=first, payload=11, predicate='user_id=1'):
            return (f'WITH lemo_overwrite_partitions AS (VALUES {values}) INSERT INTO {target} '
                    f'SELECT {value}, {payload}::bigint FROM business.input WHERE {predicate}')

        if name == 'bigints':
            before = location(name, 'dates')
            for declaration in (
                'wrong_scope AS (VALUES (1))',
                'lemo_overwrite_partitions(k) AS (VALUES (1))',
                'lemo_overwrite_partitions AS MATERIALIZED (VALUES (1))',
                'lemo_overwrite_partitions AS NOT MATERIALIZED (VALUES (1))',
                'lemo_overwrite_partitions AS (VALUES (1,2))',
                'lemo_overwrite_partitions AS (SELECT 1)',
            ):
                failed(f'WITH {declaration} ' + append(first, 11), '0A000')
                assert location(name, 'dates') == before, declaration
                assert query(f'SELECT v FROM {target} ORDER BY v') == [['1'], ['2'], ['3']], declaration
            query(overwrite('(NULL)', value='NULL::bigint', payload=4))
            assert query(f'SELECT v FROM {target} WHERE part_key IS NULL') == [['4']]
            assert query(f'SELECT v FROM {target} WHERE part_key IS NOT NULL ORDER BY v') == [['1'], ['2']]
            query(overwrite('(NULL)', predicate='false'))
            assert query(f'SELECT v FROM {target} ORDER BY v') == [['1'], ['2']]
            cleared_null = location(name, 'dates')
            query(overwrite('(NULL)', predicate='false'))
            assert location(name, 'dates') == cleared_null

        survivors = 1
        if name in ('strings', 'uuids', 'floats'):
            concurrent(overwrite(f'({first}),(NULL)'), append(first, 1), '40001')
            concurrent(overwrite(f'({first}),(NULL)'), append(second, 2), None)
            survivors = 2
        operation = f'000000000000000000000000{index:08x}'
        query(f"SET lemo.query_write_operation_id = '{operation}'")
        query(overwrite(f'({first}),(NULL)'))
        query('RESET lemo.query_write_operation_id')
        assert query(f'SELECT v FROM {target} ORDER BY v') == [['2']] * survivors + [['11']], name
        receipts[operation] = json.loads(query(f"SELECT pg_catalog.lemo_write_receipt('{operation}')")[0][0])
        assert receipts[operation]['state'] == 'committed' and receipts[operation]['receipt']['rows'] == '1'
        before = location(name, 'dates')
        failed(overwrite(f'({first})', second, 22), '22023')
        assert location(name, 'dates') == before, name
        query(overwrite(f'({first})', predicate='false'))
        assert query(f'SELECT v FROM {target} ORDER BY v') == [['2']] * survivors, name
        cleared = location(name, 'dates')
        query(overwrite(f'({first})', predicate='false'))
        assert location(name, 'dates') == cleared, 'empty typed overwrite republished a snapshot'
        query(overwrite(f'({second}),(NULL)', predicate='false'))
        assert query(f'SELECT COUNT(*) FROM {target}') == [['0']], name
        if name in ('floats', 'doubles'):
            nan, infinity = f"'NaN'::{kind}", f"'Infinity'::{kind}"
            query(append(nan, 31))
            query(append(infinity, 32))
            concurrent(overwrite(f'({nan})', nan, 33), append(nan, 31), '40001')
            query(overwrite(f'({nan})', nan, 33))
            assert query(f'SELECT v FROM {target} ORDER BY v') == [['32'], ['33']], name
            query(overwrite(f'({nan}),({infinity})', predicate='false'))
            assert query(f'SELECT COUNT(*) FROM {target}') == [['0']], name
        evidence[name] = dict(metadata=location(name, 'dates'), null_scope=True,
                              single_and_set_overwrite=True, empty_clear=True, empty_noop=True,
                              outside_scope_rejected=True)
    if case in (None, 'shortints'):
        query("CREATE TABLE dates.shortints (part_key SMALLINT, v BIGINT) "
              "WITH (lemo_partition_by = 'part_key')")
        query("INSERT INTO dates.shortints SELECT CASE user_id WHEN 1 THEN -32768 "
              "WHEN 2 THEN 32767 END, user_id FROM business.input")
        query("WITH lemo_overwrite_partitions AS (VALUES ('-32768'::SMALLINT)) "
              "INSERT INTO dates.shortints SELECT '-32768'::SMALLINT::INTEGER, 11::BIGINT "
              "FROM business.input WHERE user_id=1")
        assert query('SELECT part_key,v FROM dates.shortints ORDER BY part_key NULLS LAST') == [
            ['-32768', '11'], ['32767', '2'], [None, None],
        ]
    restart()
    for operation, receipt in receipts.items():
        assert json.loads(query(f"SELECT pg_catalog.lemo_write_receipt('{operation}')")[0][0]) == receipt
    for name, item in evidence.items():
        assert location(name, 'dates') == item['metadata']
        item['receipt_survived_restart'] = True
    return evidence


def exercise_day_overwrite(query, failed, location, concurrent, restart, case=None):
    query('CREATE SCHEMA dates')
    evidence, receipts = {}, {}
    first_day, second_day = "DATE '1969-12-31'", "DATE '1970-01-01'"
    layouts = [
        ('overwrite_days', 'timestamp', "TIMESTAMP '1969-12-31 23:59:59.999999'",
         "TIMESTAMP '1970-01-01 00:00:00'", "TIMESTAMP '1969-12-31 00:00:00'"),
        ('overwrite_utc_days', 'timestamptz', "TIMESTAMPTZ '1970-01-01 07:59:59.999999+08'",
         "TIMESTAMPTZ '1970-01-01 08:00:00+08'", "TIMESTAMPTZ '1969-12-30 16:00:00-08'"),
    ]
    if case is not None and case not in {row[0] for row in layouts}:
        raise ValueError(f'Unknown day overwrite case: {case}')
    for index, (name, kind, last, next_day, midnight) in enumerate(layouts):
        if case not in (None, name):
            continue
        target = f'dates.{name}'
        query(f"CREATE TABLE {target} (part_key {kind}, v BIGINT) "
              "WITH (lemo_partition_by = 'part_key', lemo_partition_transform = 'day')")
        query(f'INSERT INTO {target} SELECT CASE WHEN user_id=1 THEN {last} '
              f'WHEN user_id=2 THEN {next_day} END, COALESCE(user_id,3::bigint) FROM business.input')
        old = StaticTable.from_metadata(location(name, 'dates'))

        def append(value, payload):
            return f'INSERT INTO {target} SELECT {value}, {payload}::bigint FROM business.input WHERE user_id=1'

        def overwrite(values, value=midnight, predicate='user_id=1'):
            return (f'WITH lemo_overwrite_partitions AS (VALUES {values}) INSERT INTO {target} '
                    f'SELECT {value}, 11::bigint FROM business.input WHERE {predicate}')

        before = location(name, 'dates')
        failed(overwrite(f'({first_day})', next_day), '22023')
        failed(overwrite(f'({last})'), '0A000')
        assert location(name, 'dates') == before
        concurrent(overwrite(f'({first_day})'), append(last, 1), '40001')
        assert query(f'SELECT v FROM {target} ORDER BY v') == [['1'], ['1'], ['2'], ['3']]
        concurrent(overwrite(f'({first_day})'), append(next_day, 2), None)
        assert query(f'SELECT v FROM {target} ORDER BY v') == [['2'], ['2'], ['3'], ['11']]
        assert sorted(old.scan().to_arrow()['v'].to_pylist()) == [1, 2, 3]

        operation = f'000000000000000000000000da00000{index}'
        query(f"SET lemo.query_write_operation_id = '{operation}'")
        query(overwrite(f'({first_day}),(NULL)', predicate='false'))
        query('RESET lemo.query_write_operation_id')
        assert query(f'SELECT v FROM {target} ORDER BY v') == [['2'], ['2']]
        cleared = location(name, 'dates')
        noop = f'000000000000000000000000da00001{index}'
        query(f"SET lemo.query_write_operation_id = '{noop}'")
        query(overwrite(f'({first_day})', predicate='false'))
        query('RESET lemo.query_write_operation_id')
        assert location(name, 'dates') == cleared
        receipts[noop] = json.loads(query(f"SELECT pg_catalog.lemo_write_receipt('{noop}')")[0][0])
        assert receipts[noop]['state'] == 'committed'
        assert receipts[noop]['receipt']['metadata'] == cleared and receipts[noop]['receipt']['rows'] == '0'
        receipts[operation] = json.loads(query(f"SELECT pg_catalog.lemo_write_receipt('{operation}')")[0][0])
        assert receipts[operation]['state'] == 'committed' and receipts[operation]['receipt']['rows'] == '0'
        query(overwrite(f'({second_day})', predicate='user_id=999'))
        assert query(f'SELECT count(*) FROM {target}') == [['0']]
        evidence[name] = dict(metadata=location(name, 'dates'), same_day_conflict=True,
                              adjacent_day_append_preserved=True, old_snapshot_readable=True,
                              outside_scope_rejected=True, empty_clear=True, empty_noop=True)
    restart()
    for operation, receipt in receipts.items():
        assert json.loads(query(f"SELECT pg_catalog.lemo_write_receipt('{operation}')")[0][0]) == receipt
    for name, item in evidence.items():
        assert location(name, 'dates') == item['metadata']
        item['receipt_survived_restart'] = True
    return evidence


def exercise_rewrites(query, location, rewrite, case=None):
    query('CREATE SCHEMA dates')
    evidence = {}
    day_cases = [
        ('day_timestamps', 'timestamp', "TIMESTAMP '1969-12-31 23:59:59.999999'",
         "TIMESTAMP '1970-01-01 00:00:00'"),
        ('day_instants', 'timestamptz', "TIMESTAMPTZ '1970-01-01 07:59:59.999999+08'",
         "TIMESTAMPTZ '1970-01-01 08:00:00+08'"),
    ]
    cases = identity_cases() + day_cases
    if case is not None and case not in ('rewrite_multi', 'rewrite_unpartitioned', *(row[0] for row in cases)):
        raise ValueError(f'Unknown typed rewrite case: {case}')
    for index, (name, kind, first, second) in enumerate(cases):
        if case not in (None, name):
            continue
        table_name = 'rewrite_' + name
        target = 'dates.' + table_name
        transform = ", lemo_partition_transform = 'day'" if name.startswith('day_') else ''
        query(f"CREATE TABLE {target} (part_key {kind}, v BIGINT) "
              f"WITH (lemo_partition_by = 'part_key'{transform})")
        insert = (f'INSERT INTO {target} SELECT (CASE WHEN user_id=1 THEN {first} '
                  f'WHEN user_id=2 THEN {second} END)::{kind}, COALESCE(user_id,3::bigint) FROM business.input')
        query(insert)
        query(insert)
        before = location(table_name, 'dates')
        native = StaticTable.from_metadata(before)
        groups = {}
        for task in native.scan().plan_files():
            value = task.file.partition[0]
            token = struct.pack('!f' if kind == 'real' else '!d', value) if isinstance(value,float) else value
            groups.setdefault(token, []).append(task.file.file_path)
        assert len(groups) == 3 and all(len(files) == 2 for files in groups.values()), (name, groups)
        selected = next(files for key, files in groups.items() if key is not None)
        outside = {path for files in groups.values() for path in files} - set(selected)
        expected = Counter(map(tuple, query(f'SELECT v FROM {target}')))
        rewrite(table_name, index, selected, None)
        assert location(table_name, 'dates') != before
        files = {task.file.file_path for task in StaticTable.from_metadata(location(table_name, 'dates')).scan().plan_files()}
        assert len(files) == 5 and outside <= files and not set(selected) & files, (name, files)
        assert Counter(map(tuple, query(f'SELECT v FROM {target}'))) == expected
        assert native.scan().to_arrow().num_rows == 6, 'rewrite invalidated the old snapshot'
        # Use current live files from two distinct partition groups.
        live_groups = {}
        for task in StaticTable.from_metadata(location(table_name, 'dates')).scan().plan_files():
            value = task.file.partition[0]
            token = struct.pack('!f' if kind == 'real' else '!d', value) if isinstance(value,float) else value
            live_groups.setdefault(token, []).append(task.file.file_path)
        crossed = [group[0] for group in list(live_groups.values())[:2]]
        unchanged = location(table_name, 'dates')
        rewrite(table_name,index,crossed,'cross-partition')
        assert location(table_name, 'dates') == unchanged, 'cross-partition rewrite changed the head'
        # Automatic preview must now select another same-partition group for every type.
        rewrite(table_name,index,[], 'preview')
        assert len(list(StaticTable.from_metadata(location(table_name, 'dates')).scan().plan_files())) == 4
        assert Counter(map(tuple, query(f'SELECT v FROM {target}'))) == expected
        evidence[name] = dict(row_count=6, old_snapshot_readable=True, outside_files_preserved=True,
                              cross_partition_rejected=True, automatic_preview=True)
    index = len(cases)
    if case in (None, 'rewrite_multi'):
        name = 'rewrite_multi'
        query("CREATE TABLE dates.rewrite_multi (a BIGINT, b TEXT, c BIGINT, v BIGINT) "
              "WITH (lemo_partition_spec = 'identity(a), identity(b), identity(c)')")
        for _ in range(2):
            query("INSERT INTO dates.rewrite_multi "
                  "SELECT CASE WHEN user_id IS NULL THEN 2 ELSE 1 END::bigint, "
                  "'x'::text, COALESCE(user_id, 3::bigint), "
                  "COALESCE(user_id, 3::bigint) FROM business.input")
        before = StaticTable.from_metadata(location(name, 'dates'))
        groups = {}
        for task in before.scan().plan_files():
            key = tuple(task.file.partition[i] for i in range(3))
            groups.setdefault(key, []).append(task.file.file_path)
        assert set(groups) == {(1, 'x', 1), (1, 'x', 2), (2, 'x', 3)}
        assert all(len(paths) == 2 for paths in groups.values()), groups
        rewrite(name, index, [groups[1, 'x', 1][0], groups[1, 'x', 2][0]], 'cross-partition')
        assert location(name, 'dates') == before.metadata_location
        rewrite(name, index, groups[1, 'x', 1], None)
        live = {task.file.file_path for task in StaticTable.from_metadata(location(name, 'dates')).scan().plan_files()}
        assert len(live) == 5 and set(groups[1, 'x', 2] + groups[2, 'x', 3]) <= live, live
        rewrite(name, index, [], 'preview')
        after = StaticTable.from_metadata(location(name, 'dates'))
        assert len(list(after.scan().plan_files())) == 4
        assert sorted(after.scan().to_arrow()['v'].to_pylist()) == [1, 1, 2, 2, 3, 3]
        evidence[name] = dict(row_count=6, cross_partition_rejected=True, automatic_preview=True)
    if case in (None, 'rewrite_unpartitioned'):
        name = 'rewrite_unpartitioned'
        query(f'CREATE TABLE dates.{name} (v BIGINT)')
        for value in (1, 2):
            query(f'INSERT INTO dates.{name} SELECT {value}::bigint FROM business.input WHERE user_id=1')
        before = StaticTable.from_metadata(location(name, 'dates'))
        paths = [task.file.file_path for task in before.scan().plan_files()]
        assert len(paths) == 2
        rewrite(name, index + 1, paths, None)
        after = StaticTable.from_metadata(location(name, 'dates'))
        live = {task.file.file_path for task in after.scan().plan_files()}
        assert len(live) == 1 and not live.intersection(paths), live
        assert query(f'SELECT v FROM dates.{name} ORDER BY v') == [['1'], ['2']]
        assert sorted(before.scan().to_arrow()['v'].to_pylist()) == [1, 2]
        evidence[name] = dict(row_count=2, old_snapshot_readable=True)
    return evidence


def exercise_automatic_rewrites(query, location, checked_directory, checks, restart_selector=None, case=None):
    """Exercise each layout alongside the fixture's single-file dates.input."""
    layouts = [
        ('auto_unpartitioned', '', '1::bigint', None),
        ('auto_identity', "WITH (lemo_partition_by = 'part_key')", '1::bigint', '2::bigint'),
        ('auto_day', "WITH (lemo_partition_by = 'part_key', lemo_partition_transform = 'day')",
         "TIMESTAMPTZ '1970-01-01 07:59:59.999999+08'", "TIMESTAMPTZ '1970-01-01 08:00:00+08'"),
    ]
    if case is not None and case not in ('auto_multi', *(row[0] for row in layouts)):
        raise ValueError(f'Unknown automatic rewrite case: {case}')
    evidence = {}
    for name, options, selected, adjacent in layouts:
        if case not in (None, name):
            continue
        target = 'dates.' + name
        kind = 'timestamptz' if name == 'auto_day' else 'bigint'
        query(f'CREATE TABLE {target} (part_key {kind}, v BIGINT) {options}')

        def append(key, value):
            query(f'INSERT INTO {target} SELECT {key}, {value}::bigint FROM business.input WHERE user_id=1')

        outside = set()
        if adjacent:
            append(adjacent, 99)
            old = StaticTable.from_metadata(location(name, 'dates'))
            outside = {task.file.file_path for task in old.scan().plan_files()}
        append(selected, 1)
        append(selected, 2)
        # Fewer than the configured minimum cannot schedule these tiny files.
        metadata = location(name, 'dates')
        before = StaticTable.from_metadata(metadata)
        assert len(list(before.scan().plan_files())) == 2 + len(outside)
        snapshot = before.current_snapshot().snapshot_id
        deadline = time.monotonic() + 30
        while True:
            records = (path.read_text().splitlines() for path in checked_directory.glob('[0-9a-f]' * 64))
            if any(lines[-1].split()[0] == str(snapshot) for lines in records):
                break
            assert time.monotonic() < deadline, (name, snapshot)
            time.sleep(.1)
        preview = ('preview', name, snapshot)
        acknowledged = ('finished', name, metadata)
        deadline = time.monotonic() + 30
        while acknowledged not in checks:
            assert time.monotonic() < deadline, (name, snapshot, 'check not acknowledged')
            time.sleep(.1)
        poll = ('poll', 'dates', None)
        next_checks = checks.count(poll) + 2
        deadline = time.monotonic() + 30
        while checks.count(poll) < next_checks:
            assert time.monotonic() < deadline, (name, snapshot, checks.count(poll))
            time.sleep(.1)
        assert checks.count(preview) == 1, (name, snapshot, checks.count(preview))
        if restart_selector:
            restart_selector()
            restart_selector = None
        append(selected, 3)
        deadline = time.monotonic() + 45
        while True:
            after = StaticTable.from_metadata(location(name, 'dates'))
            if after.current_snapshot().summary.operation.value == 'replace':
                break
            assert time.monotonic() < deadline, (name, after.current_snapshot())
            time.sleep(.1)
        live = {task.file.file_path for task in after.scan().plan_files()}
        assert outside <= live and len(live) == 1 + len(outside), (name, live, outside)
        old_files = {task.file.file_path for task in before.scan().plan_files()}
        assert not (old_files - outside) & live, (name, old_files, live)
        expected = [1, 2, 3] + ([99] if adjacent else [])
        assert sorted(after.scan().to_arrow()['v'].to_pylist()) == expected, name
        assert sorted(before.scan().to_arrow()['v'].to_pylist()) == [v for v in expected if v != 3], name
        evidence[name] = {'snapshot': after.current_snapshot().snapshot_id, 'files': len(live),
                          'rows': expected, 'unchanged_snapshot_previews': checks.count(preview)}
    if case in (None, 'auto_multi'):
        name = 'auto_multi'
        query("CREATE TABLE dates.auto_multi (a BIGINT, b TEXT, c BIGINT, v BIGINT) "
              "WITH (lemo_partition_spec = 'identity(a), identity(b), identity(c)')")
        query("INSERT INTO dates.auto_multi SELECT 1::bigint, 'x'::text, user_id + 1::bigint, "
              "user_id + 97::bigint FROM business.input WHERE user_id IS NOT NULL")
        outside = {task.file.file_path for task in StaticTable.from_metadata(location(name, 'dates')).scan().plan_files()}
        for value in (1, 2, 3):
            query(f"INSERT INTO dates.auto_multi SELECT 1::bigint, 'x'::text, 1::bigint, {value}::bigint "
                  "FROM business.input WHERE user_id = 1")
        deadline = time.monotonic() + 45
        while True:
            after = StaticTable.from_metadata(location(name, 'dates'))
            if after.current_snapshot().summary.operation.value == 'replace':
                break
            assert time.monotonic() < deadline, (name, after.current_snapshot())
            time.sleep(.1)
        live = {task.file.file_path for task in after.scan().plan_files()}
        assert outside <= live and len(live) == 3, (live, outside)
        expected = [1, 2, 3, 98, 99]
        assert sorted(after.scan().to_arrow()['v'].to_pylist()) == expected
        evidence[name] = {'snapshot': after.current_snapshot().snapshot_id, 'files': len(live), 'rows': expected}
    return evidence
