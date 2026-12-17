"""SQL, Worker and TM acceptance for managed identity partitions."""
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
import json
import math
import shlex
import urllib.request
import sqlite3
import time
from uuid import UUID
from urllib.parse import urlsplit
from urllib.error import HTTPError

import pyarrow.parquet as pq

from pyiceberg.table import StaticTable


def check_identity_files(location, table, column, field_type, partition_value, normalize=lambda value: value):
    native = StaticTable.from_metadata(location(table, 'dates'))
    spec, = native.spec().fields
    assert spec.source_id == native.schema().find_field(column).field_id
    assert str(spec.transform) == 'identity'
    assert str(native.spec().partition_type(native.schema()).fields[0].field_type) == field_type
    observed = Counter()
    for task in native.scan().plan_files():
        file = task.file
        with native.io.new_input(file.file_path).open() as stream:
            rows = pq.ParquetFile(stream).read(columns=[column])[column].to_pylist()
        assert len(rows) == file.record_count
        key = file.partition[0]
        expected = None if key is None else normalize(partition_value(key))
        assert {None if row is None else normalize(row) for row in rows} == {expected}, (table, key, rows)
        observed[None if key is None else normalize(key)] += len(rows)
    return observed


def exercise_date(query, location):
    query('CREATE SCHEMA dates')
    for table, options in (
        ('events', "lemo_partition_by = 'biz_date'"),
        ('events_spec', "lemo_partition_spec = 'identity(biz_date)'"),
    ):
        query(f"CREATE TABLE dates.{table} (biz_date DATE, v BIGINT) WITH ({options})")
        assert query(f'SELECT COUNT(*) FROM dates.{table}') == [['0']], table
        assert query(f'SELECT biz_date, v FROM dates.{table} WHERE biz_date IS NULL') == [], table
        assert not list(StaticTable.from_metadata(location(table, 'dates')).scan().plan_files()), table
        empty_insert = (
            f"INSERT INTO dates.{table} "
            "SELECT DATE '1970-01-01', user_id FROM business.input WHERE false"
        )
        before = location(table, 'dates')
        assert query(empty_insert) == [], table
        assert location(table, 'dates') == before, table
        assert query(f'SELECT COUNT(*) FROM dates.{table}') == [['0']], table
        query(f"INSERT INTO dates.{table} SELECT DATE '1969-12-31', user_id FROM business.input WHERE user_id = 1")
        query(f"INSERT INTO dates.{table} SELECT CASE WHEN user_id = 1 THEN DATE '1969-12-31' "
              "WHEN user_id = 2 THEN DATE '1970-01-02' END, user_id FROM business.input")
        before = location(table, 'dates')
        assert query(empty_insert) == [], table
        assert location(table, 'dates') == before, table
        observed = check_identity_files(location, table, 'biz_date', 'date',
                                        lambda days: date(1970, 1, 1) + timedelta(days=days))
        assert observed == Counter({-1: 2, 1: 1, None: 1}), observed
        assert Counter(map(tuple, query(f'SELECT biz_date, v FROM dates.{table}'))) == Counter({
            ('1969-12-31', '1'): 2, ('1970-01-02', '2'): 1, (None, None): 1,
        })
        for predicate, expected in (
            ("biz_date = DATE '1969-12-31'", [("1",), ("1",)]),
            ("biz_date = DATE '1970-01-01'", []),
            ("biz_date < DATE '1970-01-01'", [("1",), ("1",)]),
            ("biz_date >= DATE '1970-01-01'", [("2",)]),
            ("biz_date IS NULL", [(None,)]),
            ("biz_date IS NOT NULL", [("1",), ("1",), ("2",)]),
        ):
            sql = f"SELECT v FROM dates.{table} WHERE {predicate}"
            assert Counter(map(tuple, query(sql))) == Counter(expected), sql


def exercise_day(query, location):
    for table_base, sql_type, before, previous, midnight in [
        ('day_timestamps', 'TIMESTAMP', '1969-12-31 23:59:59.999999',
         '1969-12-31 12:00:00', '1970-01-01 00:00:00'),
        ('day_instants', 'TIMESTAMPTZ', '1970-01-01 07:59:59.999999+08',
         '1969-12-31 20:00:00+08', '1970-01-01 08:00:00+08'),
    ]:
        for table, options in (
            (table_base, "lemo_partition_by = 'part_key', lemo_partition_transform = 'day'"),
            (f'{table_base}_spec', "lemo_partition_spec = 'day(part_key)'"),
        ):
            query(f"CREATE TABLE dates.{table} (part_key {sql_type}, v BIGINT) WITH ({options})")
            assert query(f'SELECT COUNT(*) FROM dates.{table}') == [['0']], table
            assert query(f'SELECT part_key, v FROM dates.{table} WHERE part_key IS NULL') == [], table
            assert not list(StaticTable.from_metadata(location(table, 'dates')).scan().plan_files()), table
            query('SET lemo.query_partitions=1')
            try:
                query(f"INSERT INTO dates.{table} SELECT CASE WHEN user_id = 1 THEN {sql_type} '{before}' "
                      f"WHEN user_id = 2 THEN {sql_type} '{previous}' END, user_id FROM business.input")
                query(f"INSERT INTO dates.{table} SELECT {sql_type} '{midnight}', user_id "
                      "FROM business.input WHERE user_id = 1")
            finally:
                query('RESET lemo.query_partitions')
            native = StaticTable.from_metadata(location(table, 'dates'))
            spec, = native.spec().fields
            assert str(spec.transform) == 'day' and spec.source_id == native.schema().find_field('part_key').field_id
            observed = Counter()
            for task in native.scan().plan_files():
                file = task.file
                observed[file.partition[0]] += file.record_count
                with native.io.new_input(file.file_path).open() as stream:
                    timestamps = pq.ParquetFile(stream).read(columns=['part_key'])['part_key'].to_pylist()
                assert {None if value is None else (value.date() - date(1970, 1, 1)).days
                        for value in timestamps} == {file.partition[0]}
            assert observed == Counter({-1: 2, 0: 1, None: 1}), observed
            for predicate, expected in (
                (f"part_key = {sql_type} '{before}'", [("1",)]),
                (f"part_key = {sql_type} '{previous}'", [("2",)]),
                (f"part_key < {sql_type} '{midnight}'", [("1",), ("2",)]),
                (f"part_key >= {sql_type} '{midnight}'", [("1",)]),
                ("part_key IS NULL", [(None,)]),
                ("part_key IS NOT NULL", [("1",), ("1",), ("2",)]),
            ):
                sql = f"SELECT v FROM dates.{table} WHERE {predicate}"
                assert Counter(map(tuple, query(sql))) == Counter(expected), sql


def exercise_interleaved_append(query, location):
    query("CREATE TABLE dates.interleaved (part_key BIGINT, v BIGINT) WITH (lemo_partition_by = 'part_key')")
    query('SET lemo.query_partitions=1')
    try:
        # Seventeen keys, including NULL, recur across multiple native batches.
        query("INSERT INTO dates.interleaved SELECT NULLIF(i % 17, 0), i "
              "FROM generate_series(1::bigint, 5100::bigint) AS input(i)")
    finally:
        query('RESET lemo.query_partitions')
    observed = check_identity_files(location, 'interleaved', 'part_key', 'long', int)
    assert observed == Counter({key or None: 300 for key in range(17)}), observed
    native = StaticTable.from_metadata(location('interleaved', 'dates'))
    assert len(list(native.scan().plan_files())) == 17
    assert query('SELECT COUNT(*), SUM(v) FROM dates.interleaved') == [['5100', '13007550']]

    query("CREATE TABLE dates.bigint_spec (part_key BIGINT, v BIGINT) "
          "WITH (lemo_partition_spec = 'identity(part_key)')")
    query("INSERT INTO dates.bigint_spec SELECT CASE user_id "
          "WHEN 1 THEN '-9223372036854775808'::bigint WHEN 2 THEN '9223372036854775807'::bigint END, "
          "user_id FROM business.input")
    assert check_identity_files(location, 'bigint_spec', 'part_key', 'long', int) == Counter({
        -9223372036854775808: 1, 9223372036854775807: 1, None: 1,
    })
    assert Counter(map(tuple, query('SELECT part_key, v FROM dates.bigint_spec'))) == Counter({
        ('-9223372036854775808', '1'): 1, ('9223372036854775807', '2'): 1, (None, None): 1,
    })


def exercise_integer(query, location):
    query("CREATE TABLE dates.integers (part_key INTEGER, v BIGINT) WITH (lemo_partition_by = 'part_key')")
    query("INSERT INTO dates.integers SELECT '-2147483648'::integer, user_id FROM business.input WHERE user_id = 1")
    query("INSERT INTO dates.integers SELECT CASE WHEN user_id = 1 THEN '-2147483648'::integer "
          "WHEN user_id = 2 THEN 2147483647 END, user_id FROM business.input")
    observed = check_identity_files(location, 'integers', 'part_key', 'int', int)
    assert observed == Counter({-2147483648: 2, 2147483647: 1, None: 1}), observed
    assert Counter(map(tuple, query('SELECT part_key, v FROM dates.integers'))) == Counter({
        ('-2147483648', '1'): 2, ('2147483647', '2'): 1, (None, None): 1,
    })
    query("CREATE TABLE dates.single_spec (part_key INTEGER, v BIGINT) "
          "WITH (lemo_partition_spec = 'identity(part_key)')")
    query('INSERT INTO dates.single_spec SELECT 7::INTEGER, user_id FROM business.input WHERE user_id=1')
    assert check_identity_files(location, 'single_spec', 'part_key', 'int', int) == Counter({7: 1})
    assert query('SELECT part_key,v FROM dates.single_spec') == [['7', '1']]

TEXT_PREFIX = '共同前缀' * 100
TEXT_KEYS = (TEXT_PREFIX + 'a', TEXT_PREFIX + 'b')


def exercise_text(query, location):
    first, second = TEXT_KEYS
    for table, options in (
        ('strings', "lemo_partition_by = 'part_key'"),
        ('strings_spec', "lemo_partition_spec = 'identity(part_key)'"),
    ):
        query(f"CREATE TABLE dates.{table} (part_key TEXT, v BIGINT) WITH ({options})")
        query(f"INSERT INTO dates.{table} SELECT '{first}'::text, user_id FROM business.input WHERE user_id = 1")
        query(f"INSERT INTO dates.{table} SELECT CASE WHEN user_id = 1 THEN '{first}'::text "
              f"WHEN user_id = 2 THEN '{second}'::text END, user_id FROM business.input")
        query(f"INSERT INTO dates.{table} SELECT ''::text, user_id FROM business.input WHERE user_id = 1")
        observed = check_identity_files(location, table, 'part_key', 'string', str)
        assert observed == Counter({first: 2, second: 1, '': 1, None: 1}), observed
        assert Counter(map(tuple, query(f'SELECT part_key, v FROM dates.{table}'))) == Counter({
            (first, '1'): 2, (second, '2'): 1, ('', '1'): 1, (None, None): 1,
        })


DECIMAL_KEYS = ('-90000000000000000000000000000000.000001', '90000000000000000000000000000000.000001')


def exercise_boolean_decimal(query, location):
    for table, options in (
        ('booleans', "lemo_partition_by = 'part_key'"),
        ('booleans_spec', "lemo_partition_spec = 'identity(part_key)'"),
    ):
        query(f"CREATE TABLE dates.{table} (part_key BOOLEAN, v BIGINT) WITH ({options})")
        query(f"INSERT INTO dates.{table} SELECT false, user_id FROM business.input WHERE user_id = 1")
        query(f"INSERT INTO dates.{table} SELECT CASE WHEN user_id = 1 THEN false WHEN user_id = 2 THEN true END, "
              "user_id FROM business.input")
        assert check_identity_files(location, table, 'part_key', 'boolean', bool) == Counter({
            False: 2, True: 1, None: 1,
        })
        assert Counter(map(tuple, query(f'SELECT part_key, v FROM dates.{table}'))) == Counter({
            ('f', '1'): 2, ('t', '2'): 1, (None, None): 1,
        })

    cases = [(9, 4, '-99999.9999', '99999.9999'),
             (18, 4, '-99999999999999.9999', '99999999999999.9999'),
             (38, 6, *DECIMAL_KEYS)]
    for width, scale, first, second in cases:
        for table, options in (
            (f'decimals{width}', "lemo_partition_by = 'part_key'"),
            (f'decimals{width}_spec', "lemo_partition_spec = 'identity(part_key)'"),
        ):
            sql_type = f'numeric({width},{scale})'
            query(f"CREATE TABLE dates.{table} (part_key {sql_type}, v BIGINT) WITH ({options})")
            query(f"INSERT INTO dates.{table} SELECT '{first}'::{sql_type}, user_id FROM business.input WHERE user_id = 1")
            query(f"INSERT INTO dates.{table} SELECT (CASE WHEN user_id = 1 THEN '{first}'::{sql_type} "
                  f"WHEN user_id = 2 THEN '{second}'::{sql_type} END)::{sql_type}, user_id FROM business.input")
            assert check_identity_files(location, table, 'part_key', f'decimal({width}, {scale})', Decimal) == Counter({
                Decimal(first): 2, Decimal(second): 1, None: 1,
            })
            assert Counter(map(tuple, query(f'SELECT part_key, v FROM dates.{table}'))) == Counter({
                (first, '1'): 2, (second, '2'): 1, (None, None): 1,
            })


TIMESTAMP_KEYS = ("TIMESTAMP '1969-12-31 23:59:59.999999'", "TIMESTAMP '1970-01-01 00:00:00.000001'")
TIMESTAMPTZ_KEYS = ("TIMESTAMPTZ '1970-01-01 01:59:59.999999+02'",
                    "TIMESTAMPTZ '1970-01-01 00:00:00.000001+00'")
BINARY_KEYS = (b'\x00\xff' * 170 + b'a', b'\x00\xff' * 170 + b'b')


def binary_sql(value):
    return f"'\\x{value.hex()}'::bytea"


def exercise_temporal_binary_float(query, location):
    def float_key(value):
        if math.isnan(value):
            return 'nan'
        if value == 0:
            return '-0' if math.copysign(1, value) < 0 else '+0'
        return value

    for suffix, options in (
        ('', "lemo_partition_by = 'part_key'"),
        ('_spec', "lemo_partition_spec = 'identity(part_key)'"),
    ):
        for table_base, sql_type, keys, alternate, iceberg_type, epoch in (
            ('timestamps', 'timestamp', TIMESTAMP_KEYS, TIMESTAMP_KEYS[0], 'timestamp', datetime(1970, 1, 1)),
            ('instants', 'timestamptz', TIMESTAMPTZ_KEYS, "TIMESTAMPTZ '1969-12-31 23:59:59.999999+00'",
             'timestamptz', datetime(1970, 1, 1, tzinfo=timezone.utc)),
        ):
            table = table_base + suffix
            first, second = keys
            query(f"CREATE TABLE dates.{table} (part_key {sql_type}, v BIGINT) WITH ({options})")
            query(f"INSERT INTO dates.{table} SELECT {first}, user_id FROM business.input WHERE user_id = 1")
            query(f"INSERT INTO dates.{table} SELECT CASE WHEN user_id = 1 THEN {alternate} "
                  f"WHEN user_id = 2 THEN {second} END, user_id FROM business.input")
            observed = check_identity_files(location, table, 'part_key', iceberg_type,
                                            lambda us: epoch + timedelta(microseconds=us))
            assert observed == Counter({-1: 2, 1: 1, None: 1}), observed
            assert Counter(map(tuple, query(f'SELECT v FROM dates.{table} WHERE part_key = {first}'))) == Counter({('1',): 2})
            assert query(f'SELECT v FROM dates.{table} WHERE part_key = {second}') == [['2']]

        table = "blobs" + suffix
        first, second = map(binary_sql, BINARY_KEYS)
        query(f"CREATE TABLE dates.{table} (part_key BYTEA, v BIGINT) WITH ({options})")
        query(f"INSERT INTO dates.{table} SELECT {first}, user_id FROM business.input WHERE user_id = 1")
        query(f"INSERT INTO dates.{table} SELECT CASE WHEN user_id = 1 THEN {first} "
              f"WHEN user_id = 2 THEN {second} END, user_id FROM business.input")
        query(f"INSERT INTO dates.{table} SELECT ''::bytea, user_id FROM business.input WHERE user_id = 1")
        observed = check_identity_files(location, table, 'part_key', 'binary', bytes)
        assert observed == Counter({BINARY_KEYS[0]: 2, BINARY_KEYS[1]: 1, b'': 1, None: 1}), observed
        assert query(f'SELECT v FROM dates.{table} WHERE part_key = {second}') == [['2']]
        assert query(f"SELECT v FROM dates.{table} WHERE part_key = ''::bytea") == [['1']]

        for table_base, sql_type, iceberg_type in [('reals', 'real', 'float'), ('doubles', 'double precision', 'double')]:
            table = table_base + suffix
            query(f"CREATE TABLE dates.{table} (part_key {sql_type}, v BIGINT) WITH ({options})")
            query(f"INSERT INTO dates.{table} SELECT CASE WHEN user_id = 1 THEN '-0'::{sql_type} "
                  f"WHEN user_id = 2 THEN '0'::{sql_type} END, user_id FROM business.input")
            query(f"INSERT INTO dates.{table} SELECT CASE WHEN user_id = 1 THEN 'NaN'::{sql_type} "
                  f"WHEN user_id = 2 THEN '2.25'::{sql_type} END, user_id FROM business.input WHERE user_id IS NOT NULL")
            query(f"INSERT INTO dates.{table} SELECT CASE WHEN user_id = 1 THEN 'Infinity'::{sql_type} "
                  f"ELSE '-Infinity'::{sql_type} END, user_id FROM business.input WHERE user_id IS NOT NULL")
            observed = check_identity_files(location, table, 'part_key', iceberg_type, float, float_key)
            assert observed == Counter({'-0': 1, '+0': 1, 'nan': 1, 2.25: 1, math.inf: 1, -math.inf: 1, None: 1}), observed
            assert query(f"SELECT count(*) FROM dates.{table} WHERE part_key = '0'::{sql_type}") == [['2']]
            assert query(f"SELECT count(*) FROM dates.{table} WHERE part_key = 'NaN'::{sql_type}") == [['1']]


UUID_KEYS = ('00000000-0000-0000-0000-000000000000', '80000000-0000-0000-0000-000000000001',
             'ffffffff-ffff-ffff-ffff-ffffffffffff', '00000000-0000-0000-8000-000000000000')


def uuid_text(value):
    return str(UUID(bytes=value)) if isinstance(value, bytes) else str(value)


def exercise_time_uuid_smallint(query, location, client):
    for suffix, options in (
        ('', "lemo_partition_by = 'part_key'"),
        ('_spec', "lemo_partition_spec = 'identity(part_key)'"),
    ):
        times_table = 'times' + suffix
        uuids_table = 'uuids' + suffix
        shortints_table = 'shortints' + suffix
        query(f"CREATE TABLE dates.{times_table} (part_key TIME, v BIGINT) WITH ({options})")
        query(f"INSERT INTO dates.{times_table} SELECT TIME '00:00:00', user_id FROM business.input WHERE user_id = 1")
        query(f"INSERT INTO dates.{times_table} SELECT CASE WHEN user_id = 1 THEN TIME '00:00:00' "
              "WHEN user_id = 2 THEN TIME '00:00:00.000001' END, user_id FROM business.input")
        query(f"INSERT INTO dates.{times_table} SELECT TIME '23:59:59.999999', user_id FROM business.input WHERE user_id = 1")
        epoch = datetime(1970, 1, 1)
        observed = check_identity_files(location, times_table, 'part_key', 'time',
                                        lambda us: (epoch + timedelta(microseconds=us)).time())
        assert observed == Counter({0: 2, 1: 1, 86399999999: 1, None: 1}), observed
        assert query(f"SELECT v FROM dates.{times_table} WHERE part_key = TIME '00:00:00.000001'") == [['2']]
        assert query(f"SELECT part_key FROM dates.{times_table} WHERE part_key > TIME '23:59:59'") == [['23:59:59.999999']]

        first, second, last, low_sign = UUID_KEYS
        query(f"CREATE TABLE dates.{uuids_table} (part_key UUID, v BIGINT) WITH ({options})")
        query(f"INSERT INTO dates.{uuids_table} SELECT '{first}'::uuid, user_id FROM business.input WHERE user_id = 1")
        query(f"INSERT INTO dates.{uuids_table} SELECT CASE WHEN user_id = 1 THEN '{first}'::uuid "
              f"WHEN user_id = 2 THEN '{second}'::uuid END, user_id FROM business.input")
        query(f"INSERT INTO dates.{uuids_table} SELECT '{last.upper()}'::uuid, user_id FROM business.input WHERE user_id = 1")
        query(f"INSERT INTO dates.{uuids_table} SELECT '{low_sign}'::uuid, user_id FROM business.input WHERE user_id = 1")
        observed = check_identity_files(location, uuids_table, 'part_key', 'uuid',
                                        lambda value: UUID(uuid_text(value)), uuid_text)
        assert observed == Counter({first: 2, second: 1, last: 1, low_sign: 1, None: 1}), observed
        assert query(f"SELECT v FROM dates.{uuids_table} WHERE part_key = '{second}'::uuid") == [['2']]
        assert query(f"SELECT part_key FROM dates.{uuids_table} WHERE part_key = '{last}'::uuid") == [[last]]

        query(f"CREATE TABLE dates.{shortints_table} (part_key SMALLINT, v BIGINT) WITH ({options})")
        assert query("SELECT format_type(atttypid,atttypmod) FROM pg_attribute "
                     f"WHERE attrelid='dates.{shortints_table}'::regclass AND attname='part_key'") == [['integer']]
        query(f"INSERT INTO dates.{shortints_table} SELECT '-32768'::smallint::integer, user_id FROM business.input WHERE user_id = 1")
        query(f"INSERT INTO dates.{shortints_table} SELECT (CASE WHEN user_id = 1 THEN '-32768'::smallint "
              "WHEN user_id = 2 THEN '32767'::smallint END)::integer, user_id FROM business.input")
        observed = check_identity_files(location, shortints_table, 'part_key', 'int', int)
        assert observed == Counter({-32768: 2, 32767: 1, None: 1}), observed
        assert query(f'SELECT v FROM dates.{shortints_table} WHERE part_key = 32767') == [['2']]

    # The same schema mappings also work for ordinary, unpartitioned columns.
    query("CREATE TABLE dates.scalars (clock TIME, identifier UUID, value SMALLINT)")
    query(f"INSERT INTO dates.scalars SELECT TIME '12:34:56.000001', '{second}'::uuid, "
          "'32767'::smallint::integer FROM business.input WHERE user_id = 1")
    assert query('SELECT clock,identifier,value FROM dates.scalars') == [['12:34:56.000001', second, '32767']]
    query('ALTER TABLE dates.scalars ADD COLUMN small_value SMALLINT')
    query('ALTER TABLE dates.scalars ADD COLUMN optional_clock TIME')
    query('ALTER TABLE dates.scalars ADD COLUMN optional_uuid UUID')
    assert query('SELECT small_value,optional_clock,optional_uuid FROM dates.scalars') == [[None, None, None]]
    # Standard Iceberg TIME partition sources retain their narrower domain.
    before = location('times', 'dates')
    statement = "INSERT INTO dates.times SELECT TIME '24:00:00', user_id FROM business.input WHERE user_id = 1"
    _, errors, _, _ = client.query(statement)
    assert errors and 'Iceberg TIME' in errors[0]['M'], (statement, errors)
    assert location('times', 'dates') == before, 'invalid partition TIME changed the table head'
    assert query('SELECT count(*) FROM dates.times') == [['5']]
    # The approved ordinary logical TIME domain includes 24:00 (DuckDB
    # time_beyond_day.test). Its original and newly added columns use long storage.
    query(f"INSERT INTO dates.scalars SELECT TIME '24:00:00', '{second}'::uuid, 1, "
          "NULL::integer, TIME '24:00:00', NULL::uuid FROM business.input WHERE user_id = 1")
    assert query('SELECT clock,optional_clock FROM dates.scalars ORDER BY value') == [
        ['24:00:00', '24:00:00'], ['12:34:56.000001', None]]
    assert query('SELECT count(*) FROM dates.scalars') == [['2']]


def exercise(binary, endpoint, store, root, fixture, run, query, client, new_client,
             faults, restart_metadata, workers, replace_worker):
    def sql(statement, args=()):
        with sqlite3.connect(store / 'catalog.db') as db:
            return db.execute(statement, args).fetchall()

    def table(name):
        uri, = sql("SELECT metadata FROM ice_tables WHERE ns='sql_created' AND name=?", (name,))[0]
        return StaticTable.from_metadata(uri)

    def create(name):
        query(f"CREATE TABLE created.{name} (user_id bigint, amount numeric(38,6)) "
              "WITH (lemo_partition_by = 'user_id')")
        native = table(name)
        spec = native.spec()
        assert native.metadata.format_version == 2 and len(spec.fields) == 1
        field, = spec.fields
        assert field.source_id == native.schema().find_field('user_id').field_id
        assert str(field.transform) == 'identity'
        return native.metadata.location

    def insert(name, key='user_id', predicate=''):
        return f'INSERT INTO created.{name} SELECT {key},amount FROM business.input {predicate}'

    def count(name):
        return int(query(f'SELECT COUNT(*) FROM created.{name}')[0][0])

    def check_files(name, expected_rows):
        native = table(name)
        entries = list(native.scan().plan_files())
        assert sum(task.file.record_count for task in entries) == expected_rows
        for task in entries:
            file = task.file
            rows = pq.read_table(fixture.path(file.file_path))['user_id'].to_pylist()
            assert len(rows) == file.record_count
            assert not rows or set(rows) == {file.partition[0]}
        return native

    def opens(location, name, predicate=''):
        start = len(fixture.access)
        actual = int(query(f'SELECT COUNT(*) FROM created.{name} {predicate}')[0][0])
        path = urlsplit(location).path + '/'
        events = [event for event in fixture.access[start:] if event['path'].startswith(path)
                  and event['operation'] == ['OPEN'] and event['redirect']]
        parquet = [event for event in events if event['user'] == ['worker-reader']
                   and event['path'].endswith('.parquet')]
        return actual, {
            'manifests': sum(event['user'] == ['metadata-user'] and event['path'].endswith('.avro')
                             and '/snap-' not in event['path'] for event in events),
            'parquet': len(parquet),
            'parquet_files': len({event['path'] for event in parquet}),
        }

    location = create('pruned')
    for key in (1, 2):
        query(insert('pruned', predicate=f'WHERE user_id={key}'))
    full_count, full = opens(location, 'pruned')
    filtered_count, filtered = opens(location, 'pruned', 'WHERE user_id=2')
    assert (full_count, filtered_count) == (2, 1)
    assert 0 < filtered['manifests'] < full['manifests'], (full, filtered)
    assert 0 < filtered['parquet'] < full['parquet'], (full, filtered)
    assert (full['parquet_files'], filtered['parquet_files']) == (2, 1), (full, filtered)

    expired = table('pruned')
    previous, = sql("SELECT metadata FROM ice_tables WHERE ns='sql_created' AND name='pruned'")[0]
    cutoff = int(time.time() * 1000) + 10000
    run([binary, 'metadata-rpc', endpoint,
         f'expire "local" "sql_created" "pruned" "expire-pruned" "{previous}" {cutoff} 1 2'])
    deadline = time.monotonic() + 10
    while sql("SELECT state FROM ice_maintenance WHERE operation='expire-pruned'") != [('done',)]:
        assert time.monotonic() < deadline
        time.sleep(.05)
    assert table('pruned').current_snapshot().snapshot_id == expired.current_snapshot().snapshot_id
    assert count('pruned') == 2
    query('DROP TABLE created.pruned RESTRICT')
    assert not sql("SELECT 1 FROM ice_tables WHERE ns='sql_created' AND name='pruned'")

    create('partitioned')
    append = insert('partitioned', '-user_id')
    faults['skip_loser_gate'] = True
    faults['lose_closed_attempt'] = True
    try:
        query(append)
    finally:
        faults.pop('skip_loser_gate', None)
        faults.pop('lose_closed_attempt', None)
    loser = faults.pop('closed_loser')
    assert loser.partitioned and len(loser.closed_files) >= 2
    loser_paths = {file.path for file in loser.closed_files}
    assert count('partitioned') == 3
    assert loser_paths.isdisjoint(task.file.file_path for task in check_files('partitioned', 3).scan().plan_files())

    # Restart TM while an append is sealed, then resume exactly that operation.
    faults['fail'] = 'CommitWrite'
    try:
        _, errors, _, _ = client.query(append)
        assert errors and errors[0]['C'] == '08007', errors
    finally:
        faults['fail'] = None
    pending = faults.pop('held_write')
    assert count('partitioned') == 3
    restart_metadata()
    journal = root / 'master/metadata-writes' / pending.operation
    assert 'committed metadata=' in run([binary, 'metadata-resume-job', endpoint, journal])
    assert count('partitioned') == 6
    deadline = time.monotonic() + 10
    while not all(sql("SELECT done FROM ice_aborted_gc WHERE path=?", (uri,)) == [(1,)] for uri in loser_paths):
        assert time.monotonic() < deadline, loser_paths
        time.sleep(.05)

    def concurrent_append(_):
        peer = new_client()
        try:
            _, errors, _, _ = peer.query(append)
            assert not errors, errors
        finally:
            peer.close()

    with ThreadPoolExecutor(max_workers=2) as executor:
        list(executor.map(concurrent_append, range(2)))
    assert count('partitioned') == 12

    faults['drop'] = True
    try:
        query(append)
        assert faults.pop('lost')
    finally:
        faults['drop'] = False
    for uri in loser_paths:
        try:
            fixture.path(uri)
        except HTTPError as error:
            assert error.code == 404, (uri, error)
        else:
            raise AssertionError(('closed loser still exists', uri))

    fixture.fail_after_create_suffix = '-file-1.parquet'
    fixture.fail_after_create = True
    try:
        query(append)
    finally:
        fixture.fail_after_create = False
        fixture.fail_after_create_suffix = None
    assert fixture.uncertain_path and fixture.uncertain_path.endswith('-file-1.parquet')
    native = check_files('partitioned', 18)
    assert all(urlsplit(task.file.file_path).path != fixture.uncertain_path for task in native.scan().plan_files())
    expected = Counter((None if row['user_id'] is None else -row['user_id'],row['amount'])
                       for row in pq.read_table(root / 'source.parquet').to_pylist())
    expected = Counter({row: copies * 6 for row,copies in expected.items()})
    assert Counter((row['user_id'],row['amount']) for row in native.scan().to_arrow().to_pylist()) == expected
    assert Counter((None if key is None else int(key),None if value is None else Decimal(value))
                   for key,value in query('SELECT user_id,amount FROM created.partitioned')) == expected
    # The proxy holds the second real DataNode request with an incomplete body.
    # The first file already received CREATE 201. Kill the registered Worker.
    recovery_access_begin = len(fixture.access)
    fixture.pause_partial_upload = True
    faults['upload_intents'] = {}
    with ThreadPoolExecutor(max_workers=1) as executor:
        future = executor.submit(concurrent_append, None)
        try:
            assert fixture.partial_upload_entered.wait(10), 'second upload did not enter the gate'
            second_path = fixture.partial_upload_path
            first_path = second_path.removesuffix('-file-1.parquet') + '-file-0.parquet'
            first_uri = 'hdfs://warehouse' + first_path
            second_uri = 'hdfs://warehouse' + second_path
            assert any(event['path'] == first_path and event['delivered_status'] == 201 for event in fixture.access)
            deadline = time.monotonic() + 5
            while True:
                try:
                    url = (fixture.upstream + '/webhdfs/v1' + second_path +
                           '?op=GET_BLOCK_LOCATIONS&offset=0&length=1&user.name=metadata-user')
                    with urllib.request.urlopen(url, timeout=3) as response:
                        assert json.load(response)['LocatedBlocks']['isUnderConstruction']
                    break
                except HTTPError as error:
                    assert error.code == 404 and time.monotonic() < deadline
                    time.sleep(.05)
            assert sql("SELECT count(*) FROM ice_partition_uploads WHERE root=?", (first_uri,)) == [(3,)]
            worker_endpoint = shlex.split(faults['upload_intents'][first_uri])[0]
            fixture.pause_gc_path = first_path
            worker = workers[worker_endpoint]
            worker.kill()
            worker.wait(timeout=10)
        finally:
            fixture.partial_upload_release.set()
            fixture.pause_partial_upload = False
        # Install a new incarnation at the same endpoint. The Registry fences
        # the dead one on registration without waiting for its membership lease.
        replace_worker(worker_endpoint)
        future.result()
    assert fixture.gc_read_entered.wait(10), 'recovery did not reach the first file'
    # Stop in the verification phase, then lose the first successful DELETE
    # reply. Recovery must confirm absence using the durable inode receipt.
    fixture.reject_delete_once_path = first_path
    fixture.fail_delete_path = first_path
    try:
        restart_metadata(hard=True)
    finally:
        fixture.gc_read_release.set()
    deadline = time.monotonic() + 10
    while sql("SELECT done FROM ice_partition_uploads WHERE path=? AND verified!=''", (first_uri,)) != [(1,)]:
        assert time.monotonic() < deadline, first_uri
        time.sleep(.05)
    recovered = fixture.access[recovery_access_begin:]
    assert any(event['path'] == first_path and event['method'] == 'DELETE'
               and event['upstream_status'] == 200 and event['delivered_status'] == 503 for event in recovered)
    assert any(event['path'] == first_path and event['operation'] == ['OPEN']
               and event['upstream_status'] == 200 and event['delivered_status'] == 404 for event in recovered)
    assert any(event['path'] == first_path and event['operation'] == ['GETFILESTATUS']
               and event['upstream_status'] == 404 for event in recovered)
    assert not any(operation in ('LISTSTATUS','LISTSTATUS_BATCH') for event in recovered
                   for operation in event['operation'])
    assert sql("SELECT done,verified FROM ice_partition_uploads WHERE path=?", (second_uri,)) == [(0, '')]
    assert count('partitioned') == 21
    native = check_files('partitioned', 21)
    assert {first_uri, second_uri}.isdisjoint(task.file.file_path for task in native.scan().plan_files())
    del faults['upload_intents']
    evidence = {'full_scan': full, 'filtered_scan': filtered, 'rows': 21, 'loser_files': len(loser_paths),
                'partial_attempt_retry': True, 'worker_crash_upload_recovered': True}
    (root / 'identity-partition.json').write_text(json.dumps(evidence, indent=2) + '\n')
    return evidence


def exercise_multi_partition(query, location, log, client, case=None, *, prepared=False, prepare_only=False):
    from metadata_master_scan_cases import trace_events

    if case is not None and case not in (
        'multi_partition_invalid_spec_empty',
        'multi_partition_invalid_spec_duplicate_field',
        'multi_partition_invalid_spec_missing_field',
        'multi_partition_invalid_spec_trailing_comma',
        'multi_partition_invalid_spec_unsupported_month',
        'multi_partition_invalid_spec_unclosed_transform',
        'multi_partition_invalid_spec_missing_argument',
        'multi_partition_invalid_spec_extra_argument',
        'multi_partition_invalid_spec_missing_separator',
        'multi_partition_invalid_spec_quoted_case_mismatch',
        'multi_partition_invalid_day_date_single',
        'multi_partition_invalid_day_date_multi',
        'multi_partition_invalid_day_bigint_single',
        'multi_partition_invalid_day_bigint_multi',
        'multi_partition_invalid_day_text_single',
        'multi_partition_invalid_day_text_multi',
        'multi_partition_layout_day_region',
        'multi_partition_layout_three_text',
        'multi_partition_pruning_day_range',
        'multi_partition_pruning_region',
        'multi_partition_pruning_day_and_region',
        'multi_partition_pruning_null_pair',
        'multi_partition_pruning_disjunction',
        'multi_partition_pruning_suffix',
    ):
        raise ValueError(f'Unknown multi-field partition case: {case}')

    if case is None or case.startswith('multi_partition_invalid_spec_'):
        for case_id, spec in (
            ('multi_partition_invalid_spec_empty', ''),
            ('multi_partition_invalid_spec_duplicate_field', 'identity(region), identity(region)'),
            ('multi_partition_invalid_spec_missing_field', 'identity(region), identity(missing)'),
            ('multi_partition_invalid_spec_trailing_comma', 'identity(region), day(event_ts),'),
            ('multi_partition_invalid_spec_unsupported_month', 'month(event_ts)'),
            ('multi_partition_invalid_spec_unclosed_transform', 'identity(region'),
            ('multi_partition_invalid_spec_missing_argument', 'identity()'),
            ('multi_partition_invalid_spec_extra_argument', 'identity(region,event_ts)'),
            ('multi_partition_invalid_spec_missing_separator', 'identity(region) day(event_ts)'),
            ('multi_partition_invalid_spec_quoted_case_mismatch', 'identity("REGION")'),
        ):
            if case not in (None, case_id):
                continue
            rows, errors, description, _ = client.query(
                "CREATE TABLE dates.invalid_spec (region TEXT, event_ts TIMESTAMPTZ, v BIGINT) "
                f"WITH (lemo_partition_spec = '{spec}')")
            assert [error['C'] for error in errors] == ['0A000'], (spec, errors)
            assert rows == [] and description is None, (spec, rows, description)
            assert query("SELECT to_regclass('dates.invalid_spec')") == [[None]], spec

        if case is not None:
            return

    if case is None or case.startswith('multi_partition_invalid_day_'):
        for source_type in ('DATE', 'BIGINT', 'TEXT'):
            for layout, options in (
                ('single', "lemo_partition_by = 'source_value', lemo_partition_transform = 'day'"),
                ('multi', "lemo_partition_spec = 'day(source_value), identity(region)'"),
            ):
                if case not in (None, f'multi_partition_invalid_day_{source_type.lower()}_{layout}'):
                    continue
                sql = (
                    f"CREATE TABLE dates.invalid_day (source_value {source_type}, region TEXT) "
                    f"WITH ({options})"
                )
                rows, errors, description, _ = client.query(sql)
                assert len(errors) == 1 and 'unsupported partition source type' in errors[0]['M'], (sql, errors)
                assert rows == [] and description is None, (sql, rows, description)
                assert query("SELECT to_regclass('dates.invalid_day')") == [[None]], sql

        if case is not None:
            return

    first, second = TEXT_KEYS
    seed_day_region = case is None or case == 'multi_partition_layout_day_region' or (
        case.startswith('multi_partition_pruning_') and case != 'multi_partition_pruning_suffix'
    )
    seed_three_text = case in (None, 'multi_partition_layout_three_text', 'multi_partition_pruning_suffix')
    if not prepared:
        # Deliberately declare the partition fields in the reverse of their schema order.
        if seed_day_region:
            query("CREATE TABLE dates.day_region (region TEXT, event_ts TIMESTAMPTZ, v BIGINT) "
                  "WITH (lemo_partition_spec = 'day(event_ts), identity(region)')")
        query('SET lemo.query_partitions=1')
        try:
            if seed_day_region:
                query("INSERT INTO dates.day_region SELECT "
                      "CASE WHEN i = 5 THEN NULL WHEN i = 2 THEN 'b' ELSE 'a' END::text, "
                      "CASE i WHEN 1 THEN TIMESTAMPTZ '1970-01-01 07:59:59.999999+08' "
                      "WHEN 2 THEN TIMESTAMPTZ '1969-12-31 10:00:00+00' "
                      "WHEN 3 THEN TIMESTAMPTZ '1969-12-31 00:00:00+00' "
                      "WHEN 4 THEN TIMESTAMPTZ '1970-01-01 08:00:00+08' END, i "
                      "FROM generate_series(1::bigint, 5::bigint) AS input(i)")
            if seed_three_text:
                query("CREATE TABLE dates.three_text (left_key TEXT, right_key TEXT, suffix TEXT, v BIGINT) "
                      "WITH (lemo_partition_spec = ' identity( LEFT_KEY ) , identity(\"right_key\") , identity(suffix) ')")
                query(f"INSERT INTO dates.three_text SELECT '{first}'::text, "
                      f"CASE WHEN i = 3 THEN '{first}' ELSE '{second}' END::text, "
                      f"CASE WHEN i = 2 THEN '{second}' ELSE '{first}' END::text, i "
                      "FROM generate_series(1::bigint, 4::bigint) AS input(i)")
        finally:
            query('RESET lemo.query_partitions')

    if prepare_only:
        return

    for table, fields, expected in [
        ('day_region', [('event_ts', 'day'), ('region', 'identity')],
         {(-1, 'a'): 2, (-1, 'b'): 1, (0, 'a'): 1, (None, None): 1}),
        ('three_text', [('left_key', 'identity'), ('right_key', 'identity'), ('suffix', 'identity')],
         {(first, second, first): 2, (first, second, second): 1, (first, first, first): 1}),
    ]:
        if case not in (None, f'multi_partition_layout_{table}'):
            continue
        native = StaticTable.from_metadata(location(table, 'dates'))
        assert [(native.schema().find_field(f.source_id).name, str(f.transform))
                for f in native.spec().fields] == fields
        observed = {}
        for task in native.scan().plan_files():
            file = task.file
            key = tuple(file.partition[i] for i in range(len(fields)))
            assert key not in observed, (table, key)
            observed[key] = file.record_count
            columns = [name for name, _ in fields]
            with native.io.new_input(file.file_path).open() as stream:
                rows = pq.ParquetFile(stream).read(columns=columns).to_pylist()
            for row in rows:
                value = tuple(row[name] if transform == 'identity' or row[name] is None
                              else (row[name].astimezone(timezone.utc).date() - date(1970, 1, 1)).days
                              for name, transform in fields)
                assert value == key, (table, key, value)
        assert observed == expected, (table, observed)

    before_epoch = "event_ts < TIMESTAMPTZ '1970-01-01 00:00:00+00'"
    for case_id, predicate, rows, files in [
        ('multi_partition_pruning_day_range', before_epoch, 3, 2),
        ('multi_partition_pruning_region', "region = 'a'", 3, 2),
        ('multi_partition_pruning_day_and_region', f"{before_epoch} AND region = 'a'", 2, 1),
        ('multi_partition_pruning_null_pair', "event_ts IS NULL AND region IS NULL", 1, 1),
        ('multi_partition_pruning_disjunction', "region = 'b' OR v = 4", 2, 4),
    ]:
        if case not in (None, case_id):
            continue
        offset = log.stat().st_size
        assert query(f'SELECT count(*) FROM dates.day_region WHERE {predicate}') == [[str(rows)]]
        events = [e for e in trace_events(log, offset)
                  if e.get('event') == 'iceberg_partition_pruning' and e['source'] == 'managed:dates:day_region']
        assert events and all(e['files_selected'] == files for e in events), (predicate, events)

    if case in (None, 'multi_partition_pruning_suffix'):
        offset = log.stat().st_size
        assert query(f"SELECT count(*) FROM dates.three_text WHERE suffix = '{second}'") == [['1']]
        events = [e for e in trace_events(log, offset)
                  if e.get('event') == 'iceberg_partition_pruning' and e['source'] == 'managed:dates:three_text']
        assert events and all(e['files_selected'] == 1 for e in events), events
