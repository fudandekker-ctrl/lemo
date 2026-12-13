"""CREATE and discovery through the regular PG, Master and Iceberg endpoints."""
from concurrent.futures import ThreadPoolExecutor
from datetime import date, datetime, time as clock_time, timezone
from decimal import Decimal
import json
import sqlite3
import struct
import time
from uuid import UUID

from pyiceberg.table import StaticTable
import grpc
from grpc_transport import call, channel, message_class, method_descriptor
from rpc_fixture import Tokens, schema as parse_schema
from pyiceberg.types import (
    BinaryType, BooleanType, DateType, DecimalType, DoubleType, FloatType, IntegerType, LongType,
    StringType, TimeType, TimestampType, TimestamptzType, UUIDType,
)


def exercise(binary, endpoint, store, root, schema, run, query, client, new_client, faults,
             restart_pg, restart_metadata, restart_master, reads_drained, recovery_only=False):
    def catalog_rows(sql, args=()):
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
        return catalog_rows("SELECT c.operation,c.acknowledged,o.state FROM ice_schema_clients c JOIN ice_operations o "
                    "ON c.catalog=o.catalog AND c.operation=o.operation WHERE c.base='create' AND o.name=? "
                    "ORDER BY c.rowid DESC LIMIT 1", (name,))[0]

    def wait_done(name, state):
        wait_for(lambda: latest(name)[1:] == (1, state), (name, state, 'CREATE did not converge'))

    def table(name):
        return catalog_rows("SELECT table_id,metadata FROM ice_tables WHERE ns='sql_created' AND name=?", (name,))

    query('CREATE SCHEMA created')
    query('CREATE SCHEMA created_peer')
    old_id = None
    if not recovery_only:
        for namespace, key in (('created', 1), ('created_peer', 2)):
            target = f'{namespace}.same_name'
            query(f'CREATE TABLE {target} (user_id bigint)')
            assert client.tags == ['CREATE TABLE'], (target, client.tags)
            query(f'INSERT INTO {target} SELECT user_id FROM business.input WHERE user_id={key}')
            assert client.tags == ['INSERT 0 1'], (target, client.tags)
        peer_table = catalog_rows("SELECT table_id,metadata FROM ice_tables WHERE ns='sql_created_peer' AND name='same_name'")
        local_table = table('same_name')
        assert len(peer_table) == len(local_table) == 1 and local_table[0][0] != peer_table[0][0]
        assert query("SELECT 'created.same_name'::regclass::oid <> 'created_peer.same_name'::regclass::oid") == [['t']]
        assert query('SELECT user_id FROM created.same_name') == [['1']]
        assert query('SELECT user_id FROM created_peer.same_name') == [['2']]
        try:
            query('SET search_path TO created_peer,created')
            query('INSERT INTO same_name SELECT user_id FROM business.input WHERE user_id=1')
            assert client.tags == ['INSERT 0 1'], client.tags
            assert query('SELECT user_id FROM created_peer.same_name ORDER BY user_id') == [['1'], ['2']]
            assert query('SELECT user_id FROM created.same_name') == [['1']]
            assert table('same_name') == local_table
            peer_table = catalog_rows("SELECT table_id,metadata FROM ice_tables WHERE ns='sql_created_peer' AND name='same_name'")
            query('SET search_path TO created,created_peer')
            query('INSERT INTO same_name SELECT user_id FROM business.input WHERE user_id=2')
            assert client.tags == ['INSERT 0 1'], client.tags
            assert query('SELECT user_id FROM created.same_name ORDER BY user_id') == [['1'], ['2']]
            assert catalog_rows("SELECT table_id,metadata FROM ice_tables WHERE ns='sql_created_peer' AND name='same_name'") == peer_table
            assert query("SELECT to_regclass('same_name') = 'created.same_name'::regclass") == [['t']]
            query('DROP TABLE same_name')
            assert client.tags == ['DROP TABLE'], client.tags
            assert not table('same_name')
            assert query("SELECT to_regclass('created.same_name') IS NULL") == [['t']]
            assert query("SELECT to_regclass('same_name') = 'created_peer.same_name'::regclass") == [['t']]
            assert query('SELECT user_id FROM same_name ORDER BY user_id') == [['1'], ['2']]
            assert catalog_rows("SELECT table_id,metadata FROM ice_tables WHERE ns='sql_created_peer' AND name='same_name'") == peer_table
            assert query('SELECT user_id FROM created_peer.same_name ORDER BY user_id') == [['1'], ['2']]
        finally:
            query('RESET search_path')
        query('DROP TABLE created_peer.same_name')
        query('DROP SCHEMA created_peer')
        for identifier, table_name in (
            ('conditional_create', 'conditional_create'),
            ('"Conditional_Create"', 'Conditional_Create'),
        ):
            sql = f'CREATE TABLE IF NOT EXISTS created.{identifier} (id bigint)'
            rows, errors, description, _ = client.query(sql)
            assert [error['C'] for error in errors] == ['0A000'], (sql, errors)
            assert rows == [] and description is None and client.tags == [], (sql, rows, description, client.tags)
            assert query(f"SELECT to_regclass('created.{identifier}') IS NULL") == [['t']], sql
            assert not table(table_name), sql
        assert query(
            'CREATE TABLE created.basic_column_types (ID BIGINT NOT NULL, small INTEGER NULL, flag BOOLEAN, '
            'label TEXT, day DATE, amount NUMERIC(12,2))'
        ) == []
        assert client.tags == ['CREATE TABLE'], client.tags
        type_id, type_head = table('basic_column_types')[0]
        show_operation = 'SHOW lemo.session_last_ddl_operation'
        operation = query(show_operation)[0][0]
        state_peer = new_client()
        try:
            values, errors, _, _ = state_peer.query(show_operation)
            assert not errors and values == [['']], (values, errors)
        finally:
            state_peer.close()
        assert query('SELECT COUNT(*) FROM created.basic_column_types') == [['0']]
        assert query(show_operation) == [[operation]]
        assert operation and operation == latest('basic_column_types')[0], operation
        diagnostics = json.loads(query('SELECT pg_catalog.lemo_ddl_status()')[0][0])
        matching = [item for item in diagnostics if item['operation'] == operation]
        assert len(matching) == 1, matching
        assert matching[0]['table_id'] == type_id and matching[0]['outcome'] == 'applied', matching
        fields = StaticTable.from_metadata(type_head).metadata.schema().fields
        assert [(field.name, field.field_type, field.required) for field in fields] == [
            ('id', LongType(), True),
            ('small', IntegerType(), False),
            ('flag', BooleanType(), False),
            ('label', StringType(), False),
            ('day', DateType(), False),
            ('amount', DecimalType(12, 2), False),
        ], fields
        data, errors, description, _ = client.query('SELECT * FROM created.basic_column_types')
        assert not errors and data == [] and description, (data, errors, description)
        assert struct.unpack_from('!H', description)[0] == 6, description
        offset = 2
        for name, oid in (('id', 20), ('small', 23), ('flag', 16), ('label', 25), ('day', 1082), ('amount', 1700)):
            end = description.index(b'\0', offset)
            assert description[offset:end].decode() == name, (name, description)
            offset = end + 1
            assert struct.unpack_from('!I', description, offset + 6)[0] == oid, (name, description)
            if oid == 1700:
                assert struct.unpack_from('!i', description, offset + 12)[0] == (12 << 16) + 6, description
            offset += 18
        alias_insert = (
            "INSERT INTO created.basic_column_types AS target "
            "SELECT user_id, -42::INTEGER, TRUE, '你好'::TEXT, DATE '2024-02-29', "
            "-12.34::NUMERIC(12,2) FROM business.input WHERE user_id=1"
        )
        # Retain the PG-owned rewritten target in the failure artifact so a
        # shared admission message can be traced to its actual input shape.
        query('SET debug_print_rewritten=on')
        try:
            rows, errors, description, _ = client.query(alias_insert)
            insert_tags = list(client.tags)
        finally:
            query('RESET debug_print_rewritten')
        assert not errors and rows == [] and description is None, (alias_insert, rows, errors, description)
        assert insert_tags == ['INSERT 0 1'], insert_tags
        query("INSERT INTO created.basic_column_types "
              "SELECT user_id, NULL::INTEGER, NULL::BOOLEAN, NULL::TEXT, NULL::DATE, "
              "NULL::NUMERIC(12,2) FROM business.input WHERE user_id=2")
        assert query('SELECT * FROM created.basic_column_types ORDER BY id') == [
            ['1', '-42', 't', '你好', '2024-02-29', '-12.34'],
            ['2', None, None, None, None, None],
        ]
        _, written_head = table('basic_column_types')[0]
        assert written_head != type_head
        written = StaticTable.from_metadata(written_head).scan().to_arrow().to_pylist()
        assert sorted(written, key=lambda row: row['id']) == [
            {'id': 1, 'small': -42, 'flag': True, 'label': '你好', 'day': date(2024, 2, 29),
             'amount': Decimal('-12.34')},
            {'id': 2, 'small': None, 'flag': None, 'label': None, 'day': None, 'amount': None},
        ], written
        insert_nullable_projection = (
            'INSERT INTO created.basic_column_types '
            'SELECT user_id, NULL::INTEGER, NULL::BOOLEAN, NULL::TEXT, NULL::DATE, '
            'NULL::NUMERIC(12,2) FROM business.input '
        )
        before_rejected_write = table('basic_column_types')
        assert query(insert_nullable_projection + 'WHERE user_id>100') == []
        assert client.tags == ['INSERT 0 0'], client.tags
        assert table('basic_column_types') == before_rejected_write
        assert query('SELECT id FROM created.basic_column_types ORDER BY id') == [['1'], ['2']]
        assert query('SELECT user_id FROM business.input WHERE user_id IS NULL') == [[None]]
        result, errors, _, _ = client.query(insert_nullable_projection + 'WHERE user_id IS NULL')
        assert not result and errors, (result, errors)
        assert table('basic_column_types') == before_rejected_write
        assert query('SELECT id FROM created.basic_column_types ORDER BY id') == [['1'], ['2']]
        after = StaticTable.from_metadata(before_rejected_write[0][1]).scan().to_arrow().to_pylist()
        assert sorted(after, key=lambda row: row['id']) == sorted(written, key=lambda row: row['id']), after
        existing_oid_sql = "SELECT 'created.basic_column_types'::regclass::oid"
        existing_oid = query(existing_oid_sql)
        for target, state in (
            ('created.basic_column_types', '42P07'),
            ('CREATED.BASIC_COLUMN_TYPES', '42P07'),
            ('"created"."basic_column_types"', '42P07'),
            ('IF NOT EXISTS created.basic_column_types', '0A000'),
        ):
            sql = f'CREATE TABLE {target} (replacement bigint)'
            result, errors, description, _ = client.query(sql)
            assert [error['C'] for error in errors] == [state], (sql, errors)
            assert not result and description is None and client.tags == [], (sql, result, description, client.tags)
            assert query(existing_oid_sql) == existing_oid, sql
            assert table('basic_column_types') == before_rejected_write, sql
            assert query('SELECT id FROM created.basic_column_types ORDER BY id') == [['1'], ['2']], sql
        assert query('DROP TABLE CREATED.BASIC_COLUMN_TYPES') == []
        assert client.tags == ['DROP TABLE'], client.tags
        assert query("SELECT to_regclass('created.basic_column_types') IS NULL") == [['t']]
        assert not table('basic_column_types')
        for target in ('created.basic_column_types', 'CREATED.BASIC_COLUMN_TYPES',
                       '"created"."basic_column_types"'):
            sql = f'DROP TABLE {target}'
            result, errors, description, _ = client.query(sql)
            assert [error['C'] for error in errors] == ['42P01'], (sql, errors)
            assert not result and description is None and client.tags == [], (sql, result, description, client.tags)
            assert not table('basic_column_types'), sql
        sql = 'DROP TABLE IF EXISTS created.basic_column_types'
        for attempt in range(2):
            rows, errors, description, _ = client.query(sql)
            assert not errors and rows == [] and description is None, (attempt, rows, errors, description)
            assert client.tags == ['DROP TABLE'], (attempt, client.tags)
            assert query("SELECT to_regclass('created.basic_column_types') IS NULL") == [['t']], attempt
            assert not table('basic_column_types'), attempt

        additional_types = (
            ('small_alias', 'smallint', IntegerType(), 23),
            ('real_value', 'real', FloatType(), 700),
            ('double_value', 'double precision', DoubleType(), 701),
            ('binary_value', 'bytea', BinaryType(), 17),
            ('time_value', 'time', TimeType(), 1083),
            ('timestamp_value', 'timestamp', TimestampType(), 1114),
            ('zoned_value', 'timestamptz', TimestamptzType(), 1184),
            ('uuid_value', 'uuid', UUIDType(), 2950),
        )
        declarations = ', '.join(f'{name} {sql_type}' for name, sql_type, _, _ in additional_types)
        query(f'CREATE TABLE created.additional_column_types ({declarations})')
        _, head = table('additional_column_types')[0]
        fields = StaticTable.from_metadata(head).metadata.schema().fields
        assert [(field.name, field.field_type, field.required) for field in fields] == [
            (name, field_type, False) for name, _, field_type, _ in additional_types
        ], fields
        for name, _, _, oid in additional_types:
            sql = f'SELECT {name} FROM created.additional_column_types'
            result, errors, description, _ = client.query(sql)
            assert not errors and result == [] and description, (sql, result, errors)
            end = description.index(b'\0', 2)
            assert description[2:end].decode() == name, (sql, description)
            assert struct.unpack_from('!I', description, end + 7)[0] == oid, (sql, description)
        uuid = UUID('00112233-4455-6677-8899-aabbccddeeff')
        insert = 'INSERT INTO created.additional_column_types SELECT '
        query(insert + "32767::SMALLINT::INTEGER, 1.25::REAL, -2.5::DOUBLE PRECISION, '\\x00ff'::BYTEA, "
              "TIME '12:34:56.000001', TIMESTAMP '2024-02-29 12:34:56.123456', "
              f"TIMESTAMPTZ '2024-02-29 18:04:56.123456+05:30', '{uuid}'::UUID "
              'FROM business.input WHERE user_id=1')
        assert client.tags == ['INSERT 0 1'], client.tags
        nulls = ', '.join(f'NULL::{sql_type}' for _, sql_type, _, _ in additional_types[1:])
        query(insert + f'NULL::INTEGER, {nulls} FROM business.input WHERE user_id=2')
        assert client.tags == ['INSERT 0 1'], client.tags
        actual, null_row = query('SELECT * FROM created.additional_column_types ORDER BY small_alias NULLS LAST')
        instant = datetime(2024, 2, 29, 12, 34, 56, 123456, tzinfo=timezone.utc)
        assert actual[:6] == [
            '32767', '1.25', '-2.5', '\\x00ff', '12:34:56.000001', '2024-02-29 12:34:56.123456',
        ], actual
        assert datetime.fromisoformat(actual[6]) == instant and actual[7] == str(uuid), actual
        assert null_row == [None] * len(additional_types), null_row
        _, written_head = table('additional_column_types')[0]
        assert written_head != head
        physical = StaticTable.from_metadata(written_head).scan().to_arrow().to_pylist()
        assert len(physical) == 2, physical
        value_row, empty_row = sorted(physical, key=lambda row: row['small_alias'] is None)
        assert list(empty_row.values()) == null_row, empty_row
        if isinstance(value_row['uuid_value'], bytes):
            value_row['uuid_value'] = UUID(bytes=value_row['uuid_value'])
        assert value_row == {
            'small_alias': 32767, 'real_value': 1.25, 'double_value': -2.5, 'binary_value': b'\x00\xff',
            'time_value': clock_time(12, 34, 56, 1), 'timestamp_value': instant.replace(tzinfo=None),
            'zoned_value': instant, 'uuid_value': uuid,
        }, value_row
        query('DROP TABLE created.additional_column_types')

        for declaration, precision, scale in (
            ('NUMERIC(1,0)', 1, 0),
            ('NUMERIC(38,38)', 38, 38),
            ('DECIMAL(12,2)', 12, 2),
            ('DEC(12,2)', 12, 2),
            ('NUMERIC(12)', 12, 0),
        ):
            qualified = 'created.decimal_column'
            ddl = f'CREATE TABLE {qualified} (amount {declaration})'
            assert query(ddl) == [] and client.tags == ['CREATE TABLE'], (ddl, client.tags)
            _, decimal_head = table('decimal_column')[0]
            field = StaticTable.from_metadata(decimal_head).metadata.schema().find_field('amount')
            assert field.field_type == DecimalType(precision, scale) and not field.required, field
            rows, errors, description, _ = client.query(f'SELECT amount FROM {qualified}')
            assert not rows and not errors and description, (ddl, rows, errors, description)
            name_end = description.index(b'\0', 2)
            assert struct.unpack_from('!H', description)[0] == 1, description
            assert description[2:name_end] == b'amount', description
            assert struct.unpack_from('!I', description, name_end + 7)[0] == 1700, description
            expected_typmod = ((precision << 16) | scale) + 4
            assert struct.unpack_from('!i', description, name_end + 13)[0] == expected_typmod, description
            query(f'DROP TABLE {qualified}')

        query('SET search_path=created,pg_catalog')
        query('CREATE TABLE lifecycle (user_id bigint, amount numeric(38,6))')
        query('RESET search_path')
        old_id, old_head = table('lifecycle')[0]
        metadata = StaticTable.from_metadata(old_head).metadata
        assert metadata.format_version == 2 and not metadata.partition_specs[0].fields
        assert query('SELECT COUNT(*) FROM created.lifecycle') == [['0']]
        for sql, tag in (
            ('UPDATE created.lifecycle SET amount=2.00 WHERE user_id=1', 'UPDATE 0'),
            ('DELETE FROM created.lifecycle WHERE user_id=1', 'DELETE 0'),
        ):
            rows, errors, description, _ = client.query(sql)
            assert not errors and rows == [] and description is None, (sql, rows, errors, description)
            assert client.tags == [tag], (sql, client.tags)
            assert table('lifecycle') == [(old_id, old_head)], sql
            assert query('SELECT COUNT(*) FROM created.lifecycle') == [['0']], sql
        for columns, values, state in (
            ('user_id', 'user_id', '0A000'),
            ('amount,user_id', 'amount,user_id', '0A000'),
            ('user_id,user_id', 'user_id,user_id', '42701'),
            ('user_id,missing_amount', 'user_id,amount', '42703'),
            ('user_id,amount', 'user_id', '42601'),
            ('user_id,amount', 'user_id,amount,user_id', '42601'),
        ):
            for predicate in ('', ' WHERE FALSE'):
                sql = f'INSERT INTO created.lifecycle ({columns}) SELECT {values} FROM business.input{predicate}'
                result, errors, description, _ = client.query(sql)
                assert [error['C'] for error in errors] == [state], (sql, errors)
                assert not result and description is None and client.tags == [], (sql, result, description, client.tags)
                assert table('lifecycle') == [(old_id, old_head)], sql
                assert query('SELECT COUNT(*) FROM created.lifecycle') == [['0']], sql
        for sql in (
            'INSERT INTO created.lifecycle DEFAULT VALUES',
            'INSERT INTO created.lifecycle VALUES (1,2),(3,4)',
            'INSERT INTO created.lifecycle SELECT 1::BIGINT,2::NUMERIC(38,6)',
            'INSERT INTO created.lifecycle SELECT user_id::INTEGER,amount FROM business.input',
        ):
            failed(sql, '0A000')
            assert table('lifecycle') == [(old_id, old_head)], sql
            assert query('SELECT COUNT(*) FROM created.lifecycle') == [['0']], sql
        insert_lifecycle = ('INSERT INTO created.lifecycle (user_id,amount) '
                            'SELECT CAST(user_id::INTEGER AS BIGINT) AS amount, '
                            'amount AS user_id FROM business.input')
        for columns in ('user_id,amount', 'USER_ID,AMOUNT', '"user_id","amount"'):
            sql = insert_lifecycle.replace('(user_id,amount)', f'({columns})', 1) + ' WHERE FALSE'
            assert query(sql) == [], sql
            assert client.tags == ['INSERT 0 0'], (sql, client.tags)
            assert table('lifecycle') == [(old_id, old_head)], sql
            assert query('SELECT COUNT(*) FROM created.lifecycle') == [['0']], sql
        for alias in ('TARGET', '"Target"'):
            sql = insert_lifecycle.replace('created.lifecycle ', f'created.lifecycle AS {alias} ', 1) + ' WHERE FALSE'
            rows, errors, description, _ = client.query(sql)
            assert not errors and rows == [] and description is None, (sql, rows, errors, description)
            assert client.tags == ['INSERT 0 0'], (sql, client.tags)
            assert table('lifecycle') == [(old_id, old_head)], sql
            assert query('SELECT COUNT(*) FROM created.lifecycle') == [['0']], sql
        sql = insert_lifecycle.replace('(user_id,amount)', '("USER_ID",amount)', 1)
        result, errors, description, _ = client.query(sql)
        assert [error['C'] for error in errors] == ['42703'], (sql, errors)
        assert not result and description is None and client.tags == [], (sql, result, description, client.tags)
        assert table('lifecycle') == [(old_id, old_head)], sql
        assert query('SELECT COUNT(*) FROM created.lifecycle') == [['0']], sql
        query(insert_lifecycle.replace('(user_id,amount)', '("user_id","amount")', 1))
        assert client.tags == ['INSERT 0 3'], client.tags
        assert query('SELECT COUNT(*) FROM created.lifecycle') == [['3']]
        assert query('SELECT user_id,amount FROM created.lifecycle ORDER BY user_id NULLS LAST,amount NULLS LAST') == (
            query('SELECT user_id,amount FROM business.input ORDER BY user_id NULLS LAST,amount NULLS LAST')
        )
        assert len(StaticTable.from_metadata(table('lifecycle')[0][1]).scan().to_arrow()) == 3
        for column, sql_type, field_type, oid in (
            ('note', 'text', StringType(), 25),
            ('extra_bigint', 'bigint', LongType(), 20),
            ('extra_integer', 'integer', IntegerType(), 23),
            ('extra_boolean', 'boolean', BooleanType(), 16),
            ('extra_date', 'date', DateType(), 1082),
            ('extra_decimal', 'numeric(12,2)', DecimalType(12, 2), 1700),
            ('extra_decimal_default_scale', 'numeric(12)', DecimalType(12, 0), 1700),
            ('extra_decimal_alias', 'decimal(12,2)', DecimalType(12, 2), 1700),
            ('extra_dec_alias', 'dec(12,2)', DecimalType(12, 2), 1700),
            ('extra_decimal_min', 'numeric(1,0)', DecimalType(1, 0), 1700),
            ('extra_decimal_max', 'numeric(38,38)', DecimalType(38, 38), 1700),
            *additional_types,
        ):
            column_sql = f'"{column}"' if column == 'note' else column
            declared_name = 'EXTRA_INTEGER' if column == 'extra_integer' else column_sql
            query(f'ALTER TABLE created.lifecycle ADD COLUMN {declared_name} {sql_type}')
            _, head = table('lifecycle')[0]
            field = StaticTable.from_metadata(head).metadata.schema().find_field(column)
            assert field.field_type == field_type and not field.required, field
            sql = f'SELECT {column_sql} FROM created.lifecycle'
            result, errors, description, _ = client.query(sql)
            assert not errors and result == [[None], [None], [None]], (sql, result, errors)
            name_end = description.index(b'\0', 2)
            assert description[2:name_end].decode() == column, (sql, description)
            assert struct.unpack_from('!I', description, name_end + 7)[0] == oid, (sql, description)
            if oid == 1700:
                expected_typmod = ((field_type.precision << 16) | field_type.scale) + 4
                assert struct.unpack_from('!i', description, name_end + 13)[0] == expected_typmod, description
        assert query('SELECT COUNT(*),COUNT(note) FROM created.lifecycle') == [['3', '0']]
        query('DROP TABLE created.lifecycle RESTRICT')
        assert client.tags == ['DROP TABLE'], client.tags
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

        insert_one = ('INSERT INTO created.lifecycle SELECT user_id,amount '
                      'FROM business.input WHERE user_id=1')
        query(insert_one)
        assert client.tags == ['INSERT 0 1'], client.tags
        table_id, inserted_head = table('lifecycle')[0]
        assert table_id == new_id
        query('DELETE FROM created.lifecycle WHERE user_id=1')
        assert client.tags == ['DELETE 1'], client.tags
        table_id, emptied_head = table('lifecycle')[0]
        assert table_id == new_id and emptied_head != inserted_head
        assert query('SELECT COUNT(*) FROM created.lifecycle') == [['0']]
        assert len(StaticTable.from_metadata(emptied_head).scan().to_arrow()) == 0
        query(insert_one)
        assert client.tags == ['INSERT 0 1'], client.tags
        table_id, reinserted_head = table('lifecycle')[0]
        assert table_id == new_id and reinserted_head != emptied_head
        assert query('SELECT user_id,amount FROM created.lifecycle') == (
            query('SELECT user_id,amount FROM business.input WHERE user_id=1')
        )
        assert len(StaticTable.from_metadata(reinserted_head).scan().to_arrow()) == 1

    query('SET ROLE ddl_owner')
    failed('CREATE TABLE created.unauthorized (x bigint)', '42501')
    for function in ('lemo_ddl_status', 'lemo_recover_ddl', 'lemo_ddl_initialize'):
        failed(f'SELECT pg_catalog.{function}()', '42501')
    query('RESET ROLE')
    for relation, state in (('business.unmapped', '0A000'), ('absent_create_schema.unmapped', '3F000')):
        sql = f'CREATE TABLE {relation} (x bigint)'
        result, errors, description, _ = client.query(sql)
        assert [error['C'] for error in errors] == [state], (sql, errors)
        assert not result and description is None and client.tags == [], (sql, result, description, client.tags)
        assert not catalog_rows("SELECT table_id FROM ice_tables WHERE name='unmapped'"), sql
    assert query("SELECT to_regclass('business.unmapped') IS NULL") == [['t']]
    assert query("SELECT to_regnamespace('absent_create_schema') IS NULL") == [['t']]
    for definition, state in (
        ('x bigint DEFAULT 1', '0A000'),
        ('"MixedCase" bigint', '0A000'),
        ('"with space" bigint', '0A000'),
        ('"列名" bigint', '0A000'),
        ('file_row_number bigint', '0A000'),
        ('x bigint, y bigint GENERATED ALWAYS AS (x+1) STORED', '0A000'),
        ('x bigint GENERATED BY DEFAULT AS IDENTITY', '0A000'),
        ('x text COLLATE "C"', '0A000'),
        ('x bigint CONSTRAINT required_x NOT NULL', '0A000'),
        ('x bigint PRIMARY KEY', '0A000'),
        ('x bigint UNIQUE', '0A000'),
        ('x bigint CHECK (x > 0)', '0A000'),
        ('x bigint, CHECK (x > 0)', '0A000'),
        ('x bigint REFERENCES created.constraint_case (x)', '0A000'),
        ('x bigint, PRIMARY KEY (x)', '0A000'),
        ('x bigint, UNIQUE (x)', '0A000'),
        ('x bigint, FOREIGN KEY (x) REFERENCES created.constraint_case (x)', '0A000'),
        ('x bigint, x integer', '42701'),
        ('x bigint, X integer', '42701'),
        ('"x" bigint, x integer', '42701'),
    ):
        failed(f'CREATE TABLE created.constraint_case ({definition})', state)
        assert query("SELECT to_regclass('created.constraint_case') IS NULL") == [['t']], definition
        assert not table('constraint_case'), definition
    for sql in (
        'CREATE UNLOGGED TABLE created.table_modifier_case (x bigint)',
        'CREATE TABLE created.table_modifier_case (x bigint) USING heap',
        'CREATE TABLE created.table_modifier_case (x bigint) INHERITS (created.lifecycle)',
    ):
        result, errors, description, _ = client.query(sql)
        assert [error['C'] for error in errors] == ['0A000'], (sql, errors)
        assert not result and description is None and client.tags == [], (sql, result, description, client.tags)
        assert query("SELECT to_regclass('created.table_modifier_case') IS NULL") == [['t']], sql
        assert not table('table_modifier_case'), sql
    for declaration in ('NUMERIC', 'NUMERIC(39,0)', 'NUMERIC(2,3)', 'NUMERIC(4,-1)'):
        sql = f'CREATE TABLE created.invalid_decimal (amount {declaration})'
        result, errors, description, _ = client.query(sql)
        assert [error['C'] for error in errors] == ['0A000'], (sql, errors)
        assert not result and description is None and client.tags == [], (sql, result, description, client.tags)
        assert query("SELECT to_regclass('created.invalid_decimal') IS NULL") == [['t']], sql
        assert not table('invalid_decimal'), sql
    failed('CREATE TABLE created.conflicting (x bigint NOT NULL NULL)', '42601')
    failed('CREATE TABLE created.conflicting (x bigint NULL NOT NULL)', '42601')
    assert not table('conflicting')
    for options in (
        "lemo_partition_by = 'missing'",
        "lemo_partition_transform = 'day'",
        "lemo_partition_by = 'event_date', lemo_partition_transform = 'month'",
        "lemo_partition_by = 'event_date', lemo_partition_transform = 'identity'",
        "lemo_partition_by = 'event_date', lemo_partition_transform = 'day', lemo_partition_transform = 'day'",
        "lemo_partition_by = 'EVENT_DATE'",
        "lemo_partition_by = 'event_date', lemo_partition_by = 'id'",
        "lemo_partition_by = 'event_date', lemo_partition_spec = 'identity(id)'",
    ):
        failed('CREATE TABLE created.invalid_partition (id bigint, event_date date) '
               f'WITH ({options})', '0A000')
        assert query("SELECT to_regclass('created.invalid_partition') IS NULL") == [['t']], options
        assert not table('invalid_partition'), options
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
    if old_id is not None:
        wait_for(lambda: catalog_rows("SELECT state FROM ice_drops WHERE table_id=?", (old_id,)) == [('done',)],
                 'dynamic DROP did not finish GC after same-name CREATE')
    reads_drained()
    (root / 'sql-create-result.json').write_text(json.dumps({
        'status': 'passed', 'dynamic_sql_lifecycle': not recovery_only, 'stable_identity_on_recreate': not recovery_only,
        'recovery_only': recovery_only,
        'pg_and_metadata_name_conflicts': True, 'unpublished_aborted': True,
        'pg_schema_replacement_fenced': True, 'pg_and_metadata_restart_recovered': True,
        'iceberg_v2_oracle': not recovery_only, 'dynamic_discovery_after_master_restart': not recovery_only,
        'retired_create_did_not_attach_replacement': True, 'dynamic_drop_gc_done': not recovery_only,
    }, indent=2) + '\n')
