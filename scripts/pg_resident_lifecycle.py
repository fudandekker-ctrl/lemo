"""Resident PG protocol, permissions and failure lifecycle through real services.

The caller owns process/session cleanup; this module owns these assertions.
"""
from collections import Counter
from pathlib import Path
import ctypes
import getpass
import json
import math
import os
import shutil
import signal
import struct
import subprocess
import sys
import time
import xml.etree.ElementTree as ET
import yaml
from test_pg_custom_scan import Client, packet
from rpc_fixture import active_queries, rpc

ROOT=Path(__file__).resolve().parents[1]


def check_session_behavior(*, frontend, subcase, sockets, client, query, failed, literal, empty_registry):
    if subcase in (None, 'invalid_client_encoding'):
        initial_encoding = query('SHOW client_encoding')
        assert initial_encoding == [['UTF8']], initial_encoding
        invalid_encoding = "SET NAMES 'lemo_invalid_encoding'"
        failed(invalid_encoding, '22023')
        assert query('SHOW client_encoding') == initial_encoding

    if subcase in (None, 'session_client_encoding'):
        initial_encoding = query('SHOW client_encoding')
        assert initial_encoding == [['UTF8']], initial_encoding
        invalid_encoding = "SET NAMES 'lemo_invalid_encoding'"
        query("SET NAMES 'LATIN1'")
        try:
            failed(invalid_encoding, '22023')
            assert query('SHOW client_encoding') == [['LATIN1']]
            assert query('SELECT user_id FROM business.orders WHERE user_id=1') == [['1']]
        finally:
            query('SET NAMES DEFAULT')
        assert query('SHOW client_encoding') == initial_encoding
        assert query('SELECT label FROM business.items WHERE id=1') == [['你好']]

    if subcase is None or subcase.startswith('transaction_client_encoding_'):
        initial_encoding = query('SHOW client_encoding')
        assert initial_encoding == [['UTF8']], initial_encoding
        for finish in ('COMMIT', 'ROLLBACK'):
            if subcase not in (None, f'transaction_client_encoding_{finish.lower()}'):
                continue
            query('BEGIN READ ONLY')
            try:
                query("SET LOCAL NAMES 'LATIN1'")
                assert query('SHOW client_encoding') == [['LATIN1']], finish
                assert query('SELECT user_id FROM business.orders WHERE user_id=1') == [['1']], finish
            finally:
                query(finish)
            assert query('SHOW client_encoding') == initial_encoding, finish
            assert query('SELECT label FROM business.items WHERE id=1') == [['你好']], finish

    if subcase in (None, 'session_partition_setting'):
        setting = 'SHOW lemo.query_partitions'
        initial_partitions = query(setting)
        session_partitions = '6' if initial_partitions != [['6']] else '7'
        query(f'SET SESSION lemo.query_partitions TO {session_partitions}')
        assert query(setting) == [[session_partitions]]
        for finish in ('COMMIT', 'ROLLBACK'):
            query('BEGIN READ ONLY')
            try:
                query('SET LOCAL lemo.query_partitions TO DEFAULT')
                assert query(setting) == initial_partitions, finish
                assert query('SELECT COUNT(*) FROM business.orders') == [['1000']], finish
            finally:
                query(finish)
            assert query(setting) == [[session_partitions]], finish
        query('SET SESSION lemo.query_partitions TO DEFAULT')
        assert query(setting) == initial_partitions
        for assignment in ('=', 'TO'):
            query(f'SET lemo.query_partitions {assignment} {session_partitions}')
            assert query(setting) == [[session_partitions]], assignment
            query(f'SET lemo.query_partitions {assignment} DEFAULT')
            assert query(setting) == initial_partitions, assignment

    if subcase in (None, 'local_partition_outside_transaction'):
        setting = 'SHOW lemo.query_partitions'
        initial_partitions = query(setting)
        session_partitions = '6' if initial_partitions != [['6']] else '7'
        query(f'SET lemo.query_partitions = {session_partitions}')
        try:
            for value in (initial_partitions[0][0], 'DEFAULT'):
                sql = f'SET LOCAL lemo.query_partitions = {value}'
                tags = []
                rows, errors, description, _ = client.query(sql, command_tags=tags)
                assert not errors and rows == [] and description is None and tags == ['SET'], (sql, errors, tags)
                assert query(setting) == [[session_partitions]], sql
        finally:
            query('RESET lemo.query_partitions')

    if subcase is None or subcase.startswith('transaction_partition_reset_'):
        setting = 'SHOW lemo.query_partitions'
        initial_partitions = query(setting)
        session_partitions = '6' if initial_partitions != [['6']] else '7'
        try:
            for action, reset_sql, tag in (
                ('reset', 'RESET lemo.query_partitions', 'RESET'),
                ('set_default', 'SET SESSION lemo.query_partitions TO DEFAULT', 'SET'),
            ):
                for finish, expected in (('COMMIT', initial_partitions), ('ROLLBACK', [[session_partitions]])):
                    if subcase not in (None, f'transaction_partition_reset_{action}_{finish.lower()}'):
                        continue
                    query(f'SET SESSION lemo.query_partitions TO {session_partitions}')
                    query('BEGIN READ ONLY')
                    try:
                        tags = []
                        rows, errors, description, _ = client.query(reset_sql, command_tags=tags)
                        assert not errors and rows == [] and description is None and tags == [tag], (
                            reset_sql, rows, errors, description, tags
                        )
                        assert query(setting) == initial_partitions, (reset_sql, finish)
                    except BaseException:
                        query('ROLLBACK')
                        raise
                    query(finish)
                    assert query(setting) == expected, (reset_sql, finish, expected)
                    assert query('SELECT user_id FROM business.orders WHERE user_id=1') == [['1']]
        finally:
            query('RESET lemo.query_partitions')
        assert query(setting) == initial_partitions

    def traced_select(sql):
        with (frontend/'postgres.log').open('rb') as log:
            log.seek(0, 2)
            assert query(sql) == [['1']]
            spans = [json.loads(line) for line in log if line.startswith(b'{') and b'"rpc_span"' in line]
        methods = Counter(x['method'].split('/')[-1] for x in spans
                          if x['pid'] == client.key[0] and x['side'] == 'CLIENT')
        assert methods['SubmitCursorPlan'] == methods['ReleaseQuery'] == 1, methods
        return methods

    if subcase in (None, 'simple_plan_query_id'):
        sql = 'SELECT user_id FROM business.orders WHERE user_id=1'
        peer = Client(sockets/'.s.PGSQL.55439')
        try:
            for setting in ('off', 'on', 'off'):
                query('SET compute_query_id=' + setting)
                for _ in range(4):
                    assert query(sql) == [['1']]
                    rows, errors, _, _ = peer.query(
                        'SELECT query_id FROM pg_catalog.pg_stat_activity WHERE pid=' + str(client.key[0]))
                    assert not errors and len(rows) == 1, (rows, errors)
                    if setting == 'on':
                        assert rows[0][0] and int(rows[0][0]) != 0, rows
                    else:
                        assert rows == [[None]], rows
        finally:
            peer.close()
            query('RESET compute_query_id')

    if subcase in (None, 'simple_plan_view_fallback'):
        previous_trace = query('SHOW trace')[0][0]
        query('CREATE VIEW public.reuse_view AS SELECT user_id FROM business.orders WHERE user_id=1')
        try:
            query('SET trace=on')
            sql = 'SELECT user_id FROM public.reuse_view'
            query('SET lemo.query_plan_reuse=off')
            ordinary = traced_select(sql)
            assert ordinary['ReadContext'] >= 2, ordinary
            query('SET lemo.query_plan_reuse=on')
            for _ in range(4):
                methods = traced_select(sql)
                assert methods['ReadContext'] == ordinary['ReadContext'], (methods, ordinary)
        finally:
            query('RESET lemo.query_plan_reuse')
            query('SET trace=' + previous_trace)
            query('DROP VIEW public.reuse_view')

    if subcase in (None, 'simple_plan_repeated_select'):
        sql = 'SELECT user_id FROM business.orders WHERE user_id=1'
        assert query('SHOW lemo.query_plan_reuse') == [['on']]
        previous_trace = query('SHOW trace')[0][0]
        ids = set()
        try:
            query('SET trace=on')
            for enabled in (False, True, True, True, True, False):
                query('SET lemo.query_plan_reuse=' + ('on' if enabled else 'off'))
                methods = traced_select(sql)
                # First repeat builds PG's generic plan. Later repeats need
                # only the execution-time read, even for the same SQL text.
                if enabled and len(ids) >= 3:
                    assert methods['ReadContext'] == 1 and not methods['DescribeNative'], methods
                if not enabled:
                    assert methods['ReadContext'] == 2 and methods['DescribeNative'] == 1, methods
                identity = query('SHOW lemo.session_last_query_id')[0][0]
                assert identity and identity not in ids
                ids.add(identity)
            query('RESET lemo.query_plan_reuse')
            query('BEGIN')
            try:
                failed(sql, '25006')
            finally:
                query('ROLLBACK')
            query('DISCARD PLANS')
            methods = traced_select(sql)
            assert methods['ReadContext'] == 2 and methods['DescribeNative'] == 1, methods
            empty_registry()
        finally:
            query('RESET lemo.query_plan_reuse')
            query('SET trace=' + previous_trace)

    if subcase in (None, 'simple_plan_binding_changes'):
        original_style = query('SHOW DateStyle')[0][0]
        original_path = query('SHOW search_path')[0][0]
        query('CREATE SCHEMA earlier_mapping')
        try:
            query("SET DateStyle='ISO, MDY'")
            dated = "SELECT DATE '01/02/2024' FROM business.money WHERE id=1"
            query('SET search_path TO earlier_mapping,business')
            for _ in range(3):
                assert query(dated) == [['2024-01-02']]
                assert query('SELECT COUNT(*) FROM money') == [['3']]
            query("SET DateStyle='ISO, DMY'")
            assert query(dated) == [['2024-02-01']]
            query(query("SELECT pg_catalog.lemo_source_ddl('earlier_mapping','money','items')")[0][0])
            try:
                assert query('SELECT COUNT(*) FROM money') == [['23']]
            finally:
                query('DROP FOREIGN TABLE earlier_mapping.money')
            assert query('SELECT COUNT(*) FROM money') == [['3']]
        finally:
            query('SET DateStyle=' + literal(original_style))
            query('SET search_path TO ' + original_path)
            query('DROP SCHEMA earlier_mapping')

    if subcase in (None, 'simple_plan_revoke'):
        sql = 'SELECT user_id FROM business.orders WHERE user_id=1'
        query('CREATE ROLE lemo_reader')
        try:
            query('GRANT USAGE ON SCHEMA business TO lemo_reader')
            query('GRANT SELECT (user_id) ON business.orders TO lemo_reader')
            for _ in range(3):
                assert query(sql) == [['1']]
            query('SET ROLE lemo_reader')
            try:
                for _ in range(4):
                    assert query(sql) == [['1']]
                previous_id = query('SHOW lemo.session_last_query_id')
                peer = Client(sockets/'.s.PGSQL.55439')
                try:
                    _, errors, _, _ = peer.query('REVOKE SELECT (user_id) ON business.orders FROM lemo_reader')
                    assert not errors, errors
                finally:
                    peer.close()
                failed(sql, '42501')
                assert query('SHOW lemo.session_last_query_id') == previous_id
            finally:
                query('RESET ROLE')
            assert query(sql) == [['1']]
        finally:
            query('REVOKE SELECT (user_id) ON business.orders FROM lemo_reader')
            query('REVOKE USAGE ON SCHEMA business FROM lemo_reader')
            query('DROP ROLE lemo_reader')

    if subcase in (None, 'simple_plan_concurrent_ddl'):
        sql = 'SELECT COUNT(*) FROM business.reuse_target'
        def mapping(source):
            return query("SELECT pg_catalog.lemo_source_ddl('business','reuse_target'," + literal(source) + ")")[0][0]
        query(mapping('money'))
        try:
            for _ in range(3):
                assert query(sql) == [['3']]
            peer = Client(sockets/'.s.PGSQL.55439')
            try:
                _, errors, _, _ = peer.query('BEGIN; DROP FOREIGN TABLE business.reuse_target')
                assert not errors, errors
                # The cached statement must still wait for the peer's DDL lock.
                query("SET statement_timeout='150ms'")
                try:
                    failed(sql, '57014')
                finally:
                    query('RESET statement_timeout')
                _, errors, _, _ = peer.query('ROLLBACK')
                assert not errors, errors
                assert query(sql) == [['3']]
                ddl = mapping('items')
                _, errors, _, _ = peer.query('BEGIN; DROP FOREIGN TABLE business.reuse_target; ' + ddl + '; COMMIT')
                assert not errors, errors
                assert query(sql) == [['23']]
                empty_registry()
            finally:
                peer.close()
        finally:
            query('DROP FOREIGN TABLE business.reuse_target')

    if subcase in (None, 'prepared_session_isolation'):
        setting = 'SHOW lemo.query_partitions'
        initial_partitions = query(setting)
        peer = Client(sockets/'.s.PGSQL.55439')
        try:
            query('SET SESSION lemo.query_partitions=6')
            rows, errors, _, _ = peer.query(setting)
            assert not errors and rows == initial_partitions, (rows, errors)
            _, errors, _, _ = peer.query('SET SESSION lemo.query_partitions=7')
            assert not errors, errors
            rows, errors, _, _ = peer.query(setting)
            assert not errors and rows == [['7']], (rows, errors)
            for statement, expected_rows, expected_tag in (
                ('PREPARE session_lookup AS SELECT user_id FROM business.orders WHERE user_id=1', [], 'PREPARE'),
                ('EXECUTE session_lookup', [['1']], 'SELECT 1'),
                ('PREPARE empty_session_lookup AS SELECT user_id FROM business.orders WHERE user_id<0', [], 'PREPARE'),
                ('EXECUTE empty_session_lookup', [], 'SELECT 0'),
                ('DEALLOCATE PREPARE empty_session_lookup', [], 'DEALLOCATE'),
            ):
                tags = []
                rows, errors, _, _ = client.query(statement, command_tags=tags)
                assert not errors and rows == expected_rows, (statement, rows, errors)
                assert tags == [expected_tag], (statement, tags)
            failed('EXECUTE empty_session_lookup', '26000')
            failed('DEALLOCATE PREPARE empty_session_lookup', '26000')
            query('PREPARE "QuotedSessionLookup" AS SELECT user_id FROM business.orders WHERE user_id=1')
            try:
                failed('EXECUTE QuotedSessionLookup', '26000')
                failed('DEALLOCATE QuotedSessionLookup', '26000')
                assert query('EXECUTE "QuotedSessionLookup"') == [['1']]
            finally:
                query('DEALLOCATE "QuotedSessionLookup"')
            failed('EXECUTE "QuotedSessionLookup"', '26000')
            prepared_sql = "SELECT name FROM pg_catalog.pg_prepared_statements WHERE name='session_lookup'"
            prepared_entry = [['session_lookup']]
            assert query(prepared_sql) == prepared_entry
            rows, errors, _, _ = peer.query(prepared_sql)
            assert not errors and rows == [], (rows, errors)
            rows, errors, _, _ = peer.query('EXECUTE session_lookup')
            assert not rows and [error['C'] for error in errors] == ['26000'], (rows, errors)
            _, errors, _, _ = peer.query(
                'PREPARE session_lookup AS SELECT user_id FROM business.orders WHERE user_id=2'
            )
            assert not errors, errors
            assert query(prepared_sql) == prepared_entry
            rows, errors, _, _ = peer.query(prepared_sql)
            assert not errors and rows == prepared_entry, (rows, errors)
            assert query('EXECUTE session_lookup') == [['1']]
            rows, errors, _, _ = peer.query('EXECUTE session_lookup')
            assert not errors and rows == [['2']], (rows, errors)
            query('DEALLOCATE session_lookup')
            assert query(prepared_sql) == []
            rows, errors, _, _ = peer.query(prepared_sql)
            assert not errors and rows == prepared_entry, (rows, errors)
            failed('EXECUTE session_lookup', '26000')
            rows, errors, _, _ = peer.query('EXECUTE session_lookup')
            assert not errors and rows == [['2']], (rows, errors)
            assert query(setting) == [['6']]
            query('RESET lemo.query_partitions')
            assert query(setting) == initial_partitions
            rows, errors, _, _ = peer.query(setting)
            assert not errors and rows == [['7']], (rows, errors)
            rows, errors, _, _ = peer.query('DISCARD PLANS')
            assert not rows and not errors, (rows, errors)
            rows, errors, _, _ = peer.query('EXECUTE session_lookup')
            assert not errors and rows == [['2']], (rows, errors)
            rows, errors, _, _ = peer.query(setting)
            assert not errors and rows == [['7']], (rows, errors)
            batch_setting = 'SHOW lemo.query_result_batch_rows'
            initial_batch_rows, errors, _, _ = peer.query(batch_setting)
            assert not errors, errors
            batch_rows = '1' if initial_batch_rows != [['1']] else '2'
            _, errors, _, _ = peer.query(f'SET lemo.query_result_batch_rows={batch_rows}')
            assert not errors, errors
            rows, errors, _, _ = peer.query(batch_setting)
            assert not errors and rows == [[batch_rows]], (rows, errors)
            rows, errors, _, _ = peer.query('SHOW ALL')
            assert not errors, errors
            for name, value, description in (
                ('lemo.query_partitions', '7', 'Business query partitions'),
                ('lemo.query_result_batch_rows', batch_rows, 'Result batch row limit'),
            ):
                assert [row for row in rows if row[0] == name] == [[name, value, description]]

            rows, errors, _, _ = peer.query('RESET ALL')
            assert not rows and not errors, (rows, errors)
            rows, errors, _, _ = peer.query('SHOW ALL')
            assert not errors, errors
            for name, value, description in (
                ('lemo.query_partitions', initial_partitions[0][0], 'Business query partitions'),
                ('lemo.query_result_batch_rows', initial_batch_rows[0][0], 'Result batch row limit'),
            ):
                assert [row for row in rows if row[0] == name] == [[name, value, description]]
            for show, initial in ((setting, initial_partitions), (batch_setting, initial_batch_rows)):
                rows, errors, _, _ = peer.query(show)
                assert not errors and rows == initial, (show, rows, errors)
            rows, errors, _, _ = peer.query('EXECUTE session_lookup')
            assert not errors and rows == [['2']], (rows, errors)
            for finish in ('COMMIT', 'ROLLBACK'):
                for statement in ('SET lemo.query_partitions=7', f'SET lemo.query_result_batch_rows={batch_rows}',
                                  'BEGIN READ ONLY', 'RESET ALL'):
                    rows, errors, _, _ = peer.query(statement)
                    assert not rows and not errors, (statement, rows, errors)
                for show, initial in ((setting, initial_partitions), (batch_setting, initial_batch_rows)):
                    rows, errors, _, _ = peer.query(show)
                    assert not errors and rows == initial, (show, rows, errors)
                rows, errors, _, _ = peer.query(finish)
                assert not rows and not errors, (finish, rows, errors)
                expected = (initial_partitions, initial_batch_rows) if finish == 'COMMIT' else ([['7']], [[batch_rows]])
                for show, wanted in zip((setting, batch_setting), expected, strict=True):
                    rows, errors, _, _ = peer.query(show)
                    assert not errors and rows == wanted, (finish, show, rows, errors)
                rows, errors, _, _ = peer.query('EXECUTE session_lookup')
                assert not errors and rows == [['2']], (finish, rows, errors)
            rows, errors, _, _ = peer.query('RESET ALL')
            assert not rows and not errors, (rows, errors)

            _, errors, _, _ = peer.query('SET lemo.query_partitions=7')
            assert not errors, errors
            for statement, expected_tag in (
                ('DISCARD TEMP', 'DISCARD TEMP'),
                ('DISCARD TEMPORARY', 'DISCARD TEMP'),
                ('DISCARD SEQUENCES', 'DISCARD SEQUENCES'),
            ):
                tags = []
                rows, errors, description, _ = peer.query(statement, command_tags=tags)
                assert not rows and not errors and description is None, (statement, rows, errors, description)
                assert tags == [expected_tag], (statement, tags)
                rows, errors, _, _ = peer.query('EXECUTE session_lookup')
                assert not errors and rows == [['2']], (statement, rows, errors)
                rows, errors, _, _ = peer.query(setting)
                assert not errors and rows == [['7']], (statement, rows, errors)
            rows, errors, _, _ = peer.query('BEGIN READ ONLY')
            assert not rows and not errors, (rows, errors)
            try:
                tags = []
                rows, errors, description, _ = peer.query('DISCARD PLANS', command_tags=tags)
                assert not rows and not errors and description is None, (rows, errors, description)
                assert tags == ['DISCARD PLANS'], tags
                rows, errors, _, _ = peer.query('EXECUTE session_lookup')
                assert not errors and rows == [['2']], (rows, errors)
                rows, errors, _, _ = peer.query(setting)
                assert not errors and rows == [['7']], (rows, errors)
                tags = []
                rows, errors, description, _ = peer.query('DISCARD ALL', command_tags=tags)
                assert [error['C'] for error in errors] == ['25001'], errors
                assert not rows and description is None and tags == [], (rows, description, tags)
            finally:
                rows, errors, _, _ = peer.query('ROLLBACK')
                assert not rows and not errors, (rows, errors)
            rows, errors, _, _ = peer.query('EXECUTE session_lookup')
            assert not errors and rows == [['2']], (rows, errors)
            rows, errors, _, _ = peer.query(setting)
            assert not errors and rows == [['7']], (rows, errors)
            batch_bytes_setting = 'SHOW lemo.query_result_batch_bytes'
            initial_batch_bytes, errors, _, _ = peer.query(batch_bytes_setting)
            assert not errors, errors
            batch_bytes = '256' if initial_batch_bytes != [['256']] else '512'
            for statement, show, expected in (
                (f'SET lemo.query_result_batch_rows={batch_rows}', batch_setting, [[batch_rows]]),
                (f'SET lemo.query_result_batch_bytes={batch_bytes}', batch_bytes_setting, [[batch_bytes]]),
            ):
                rows, errors, _, _ = peer.query(statement)
                assert not rows and not errors, (statement, errors)
                rows, errors, _, _ = peer.query(show)
                assert not errors and rows == expected, (show, rows, errors)
            tags = []
            rows, errors, description, _ = peer.query('DISCARD ALL', command_tags=tags)
            assert not rows and not errors and description is None, (rows, errors, description)
            assert tags == ['DISCARD ALL'], tags
            for show, expected in ((batch_setting, initial_batch_rows), (batch_bytes_setting, initial_batch_bytes)):
                rows, errors, _, _ = peer.query(show)
                assert not errors and rows == expected, (show, rows, errors)
            rows, errors, _, _ = peer.query('EXECUTE session_lookup')
            assert not rows and [error['C'] for error in errors] == ['26000'], (rows, errors)
            rows, errors, _, _ = peer.query(setting)
            assert not errors and rows == initial_partitions, (rows, errors)
            rows, errors, _, _ = peer.query('SELECT user_id FROM business.orders WHERE user_id=2')
            assert not errors and rows == [['2']], (rows, errors)
        finally:
            peer.close()
            query('RESET lemo.query_partitions')
        empty_registry()

    if subcase in (None, 'discard_sequences'):
        query('CREATE TEMP SEQUENCE discard_sequence_fixture START WITH 5')
        try:
            next_value = "SELECT nextval('pg_temp.discard_sequence_fixture')"
            current_value = "SELECT currval('pg_temp.discard_sequence_fixture')"
            assert query(next_value) == [['5']]
            assert query(current_value) == [['5']]
            query('DISCARD SEQUENCES')
            failed(current_value, '55000')
            assert query(next_value) == [['6']]
            assert query(current_value) == [['6']]
        finally:
            query('DROP SEQUENCE pg_temp.discard_sequence_fixture')

    if subcase in (None, 'discard_temporary_objects'):
        temp_exists = "SELECT to_regclass('pg_temp.discard_temp_fixture') IS NOT NULL"
        for statement in ('DISCARD TEMP', 'DISCARD TEMPORARY'):
            query('CREATE TEMP SEQUENCE discard_temp_fixture')
            try:
                assert query(temp_exists) == [['t']], statement
                assert query(statement) == [], statement
                assert query(temp_exists) == [['f']], statement
                assert query('SELECT user_id FROM business.orders WHERE user_id=1') == [['1']], statement
            finally:
                query('DROP SEQUENCE IF EXISTS pg_temp.discard_temp_fixture')

    if subcase is None or subcase.startswith('current_setting_'):
        setting = 'SHOW lemo.query_partitions'
        initial_partitions = query(setting)
        current_partitions = "SELECT current_setting('lemo.query_partitions')"
        if subcase in (None, 'current_setting_known_default'):
            assert query(current_partitions) == initial_partitions
        for missing_ok in ('true', 'false'):
            if subcase not in (None, f'current_setting_known_missing_ok_{missing_ok}'):
                continue
            sql = f"SELECT current_setting('lemo.query_partitions', {missing_ok})"
            assert query(sql) == initial_partitions, sql
        if subcase in (None, 'current_setting_unknown_missing_ok'):
            assert query("SELECT current_setting('lemo_fixture_unknown_setting', true)") == [[None]]
        if subcase in (None, 'current_setting_unknown_default'):
            failed("SELECT current_setting('lemo_fixture_unknown_setting')", '42704')
        if subcase in (None, 'current_setting_unknown_missing_disallowed'):
            failed("SELECT current_setting('lemo_fixture_unknown_setting', false)", '42704')
        for case_id, expression in (
            ('current_setting_known_null_missing_ok', "current_setting('lemo.query_partitions', NULL::BOOLEAN)"),
            ('current_setting_unknown_null_missing_ok', "current_setting('lemo_fixture_unknown_setting', NULL::BOOLEAN)"),
            ('current_setting_null_name_default', "current_setting(NULL::TEXT)"),
            ('current_setting_null_name_missing_disallowed', "current_setting(NULL::TEXT, FALSE)"),
            ('current_setting_null_name_missing_ok', "current_setting(NULL::TEXT, TRUE)"),
        ):
            if subcase not in (None, case_id):
                continue
            sql = f"SELECT {expression}"
            assert query(sql) == [[None]], sql
        for case_id, sql in (
            ('current_setting_unknown_show', 'SHOW lemo_fixture_unknown_setting'),
            ('current_setting_unknown_set', 'SET lemo_fixture_unknown_setting = 1'),
            ('current_setting_unknown_reset', 'RESET lemo_fixture_unknown_setting'),
        ):
            if subcase not in (None, case_id):
                continue
            tags = []
            rows, errors, description, _ = client.query(sql, command_tags=tags)
            assert [error['C'] for error in errors] == ['42704'], (sql, errors)
            assert rows == [] and description is None and tags == [], (sql, rows, description, tags)
            assert query(setting) == initial_partitions, sql

    if subcase is None or subcase.startswith('set_config_'):
        setting = 'SHOW lemo.query_partitions'
        initial_partitions = query(setting)
        current_partitions = "SELECT current_setting('lemo.query_partitions')"
        try:
            assert query("SELECT set_config('lemo.query_partitions', '3', false)") == [['3']]
            assert query(setting) == [['3']]
            for local in ('TRUE', 'FALSE', 'NULL'):
                if subcase not in (None, f'set_config_null_name_{local.lower()}'):
                    continue
                failed(f"SELECT set_config(NULL::TEXT, '4', {local})", '22004')
                assert query(setting) == [['3']], local
            for local in ('true', 'false'):
                for arguments, sqlstate in (
                    ("'lemo_fixture_unknown_setting', '1'", '42704'),
                    ("'lemo.query_partitions', '0'", '22023'),
                ):
                    fault = 'unknown_name' if sqlstate == '42704' else 'out_of_range'
                    if subcase not in (None, f'set_config_{fault}_{local}'):
                        continue
                    failed(f"SELECT set_config({arguments}, {local})", sqlstate)
                    assert query(setting) == [['3']], (arguments, local)
            for local, finish, expected in (
                ('true', 'ROLLBACK', '3'),
                ('true', 'COMMIT', '3'),
                ('false', 'ROLLBACK', '3'),
                ('false', 'COMMIT', '4'),
                ('NULL', 'ROLLBACK', '3'),
                ('NULL', 'COMMIT', '4'),
            ):
                if subcase not in (None, f'set_config_transaction_{local.lower()}_{finish.lower()}'):
                    continue
                query("SET lemo.query_partitions = 3")
                query('BEGIN READ ONLY')
                try:
                    assert query(f"SELECT set_config('lemo.query_partitions', '4', {local})") == [['4']]
                    assert query(current_partitions) == [['4']], (local, finish)
                except BaseException:
                    query('ROLLBACK')
                    raise
                query(finish)
                assert query(current_partitions) == [[expected]], (local, finish)
                assert query(setting) == [[expected]], (local, finish)

            for finish in ('COMMIT', 'ROLLBACK'):
                if subcase not in (None, f'set_config_null_local_{finish.lower()}'):
                    continue
                if subcase is not None:
                    query('SET lemo.query_partitions = 4')
                query('BEGIN READ ONLY')
                try:
                    assert query("SELECT set_config('lemo.query_partitions', NULL, true)") == initial_partitions
                    assert query(setting) == initial_partitions, finish
                finally:
                    query(finish)
                assert query(setting) == [['4']], finish
            if subcase in (None, 'set_config_null_session'):
                if subcase is not None:
                    query('SET lemo.query_partitions = 4')
                assert query("SELECT set_config('lemo.query_partitions', NULL, false)") == initial_partitions
                assert query(setting) == initial_partitions
        finally:
            query('RESET lemo.query_partitions')
        assert query(current_partitions) == initial_partitions

    if subcase is None or subcase.startswith('bounded_settings_'):
        for parameter, minimum, maximum in (
            ('lemo.query_partitions', 1, 4096),
            ('lemo.query_result_batch_rows', 1, 1024),
            ('lemo.query_result_batch_bytes', 256, 1048576),
        ):
            name = parameter.split('.', 1)[1]
            if subcase is not None and not subcase.startswith(f'bounded_settings_{name}_'):
                continue
            show = f'SHOW {parameter}'
            initial = query(show)
            try:
                for boundary, value in (('minimum', minimum), ('maximum', maximum)):
                    if subcase not in (None, f'bounded_settings_{name}_{boundary}'):
                        continue
                    query(f'SET {parameter}={value}')
                    assert query(show) == [[str(value)]], (parameter, value)
                for boundary, value in (
                    ('below_minimum', minimum - 1), ('above_maximum', maximum + 1),
                    ('non_integer_text', "'not_an_integer'"), ('fractional_text', f"'{maximum}.75'"),
                ):
                    if subcase not in (None, f'bounded_settings_{name}_{boundary}'):
                        continue
                    if subcase is not None:
                        query(f'SET {parameter}={maximum}')
                    sql = f'SET {parameter}={value}'
                    tags = []
                    rows, errors, description, _ = client.query(sql, command_tags=tags)
                    assert [error['C'] for error in errors] == ['22023'], (sql, errors)
                    assert rows == [] and description is None and tags == [], (sql, rows, description, tags)
                    assert query(show) == [[str(maximum)]], (parameter, value)
                if subcase in (None, f'bounded_settings_{name}_fractional_text'):
                    query(f"SET {parameter}='{minimum}.75'")
                    assert query(show) == [[str(minimum + 1)]], parameter
                if subcase is None:
                    query(f'SET {parameter}={minimum}')
                    assert query(show) == [[str(minimum)]], parameter
            finally:
                query(f'RESET {parameter}')
            assert query(show) == initial, parameter

    if subcase is None or subcase.startswith('read_only_settings_'):
        for setting_name in (
            'lemo.session_last_query_id',
            'lemo.session_last_write_operation',
            'lemo.session_last_ddl_operation',
        ):
            name = setting_name.split('.', 1)[1]
            if subcase is not None and not subcase.startswith(f'read_only_settings_{name}_'):
                continue
            show = f'SHOW {setting_name}'
            observed = query(show)
            for action, sql in (
                ('set', f"SET {setting_name}='manual_value'"),
                ('set_default', f"SET {setting_name} TO DEFAULT"),
                ('reset', f"RESET {setting_name}"),
            ):
                if subcase not in (None, f'read_only_settings_{name}_{action}'):
                    continue
                failed(sql, '55P02')
                assert query(show) == observed, sql

    if subcase is None or subcase.startswith('write_operation_id_'):
        write_operation_setting = 'lemo.query_write_operation_id'
        show_write_operation = f'SHOW {write_operation_setting}'
        initial_operation = query(show_write_operation)
        operation = '0123456789abcdef0123456789abcdef'
        query(f'SET {write_operation_setting}={literal(operation)}')
        try:
            assert query(show_write_operation) == [[operation]]
            for kind, invalid in (
                ('empty', ''), ('too_short', operation[:-1]), ('too_long', operation + '0'),
                ('uppercase', operation.upper()), ('non_hex', operation[:-1] + 'g'),
            ):
                if subcase not in (None, f'write_operation_id_{kind}'):
                    continue
                failed(f'SET {write_operation_setting}={literal(invalid)}', '22023')
                assert query(show_write_operation) == [[operation]], invalid
        finally:
            query(f'RESET {write_operation_setting}')
        assert query(show_write_operation) == initial_operation


def run_lifecycle(*, binary, root, endpoint, run, start, install, sockets,
                  frontend, db, file, typed, client, clients, children,
                  worker_process, master_process, postmaster, query, failed,
                  literal, replace_client, subcase=None, prepare_oracle=True, fixture_root=None, chain_reference=None,
                  worker_replacement_gate=None):
    # The SQL operator group formerly prepared this oracle view implicitly.
    if prepare_oracle:
        db.execute('CREATE VIEW orders AS SELECT * FROM read_parquet('+literal(file)+')')
    fixture_root = root if fixture_root is None else fixture_root
    def diagnostics():return rpc(endpoint,6,'LEMO_CLUSTER 1 diagnostics')
    def empty_registry(timeout=6):
        deadline=time.monotonic()+timeout
        while active_queries(diagnostics()) != 0:
            assert time.monotonic()<deadline,diagnostics();time.sleep(.02)
    def describe_types(data):
        count=struct.unpack_from('!H',data)[0];offset=2;types=[]
        for _ in range(count):
            offset=data.index(b'\0',offset)+1;types.append(struct.unpack_from('!I',data,offset+6)[0]);offset+=18
        return types
    def engine_stats():
        return {key:int(value) for key,value in (item.split('=') for item in query('SELECT pg_catalog.lemo_execution_stats()')[0][0].split())}
    assert engine_stats()['backend_pid']==client.key[0]
    from test_pg_parameters import PARAMETER_CASES, check_parameters

    later_protocol_cases = (
        *PARAMETER_CASES,
        'write_utility_rejection_missing_column_recovery',
        'write_utility_rejection_insert',
        'write_utility_rejection_create_table_as',
        'write_utility_rejection_select_into',
        'write_utility_rejection_explain_create_table_as',
        'write_utility_rejection_explain_analyze_create_table_as',
        'write_utility_rejection_create_temp_table',
        'write_utility_rejection_matview_create',
        'write_utility_rejection_matview_create_with_no_data',
        'write_utility_rejection_matview_create_if_not_exists_local',
        'write_utility_rejection_matview_refresh',
        'write_utility_rejection_matview_refresh_with_no_data',
        'write_utility_rejection_matview_refresh_concurrently',
        'procedural_utility_rejection_do_remote_read',
        'procedural_utility_rejection_do_local_block',
        'procedural_utility_rejection_call',
        'local_function',
        'security_definer_rejection',
        'nested_native_view_rejection',
        'view_create_and_duplicate',
        'view_comment_create',
        'view_comment_missing_view',
        'view_comment_missing_column',
        'view_comment_view_plain',
        'view_comment_view_unicode_and_quote',
        'view_comment_view_spaces',
        'view_comment_view_empty',
        'view_comment_view_null',
        'view_comment_column_plain',
        'view_comment_column_unicode_and_quote',
        'view_comment_column_spaces',
        'view_comment_column_empty',
        'view_comment_column_null',
        'view_replace_preserves_identity',
        'view_append_columns_with_dependency',
        'view_rename_column',
        'view_rename_relation',
        'view_move_missing_schema',
        'view_move_name_collision',
        'view_move_preserves_identity',
        'view_drop_dependency_restrict',
        'view_drop_dependency_cascade',
        'view_alter_missing',
        'view_drop_missing',
        'view_drop_wrong_relation_kind',
        'view_drop_multiple_missing_is_atomic',
        'view_drop_multiple_wrong_kind_is_atomic',
        'view_drop_multiple_if_exists',
        'view_drop_multiple_dependencies',
        'quoted_view',
        'view_column_list_too_many_names',
        'view_column_list_duplicate_explicit',
        'view_column_list_duplicate_folded',
        'view_column_list_duplicate_quoted',
        'view_column_list_duplicate_source_name',
        'view_column_list_duplicate_projection_alias',
        'view_column_list_partial_column_list',
        'view_column_list_case_distinct_names',
        'numeric_typmod_view_precision_change',
        'numeric_typmod_view_scale_change',
        'numeric_typmod_view_unbounded_replacement',
        'numeric_typmod_view_compatible_replacement',
        'schema_create_owner',
        'schema_duplicate_create',
        'schema_rename_collision_exact',
        'schema_rename_collision_casefold',
        'schema_rename_collision_quoted',
        'schema_rename_preserves_view',
        'schema_drop_cascade_with_dependency',
        'schema_drop_missing',
        'schema_create_and_drop_multiple',
        'schema_drop_multiple_missing_is_atomic',
        'transaction_read_only_admission_implicit_read_write',
        'transaction_read_only_admission_explicit_read_only',
        'transaction_read_only_admission_repeatable_read',
        'transaction_read_only_admission_outside_read_only',
        'transaction_read_only_admission_outside_deferrable',
        'transaction_read_only_admission_set_read_committed_read_only',
        'transaction_characteristics_late_read_write',
        'transaction_characteristics_late_repeatable_read',
        'transaction_characteristics_late_deferrable',
        'transaction_characteristics_late_not_deferrable',
        'transaction_characteristics_savepoint_read_write',
        'transaction_characteristics_savepoint_repeatable_read',
        'transaction_characteristics_savepoint_deferrable',
        'transaction_characteristics_savepoint_not_deferrable',
        'transaction_characteristics_deferrable',
        'transaction_characteristics_not_deferrable',
        'transaction_start_and_finish_start_end_work',
        'transaction_start_and_finish_start_abort_work',
        'transaction_start_and_finish_begin_end',
        'transaction_start_and_finish_begin_abort',
        'transaction_start_and_finish_begin_transaction_end',
        'transaction_start_and_finish_begin_transaction_abort',
        'transaction_start_and_finish_begin_work_commit',
        'transaction_start_and_finish_begin_work_rollback',
        'transaction_start_and_finish_begin_transaction_commit',
        'transaction_start_and_finish_begin_transaction_rollback',
        'transaction_start_and_finish_read_write',
        'session_read_only_default',
        'transaction_isolation_levels_begin_read_uncommitted',
        'transaction_isolation_levels_begin_serializable',
        'transaction_isolation_levels_set_read_committed',
        'transaction_isolation_levels_set_read_uncommitted',
        'transaction_isolation_levels_set_repeatable_read',
        'transaction_isolation_levels_set_serializable',
        'session_deferrable_default_deferrable',
        'session_deferrable_default_not_deferrable',
        'session_isolation_default',
        'transaction_chain_commit',
        'transaction_chain_rollback',
        'transaction_chain_end',
        'transaction_chain_abort',
        'transaction_chain_commit_work',
        'transaction_chain_commit_transaction',
        'transaction_chain_end_work',
        'transaction_chain_end_transaction',
        'transaction_chain_rollback_work',
        'transaction_chain_rollback_transaction',
        'transaction_chain_abort_work',
        'transaction_chain_abort_transaction',
        'transaction_no_chain_active_commit',
        'transaction_no_chain_active_rollback',
        'transaction_no_chain_active_end',
        'transaction_no_chain_active_abort',
        'transaction_no_chain_active_commit_work',
        'transaction_no_chain_active_commit_transaction',
        'transaction_no_chain_active_end_work',
        'transaction_no_chain_active_end_transaction',
        'transaction_no_chain_active_rollback_work',
        'transaction_no_chain_active_rollback_transaction',
        'transaction_no_chain_active_abort_work',
        'transaction_no_chain_active_abort_transaction',
        'transaction_no_chain_idle_commit',
        'transaction_no_chain_idle_end',
        'transaction_no_chain_idle_rollback',
        'transaction_no_chain_idle_abort',
        'transaction_no_chain_idle_reject_commit_chain',
        'transaction_no_chain_idle_reject_rollback_chain',
        'transaction_no_chain_idle_reject_end_chain',
        'transaction_no_chain_idle_reject_abort_chain',
        'transaction_no_chain_idle_reject_savepoint',
        'transaction_no_chain_idle_reject_release_savepoint',
        'transaction_no_chain_idle_reject_rollback_to_savepoint',
        'savepoint_lifecycle_release_missing',
        'savepoint_lifecycle_rollback_missing',
        'savepoint_partition_rollback',
        'savepoint_release_parent',
        'savepoint_release_child',
        'savepoint_reused_name',
        'savepoint_release_reused_name',
        'savepoint_settings_session_then_local_commit',
        'savepoint_settings_session_then_local_rollback',
        'savepoint_settings_local_then_session_commit',
        'savepoint_settings_local_then_session_rollback',
        'savepoint_settings_rollback_then_release',
        'savepoint_settings_release_preserves_change',
        'aborted_transaction_commit_commit',
        'aborted_transaction_commit_commit_work',
        'aborted_transaction_commit_commit_transaction',
        'aborted_transaction_commit_end',
        'aborted_transaction_commit_end_work',
        'aborted_transaction_commit_end_transaction',
        'aborted_transaction_chain_commit',
        'aborted_transaction_chain_end',
        'two_phase_transaction_rejection_prepare_idle',
        'two_phase_transaction_rejection_prepare_active',
        'two_phase_transaction_rejection_commit_idle',
        'two_phase_transaction_rejection_commit_active',
        'two_phase_transaction_rejection_rollback_idle',
        'two_phase_transaction_rejection_rollback_active',
        'native_parameter_path',
        'prepared_statement_survives_commit',
        'prepared_statement_survives_rollback',
        'savepoint_prepared_statement_lifecycle',
        'cached_query_read_only',
        'scalar_row_conversion',
        'integer_sum_numeric',
        'bounded_portal_suspension',
    )
    column_permission_cases = (
        'column_select_allowed',
        'column_count_star_allowed',
        'column_count_constant_allowed',
        'column_count_granted_allowed',
        'column_count_denied',
        'column_order_by_denied',
        'column_group_by_denied',
        'column_having_denied',
        'column_projection_denied',
        'column_filter_denied',
        'column_star_denied',
        'column_qualified_star_denied',
    )
    schema_owner_cases = (
        'schema_create_missing_owner',
        'schema_create_explicit_owner',
        'schema_alter_missing_owner',
        'schema_alter_owner_current_user',
        'schema_alter_owner_current_role',
        'schema_alter_owner_session_user',
    )
    cursor_metadata_cases = (
        'cursor_declare_outside_transaction',
        'cursor_fetch_zero_metadata',
        'cursor_duplicate_preserves_position',
        'cursor_close_all_open',
        'cursor_close_all_empty',
    )
    cursor_fetch_syntax_cases = (
        'cursor_fetch_default_from',
        'cursor_fetch_forward_in',
        'cursor_fetch_one_in',
        'cursor_fetch_exhausted',
        'cursor_close_and_redeclare',
    )
    table_select_denied_cases = (
        'table_select_direct_denied',
        'table_select_subquery_denied',
        'table_select_cte_denied',
    )
    role_elevation_cases = (
        'set_role_elevation_denied',
        'set_session_authorization_elevation_denied',
    )
    session_identity_cases = (
        'session_role_restore_none',
        'session_role_restore_reset',
        'session_role_commit',
        'session_role_rollback',
        'session_authorization_reset',
        'session_authorization_commit',
        'session_authorization_rollback',
        'session_local_role_commit',
    )
    table_revocation_cases = (
        'table_revoke_local_role',
        'table_revoke_connected_reader',
        'table_regrant_and_revoke_connected_reader',
    )
    final_protocol_cases = (
        *schema_owner_cases,
        'scram_password_authentication',
        'table_select_grant',
        *table_select_denied_cases,
        *role_elevation_cases,
        'schema_usage_revocation',
        *session_identity_cases,
        *table_revocation_cases,
        *column_permission_cases,
        'direct_column_select_revocation',
        'prepared_column_select_revocation',
        'explain_without_dispatch',
        'explain_analyze_cardinality_aggregate',
        'explain_analyze_cardinality_nonempty',
        'explain_analyze_cardinality_empty',
        'explain_prepared_preview',
        'explain_prepared_analyze',
        'explain_output_formats_timing_without_analyze',
        'explain_output_formats_wal_without_analyze',
        'explain_output_formats_serialize_without_analyze',
        'explain_output_formats_generic_with_analyze',
        'explain_output_formats_invalid_format',
        'explain_output_formats_invalid_serialize',
        'explain_output_formats_unknown_option',
        'explain_output_formats_timing_off',
        'explain_output_formats_summary_off',
        'explain_output_formats_timing_and_summary_off',
        'explain_output_formats_json_nonempty',
        'explain_output_formats_json_empty',
        'explain_output_formats_json_preview',
        'explain_output_formats_yaml_preview',
        'explain_output_formats_xml_preview',
        'explain_output_formats_explicit_preview',
        'explain_output_formats_analyze_yaml',
        'explain_output_formats_analyze_xml',
        'negative_forward_count_fetch',
        'negative_forward_count_move',
        *cursor_metadata_cases,
        'session_cursor_isolation',
        *cursor_fetch_syntax_cases,
        'cursor_fetch_exact',
        'cursor_fetch_oversized',
        'cursor_fetch_int_max',
        'cursor_move_default',
        'cursor_move_next',
        'cursor_move_forward',
        'cursor_move_explicit_one',
        'cursor_move_position',
        'cursor_move_exact_remaining',
        'cursor_move_oversized',
        'cursor_move_int_max',
        'cursor_move_all',
        'cursor_empty_move',
        'cursor_empty_fetch_all',
        'cursor_empty_fetch_next',
        'cursor_direction_admission_scroll',
        'cursor_direction_admission_hold',
        'cursor_direction_admission_fetch_backward',
        'cursor_direction_admission_fetch_prior',
        'cursor_direction_admission_fetch_first',
        'cursor_direction_admission_fetch_last',
        'cursor_direction_admission_fetch_absolute',
        'cursor_direction_admission_fetch_relative',
        'cursor_direction_admission_move_backward',
        'cursor_direction_admission_move_prior',
        'cursor_direction_admission_move_first',
        'cursor_direction_admission_move_last',
        'cursor_direction_admission_move_absolute',
        'cursor_direction_admission_move_relative',
        'cursor_savepoint_rollback',
        'cursor_savepoint_release',
        'partial_cursor_cleanup_close',
        'partial_cursor_cleanup_commit',
        'partial_cursor_cleanup_rollback',
        'native_execution_path',
        'parameterized_cancel',
        'parameterized_timeout_savepoint',
        'worker_replacement',
        'disconnect_cleanup',
        'backend_termination_cleanup',
        'master_loss',
    )
    protocol_cases = (
        *final_protocol_cases,
        *later_protocol_cases,
        'portal_schema_distinct_count_stddev',
        'portal_schema_stddev_distinct_count',
        'portal_schema_decimal_round',
        'portal_schema_division_round',
        'portal_schema_lowercase',
        'portal_schema_distinct_division_round',
        'portal_schema_union_integer',
        'portal_schema_derived_avg',
        'portal_schema_cte_division_sum',
        'portal_schema_derived_decimal_multiply',
        'portal_schema_text_and_boolean',
        'portal_schema_constant_decimal',
        'portal_schema_explicit_decimal_cast',
        'portal_schema_grouped_avg_division',
        'portal_schema_grouped_decimal_sum',
        'portal_schema_nullable_division',
        'portal_schema_widened_decimal',
        'portal_schema_aggregate_case',
        'portal_schema_numeric_case',
        'describe_without_execute',
        'native_node_roundtrip',
        'copy_admission_table_stdout',
        'copy_admission_query_stdout',
        'copy_admission_table_stdin',
        'copy_admission_csv_stdout',
        'copy_admission_csv_stdin',
        'copy_admission_binary_stdout',
        'copy_admission_binary_stdin',
        'copy_admission_local_query_stdout',
        'copy_admission_table_file_export',
        'copy_admission_table_file_import',
        'copy_admission_query_file_export',
        'sum_reference',
        'read_only_transaction',
        'plain_projection',
        'count_projection',
        'grouped_having',
        'self_join_cardinality',
        'compile_sql_null',
        'compile_sql_empty',
        'compile_sql_local_only',
        'compile_sql_multiple_statements',
        'compile_sql_utility',
        'compile_sql_syntax_error',
        'compile_sql_missing_column',
        'compile_sql_native_plan',
        'explain_aggregate',
        'psql_text_client',
        'libpq_result_formats_text_count',
        'libpq_result_formats_binary_bigint',
        'libpq_result_formats_binary_double',
    )
    if subcase not in protocol_cases:
        if subcase is not None and subcase not in (
            'invalid_client_encoding',
            'session_client_encoding',
            'transaction_client_encoding_commit',
            'transaction_client_encoding_rollback',
            'session_partition_setting',
            'local_partition_outside_transaction',
            'transaction_partition_reset_reset_commit',
            'transaction_partition_reset_reset_rollback',
            'transaction_partition_reset_set_default_commit',
            'transaction_partition_reset_set_default_rollback',
            'prepared_session_isolation',
            'simple_plan_repeated_select',
            'simple_plan_view_fallback',
            'simple_plan_query_id',
            'simple_plan_binding_changes',
            'simple_plan_revoke',
            'simple_plan_concurrent_ddl',
            'discard_sequences',
            'discard_temporary_objects',
            'current_setting_known_default',
            'current_setting_unknown_missing_ok',
            'current_setting_unknown_default',
            'current_setting_unknown_missing_disallowed',
            'current_setting_known_missing_ok_true',
            'current_setting_known_missing_ok_false',
            'current_setting_known_null_missing_ok',
            'current_setting_unknown_null_missing_ok',
            'current_setting_null_name_default',
            'current_setting_null_name_missing_disallowed',
            'current_setting_null_name_missing_ok',
            'current_setting_unknown_show',
            'current_setting_unknown_set',
            'current_setting_unknown_reset',
            'set_config_assign_session',
            'set_config_null_name_true',
            'set_config_null_name_false',
            'set_config_null_name_null',
            'set_config_unknown_name_true',
            'set_config_unknown_name_false',
            'set_config_out_of_range_true',
            'set_config_out_of_range_false',
            'set_config_transaction_true_rollback',
            'set_config_transaction_true_commit',
            'set_config_transaction_false_rollback',
            'set_config_transaction_false_commit',
            'set_config_transaction_null_rollback',
            'set_config_transaction_null_commit',
            'set_config_null_local_commit',
            'set_config_null_local_rollback',
            'set_config_null_session',
            'bounded_settings_query_partitions_minimum',
            'bounded_settings_query_partitions_maximum',
            'bounded_settings_query_partitions_below_minimum',
            'bounded_settings_query_partitions_above_maximum',
            'bounded_settings_query_partitions_non_integer_text',
            'bounded_settings_query_partitions_fractional_text',
            'bounded_settings_query_result_batch_rows_minimum',
            'bounded_settings_query_result_batch_rows_maximum',
            'bounded_settings_query_result_batch_rows_below_minimum',
            'bounded_settings_query_result_batch_rows_above_maximum',
            'bounded_settings_query_result_batch_rows_non_integer_text',
            'bounded_settings_query_result_batch_rows_fractional_text',
            'bounded_settings_query_result_batch_bytes_minimum',
            'bounded_settings_query_result_batch_bytes_maximum',
            'bounded_settings_query_result_batch_bytes_below_minimum',
            'bounded_settings_query_result_batch_bytes_above_maximum',
            'bounded_settings_query_result_batch_bytes_non_integer_text',
            'bounded_settings_query_result_batch_bytes_fractional_text',
            'read_only_settings_session_last_query_id_set',
            'read_only_settings_session_last_query_id_set_default',
            'read_only_settings_session_last_query_id_reset',
            'read_only_settings_session_last_write_operation_set',
            'read_only_settings_session_last_write_operation_set_default',
            'read_only_settings_session_last_write_operation_reset',
            'read_only_settings_session_last_ddl_operation_set',
            'read_only_settings_session_last_ddl_operation_set_default',
            'read_only_settings_session_last_ddl_operation_reset',
            'write_operation_id_valid',
            'write_operation_id_empty',
            'write_operation_id_too_short',
            'write_operation_id_too_long',
            'write_operation_id_uppercase',
            'write_operation_id_non_hex',
        ):
            raise ValueError(f'Unknown resident lifecycle case: {subcase}')
        check_session_behavior(frontend=frontend, subcase=subcase, sockets=sockets, client=client,
                               query=query, failed=failed, literal=literal,
                               empty_registry=empty_registry)
        if subcase is not None:
            return

    if subcase is None or subcase.startswith('portal_schema_'):
        # Statement and Portal descriptions must expose the same converted
        # OID and decimal typmod, before either path schedules a Task.
        def description_fields(data):
            count=struct.unpack_from('!H',data)[0];offset=2;fields=[]
            for _ in range(count):
                end=data.index(b'\0',offset);name=data[offset:end].decode();offset=end+1
                fields.append((name,struct.unpack_from('!I',data,offset+6)[0],struct.unpack_from('!i',data,offset+12)[0]));offset+=18
            return fields
        schemas=[
            ('portal_schema_distinct_count_stddev', 'SELECT COUNT(DISTINCT price) AS n,STDDEV_SAMP(price) AS sd FROM business.money',[20,701]),
            ('portal_schema_stddev_distinct_count', 'SELECT STDDEV_SAMP(amount) AS sd,COUNT(DISTINCT amount) AS n FROM business.orders',[701,20]),
            ('portal_schema_decimal_round', 'SELECT ROUND(price) AS whole,ROUND(price,1) AS tenth FROM business.money',[1700,1700]),
            ('portal_schema_division_round', 'SELECT ROUND(price/3,1) AS value FROM business.money',[701]),
            ('portal_schema_lowercase', 'SELECT LOWER(label) AS value FROM business.items',[25]),
            ('portal_schema_distinct_division_round', 'SELECT DISTINCT ROUND(price/3,1) AS value FROM business.money',[701]),
            ('portal_schema_union_integer', 'SELECT id AS value FROM business.items UNION SELECT user_id FROM business.orders',[20]),
            ('portal_schema_derived_avg', 'SELECT s.mean FROM (SELECT AVG(price) AS mean FROM business.money) s',[701]),
            ('portal_schema_cte_division_sum', 'WITH s AS (SELECT amount/3 AS x FROM business.orders) SELECT SUM(x) AS total FROM s',[701]),
            ('portal_schema_derived_decimal_multiply', 'SELECT s.product FROM (SELECT price*1.5 AS product FROM business.money) s',[1700]),
            ('portal_schema_text_and_boolean', "SELECT label IN ('你好',NULL) AS member,NOT active AS negated,SUBSTRING(label,1,1) AS part,CONCAT(label,'x') AS joined,label LIKE '你%' AS matched FROM business.items",[16,16,25,25,16]),
            ('portal_schema_constant_decimal', 'SELECT 1.2*2.4 AS constant FROM business.orders WHERE user_id=1',[1700]),
            ('portal_schema_explicit_decimal_cast', 'SELECT CAST(1.2 AS NUMERIC(10,3)) AS constant FROM business.orders WHERE user_id=1',[1700]),
            ('portal_schema_grouped_avg_division', 'SELECT AVG(amount) AS mean,amount/3 AS quotient FROM business.orders GROUP BY amount', [701,701]),
            ('portal_schema_grouped_decimal_sum', 'SELECT price AS original,SUM(price) AS total FROM business.money GROUP BY price', [1700,1700]),
            ('portal_schema_nullable_division', 'SELECT CASE WHEN amount IS NULL THEN NULL ELSE amount/2 END AS value FROM business.orders',[701]),
            ('portal_schema_widened_decimal', 'SELECT CAST(price AS NUMERIC(20,3)) AS widened FROM business.money',[1700]),
            ('portal_schema_aggregate_case', 'SELECT CASE WHEN COUNT(*)>0 THEN COUNT(*) ELSE 0 END AS n FROM business.orders',[20]),
            ('portal_schema_numeric_case', 'SELECT CASE WHEN amount IS NULL THEN CAST(NULL AS DOUBLE PRECISION) ELSE amount END AS n FROM business.orders',[701])]
        schema_evidence=[]
        for i, (case_id, sql, oids) in enumerate(schemas):
            if subcase not in (None, case_id):
                continue
            statement=('schema'+str(i)).encode();portal=('schema_portal'+str(i)).encode()
            initial=engine_stats()
            client.socket.sendall(packet(b'P',statement+b'\0'+sql.encode()+b'\0'+struct.pack('!H',0))+packet(b'D',b'S'+statement+b'\0')+packet(b'S'))
            _,errors,desc,_=client.read_until(b'Z');assert not errors,(sql,errors);statement_fields=description_fields(desc)
            client.socket.sendall(packet(b'B',portal+b'\0'+statement+b'\0'+struct.pack('!HHH',0,0,0))+packet(b'D',b'P'+portal+b'\0')+packet(b'S'))
            _,errors,desc,_=client.read_until(b'Z');assert not errors,(sql,errors);portal_fields=description_fields(desc)
            assert statement_fields==portal_fields and [f[1] for f in portal_fields]==oids,(sql,statement_fields,portal_fields)
            if sql=='SELECT ROUND(price) AS whole,ROUND(price,1) AS tenth FROM business.money':
                assert portal_fields==[('whole',1700,(18<<16)+4),('tenth',1700,((18<<16)|1)+4)],portal_fields
            if sql=='SELECT s.product FROM (SELECT price*1.5 AS product FROM business.money) s':
                assert portal_fields==[('product',1700,((18<<16)|3)+4)],portal_fields
            assert engine_stats()['portal_runs']==initial['portal_runs'];empty_registry()
            schema_evidence.append({'sql':sql,'fields':portal_fields})
            client.socket.sendall(packet(b'C',b'P'+portal+b'\0')+packet(b'C',b'S'+statement+b'\0')+packet(b'S'));client.read_until(b'Z')
        (root/'converter-schema.json').write_text(json.dumps(schema_evidence,indent=2)+'\n')
    if subcase in (None, 'describe_without_execute'):
        # Bind and Describe must prepare the external Portal without scheduling.
        query('BEGIN READ ONLY');initial=engine_stats();empty_registry()
        parse=b'never_run\0SELECT user_id FROM business.orders\0'+struct.pack('!H',0)
        bind=b'never_portal\0never_run\0'+struct.pack('!HHH',0,0,0)
        client.socket.sendall(packet(b'P',parse)+packet(b'B',bind)+packet(b'D',b'Pnever_portal\0')+packet(b'S'))
        _,errors,_,_=client.read_until(b'Z');assert not errors,errors
        bound=engine_stats();assert bound['portal_starts']==initial['portal_starts']+1 and bound['portal_runs']==initial['portal_runs']
        empty_registry()
        client.socket.sendall(packet(b'C',b'Pnever_portal\0')+packet(b'S'));client.read_until(b'Z')
        assert engine_stats()['cleaned']==bound['cleaned']+1
        query('COMMIT')
    if subcase in (None, 'native_node_roundtrip'):
        # A separately loaded test probe verifies copyObject and node text
        # roundtrips, then deliberately attempts forbidden Executor dispatch.
        probe_dir=root/'portal-probe';probe_dir.mkdir()
        shutil.copy2(ROOT/'modules/frontend/postgres/tests/pg_portal_probe.c',probe_dir/'lemo_portal_probe.c')
        (probe_dir/'Makefile').write_text('MODULES = lemo_portal_probe\nPGXS := $(shell $(PG_CONFIG) --pgxs)\ninclude $(PGXS)\n')
        run(['make','-C',probe_dir,'PG_CONFIG='+str(install/'bin/pg_config')])
        query('CREATE FUNCTION pg_catalog.lemo_portal_probe(text,boolean) RETURNS boolean AS '+literal(probe_dir/'lemo_portal_probe')+",'lemo_portal_probe' LANGUAGE C STRICT")
        assert query("SELECT pg_catalog.lemo_portal_probe('SELECT SUM(amount) AS total FROM business.orders',false)")==[['t']]
        probe=Client(sockets/'.s.PGSQL.55439');clients.append(probe)
        _,errors,_,_=probe.query("SELECT pg_catalog.lemo_portal_probe('SELECT COUNT(*) FROM business.orders',true)")
        assert errors and errors[0]['C']=='0A000' and 'cannot enter PG Executor' in errors[0]['M'],errors
        rows,errors,_,_=probe.query('SELECT pg_catalog.lemo_execution_stats()')
        assert not errors and 'executor_entries=1' in rows[0][0]
        probe.close();clients.remove(probe)
        query('CREATE FUNCTION pg_catalog.lemo_parameter_probe(integer) RETURNS boolean AS '+literal(probe_dir/'lemo_portal_probe')+",'lemo_parameter_probe' LANGUAGE C STRICT")
        for mode,state in ((0,'0A000'),(1,'42P02'),(2,'42804')):
            failed('SELECT pg_catalog.lemo_parameter_probe('+str(mode)+')',state)
            assert query('SELECT 1')==[['1']]
        query('DROP FUNCTION pg_catalog.lemo_parameter_probe(integer)')
        query('DROP FUNCTION pg_catalog.lemo_portal_probe(text,boolean)')
    if subcase is None or subcase.startswith('copy_admission_'):
        copy_path = (root / 'copy_boundary.csv').resolve()
        assert not copy_path.exists(), copy_path
        copy_file = literal(str(copy_path))
        starts_before_copy = engine_stats()['portal_starts']
        for case_id, statement in (
            ('copy_admission_table_stdout', 'COPY business.orders TO STDOUT'),
            ('copy_admission_query_stdout', 'COPY (SELECT user_id FROM business.orders) TO STDOUT'),
            ('copy_admission_table_stdin', 'COPY business.orders FROM STDIN'),
            ('copy_admission_csv_stdout', 'COPY business.orders (user_id) TO STDOUT WITH (FORMAT CSV, HEADER TRUE)'),
            ('copy_admission_csv_stdin', 'COPY business.orders (user_id) FROM STDIN WITH (FORMAT CSV, HEADER TRUE)'),
            ('copy_admission_binary_stdout', 'COPY business.orders (user_id) TO STDOUT WITH (FORMAT BINARY)'),
            ('copy_admission_binary_stdin', 'COPY business.orders (user_id) FROM STDIN WITH (FORMAT BINARY)'),
            ('copy_admission_local_query_stdout', 'COPY (SELECT 1) TO STDOUT'),
            ('copy_admission_table_file_export', f'COPY business.orders TO {copy_file} WITH (FORMAT CSV)'),
            ('copy_admission_table_file_import', f'COPY business.orders FROM {copy_file} WITH (FORMAT CSV)'),
            ('copy_admission_query_file_export', f'COPY (SELECT user_id FROM business.orders) TO {copy_file} WITH (FORMAT CSV)'),
        ):
            if subcase not in (None, case_id):
                continue
            failed(statement, '0A000')
            assert engine_stats()['portal_starts'] == starts_before_copy, statement
            assert not copy_path.exists(), statement
        assert query('SELECT COUNT(*) FROM business.orders') == [['1000']]
    if subcase in (None, 'sum_reference'):
        assert query('SELECT SUM(amount) AS total FROM business.orders')==[[str(db.execute('SELECT SUM(amount) FROM read_parquet('+literal(file)+')').fetchone()[0])]]
    if subcase in (None, 'read_only_transaction'):
        assert query('BEGIN READ ONLY; SELECT COUNT(*) FROM business.orders; SELECT COUNT(*) FROM business.orders; COMMIT')==[['1000'],['1000']]
    if subcase in (None, 'plain_projection'):
        assert len(query('SELECT user_id,amount FROM business.orders'))==1000
    if subcase in (None, 'count_projection'):
        assert query('SELECT COUNT(*) AS n FROM business.orders')==[['1000']]
    if subcase in (None, 'grouped_having'):
        assert query('SELECT user_id, SUM(amount) AS total FROM business.orders GROUP BY user_id HAVING COUNT(*)>0')
    if subcase in (None, 'self_join_cardinality'):
        assert len(query('SELECT l.user_id AS a,r.user_id AS b FROM business.orders l JOIN business.orders r ON l.user_id=r.user_id'))==1000
    if subcase is None or subcase.startswith('compile_sql_'):
        compile_sql = 'SELECT pg_catalog.lemo_compile'
        if subcase in (None, 'compile_sql_null'):
            assert query(f'{compile_sql}(NULL::text) IS NULL') == [['t']]
        for case_id, sql, state in (
            ('compile_sql_empty', '', '0A000'),
            ('compile_sql_local_only', 'SELECT 1', '0A000'),
            ('compile_sql_multiple_statements', 'SELECT user_id FROM business.orders; SELECT user_id FROM business.orders', '0A000'),
            ('compile_sql_utility', 'SHOW lemo.query_partitions', '0A000'),
            ('compile_sql_syntax_error', 'SELECT (', '42601'),
            ('compile_sql_missing_column', 'SELECT missing_column FROM business.orders', '42703'),
        ):
            if subcase not in (None, case_id):
                continue
            failed(f'{compile_sql}({literal(sql)})', state)
        if subcase in (None, 'compile_sql_native_plan'):
            plan = query(f'{compile_sql}({literal("SELECT user_id FROM business.orders")})')
            assert len(plan) == 1 and plan[0][0].startswith('LEMO_NATIVE_QUERY '), plan
    if subcase in (None, 'explain_aggregate'):
        assert query('EXPLAIN SELECT SUM(amount) AS total FROM business.orders')
    if subcase in (None, 'psql_text_client'):
        assert run([install/'bin/psql','-XAt','-h',sockets,'-p','55439','-d','postgres','-c','SELECT COUNT(*) FROM business.orders']).strip()=='1000'
    if subcase in (
        None, 'scram_password_authentication', 'table_select_grant', *table_select_denied_cases, *role_elevation_cases, 'schema_usage_revocation',
        *session_identity_cases, *table_revocation_cases, *column_permission_cases, 'direct_column_select_revocation', 'prepared_column_select_revocation',
    ) or subcase.startswith('libpq_result_formats_'):
        libraries=list((install/'lib').glob('libpq.dylib'))+list((install/'lib').glob('libpq.so'))
        pq=ctypes.CDLL(str(libraries[0]));pq.PQconnectdb.argtypes=[ctypes.c_char_p];pq.PQconnectdb.restype=ctypes.c_void_p
        pq.PQstatus.argtypes=[ctypes.c_void_p];pq.PQstatus.restype=ctypes.c_int
        pq.PQexec.argtypes=[ctypes.c_void_p,ctypes.c_char_p];pq.PQexec.restype=ctypes.c_void_p
        pq.PQresultStatus.argtypes=[ctypes.c_void_p];pq.PQresultStatus.restype=ctypes.c_int
        pq.PQgetvalue.argtypes=[ctypes.c_void_p,ctypes.c_int,ctypes.c_int];pq.PQgetvalue.restype=ctypes.c_char_p
        pq.PQclear.argtypes=[ctypes.c_void_p];pq.PQfinish.argtypes=[ctypes.c_void_p]
    if subcase is None or subcase.startswith('libpq_result_formats_'):
        connection=pq.PQconnectdb(('host='+str(sockets)+' port=55439 dbname=postgres user='+getpass.getuser()).encode())
        assert pq.PQstatus(connection)==0
        try:
            if subcase in (None, 'libpq_result_formats_text_count'):
                result=pq.PQexec(connection,b'SELECT COUNT(*) FROM business.orders')
                try:assert pq.PQresultStatus(result)==2 and pq.PQgetvalue(result,0,0)==b'1000'
                finally:pq.PQclear(result)
            if subcase != 'libpq_result_formats_text_count':
                pq.PQexecParams.argtypes=[ctypes.c_void_p,ctypes.c_char_p,ctypes.c_int,ctypes.c_void_p,ctypes.c_void_p,ctypes.c_void_p,ctypes.c_void_p,ctypes.c_int]
                pq.PQexecParams.restype=ctypes.c_void_p
            if subcase in (None, 'libpq_result_formats_binary_bigint'):
                result=pq.PQexecParams(connection,b'SELECT user_id,amount FROM business.orders WHERE user_id=3',0,None,None,None,None,1)
                try:
                    assert pq.PQresultStatus(result)==2
                    pq.PQgetvalue.restype=ctypes.c_void_p
                    assert struct.unpack('!q',ctypes.string_at(pq.PQgetvalue(result,0,0),8))[0]==3
                    assert struct.unpack('!q',ctypes.string_at(pq.PQgetvalue(result,0,1),8))[0]==3
                finally:
                    pq.PQgetvalue.restype=ctypes.c_char_p;pq.PQclear(result)
            if subcase in (None, 'libpq_result_formats_binary_double'):
                result=pq.PQexecParams(connection,b'SELECT AVG(amount) AS mean FROM business.orders WHERE user_id<4',0,None,None,None,None,1)
                try:
                    assert pq.PQresultStatus(result)==2
                    pq.PQftype.argtypes=[ctypes.c_void_p,ctypes.c_int];pq.PQftype.restype=ctypes.c_uint
                    assert pq.PQftype(result,0)==701
                    pq.PQgetvalue.restype=ctypes.c_void_p
                    assert struct.unpack('!d',ctypes.string_at(pq.PQgetvalue(result,0,0),8))[0]==2.0
                finally:
                    pq.PQgetvalue.restype=ctypes.c_char_p;pq.PQclear(result)
        finally:pq.PQfinish(connection)
    if subcase in protocol_cases and subcase not in (*later_protocol_cases, *final_protocol_cases):
        return

    count_orders = 'SELECT COUNT(*) FROM business.orders'

    if subcase is None or subcase.startswith('write_utility_rejection_'):
        # Native errors and the read-only business transaction boundary.
        if subcase in (None, 'write_utility_rejection_missing_column_recovery'):
            failed('SELECT missing FROM business.orders','42703')
            assert query('SELECT user_id FROM business.orders ORDER BY user_id DESC LIMIT 3')==[['999'],['998'],['997']]
        if subcase in (None, 'write_utility_rejection_insert'):
            failed('INSERT INTO business.orders VALUES (1,2)','0A000')
        # Utility wrappers cannot redirect remote business rows into PG data.
        if subcase in (None, 'write_utility_rejection_create_table_as'):
            failed('CREATE TABLE public.forbidden AS SELECT user_id FROM business.orders','0A000')
        if subcase in (None, 'write_utility_rejection_select_into'):
            failed('SELECT user_id INTO public.forbidden FROM business.orders','0A000')
        if subcase in (None, 'write_utility_rejection_explain_create_table_as'):
            failed('EXPLAIN CREATE TABLE public.forbidden AS SELECT user_id FROM business.orders','0A000')
        if subcase in (None, 'write_utility_rejection_explain_analyze_create_table_as'):
            failed('EXPLAIN ANALYZE CREATE TABLE public.forbidden AS SELECT user_id FROM business.orders','0A000')
        starts_before_matview = engine_stats()['portal_starts']
        for case_id, sql in (
            ('write_utility_rejection_matview_create', 'CREATE MATERIALIZED VIEW public.forbidden_view AS SELECT user_id FROM business.orders'),
            ('write_utility_rejection_matview_create_with_no_data', 'CREATE MATERIALIZED VIEW public.forbidden_view AS SELECT user_id FROM business.orders WITH NO DATA'),
            ('write_utility_rejection_matview_create_if_not_exists_local', 'CREATE MATERIALIZED VIEW IF NOT EXISTS public.forbidden_view AS SELECT 1 AS id'),
            ('write_utility_rejection_matview_refresh', 'REFRESH MATERIALIZED VIEW public.forbidden_view'),
            ('write_utility_rejection_matview_refresh_with_no_data', 'REFRESH MATERIALIZED VIEW public.forbidden_view WITH NO DATA'),
            ('write_utility_rejection_matview_refresh_concurrently', 'REFRESH MATERIALIZED VIEW CONCURRENTLY public.forbidden_view'),
        ):
            if subcase not in (None, case_id):
                continue
            tags = []
            rows, errors, description, _ = client.query(sql, command_tags=tags)
            assert [error['C'] for error in errors] == ['0A000'], (sql, errors)
            assert rows == [] and description is None and tags == [], (sql, rows, description, tags)
            assert engine_stats()['portal_starts'] == starts_before_matview, sql
            assert query("SELECT to_regclass('public.forbidden_view')") == [[None]], sql
        if subcase in (
            'write_utility_rejection_create_table_as', 'write_utility_rejection_select_into',
            'write_utility_rejection_explain_create_table_as', 'write_utility_rejection_explain_analyze_create_table_as',
        ):
            assert query("SELECT to_regclass('public.forbidden') IS NULL") == [['t']]
        if subcase in (None, 'write_utility_rejection_create_temp_table'):
            failed('CREATE TEMP TABLE local_data(n bigint)','0A000')

    if subcase is None or subcase.startswith('procedural_utility_rejection_'):
        query("CREATE PROCEDURE public.local_procedure_fixture() LANGUAGE plpgsql "
              "AS $$ BEGIN RAISE EXCEPTION 'unexpected procedure execution'; END $$")
        try:
            starts_before_procedure = engine_stats()['portal_starts']
            for case_id, sql in (
                ('procedural_utility_rejection_do_remote_read', 'DO $$ BEGIN PERFORM count(*) FROM business.orders; END $$'),
                ('procedural_utility_rejection_do_local_block', "DO $$ BEGIN RAISE EXCEPTION 'unexpected block execution'; END $$"),
                ('procedural_utility_rejection_call', 'CALL public.local_procedure_fixture()'),
            ):
                if subcase not in (None, case_id):
                    continue
                tags = []
                rows, errors, description, _ = client.query(sql, command_tags=tags)
                assert [error['C'] for error in errors] == ['0A000'], (sql, errors)
                assert rows == [] and description is None and tags == [], (sql, rows, description, tags)
                assert engine_stats()['portal_starts'] == starts_before_procedure, sql
        finally:
            query('DROP PROCEDURE public.local_procedure_fixture()')
        assert query("SELECT to_regclass('public.forbidden') IS NULL")==[['t']]
        assert query("SELECT to_regclass('public.forbidden_view') IS NULL")==[['t']]

    if subcase in (None, 'local_function'):
        query("CREATE FUNCTION public.local_function() RETURNS integer LANGUAGE SQL IMMUTABLE AS 'SELECT 1'")
        assert query('SELECT public.local_function()')==[['1']]
        query('DROP FUNCTION public.local_function()')

    if subcase in (None, 'security_definer_rejection'):
        query("CREATE FUNCTION public.local_function() RETURNS integer LANGUAGE SQL IMMUTABLE SECURITY DEFINER AS 'SELECT 1'")
        failed('SELECT public.local_function()','0A000');query('DROP FUNCTION public.local_function()')

    if subcase in (None, 'nested_native_view_rejection'):
        query('CREATE VIEW public.local_view AS SELECT 1 AS n')
        failed('SELECT n FROM (SELECT n FROM public.local_view) nested','0A000');query('DROP VIEW public.local_view')

    if subcase is None or subcase in (
        'view_create_and_duplicate',
        'view_comment_create',
        'view_comment_missing_view',
        'view_comment_missing_column',
        'view_comment_view_plain',
        'view_comment_view_unicode_and_quote',
        'view_comment_view_spaces',
        'view_comment_view_empty',
        'view_comment_view_null',
        'view_comment_column_plain',
        'view_comment_column_unicode_and_quote',
        'view_comment_column_spaces',
        'view_comment_column_empty',
        'view_comment_column_null',
        'view_replace_preserves_identity',
        'view_append_columns_with_dependency',
        'view_rename_column',
        'view_rename_relation',
        'view_move_missing_schema',
        'view_move_name_collision',
        'view_move_preserves_identity',
        'view_drop_dependency_restrict',
        'view_drop_dependency_cascade',
        'view_alter_missing',
        'view_drop_missing',
        'view_drop_wrong_relation_kind',
        'view_drop_multiple_missing_is_atomic',
        'view_drop_multiple_wrong_kind_is_atomic',
        'view_drop_multiple_if_exists',
        'view_drop_multiple_dependencies',
    ):
        create_view = ('CREATE VIEW public.basic_orders_view (order_key) AS '
                       'SELECT user_id FROM business.orders WHERE user_id=1')
        tags = []
        rows, errors, description, _ = client.query(create_view, command_tags=tags)
        try:
            assert not errors and rows == [] and description is None, (rows, errors, description)
            assert tags == ['CREATE VIEW'], tags
            if subcase in (None, 'view_create_and_duplicate'):
                failed(create_view, '42P07')
                assert query('SELECT order_key FROM public.basic_orders_view') == [['1']]
            if subcase in (None, 'view_create_and_duplicate'):
                query('CREATE ROLE lemo_reader')
                query('CREATE VIEW public.invoker_orders_view WITH (security_invoker = true) AS '
                      'SELECT user_id FROM business.orders WHERE user_id=1')
                query('CREATE VIEW public.function_orders_view AS '
                      'SELECT abs(user_id) AS order_key FROM business.orders WHERE user_id=1')
                try:
                    query('GRANT USAGE ON SCHEMA business TO lemo_reader')
                    query('GRANT SELECT ON public.basic_orders_view, public.invoker_orders_view, '
                          'public.function_orders_view TO lemo_reader')
                    query('SET ROLE lemo_reader')
                    try:
                        assert query('SELECT order_key FROM public.basic_orders_view') == [['1']]
                        assert query('SELECT order_key FROM public.function_orders_view') == [['1']]
                        failed('SELECT user_id FROM public.invoker_orders_view', '42501')
                    finally:
                        query('RESET ROLE')
                    query('GRANT SELECT (user_id) ON business.orders TO lemo_reader')
                    query('SET ROLE lemo_reader')
                    try:
                        assert query('SELECT user_id FROM public.invoker_orders_view') == [['1']]
                    finally:
                        query('RESET ROLE')
                    query('REVOKE SELECT (user_id) ON business.orders FROM lemo_reader')
                    query('REVOKE SELECT ON public.basic_orders_view FROM lemo_reader')
                    query('REVOKE EXECUTE ON FUNCTION pg_catalog.abs(bigint) FROM PUBLIC')
                    query('SET ROLE lemo_reader')
                    try:
                        failed('SELECT order_key FROM public.basic_orders_view', '42501')
                        failed('SELECT user_id FROM public.invoker_orders_view', '42501')
                        failed('SELECT order_key FROM public.function_orders_view', '42501')
                        failed('SELECT order_key FROM (SELECT order_key FROM public.function_orders_view) nested', '42501')
                    finally:
                        query('RESET ROLE')
                        query('GRANT EXECUTE ON FUNCTION pg_catalog.abs(bigint) TO PUBLIC')
                finally:
                    query('DROP VIEW public.invoker_orders_view')
                    query('DROP VIEW public.function_orders_view')
                    query('DROP OWNED BY lemo_reader')
                    query('DROP ROLE lemo_reader')
            if subcase == 'view_create_and_duplicate':
                return
            view_oid = "'public.basic_orders_view'::regclass"
            view_comment = f"SELECT pg_catalog.obj_description({view_oid}, 'pg_class')"
            column_comment = f"SELECT pg_catalog.col_description({view_oid}, 1)"
            if subcase is None or subcase.startswith('view_comment_'):
                assert query(view_comment) == [[None]]
                assert query(column_comment) == [[None]]
                query("COMMENT ON VIEW public.basic_orders_view IS 'Order lookup'")
                query("COMMENT ON COLUMN public.basic_orders_view.order_key IS 'Order identifier'")
                assert query(view_comment) == [['Order lookup']]
                assert query(column_comment) == [['Order identifier']]
                if subcase in (None, 'view_comment_missing_view'):
                    failed("COMMENT ON VIEW public.renamed_orders_view IS 'missing view'", '42P01')
                if subcase in (None, 'view_comment_missing_column'):
                    failed("COMMENT ON COLUMN public.basic_orders_view.renamed_key IS 'missing column'", '42703')
                assert query(view_comment) == [['Order lookup']]
                assert query(column_comment) == [['Order identifier']]
                for object_kind, target, lookup, original, updated, other_lookup, other_value in (
                    ('view', 'VIEW public.basic_orders_view', view_comment, 'Order lookup',
                     'Updated order view', column_comment, 'Order identifier'),
                    ('column', 'COLUMN public.basic_orders_view.order_key', column_comment, 'Order identifier',
                     'Updated order key', view_comment, 'Order lookup'),
                ):
                    for value_kind, text in (
                        ('plain', updated), ('unicode_and_quote', updated + "：订单的 '备注'"), ('spaces', '  '),
                    ):
                        if subcase not in (None, f'view_comment_{object_kind}_{value_kind}'):
                            continue
                        sql = f'COMMENT ON {target} IS {literal(text)}'
                        tags = []
                        rows, errors, description, _ = client.query(sql, command_tags=tags)
                        assert not errors and rows == [] and description is None, (sql, rows, errors, description)
                        assert tags == ['COMMENT'], (sql, tags)
                        assert query(lookup) == [[text]], sql
                        assert query(other_lookup) == [[other_value]], sql
                    if subcase in (None, f'view_comment_{object_kind}_empty'):
                        sql = f"COMMENT ON {target} IS ''"
                        query(sql)
                        assert query(lookup) == [[None]], sql
                        assert query(other_lookup) == [[other_value]], sql
                        query(f'COMMENT ON {target} IS {literal(original)}')
                if subcase in (None, 'view_comment_column_null'):
                    query('COMMENT ON COLUMN public.basic_orders_view.order_key IS NULL')
                    assert query(column_comment) == [[None]]
                    assert query(view_comment) == [['Order lookup']]
                    query("COMMENT ON COLUMN public.basic_orders_view.order_key IS 'Order identifier'")
                    assert query(column_comment) == [['Order identifier']]
                if subcase in (None, 'view_comment_view_null'):
                    query('COMMENT ON VIEW public.basic_orders_view IS NULL')
                    assert query(view_comment) == [[None]]
                    assert query(column_comment) == [['Order identifier']]
            if subcase is not None and subcase.startswith('view_comment_'):
                return
            if subcase is not None:
                query("COMMENT ON COLUMN public.basic_orders_view.order_key IS 'Order identifier'")
            view_oid_sql = "SELECT 'public.basic_orders_view'::regclass::oid"
            view_oid = query(view_oid_sql)
            assert len(view_oid) == 1 and view_oid[0][0] is not None, view_oid
            replace_view = ('CREATE OR REPLACE VIEW public.basic_orders_view (order_key) AS '
                            'SELECT user_id FROM business.orders WHERE user_id=2')
            if subcase in (None, 'view_replace_preserves_identity'):
                tags = []
                rows, errors, description, _ = client.query(replace_view, command_tags=tags)
                assert not errors and rows == [] and description is None, (rows, errors, description)
                assert tags == ['CREATE VIEW'], tags
                assert query('SELECT order_key FROM public.basic_orders_view') == [['2']]
                assert query(view_oid_sql) == view_oid
                assert query(column_comment) == [['Order identifier']]
                failed('CREATE OR REPLACE VIEW public.basic_orders_view (different_key) AS '
                       'SELECT user_id FROM business.orders WHERE user_id=1', '42P16')
                assert query('SELECT order_key FROM public.basic_orders_view') == [['2']]
                assert query(view_oid_sql) == view_oid
                failed('CREATE OR REPLACE VIEW public.basic_orders_view (order_key) AS '
                       'SELECT user_id::TEXT FROM business.orders WHERE user_id=1', '42P16')
                assert query('SELECT order_key FROM public.basic_orders_view') == [['2']]
                assert query(view_oid_sql) == view_oid
            if subcase == 'view_replace_preserves_identity':
                return
            if subcase is not None:
                query(replace_view)
            if subcase in (None, 'view_append_columns_with_dependency'):
                query('CREATE VIEW public.basic_orders_append_dep AS SELECT * FROM public.basic_orders_view')
                try:
                    dependent_oid_sql = "SELECT 'public.basic_orders_append_dep'::regclass::oid"
                    dependent_oid = query(dependent_oid_sql)
                    append_view = ('CREATE OR REPLACE VIEW public.basic_orders_view (order_key, order_amount) AS '
                                   'SELECT user_id,amount FROM business.orders WHERE user_id=')
                    query(append_view + '1')
                    view_columns_sql = 'SELECT * FROM public.basic_orders_view'
                    assert query(view_columns_sql) == [['1', '1']]
                    assert query(view_oid_sql) == view_oid
                    assert query('SELECT * FROM public.basic_orders_append_dep') == [['1']]
                    assert query(dependent_oid_sql) == dependent_oid
                    query(append_view + '2')
                    assert query('SELECT * FROM public.basic_orders_append_dep') == [['2']]
                finally:
                    query('DROP VIEW public.basic_orders_append_dep')
                failed('CREATE OR REPLACE VIEW public.basic_orders_view (order_key) AS '
                       'SELECT user_id FROM business.orders WHERE user_id=1', '42P16')
                assert query(view_columns_sql) == [['2', '2']]
                assert query(view_oid_sql) == view_oid
            if subcase == 'view_append_columns_with_dependency':
                return
            if subcase is not None:
                query('CREATE OR REPLACE VIEW public.basic_orders_view (order_key, order_amount) AS '
                      'SELECT user_id,amount FROM business.orders WHERE user_id=2')
            if subcase in (None, 'view_rename_column'):
                failed('ALTER VIEW public.basic_orders_view RENAME COLUMN order_key TO order_amount', '42701')
                assert query('SELECT order_key,order_amount FROM public.basic_orders_view') == [['2', '2']]
                assert query(view_oid_sql) == view_oid
                query('ALTER VIEW public.basic_orders_view RENAME COLUMN order_key TO renamed_key')
                failed('SELECT order_key FROM public.basic_orders_view', '42703')
                assert query('SELECT renamed_key FROM public.basic_orders_view') == [['2']]
                assert query(view_oid_sql) == view_oid
                assert query("SELECT col_description('public.basic_orders_view'::regclass,1)") == [['Order identifier']]
            if subcase == 'view_rename_column':
                return
            if subcase is not None:
                query('ALTER VIEW public.basic_orders_view RENAME COLUMN order_key TO renamed_key')
            if subcase in (None, 'view_rename_relation'):
                query('CREATE VIEW public.renamed_orders_view AS '
                      'SELECT user_id AS renamed_key FROM business.orders WHERE user_id=1')
                rename_target_sql = "SELECT 'public.renamed_orders_view'::regclass::oid"
                rename_target_oid = query(rename_target_sql)
                assert len(rename_target_oid) == 1 and rename_target_oid != view_oid, rename_target_oid
                failed('ALTER VIEW public.basic_orders_view RENAME TO renamed_orders_view', '42P07')
                assert query(view_oid_sql) == view_oid
                assert query(rename_target_sql) == rename_target_oid
                assert query('SELECT renamed_key FROM public.basic_orders_view') == [['2']]
                assert query('SELECT renamed_key FROM public.renamed_orders_view') == [['1']]
                query('DROP VIEW public.renamed_orders_view')
                query('ALTER VIEW public.basic_orders_view RENAME TO renamed_orders_view')
                failed('SELECT renamed_key FROM public.basic_orders_view', '42P01')
                assert query('SELECT renamed_key FROM public.renamed_orders_view') == [['2']]
                assert query("SELECT 'public.renamed_orders_view'::regclass::oid") == view_oid
            if subcase == 'view_rename_relation':
                return
            if subcase is not None:
                query('ALTER VIEW public.basic_orders_view RENAME TO renamed_orders_view')
            query('CREATE SCHEMA view_move_fixture')
            try:
                if subcase in (None, 'view_move_name_collision'):
                    query('CREATE VIEW view_move_fixture.renamed_orders_view AS '
                          'SELECT user_id AS renamed_key FROM business.orders WHERE user_id=1')
                    target_oid_sql = "SELECT 'view_move_fixture.renamed_orders_view'::regclass::oid"
                    target_oid = query(target_oid_sql)
                    assert len(target_oid) == 1 and target_oid != view_oid, target_oid
                if subcase in (None, 'view_move_missing_schema'):
                    missing_schema_move = 'ALTER VIEW public.renamed_orders_view SET SCHEMA absent_view_move_schema'
                    tags = []
                    rows, errors, description, _ = client.query(missing_schema_move, command_tags=tags)
                    assert [error['C'] for error in errors] == ['3F000'], (missing_schema_move, errors)
                    assert rows == [] and description is None and tags == [], (rows, description, tags)
                    assert query("SELECT 'public.renamed_orders_view'::regclass::oid") == view_oid
                    assert query('SELECT renamed_key FROM public.renamed_orders_view') == [['2']]
                if subcase in (None, 'view_move_name_collision'):
                    failed('ALTER VIEW public.renamed_orders_view SET SCHEMA view_move_fixture', '42P07')
                    assert query("SELECT 'public.renamed_orders_view'::regclass::oid") == view_oid
                    assert query(target_oid_sql) == target_oid
                    assert query('SELECT renamed_key FROM public.renamed_orders_view') == [['2']]
                    assert query('SELECT renamed_key FROM view_move_fixture.renamed_orders_view') == [['1']]
                    query('DROP VIEW view_move_fixture.renamed_orders_view')
                if subcase in (None, 'view_move_preserves_identity', 'view_drop_dependency_restrict', 'view_drop_dependency_cascade'):
                    query('ALTER VIEW public.renamed_orders_view SET SCHEMA view_move_fixture')
                    failed('SELECT renamed_key FROM public.renamed_orders_view', '42P01')
                    assert query('SELECT renamed_key FROM view_move_fixture.renamed_orders_view') == [['2']]
                    assert query("SELECT 'view_move_fixture.renamed_orders_view'::regclass::oid") == view_oid
                if subcase in (None, 'view_drop_dependency_restrict', 'view_drop_dependency_cascade'):
                    dependent_oid = "SELECT to_regclass('view_move_fixture.dependent_view')::oid"
                    assert query(dependent_oid) == [[None]]
                    query('CREATE OR REPLACE VIEW view_move_fixture.dependent_view AS '
                          'SELECT renamed_key FROM view_move_fixture.renamed_orders_view')
                    dependency = query(dependent_oid)
                    assert len(dependency) == 1 and dependency[0][0] is not None, dependency
                    assert query('SELECT renamed_key FROM view_move_fixture.dependent_view') == [['2']]
                if subcase in (None, 'view_drop_wrong_relation_kind', 'view_drop_multiple_wrong_kind_is_atomic', 'view_drop_multiple_dependencies'):
                    orders_oid_sql = "SELECT 'business.orders'::regclass::oid"
                    orders_oid = query(orders_oid_sql)
                    orders_count_sql = 'SELECT COUNT(*) FROM business.orders'
                    orders_count = query(orders_count_sql)
                if subcase in (None, 'view_drop_wrong_relation_kind'):
                    for sql in ('DROP VIEW business.orders', 'DROP VIEW IF EXISTS business.orders'):
                        tags = []
                        rows, errors, description, _ = client.query(sql, command_tags=tags)
                        assert [error['C'] for error in errors] == ['42809'], (sql, errors)
                        assert rows == [] and description is None and tags == [], (sql, rows, description, tags)
                        assert query(orders_oid_sql) == orders_oid, sql
                        assert query(orders_count_sql) == orders_count, sql
                drop_moved_view = 'DROP VIEW view_move_fixture.renamed_orders_view'
                if subcase in (None, 'view_drop_dependency_restrict'):
                    for modifier in ('', ' RESTRICT'):
                        failed(f'{drop_moved_view}{modifier}', '2BP01')
                        assert query('SELECT renamed_key FROM view_move_fixture.renamed_orders_view') == [['2']]
                        assert query('SELECT renamed_key FROM view_move_fixture.dependent_view') == [['2']]
                if subcase in (None, 'view_drop_dependency_cascade'):
                    sql = f'{drop_moved_view} CASCADE'
                    tags = []
                    rows, errors, description, _ = client.query(sql, command_tags=tags)
                    assert not errors and rows == [] and description is None, (sql, rows, errors, description)
                    assert tags == ['DROP VIEW'], (sql, tags)
                    failed('SELECT renamed_key FROM view_move_fixture.renamed_orders_view', '42P01')
                    failed('SELECT renamed_key FROM view_move_fixture.dependent_view', '42P01')
                    assert query("SELECT to_regclass('view_move_fixture.renamed_orders_view'), "
                                 "to_regclass('view_move_fixture.dependent_view')") == [[None, None]]
                    failed(drop_moved_view, '42P01')
                if subcase in (None, 'view_alter_missing'):
                    missing_view = 'view_move_fixture.renamed_orders_view'
                    for action in (
                        'RENAME TO missing_target_view',
                        'RENAME COLUMN renamed_key TO missing_target_key',
                        'SET SCHEMA public',
                    ):
                        failed(f'ALTER VIEW {missing_view} {action}', '42P01')
                        sql = f'ALTER VIEW IF EXISTS {missing_view} {action}'
                        tags = []
                        rows, errors, description, _ = client.query(sql, command_tags=tags)
                        assert not errors and rows == [] and description is None, (sql, rows, errors, description)
                        assert tags == ['ALTER VIEW'], (sql, tags)
                        assert query(f"SELECT to_regclass('{missing_view}')") == [[None]], sql
                if subcase in (None, 'view_drop_missing'):
                    sql = 'DROP VIEW IF EXISTS view_move_fixture.renamed_orders_view'
                    tags = []
                    rows, errors, description, _ = client.query(sql, command_tags=tags)
                    assert not errors and rows == [] and description is None, (sql, rows, errors, description)
                    assert tags == ['DROP VIEW'], (sql, tags)
                    failed('SELECT renamed_key FROM view_move_fixture.renamed_orders_view', '42P01')
                    assert query('SELECT user_id FROM business.orders WHERE user_id=2') == [['2']]
                first_view = 'view_move_fixture.renamed_orders_view'
                second_view = 'view_move_fixture.dependent_view'
                missing_view = 'view_move_fixture.missing_drop_target'
                if subcase in (None, 'view_drop_multiple_missing_is_atomic', 'view_drop_multiple_wrong_kind_is_atomic', 'view_drop_multiple_if_exists'):
                    for name, key in ((first_view, 1), (second_view, 2)):
                        query(f'CREATE VIEW {name} AS SELECT user_id FROM business.orders WHERE user_id={key}')
                if subcase in (None, 'view_drop_multiple_missing_is_atomic'):
                    failed(f'DROP VIEW {first_view}, {missing_view}, {second_view}', '42P01')
                    assert query(f'SELECT user_id FROM {first_view}') == [['1']]
                    assert query(f'SELECT user_id FROM {second_view}') == [['2']]
                if subcase in (None, 'view_drop_multiple_wrong_kind_is_atomic'):
                    view_ids_sql = f"SELECT '{first_view}'::regclass::oid, '{second_view}'::regclass::oid"
                    view_ids = query(view_ids_sql)
                    for modifier in ('', 'IF EXISTS '):
                        sql = f'DROP VIEW {modifier}{first_view}, business.orders, {second_view}'
                        tags = []
                        rows, errors, description, _ = client.query(sql, command_tags=tags)
                        assert [error['C'] for error in errors] == ['42809'], (sql, errors)
                        assert rows == [] and description is None and tags == [], (sql, rows, description, tags)
                        assert query(view_ids_sql) == view_ids, sql
                        assert query(f'SELECT user_id FROM {first_view}') == [['1']], sql
                        assert query(f'SELECT user_id FROM {second_view}') == [['2']], sql
                        assert query(orders_oid_sql) == orders_oid, sql
                if subcase in (None, 'view_drop_multiple_if_exists'):
                    sql = f'DROP VIEW IF EXISTS {first_view}, {missing_view}, {second_view}'
                    tags = []
                    rows, errors, description, _ = client.query(sql, command_tags=tags)
                    assert not errors and rows == [] and description is None, (sql, rows, errors, description)
                    assert tags == ['DROP VIEW'], (sql, tags)
                    for name in (first_view, second_view, missing_view):
                        assert query(f"SELECT to_regclass('{name}')") == [[None]], name
                if subcase in (None, 'view_drop_multiple_dependencies'):
                    for targets in ((first_view, second_view), (second_view, first_view)):
                        query(f'CREATE VIEW {first_view} AS SELECT user_id FROM business.orders WHERE user_id=1')
                        query(f'CREATE VIEW {second_view} AS SELECT user_id FROM {first_view}')
                        assert query(f'SELECT user_id FROM {second_view}') == [['1']]
                        sql = f'DROP VIEW {", ".join(targets)} RESTRICT'
                        tags = []
                        rows, errors, description, _ = client.query(sql, command_tags=tags)
                        assert not errors and rows == [] and description is None, (sql, rows, errors, description)
                        assert tags == ['DROP VIEW'], (sql, tags)
                        for name in targets:
                            assert query(f"SELECT to_regclass('{name}')") == [[None]], (sql, name)
                        assert query(orders_oid_sql) == orders_oid, sql
                        assert query(orders_count_sql) == orders_count, sql
            finally:
                query('DROP VIEW IF EXISTS view_move_fixture.dependent_view')
                query('DROP VIEW IF EXISTS view_move_fixture.renamed_orders_view')
                query('DROP SCHEMA view_move_fixture')
        finally:
            query('DROP VIEW IF EXISTS public.basic_orders_view, public.renamed_orders_view')

    if subcase in (None, 'quoted_view'):
        query('CREATE VIEW public."OrdersCaseFixture" ("OrderKey") AS '
              'SELECT user_id FROM business.orders WHERE user_id=1')
        try:
            assert query('SELECT "V"."OrderKey" FROM public."OrdersCaseFixture" AS "V"') == [['1']]
            failed('SELECT orderkey FROM public."OrdersCaseFixture"', '42703')
            failed('SELECT "OrderKey" FROM public.OrdersCaseFixture', '42P01')
            failed('SELECT v."OrderKey" FROM public."OrdersCaseFixture" AS "V"', '42P01')
        finally:
            query('DROP VIEW public."OrdersCaseFixture"')

    if subcase is None or subcase.startswith('view_column_list_'):
        view_columns = 'public.view_column_list_fixture'
        select_columns = 'SELECT user_id AS source_key, amount AS source_amount FROM business.orders WHERE user_id=1'
        if subcase in (None, 'view_column_list_too_many_names'):
            failed(f'CREATE VIEW {view_columns} (order_key, order_amount, extra) AS {select_columns}', '42601')
            assert query(f"SELECT to_regclass('{view_columns}')") == [[None]]
        for case_id, ddl in (
            ('view_column_list_duplicate_explicit', f'CREATE VIEW {view_columns} (order_key, order_key) AS {select_columns}'),
            ('view_column_list_duplicate_folded', f'CREATE VIEW {view_columns} (order_key, ORDER_KEY) AS {select_columns}'),
            ('view_column_list_duplicate_quoted', f'CREATE VIEW {view_columns} ("order_key", order_key) AS {select_columns}'),
            ('view_column_list_duplicate_source_name', f'CREATE VIEW {view_columns} (source_amount) AS {select_columns}'),
            ('view_column_list_duplicate_projection_alias', f'CREATE VIEW {view_columns} AS '
            'SELECT user_id AS order_key, amount AS order_key FROM business.orders WHERE user_id=1'),
        ):
            if subcase not in (None, case_id):
                continue
            failed(ddl, '42701')
            assert query(f"SELECT to_regclass('{view_columns}')") == [[None]], ddl
        if subcase in (None, 'view_column_list_partial_column_list'):
            query(f'CREATE VIEW {view_columns} (order_key) AS {select_columns}')
            try:
                assert query(f'SELECT order_key, source_amount FROM {view_columns}') == [['1', '1']]
                failed(f'SELECT source_key FROM {view_columns}', '42703')
            finally:
                query(f'DROP VIEW {view_columns}')
        if subcase in (None, 'view_column_list_case_distinct_names'):
            query(f'CREATE VIEW {view_columns} (order_key, "Order_Key") AS {select_columns}')
            try:
                sql = f'SELECT order_key, "Order_Key" FROM {view_columns}'
                rows, errors, description, _ = client.query(sql)
                assert not errors and rows == [['1', '1']] and description, (sql, rows, errors)
                first_end = description.index(b'\0', 2)
                second_start = first_end + 19
                second_end = description.index(b'\0', second_start)
                assert description[2:first_end] == b'order_key', description
                assert description[second_start:second_end] == b'Order_Key', description
            finally:
                query(f'DROP VIEW {view_columns}')

    if subcase is None or subcase.startswith('numeric_typmod_view_'):
        typed_view = 'public.basic_numeric_typmod_view'
        typed_source = ' FROM business.orders WHERE user_id=1'
        query(f'CREATE VIEW {typed_view} AS SELECT 1.25::NUMERIC(12,2) AS amount' + typed_source)
        try:
            metadata_sql = (
                "SELECT attrelid::text, pg_catalog.format_type(atttypid, atttypmod) "
                f"FROM pg_catalog.pg_attribute WHERE attrelid='{typed_view}'::regclass AND attnum=1"
            )
            metadata = query(metadata_sql)
            assert len(metadata) == 1 and metadata[0][1] == 'numeric(12,2)', metadata
            for variant, target in (
                ('precision_change', 'NUMERIC(13,2)'),
                ('scale_change', 'NUMERIC(12,3)'),
                ('unbounded_replacement', 'NUMERIC'),
            ):
                if subcase not in (None, f'numeric_typmod_view_{variant}'):
                    continue
                sql = f'CREATE OR REPLACE VIEW {typed_view} AS SELECT 2.50::{target} AS amount' + typed_source
                failed(sql, '42P16')
                assert query(metadata_sql) == metadata, sql
                assert query(f'SELECT amount FROM {typed_view}') == [['1.25']], sql
            if subcase in (None, 'numeric_typmod_view_compatible_replacement'):
                query(f'CREATE OR REPLACE VIEW {typed_view} AS SELECT 2.50::NUMERIC(12,2) AS amount' + typed_source)
                assert query(metadata_sql) == metadata
                assert query(f'SELECT amount FROM {typed_view}') == [['2.50']]
        finally:
            query(f'DROP VIEW {typed_view}')

    if subcase is None or subcase in (
        'schema_create_owner',
        'schema_duplicate_create',
        'schema_rename_collision_exact',
        'schema_rename_collision_casefold',
        'schema_rename_collision_quoted',
        'schema_rename_preserves_view',
        'schema_drop_cascade_with_dependency',
        'schema_drop_missing',
        'schema_create_and_drop_multiple',
        'schema_drop_multiple_missing_is_atomic',
    ):
        def check_schema_ddl(sql, expected_tag):
            tags = []
            rows, errors, description, _ = client.query(sql, command_tags=tags)
            assert not errors and rows == [] and description is None, (sql, rows, errors, description)
            assert tags == [expected_tag], (sql, tags)

        if subcase is None or subcase in (
            'schema_create_owner',
            'schema_duplicate_create',
            'schema_rename_collision_exact',
            'schema_rename_collision_casefold',
            'schema_rename_collision_quoted',
            'schema_rename_preserves_view',
            'schema_drop_cascade_with_dependency',
        ):
            check_schema_ddl('CREATE SCHEMA schema_lifecycle_fixture AUTHORIZATION CURRENT_USER', 'CREATE SCHEMA')
        try:
            catalog_sql = "SELECT oid FROM pg_catalog.pg_namespace WHERE nspname="
            if subcase is None or subcase in (
                'schema_create_owner',
                'schema_duplicate_create',
                'schema_rename_collision_exact',
                'schema_rename_collision_casefold',
                'schema_rename_collision_quoted',
                'schema_rename_preserves_view',
                'schema_drop_cascade_with_dependency',
            ):
                original_schema = query(catalog_sql + "'schema_lifecycle_fixture'")
                assert len(original_schema) == 1
            if subcase in (None, 'schema_create_owner'):
                owner_sql = (
                    "SELECT pg_catalog.pg_get_userbyid(nspowner) = CURRENT_USER "
                    "FROM pg_catalog.pg_namespace WHERE nspname='schema_lifecycle_fixture'"
                )
                assert query(owner_sql) == [['t']]
            if subcase in (None, 'schema_duplicate_create'):
                failed('CREATE SCHEMA schema_lifecycle_fixture', '42P06')
                check_schema_ddl('CREATE SCHEMA IF NOT EXISTS schema_lifecycle_fixture', 'CREATE SCHEMA')
                assert query(catalog_sql + "'schema_lifecycle_fixture'") == original_schema
            if subcase is None or subcase.startswith('schema_rename_collision_'):
                query('CREATE SCHEMA renamed_schema_fixture')
                target_schema = query(catalog_sql + "'renamed_schema_fixture'")
                assert len(target_schema) == 1 and target_schema != original_schema, target_schema
                for case_id, target in (
                    ('schema_rename_collision_exact', 'renamed_schema_fixture'),
                    ('schema_rename_collision_casefold', 'RENAMED_SCHEMA_FIXTURE'),
                    ('schema_rename_collision_quoted', '"renamed_schema_fixture"'),
                ):
                    if subcase not in (None, case_id):
                        continue
                    sql = f'ALTER SCHEMA schema_lifecycle_fixture RENAME TO {target}'
                    tags = []
                    rows, errors, description, _ = client.query(sql, command_tags=tags)
                    assert [error['C'] for error in errors] == ['42P06'], (sql, errors)
                    assert rows == [] and description is None and tags == [], (sql, rows, description, tags)
                    assert query(catalog_sql + "'schema_lifecycle_fixture'") == original_schema, sql
                    assert query(catalog_sql + "'renamed_schema_fixture'") == target_schema, sql
                query('DROP SCHEMA renamed_schema_fixture')
            if subcase in (None, 'schema_rename_preserves_view', 'schema_drop_cascade_with_dependency'):
                query('CREATE VIEW schema_lifecycle_fixture.schema_fixture_view AS '
                      'SELECT user_id FROM business.orders WHERE user_id=1')
                old_view_oid = query("SELECT 'schema_lifecycle_fixture.schema_fixture_view'::regclass::oid")
                assert len(old_view_oid) == 1 and old_view_oid[0][0] is not None, old_view_oid
                assert query('SELECT user_id FROM schema_lifecycle_fixture.schema_fixture_view') == [['1']]
                check_schema_ddl('ALTER SCHEMA schema_lifecycle_fixture RENAME TO renamed_schema_fixture', 'ALTER SCHEMA')
                assert query(catalog_sql + "'schema_lifecycle_fixture'") == []
                assert query(catalog_sql + "'renamed_schema_fixture'") == original_schema
                failed('ALTER SCHEMA schema_lifecycle_fixture RENAME TO renamed_schema_fixture', '3F000')
                assert query(catalog_sql + "'schema_lifecycle_fixture'") == []
                assert query(catalog_sql + "'renamed_schema_fixture'") == original_schema
                failed('SELECT user_id FROM schema_lifecycle_fixture.schema_fixture_view', '42P01')
                assert query("SELECT 'renamed_schema_fixture.schema_fixture_view'::regclass::oid") == old_view_oid
                assert query('SELECT user_id FROM renamed_schema_fixture.schema_fixture_view') == [['1']]
            if subcase in (None, 'schema_drop_cascade_with_dependency'):
                view_sql = 'SELECT user_id FROM renamed_schema_fixture.schema_fixture_view'
                public_schema_before = query(catalog_sql + "'public'")
                assert len(public_schema_before) == 1
                query('CREATE VIEW public.schema_cascade_dependent AS SELECT * '
                      'FROM renamed_schema_fixture.schema_fixture_view')
                assert query('SELECT user_id FROM public.schema_cascade_dependent') == [['1']]
                for modifier in ('', ' RESTRICT'):
                    failed(f'DROP SCHEMA renamed_schema_fixture{modifier}', '2BP01')
                    assert query(view_sql) == [['1']]
                    assert query(catalog_sql + "'renamed_schema_fixture'") == original_schema
                check_schema_ddl('DROP SCHEMA renamed_schema_fixture CASCADE', 'DROP SCHEMA')
                failed(view_sql, '42P01')
                assert query("SELECT to_regclass('public.schema_cascade_dependent')") == [[None]]
                assert query(catalog_sql + "'public'") == public_schema_before
                assert query('SELECT user_id FROM business.orders WHERE user_id=1') == [['1']]
                assert query(catalog_sql + "'renamed_schema_fixture'") == []
            if subcase in (None, 'schema_drop_missing'):
                failed('DROP SCHEMA renamed_schema_fixture', '3F000')
                check_schema_ddl('DROP SCHEMA IF EXISTS renamed_schema_fixture', 'DROP SCHEMA')
                assert query(catalog_sql + "'renamed_schema_fixture'") == []
            if subcase in (None, 'schema_create_and_drop_multiple'):
                query('CREATE SCHEMA IF NOT EXISTS renamed_schema_fixture')
                recreated = query(catalog_sql + "'renamed_schema_fixture'")
                assert len(recreated) == 1, recreated
                query('CREATE SCHEMA IF NOT EXISTS renamed_schema_fixture')
                assert query(catalog_sql + "'renamed_schema_fixture'") == recreated
                query('CREATE SCHEMA schema_lifecycle_fixture')
                assert len(query(catalog_sql + "'schema_lifecycle_fixture'")) == 1
                check_schema_ddl('DROP SCHEMA schema_lifecycle_fixture, renamed_schema_fixture', 'DROP SCHEMA')
                assert query(catalog_sql + "'schema_lifecycle_fixture'") == []
                assert query(catalog_sql + "'renamed_schema_fixture'") == []

            if subcase in (None, 'schema_drop_multiple_missing_is_atomic'):
                query('CREATE SCHEMA renamed_schema_fixture')
                survivor = query(catalog_sql + "'renamed_schema_fixture'")
                assert len(survivor) == 1, survivor
                failed('DROP SCHEMA renamed_schema_fixture, schema_lifecycle_fixture', '3F000')
                assert query(catalog_sql + "'renamed_schema_fixture'") == survivor
                assert query(catalog_sql + "'schema_lifecycle_fixture'") == []
                query('DROP SCHEMA IF EXISTS schema_lifecycle_fixture, renamed_schema_fixture')
                assert query(catalog_sql + "'schema_lifecycle_fixture'") == []
                assert query(catalog_sql + "'renamed_schema_fixture'") == []
        finally:
            query('DROP VIEW IF EXISTS public.schema_cascade_dependent')
            query('DROP VIEW IF EXISTS schema_lifecycle_fixture.schema_fixture_view')
            query('DROP VIEW IF EXISTS renamed_schema_fixture.schema_fixture_view')
            query('DROP SCHEMA IF EXISTS schema_lifecycle_fixture, renamed_schema_fixture')
        empty_registry()

    if subcase is None or subcase.startswith('transaction_read_only_admission_'):
        if subcase in (None, 'transaction_read_only_admission_implicit_read_write'):
            query('BEGIN');failed('SELECT user_id FROM business.orders','25006');query('ROLLBACK')
        if subcase in (None, 'transaction_read_only_admission_explicit_read_only'):
            query('BEGIN READ ONLY');assert query('SELECT COUNT(*) FROM business.orders')==[['1000']];query('COMMIT')
        if subcase in (None, 'transaction_read_only_admission_repeatable_read'):
            query('BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY');failed('SELECT COUNT(*) FROM business.orders','0A000');query('ROLLBACK')
        for case_id, setting_name, enabled, disabled in (
            ('transaction_read_only_admission_outside_read_only', 'transaction_read_only', 'READ ONLY', 'READ WRITE'),
            ('transaction_read_only_admission_outside_deferrable', 'transaction_deferrable', 'DEFERRABLE', 'NOT DEFERRABLE'),
        ):
            if subcase not in (None, case_id):
                continue
            show = f'SHOW {setting_name}'
            initial = query(show)
            sql = 'SET TRANSACTION ' + (disabled if initial == [['on']] else enabled)
            tags = []
            rows, errors, description, _ = client.query(sql, command_tags=tags)
            assert not errors and rows == [] and description is None and tags == ['SET'], (
                sql, rows, errors, description, tags
            )
            query('BEGIN')
            try:
                assert query(show) == initial, sql
            finally:
                query('ROLLBACK')

        if subcase in (None, 'transaction_read_only_admission_set_read_committed_read_only'):
            query('BEGIN')
            query('SET TRANSACTION ISOLATION LEVEL READ COMMITTED, READ ONLY')
            assert query('SHOW transaction_isolation') == [['read committed']]
            assert query('SHOW transaction_read_only') == [['on']]
            assert query(count_orders) == [['1000']]
            query('COMMIT')

    if subcase is None or subcase.startswith('transaction_characteristics_'):
        for case_id, sql in (
            ('transaction_characteristics_late_read_write', 'SET TRANSACTION READ WRITE'),
            ('transaction_characteristics_late_repeatable_read', 'SET TRANSACTION ISOLATION LEVEL REPEATABLE READ'),
            ('transaction_characteristics_late_deferrable', 'SET TRANSACTION DEFERRABLE'),
            ('transaction_characteristics_late_not_deferrable', 'SET TRANSACTION NOT DEFERRABLE'),
        ):
            if subcase not in (None, case_id):
                continue
            query('BEGIN ISOLATION LEVEL READ COMMITTED READ ONLY')
            try:
                assert query(count_orders) == [['1000']], sql
                tags = []
                rows, errors, description, _ = client.query(sql, command_tags=tags)
                assert [error['C'] for error in errors] == ['25001'], (sql, errors)
                assert rows == [] and description is None and tags == [], (sql, rows, description, tags)
                failed(count_orders, '25P02')
            finally:
                query('ROLLBACK')
            assert query(count_orders) == [['1000']], sql

        for case_id, clause in (('transaction_characteristics_savepoint_read_write', 'READ WRITE'), ('transaction_characteristics_savepoint_repeatable_read', 'ISOLATION LEVEL REPEATABLE READ'), ('transaction_characteristics_savepoint_deferrable', 'DEFERRABLE'), ('transaction_characteristics_savepoint_not_deferrable', 'NOT DEFERRABLE')):
            if subcase not in (None, case_id):
                continue
            sql = f'SET TRANSACTION {clause}'
            query('BEGIN ISOLATION LEVEL READ COMMITTED READ ONLY')
            try:
                query('SAVEPOINT transaction_modes')
                tags = []
                rows, errors, description, _ = client.query(sql, command_tags=tags)
                assert [error['C'] for error in errors] == ['25001'], (sql, errors)
                assert rows == [] and description is None and tags == [], (sql, rows, description, tags)
                query('ROLLBACK TO SAVEPOINT transaction_modes')
                assert query('SHOW transaction_read_only') == [['on']], sql
                assert query('SHOW transaction_isolation') == [['read committed']], sql
                assert query(count_orders) == [['1000']], sql
            finally:
                query('ROLLBACK')

        initial_deferrable = query('SHOW transaction_deferrable')
        for case_id, (mode, value) in (('transaction_characteristics_deferrable', ('DEFERRABLE', 'on')), ('transaction_characteristics_not_deferrable', ('NOT DEFERRABLE', 'off'))):
            if subcase not in (None, case_id):
                continue
            query('BEGIN ISOLATION LEVEL READ COMMITTED READ ONLY')
            try:
                query(f'SET TRANSACTION {mode}')
                assert query('SHOW transaction_deferrable') == [[value]], mode
                assert query(count_orders) == [['1000']], mode
            finally:
                query('ROLLBACK')
            assert query('SHOW transaction_deferrable') == initial_deferrable, mode
        empty_registry()

    if subcase is None or subcase.startswith('transaction_start_and_finish_'):
        initial_read_only = query('SHOW transaction_read_only')
        for case_id, (begin, finish, expected_tag) in (
            ('transaction_start_and_finish_start_end_work', ('START TRANSACTION ISOLATION LEVEL READ COMMITTED, READ ONLY', 'END WORK', 'COMMIT')),
            ('transaction_start_and_finish_start_abort_work', ('START TRANSACTION ISOLATION LEVEL READ COMMITTED, READ ONLY', 'ABORT WORK', 'ROLLBACK')),
            ('transaction_start_and_finish_begin_end', ('BEGIN READ ONLY', 'END', 'COMMIT')),
            ('transaction_start_and_finish_begin_abort', ('BEGIN READ ONLY', 'ABORT', 'ROLLBACK')),
            ('transaction_start_and_finish_begin_transaction_end', ('BEGIN TRANSACTION READ ONLY', 'END TRANSACTION', 'COMMIT')),
            ('transaction_start_and_finish_begin_transaction_abort', ('BEGIN TRANSACTION READ ONLY', 'ABORT TRANSACTION', 'ROLLBACK')),
            ('transaction_start_and_finish_begin_work_commit', ('BEGIN WORK READ ONLY', 'COMMIT WORK', 'COMMIT')),
            ('transaction_start_and_finish_begin_work_rollback', ('BEGIN WORK READ ONLY', 'ROLLBACK WORK', 'ROLLBACK')),
            ('transaction_start_and_finish_begin_transaction_commit', ('BEGIN TRANSACTION READ ONLY', 'COMMIT TRANSACTION', 'COMMIT')),
            ('transaction_start_and_finish_begin_transaction_rollback', ('BEGIN TRANSACTION READ ONLY', 'ROLLBACK TRANSACTION', 'ROLLBACK')),
        ):
            if subcase not in (None, case_id):
                continue
            query(begin)
            assert query('SHOW transaction_read_only') == [['on']], begin
            assert query(count_orders) == [['1000']], (begin, finish)
            tags = []
            rows, errors, description, _ = client.query(finish, command_tags=tags)
            assert not rows and not errors and description is None, (finish, rows, errors, description)
            assert tags == [expected_tag], (finish, tags)
            assert query('SHOW transaction_read_only') == initial_read_only, finish
            failed('SAVEPOINT ended_transaction', '25P01')
            assert query(count_orders) == [['1000']], finish
            empty_registry()
        if subcase in (None, 'transaction_start_and_finish_read_write'):
            query('START TRANSACTION READ WRITE')
            try:
                assert query('SHOW transaction_read_only') == [['off']]
                failed(count_orders, '25006')
            finally:
                query('ABORT')
            assert query(count_orders) == [['1000']]

    if subcase in (None, 'session_read_only_default'):
        initial_default = query('SHOW default_transaction_read_only')
        query('SET SESSION CHARACTERISTICS AS TRANSACTION READ ONLY')
        try:
            assert query('SHOW default_transaction_read_only') == [['on']]
            for begin, read_only in (('BEGIN', 'on'), ('BEGIN READ WRITE', 'off'), ('BEGIN', 'on')):
                query(begin)
                try:
                    assert query('SHOW transaction_read_only') == [[read_only]], begin
                    if read_only == 'on':
                        assert query(count_orders) == [['1000']], begin
                    else:
                        failed(count_orders, '25006')
                finally:
                    query('ROLLBACK')
        finally:
            query('RESET default_transaction_read_only')
        assert query('SHOW default_transaction_read_only') == initial_default
        assert query(count_orders) == [['1000']]

    if subcase is None or subcase.startswith('transaction_isolation_levels_'):
        for case_id, level in (('transaction_isolation_levels_begin_read_uncommitted', 'READ UNCOMMITTED'), ('transaction_isolation_levels_begin_serializable', 'SERIALIZABLE')):
            if subcase not in (None, case_id):
                continue
            query(f'BEGIN ISOLATION LEVEL {level} READ ONLY')
            try:
                assert query('SHOW transaction_isolation') == [[level.lower()]]
                failed(count_orders, '0A000')
            finally:
                query('ROLLBACK')
            assert query(count_orders) == [['1000']]
        for case_id, level in (('transaction_isolation_levels_set_read_committed', 'READ COMMITTED'), ('transaction_isolation_levels_set_read_uncommitted', 'READ UNCOMMITTED'), ('transaction_isolation_levels_set_repeatable_read', 'REPEATABLE READ'), ('transaction_isolation_levels_set_serializable', 'SERIALIZABLE')):
            if subcase not in (None, case_id):
                continue
            query('BEGIN READ ONLY')
            try:
                query(f'SET TRANSACTION ISOLATION LEVEL {level}')
                assert query('SHOW transaction_isolation') == [[level.lower()]], level
                if level == 'READ COMMITTED':
                    assert query(count_orders) == [['1000']], level
                else:
                    failed(count_orders, '0A000')
            finally:
                query('ROLLBACK')
            assert query(count_orders) == [['1000']], level

    if subcase is None or subcase.startswith('session_deferrable_default_'):
        default_deferrable = 'SHOW default_transaction_deferrable'
        initial_deferrable = query(default_deferrable)
        try:
            for case_id, (mode, default, override, overridden) in (
                ('session_deferrable_default_deferrable', ('DEFERRABLE', 'on', 'NOT DEFERRABLE', 'off')),
                ('session_deferrable_default_not_deferrable', ('NOT DEFERRABLE', 'off', 'DEFERRABLE', 'on')),
            ):
                if subcase not in (None, case_id):
                    continue
                query(f'SET SESSION CHARACTERISTICS AS TRANSACTION {mode}')
                assert query(default_deferrable) == [[default]], mode
                for option, expected in (('', default), (f' {override}', overridden)):
                    query(f'BEGIN ISOLATION LEVEL READ COMMITTED READ ONLY{option}')
                    try:
                        assert query('SHOW transaction_deferrable') == [[expected]], (mode, option)
                        assert query(count_orders) == [['1000']], (mode, option)
                    finally:
                        query('ROLLBACK')
                assert query(default_deferrable) == [[default]], mode
        finally:
            query('RESET default_transaction_deferrable')
        assert query(default_deferrable) == initial_deferrable

    if subcase in (None, 'session_isolation_default'):
        default_isolation = 'SHOW default_transaction_isolation'
        initial_isolation = query(default_isolation)
        query('SET SESSION CHARACTERISTICS AS TRANSACTION ISOLATION LEVEL REPEATABLE READ')
        try:
            assert query(default_isolation) == [['repeatable read']]
            for begin, expected in (
                ('BEGIN READ ONLY', 'repeatable read'),
                ('BEGIN ISOLATION LEVEL READ COMMITTED READ ONLY', 'read committed'),
                ('BEGIN READ ONLY', 'repeatable read'),
            ):
                query(begin)
                try:
                    assert query('SHOW transaction_isolation') == [[expected]], begin
                    if expected == 'read committed':
                        assert query(count_orders) == [['1000']], begin
                    else:
                        failed(count_orders, '0A000')
                finally:
                    query('ROLLBACK')
        finally:
            query('RESET default_transaction_isolation')
        assert query(default_isolation) == initial_isolation
        assert query(count_orders) == [['1000']]

    if subcase is None or subcase.startswith('transaction_chain_'):
        show_partitions = 'SHOW lemo.query_partitions'
        before_chain = query(show_partitions)
        local_partitions = '3' if before_chain != [['3']] else '4'
        query('BEGIN ISOLATION LEVEL READ COMMITTED READ ONLY')
        for case_id, statement, expected_tag in (
            ('transaction_chain_commit', 'COMMIT AND CHAIN', 'COMMIT'),
            ('transaction_chain_rollback', 'ROLLBACK AND CHAIN', 'ROLLBACK'),
            ('transaction_chain_end', 'END AND CHAIN', 'COMMIT'),
            ('transaction_chain_abort', 'ABORT AND CHAIN', 'ROLLBACK'),
            ('transaction_chain_commit_work', 'COMMIT WORK AND CHAIN', 'COMMIT'),
            ('transaction_chain_commit_transaction', 'COMMIT TRANSACTION AND CHAIN', 'COMMIT'),
            ('transaction_chain_end_work', 'END WORK AND CHAIN', 'COMMIT'),
            ('transaction_chain_end_transaction', 'END TRANSACTION AND CHAIN', 'COMMIT'),
            ('transaction_chain_rollback_work', 'ROLLBACK WORK AND CHAIN', 'ROLLBACK'),
            ('transaction_chain_rollback_transaction', 'ROLLBACK TRANSACTION AND CHAIN', 'ROLLBACK'),
            ('transaction_chain_abort_work', 'ABORT WORK AND CHAIN', 'ROLLBACK'),
            ('transaction_chain_abort_transaction', 'ABORT TRANSACTION AND CHAIN', 'ROLLBACK'),
        ):
            if subcase not in (None, case_id):
                continue
            query(f'SET LOCAL lemo.query_partitions={local_partitions}')
            assert query(show_partitions) == [[local_partitions]], statement
            assert query(count_orders) == [['1000']], statement
            tags = []
            rows, errors, description, _ = client.query(statement, command_tags=tags)
            assert not errors and rows == [] and description is None, (statement, rows, errors, description)
            assert tags == [expected_tag], (statement, tags)
            assert query('SHOW transaction_read_only') == [['on']], statement
            assert query('SHOW transaction_isolation') == [['read committed']], statement
            assert query(show_partitions) == before_chain, statement
        assert query(count_orders) == [['1000']]
        query('ROLLBACK')
        empty_registry()

    if subcase is None or subcase.startswith('transaction_no_chain_'):
        if subcase is not None:
            initial_read_only = query('SHOW transaction_read_only')
        for case_id, (statement, expected_tag) in (
            ('transaction_no_chain_active_commit', ('COMMIT AND NO CHAIN', 'COMMIT')),
            ('transaction_no_chain_active_rollback', ('ROLLBACK AND NO CHAIN', 'ROLLBACK')),
            ('transaction_no_chain_active_end', ('END AND NO CHAIN', 'COMMIT')),
            ('transaction_no_chain_active_abort', ('ABORT AND NO CHAIN', 'ROLLBACK')),
            ('transaction_no_chain_active_commit_work', ('COMMIT WORK AND NO CHAIN', 'COMMIT')),
            ('transaction_no_chain_active_commit_transaction', ('COMMIT TRANSACTION AND NO CHAIN', 'COMMIT')),
            ('transaction_no_chain_active_end_work', ('END WORK AND NO CHAIN', 'COMMIT')),
            ('transaction_no_chain_active_end_transaction', ('END TRANSACTION AND NO CHAIN', 'COMMIT')),
            ('transaction_no_chain_active_rollback_work', ('ROLLBACK WORK AND NO CHAIN', 'ROLLBACK')),
            ('transaction_no_chain_active_rollback_transaction', ('ROLLBACK TRANSACTION AND NO CHAIN', 'ROLLBACK')),
            ('transaction_no_chain_active_abort_work', ('ABORT WORK AND NO CHAIN', 'ROLLBACK')),
            ('transaction_no_chain_active_abort_transaction', ('ABORT TRANSACTION AND NO CHAIN', 'ROLLBACK')),
        ):
            if subcase not in (None, case_id):
                continue
            query('BEGIN READ ONLY')
            assert query(count_orders) == [['1000']], statement
            tags = []
            rows, errors, description, _ = client.query(statement, command_tags=tags)
            assert not errors and rows == [] and description is None, (statement, rows, errors, description)
            assert tags == [expected_tag], (statement, tags)
            assert query('SHOW transaction_read_only') == initial_read_only, statement
            failed('SAVEPOINT ended_transaction', '25P01')
            assert query(count_orders) == [['1000']], statement
            empty_registry()
        for case_id, (command, expected_tag) in (
            ('transaction_no_chain_idle_commit', ('COMMIT', 'COMMIT')), ('transaction_no_chain_idle_end', ('END', 'COMMIT')),
            ('transaction_no_chain_idle_rollback', ('ROLLBACK', 'ROLLBACK')), ('transaction_no_chain_idle_abort', ('ABORT', 'ROLLBACK')),
        ):
            if subcase not in (None, case_id):
                continue
            statement = f'{command} AND NO CHAIN'
            tags = []
            rows, errors, description, _ = client.query(statement, command_tags=tags)
            assert not errors and rows == [] and description is None, (statement, rows, errors, description)
            assert tags == [expected_tag], (statement, tags)
            failed('SAVEPOINT outside_transaction', '25P01')
            assert query(count_orders) == [['1000']], statement
        for case_id, statement in (
            ('transaction_no_chain_idle_reject_commit_chain', 'COMMIT AND CHAIN'),
            ('transaction_no_chain_idle_reject_rollback_chain', 'ROLLBACK AND CHAIN'),
            ('transaction_no_chain_idle_reject_end_chain', 'END AND CHAIN'),
            ('transaction_no_chain_idle_reject_abort_chain', 'ABORT AND CHAIN'),
            ('transaction_no_chain_idle_reject_savepoint', 'SAVEPOINT outside_transaction'),
            ('transaction_no_chain_idle_reject_release_savepoint', 'RELEASE SAVEPOINT outside_transaction'),
            ('transaction_no_chain_idle_reject_rollback_to_savepoint', 'ROLLBACK TO SAVEPOINT outside_transaction'),
        ):
            if subcase not in (None, case_id):
                continue
            tags = []
            rows, errors, description, _ = client.query(statement, command_tags=tags)
            assert [error['C'] for error in errors] == ['25P01'], (statement, errors)
            assert not rows and description is None and tags == [], (statement, rows, description, tags)
            assert query(count_orders) == [['1000']], statement

    if subcase is None or subcase.startswith('savepoint_lifecycle_'):
        query('BEGIN READ ONLY')
        try:
            for statement, expected_tag in (
                ('SAVEPOINT outer_point', 'SAVEPOINT'),
                ('SAVEPOINT released_point', 'SAVEPOINT'),
                ('RELEASE released_point', 'RELEASE'),
            ):
                tags = []
                rows, errors, description, _ = client.query(statement, command_tags=tags)
                assert not rows and not errors and description is None, (statement, rows, errors, description)
                assert tags == [expected_tag], (statement, tags)
            for case_id, statement in (
                ('savepoint_lifecycle_release_missing', 'RELEASE SAVEPOINT released_point'),
                ('savepoint_lifecycle_rollback_missing', 'ROLLBACK TO released_point'),
            ):
                if subcase not in (None, case_id):
                    continue
                failed(statement, '3B001')
                for blocked in (count_orders, 'SAVEPOINT new_point', 'RELEASE SAVEPOINT outer_point'):
                    tags = []
                    rows, errors, description, _ = client.query(blocked, command_tags=tags)
                    assert [error['C'] for error in errors] == ['25P02'], (statement, blocked, errors)
                    assert not rows and description is None and tags == [], (blocked, rows, description, tags)
                tags = []
                rows, errors, description, _ = client.query('ROLLBACK TO outer_point', command_tags=tags)
                assert not rows and not errors and description is None, (statement, rows, errors, description)
                assert tags == ['ROLLBACK'], (statement, tags)
                assert query(count_orders) == [['1000']], statement
            query('RELEASE SAVEPOINT outer_point')
        finally:
            query('ROLLBACK')
        empty_registry()

    if subcase in (None, 'savepoint_partition_rollback'):
        partition_setting = 'SHOW lemo.query_partitions'
        original_partitions = query(partition_setting)
        query('BEGIN READ ONLY')
        try:
            query('SET LOCAL lemo.query_partitions=3')
            query('SAVEPOINT same_point')
            query('SET LOCAL lemo.query_partitions=4')
            query('SAVEPOINT same_point')
            query('SET LOCAL lemo.query_partitions=5')
            assert query(partition_setting) == [['5']]
            query('ROLLBACK TO SAVEPOINT same_point')
            assert query(partition_setting) == [['4']]
            query('RELEASE SAVEPOINT same_point')
            query('ROLLBACK TO SAVEPOINT same_point')
            assert query(partition_setting) == [['3']]
            assert query(count_orders) == [['1000']]
            query('RELEASE SAVEPOINT same_point')
            query('SET LOCAL lemo.query_partitions=4')
            query('SAVEPOINT same_point')
            query('SET LOCAL lemo.query_partitions=5')
            query('ROLLBACK TO SAVEPOINT same_point')
            assert query(partition_setting) == [['4']]
        finally:
            query('ROLLBACK')
        assert query(partition_setting) == original_partitions
        empty_registry()

    if subcase in (None, 'savepoint_release_parent', 'savepoint_release_child'):
        if subcase is not None:
            partition_setting = 'SHOW lemo.query_partitions'
            original_partitions = query(partition_setting)
        query('BEGIN READ ONLY')
        try:
            query('SAVEPOINT release_recovery')
            query('SAVEPOINT release_parent')
            query('SAVEPOINT release_child')
            query('SET LOCAL lemo.query_partitions = 3')
            query('RELEASE SAVEPOINT release_parent')
            assert query(partition_setting) == [['3']]
            assert query(count_orders) == [['1000']]
            for part in ('parent', 'child'):
                if subcase not in (None, f'savepoint_release_{part}'):
                    continue
                name = f'release_{part}'
                failed(f'ROLLBACK TO SAVEPOINT {name}', '3B001')
                query('ROLLBACK TO SAVEPOINT release_recovery')
                assert query(partition_setting) == original_partitions
        finally:
            query('ROLLBACK')
        empty_registry()

    if subcase in (None, 'savepoint_reused_name'):
        if subcase is not None:
            partition_setting = 'SHOW lemo.query_partitions'
            original_partitions = query(partition_setting)
        query('BEGIN READ ONLY')
        try:
            query('SET LOCAL lemo.query_partitions = 2')
            query('SAVEPOINT QuotedPoint')
            query('SET LOCAL lemo.query_partitions = 3')
            query('SAVEPOINT "QuotedPoint"')
            query('SET LOCAL lemo.query_partitions = 4')
            query('ROLLBACK TO SAVEPOINT "QuotedPoint"')
            assert query(partition_setting) == [['3']]
            query('RELEASE SAVEPOINT "QuotedPoint"')
            failed('ROLLBACK TO SAVEPOINT "QuotedPoint"', '3B001')
            query('ROLLBACK TO SAVEPOINT QuotedPoint')
            assert query(partition_setting) == [['2']]
            assert query(count_orders) == [['1000']]
        finally:
            query('ROLLBACK')
        assert query(partition_setting) == original_partitions
        empty_registry()

    if subcase in (None, 'savepoint_release_reused_name'):
        if subcase is not None:
            partition_setting = 'SHOW lemo.query_partitions'
            original_partitions = query(partition_setting)
        query('BEGIN READ ONLY')
        try:
            query('SET LOCAL lemo.query_partitions = 2')
            query('SAVEPOINT parent_point')
            query('SET LOCAL lemo.query_partitions = 3')
            query('SAVEPOINT child_point')
            tags = []
            rows, errors, description, _ = client.query('ROLLBACK WORK TO SAVEPOINT parent_point', command_tags=tags)
            assert not errors and rows == [] and description is None, (rows, errors, description)
            assert tags == ['ROLLBACK'], tags
            assert query(partition_setting) == [['2']]
            failed('ROLLBACK TO SAVEPOINT child_point', '3B001')
            tags = []
            rows, errors, description, _ = client.query('ROLLBACK TRANSACTION TO parent_point', command_tags=tags)
            assert not errors and rows == [] and description is None, (rows, errors, description)
            assert tags == ['ROLLBACK'], tags
            assert query(partition_setting) == [['2']]
            assert query(count_orders) == [['1000']]
        finally:
            query('ROLLBACK')
        assert query(partition_setting) == original_partitions
        empty_registry()

    if subcase in (None, 'savepoint_settings_session_then_local_commit', 'savepoint_settings_session_then_local_rollback', 'savepoint_settings_local_then_session_commit', 'savepoint_settings_local_then_session_rollback'):
        if subcase is not None:
            partition_setting = 'SHOW lemo.query_partitions'
            original_partitions = query(partition_setting)
        try:
            session_change = ('SET SESSION lemo.query_partitions = 3', '3')
            local_change = ('SET LOCAL lemo.query_partitions = 4', '4')
            for order, changes in (
                ('session_then_local', (session_change, local_change)),
                ('local_then_session', (local_change, session_change)),
            ):
                for end, expected in (('COMMIT', [['3']]), ('ROLLBACK', [['2']])):
                    if subcase not in (None, f'savepoint_settings_{order}_{end.lower()}'):
                        continue
                    query('SET SESSION lemo.query_partitions = 2')
                    query('BEGIN READ ONLY')
                    try:
                        for sql, value in changes:
                            query(sql)
                            assert query(partition_setting) == [[value]], (sql, end)
                        query(end)
                    except BaseException:
                        query('ROLLBACK')
                        raise
                    assert query(partition_setting) == expected, (changes, end)
        finally:
            query('RESET lemo.query_partitions')
        assert query(partition_setting) == original_partitions
        assert query(count_orders) == [['1000']]
        empty_registry()

    if subcase in (None, 'savepoint_settings_rollback_then_release', 'savepoint_settings_release_preserves_change'):
        if subcase is not None:
            partition_setting = 'SHOW lemo.query_partitions'
            original_partitions = query(partition_setting)
        try:
            for case_id, rollback_to, committed in (
                ('savepoint_settings_rollback_then_release', True, '3'),
                ('savepoint_settings_release_preserves_change', False, '4'),
            ):
                if subcase not in (None, case_id):
                    continue
                query('SET SESSION lemo.query_partitions = 2')
                query('BEGIN READ ONLY')
                try:
                    query('SET SESSION lemo.query_partitions = 3')
                    query('SAVEPOINT session_setting')
                    query('SET SESSION lemo.query_partitions = 4')
                    assert query(partition_setting) == [['4']]
                    if rollback_to:
                        query('ROLLBACK TO SAVEPOINT session_setting')
                    query('RELEASE SAVEPOINT session_setting')
                    assert query(partition_setting) == [[committed]]
                    query('COMMIT')
                except BaseException:
                    query('ROLLBACK')
                    raise
                assert query(partition_setting) == [[committed]]
        finally:
            query('RESET lemo.query_partitions')
        assert query(partition_setting) == original_partitions
        assert query(count_orders) == [['1000']]
        empty_registry()

    if subcase is None or subcase.startswith('aborted_transaction_commit_'):
        if subcase is not None:
            partition_setting = 'SHOW lemo.query_partitions'
            original_partitions = query(partition_setting)
        for finish in ('COMMIT', 'COMMIT WORK', 'COMMIT TRANSACTION', 'END', 'END WORK', 'END TRANSACTION'):
            variant = finish.lower().replace(' ', '_')
            if subcase not in (None, f'aborted_transaction_commit_{variant}'):
                continue
            query('BEGIN READ ONLY')
            query('SET SESSION lemo.query_partitions = 9')
            assert query(partition_setting) == [['9']]
            failed('ROLLBACK TO SAVEPOINT missing_commit_point', '3B001')
            tags = []
            rows, errors, description, _ = client.query(finish, command_tags=tags)
            assert not rows and not errors and description is None, (rows, errors, description)
            assert tags == ['ROLLBACK'], (finish, tags)
            assert query(partition_setting) == original_partitions
            assert query(count_orders) == [['1000']]
            empty_registry()

    if subcase is None or subcase.startswith('aborted_transaction_chain_'):
        if subcase is not None:
            partition_setting = 'SHOW lemo.query_partitions'
            original_partitions = query(partition_setting)
        chain_statements = ('COMMIT AND CHAIN', 'END AND CHAIN')
        if chain_reference is not None:
            chain_settings = chain_reference(root)
        else:
            oracle_data = root / 'chain-oracle'
            run([install/'bin/initdb', '-D', oracle_data, '-A', 'trust', '--no-locale', '--encoding=UTF8'])
            with (root/'chain-oracle.log').open('w') as log:
                oracle_process = subprocess.Popen(
                    [str(install/'bin/postgres'), '-D', str(oracle_data), '-k', str(sockets), '-p', '55440', '-h', ''],
                    stdout=log, stderr=log)
            children.append(oracle_process)
            deadline = time.monotonic() + 15
            oracle_client = None
            while oracle_client is None:
                try:
                    oracle_client = Client(sockets/'.s.PGSQL.55440')
                except OSError:
                    assert oracle_process.poll() is None and time.monotonic() < deadline, (root/'chain-oracle.log').read_text()
                    time.sleep(.02)
            clients.append(oracle_client)
            def oracle_query(sql):
                rows, errors, _, _ = oracle_client.query(sql)
                assert not errors, (sql, errors)
                return rows
            try:
                chain_settings = check_chain_reference(oracle_client, root)
            finally:
                oracle_client.close()
                clients.remove(oracle_client)
                oracle_process.terminate()
                oracle_process.wait(timeout=15)
                children.remove(oracle_process)
        for statement in chain_statements:
            variant = statement.split()[0].lower()
            if subcase not in (None, f'aborted_transaction_chain_{variant}'):
                continue
            query('BEGIN ISOLATION LEVEL READ COMMITTED READ ONLY')
            try:
                query('SET SESSION lemo.query_partitions = 9')
                assert query(partition_setting) == [['9']], statement
                failed('ROLLBACK TO SAVEPOINT missing_chain_point', '3B001')
                tags = []
                rows, errors, description, _ = client.query(statement, command_tags=tags)
                assert not errors and not rows and description is None and tags == ['ROLLBACK'], (
                    statement, rows, errors, description, tags
                )
                assert query(partition_setting) == original_partitions, statement
                expected_read_only, expected_isolation = chain_settings[statement]
                assert query('SHOW transaction_read_only') == expected_read_only, statement
                assert query('SHOW transaction_isolation') == expected_isolation, statement
                if expected_read_only == [['off']]:
                    failed(count_orders, '25006')
                    query('ROLLBACK AND CHAIN')
                    query('SET TRANSACTION READ ONLY')
                query('SAVEPOINT chained_after_failure')
                query('RELEASE SAVEPOINT chained_after_failure')
                assert query(count_orders) == [['1000']], statement
            finally:
                query('ROLLBACK')
            empty_registry()

    if subcase is None or subcase.startswith('two_phase_transaction_rejection_'):
        for statement in ('PREPARE TRANSACTION', 'COMMIT PREPARED', 'ROLLBACK PREPARED'):
            for in_transaction in (False, True):
                variant = statement.split()[0].lower()
                mode = 'active' if in_transaction else 'idle'
                if subcase not in (None, f'two_phase_transaction_rejection_{variant}_{mode}'):
                    continue
                if in_transaction:
                    query('BEGIN READ ONLY')
                try:
                    if in_transaction:
                        assert query(count_orders) == [['1000']]
                    sql = f"{statement} 'lemo_basic_twophase'"
                    tags = []
                    rows, errors, description, _ = client.query(sql, command_tags=tags)
                    assert [error['C'] for error in errors] == ['0A000'], (sql, errors)
                    assert not rows and description is None and not tags, (sql, rows, description, tags)
                finally:
                    if in_transaction:
                        query('ROLLBACK')
                assert query("SELECT count(*) FROM pg_catalog.pg_prepared_xacts WHERE gid='lemo_basic_twophase'") == [['0']]
                assert query(count_orders) == [['1000']]

    if subcase in (None, 'native_parameter_path', *PARAMETER_CASES):
        parameter_path = check_parameters(
            client, query, failed, engine_stats, empty_registry, native=True,
            subcase=subcase if subcase in PARAMETER_CASES else None,
        )
        (root/'parameter-path.json').write_text(json.dumps(parameter_path,indent=2)+'\n')

    if subcase is None or subcase.startswith('prepared_statement_survives_'):
        for finish in ('COMMIT', 'ROLLBACK'):
            if subcase not in (None, f'prepared_statement_survives_{finish.lower()}'):
                continue
            query('BEGIN READ ONLY')
            query('PREPARE transaction_lookup(bigint) AS '
                  'SELECT user_id FROM business.orders WHERE user_id=$1')
            assert query('EXECUTE transaction_lookup(1)') == [['1']], finish
            query(finish)
            assert query('EXECUTE transaction_lookup(2)') == [['2']], finish
            query('BEGIN READ ONLY')
            query('DEALLOCATE transaction_lookup')
            query(finish)
            assert query("SELECT name FROM pg_catalog.pg_prepared_statements "
                         "WHERE name='transaction_lookup'") == [], finish
            failed('EXECUTE transaction_lookup(1)', '26000')
        empty_registry()

    if subcase in (None, 'savepoint_prepared_statement_lifecycle'):
        savepoint_catalog = "SELECT name FROM pg_catalog.pg_prepared_statements WHERE name='savepoint_lookup'"
        query('BEGIN READ ONLY')
        try:
            query('SAVEPOINT before_prepare')
            query('PREPARE savepoint_lookup AS SELECT user_id FROM business.orders WHERE user_id=1')
            query('ROLLBACK TO SAVEPOINT before_prepare')
            query('RELEASE SAVEPOINT before_prepare')
            assert query(savepoint_catalog) == [['savepoint_lookup']]
            assert query('EXECUTE savepoint_lookup') == [['1']]

            query('SAVEPOINT before_deallocate')
            query('DEALLOCATE savepoint_lookup')
            query('ROLLBACK TO SAVEPOINT before_deallocate')
            query('RELEASE SAVEPOINT before_deallocate')
            assert query(savepoint_catalog) == []
            failed('EXECUTE savepoint_lookup', '26000')
        finally:
            query('ROLLBACK')
            if query(savepoint_catalog):
                query('DEALLOCATE savepoint_lookup')
        empty_registry()

    if subcase in (None, 'cached_query_read_only'):
        query('PREPARE cached AS SELECT SUM(amount) AS total FROM business.orders');first=query('EXECUTE cached');assert query('EXECUTE cached')==first
        query('BEGIN');failed('EXECUTE cached','25006');query('ROLLBACK');assert query('EXECUTE cached')==first;query('DEALLOCATE cached')

    if subcase in (None, 'scalar_row_conversion'):
        # Simple rows preserve all admitted scalar types through PG conversion.
        actual=query('SELECT id,amount,label,active,day FROM business.items')
        def pg_value(v):return None if v is None else ('t' if v else 'f') if isinstance(v,bool) else str(v)
        expected=[[pg_value(v) for v in row] for row in db.execute('SELECT * FROM read_parquet('+literal(typed)+')').fetchall()]
        assert Counter(map(tuple,actual))==Counter(map(tuple,expected))
        assert query('SELECT MIN(label) AS first,MAX(day) AS last,COUNT(active) AS n FROM business.items')==[['你好','2026-10-23','19']]
        query("SET DateStyle='SQL, DMY'")
        assert query("SELECT COUNT(*) AS n FROM business.items WHERE day=DATE '23/10/2026'")==[['23']]
        query("SET DateStyle='ISO, MDY'")

    if subcase in (None, 'integer_sum_numeric'):
        # Parse/Describe must advertise the adopted NUMERIC before first Execute.
        parse=b'sum_integer\0SELECT SUM(id) AS total FROM business.items\0'+struct.pack('!H',0)
        client.socket.sendall(packet(b'P',parse)+packet(b'D',b'Ssum_integer\0')+packet(b'H'))
        _,errors,desc,_=client.read_until(b'T');assert not errors and describe_types(desc)==[1700]
        bind=b'integer_portal\0sum_integer\0'+struct.pack('!HHH',0,0,0)
        client.socket.sendall(packet(b'B',bind)+packet(b'E',b'integer_portal\0'+struct.pack('!I',0))+packet(b'H'))
        rows,errors,_,kind=client.read_until(b's');assert not errors and rows==[['253']] and kind==b'C'
        client.socket.sendall(packet(b'S'));client.read_until(b'Z')

    if subcase in (None, 'bounded_portal_suspension'):
        if subcase is not None:
            def pg_value(v):return None if v is None else ('t' if v else 'f') if isinstance(v,bool) else str(v)
            expected=[[pg_value(v) for v in row] for row in db.execute('SELECT * FROM read_parquet('+literal(typed)+')').fetchall()]
        # One Portal pulls bounded source batches once, across Execute suspension.
        query('SET lemo.query_result_batch_rows=4; SET lemo.query_result_batch_bytes=2048')
        parse=b'rows_plan\0SELECT id,amount,label,active,day FROM business.items\0'+struct.pack('!H',0)
        bind=b'rows_portal\0rows_plan\0'+struct.pack('!HHH',0,0,0)
        execute=lambda n:packet(b'E',b'rows_portal\0'+struct.pack('!I',n))
        client.socket.sendall(packet(b'P',parse)+packet(b'B',bind)+packet(b'D',b'Prows_portal\0')+execute(2)+packet(b'H'))
        first,errors,desc,kind=client.read_until(b's');assert not errors and kind==b's' and len(first)==2 and describe_types(desc)==[23,20,25,16,1082]
        time.sleep(3);assert active_queries(diagnostics()) == 1,diagnostics()
        client.socket.sendall(execute(3)+packet(b'H'));second,errors,_,kind=client.read_until(b's');assert not errors and len(second)==3 and kind==b's'
        client.socket.sendall(execute(0)+packet(b'H'));rest,errors,_,kind=client.read_until(b's');assert not errors and kind==b'C'
        assert Counter(map(tuple,first+second+rest))==Counter(map(tuple,expected))
        client.socket.sendall(packet(b'S'));client.read_until(b'Z');empty_registry()

    if subcase in protocol_cases and subcase not in final_protocol_cases:
        return

    if subcase is None or subcase in (
        *schema_owner_cases,
        'scram_password_authentication',
        'table_select_grant',
        *table_select_denied_cases,
        *role_elevation_cases,
        'schema_usage_revocation',
        *session_identity_cases,
        *table_revocation_cases,
        *column_permission_cases,
        'direct_column_select_revocation',
        'prepared_column_select_revocation',
    ):
        # PG authentication and table privileges stay native. Failed privilege
        # checks must happen before remote context resolution or submission.
        query("CREATE ROLE lemo_reader LOGIN PASSWORD 'reader-fixture-password'; GRANT USAGE ON SCHEMA business TO lemo_reader")
        if subcase in (None, *schema_owner_cases):
            owner_schema = 'schema_owner_fixture'
            owner_lookup = (
                "SELECT oid,pg_catalog.pg_get_userbyid(nspowner) "
                f"FROM pg_catalog.pg_namespace WHERE nspname='{owner_schema}'"
            )
            missing_owner = 'lemo_missing_schema_owner'
            if subcase in (None, 'schema_create_missing_owner'):
                failed(f'CREATE SCHEMA {owner_schema} AUTHORIZATION {missing_owner}', '42704')
                assert query(owner_lookup) == []
            if subcase == 'schema_create_missing_owner':
                return
            query(f'CREATE SCHEMA {owner_schema} AUTHORIZATION lemo_reader')
            try:
                initial_owner = query(owner_lookup)
                assert len(initial_owner) == 1 and initial_owner[0][1] == 'lemo_reader', initial_owner
                if subcase in (None, 'schema_alter_missing_owner'):
                    failed(f'ALTER SCHEMA {owner_schema} OWNER TO {missing_owner}', '42704')
                    assert query(owner_lookup) == initial_owner
                for case_id, role in (
                    ('schema_alter_owner_current_user', 'CURRENT_USER'),
                    ('schema_alter_owner_current_role', 'CURRENT_ROLE'),
                    ('schema_alter_owner_session_user', 'SESSION_USER'),
                ):
                    if subcase not in (None, case_id):
                        continue
                    expected_owner = query(f'SELECT {role}')[0][0]
                    sql = f'ALTER SCHEMA {owner_schema} OWNER TO {role}'
                    tags = []
                    rows, errors, description, _ = client.query(sql, command_tags=tags)
                    assert not errors and rows == [] and description is None, (sql, rows, errors, description)
                    assert tags == ['ALTER SCHEMA'], (sql, tags)
                    assert query(owner_lookup) == [[initial_owner[0][0], expected_owner]], sql
                    query(f'ALTER SCHEMA {owner_schema} OWNER TO lemo_reader')
                    assert query(owner_lookup) == initial_owner, sql
            finally:
                query(f'DROP SCHEMA {owner_schema}')
        if subcase in schema_owner_cases:
            return
        hba=frontend/'tmp/data/pg_hba.conf';hba.write_text('local all lemo_reader scram-sha-256\n'+hba.read_text());query('SELECT pg_reload_conf()')
        pq.PQresultErrorField.argtypes=[ctypes.c_void_p,ctypes.c_int];pq.PQresultErrorField.restype=ctypes.c_char_p
        pq.PQerrorMessage.argtypes=[ctypes.c_void_p];pq.PQerrorMessage.restype=ctypes.c_char_p
        pq.PQcmdStatus.argtypes = [ctypes.c_void_p]
        pq.PQcmdStatus.restype = ctypes.c_char_p
        role_dsn='host='+str(sockets)+' port=55439 dbname=postgres user=lemo_reader password='
        if subcase in (None, 'scram_password_authentication'):
            reader=pq.PQconnectdb((role_dsn+'wrong').encode());assert pq.PQstatus(reader)!=0;pq.PQfinish(reader)
        reader=pq.PQconnectdb((role_dsn+'reader-fixture-password').encode());assert pq.PQstatus(reader)==0,pq.PQerrorMessage(reader)
        try:
            if subcase == 'scram_password_authentication':
                return
            select_privilege_sql = "SELECT has_table_privilege('lemo_reader','business.orders','SELECT')"
            if subcase in (None, *table_select_denied_cases):
                for case_id, sql in (
                    ('table_select_direct_denied', b'SELECT COUNT(*) FROM business.orders'),
                    ('table_select_subquery_denied', b'SELECT COUNT(*) FROM (SELECT user_id FROM business.orders) s'),
                    ('table_select_cte_denied', b'WITH s AS (SELECT user_id FROM business.orders) SELECT COUNT(*) FROM s'),
                ):
                    if subcase not in (None, case_id):
                        continue
                    result = pq.PQexec(reader, sql)
                    try:
                        assert pq.PQresultStatus(result) == 7, sql
                        assert pq.PQresultErrorField(result, ord('C')) == b'42501', sql
                    finally:
                        pq.PQclear(result)
            if subcase in (None, 'table_select_grant'):
                assert query(select_privilege_sql) == [['f']]
                tags = []
                rows, errors, description, _ = client.query(
                    'GRANT SELECT ON business.orders TO lemo_reader', command_tags=tags
                )
                assert not errors and rows == [] and description is None and tags == ['GRANT'], (
                    rows, errors, description, tags
                )
                assert query(select_privilege_sql) == [['t']]
                result=pq.PQexec(reader,b'SELECT COUNT(*) FROM business.orders')
                try:
                    assert pq.PQresultStatus(result) == 2 and pq.PQgetvalue(result, 0, 0) == b'1000'
                    assert pq.PQcmdStatus(result) == b'SELECT 1'
                finally:
                    pq.PQclear(result)
            if subcase in (
                *role_elevation_cases, 'schema_usage_revocation',
                *session_identity_cases, 'table_revoke_local_role', 'table_revoke_connected_reader',
            ):
                query('GRANT SELECT ON business.orders TO lemo_reader')
            if subcase in (None, *role_elevation_cases):
                owner_role = query('SELECT pg_catalog.quote_ident(current_user)')[0][0]
                for case_id, command in (
                    ('set_role_elevation_denied', 'SET ROLE'),
                    ('set_session_authorization_elevation_denied', 'SET SESSION AUTHORIZATION'),
                ):
                    if subcase not in (None, case_id):
                        continue
                    result = pq.PQexec(reader, f'{command} {owner_role}'.encode())
                    try:
                        assert pq.PQresultStatus(result) == 7, command
                        assert pq.PQresultErrorField(result, ord('C')) == b'42501', command
                        assert pq.PQcmdStatus(result) == b'', command
                    finally:
                        pq.PQclear(result)
                    result = pq.PQexec(reader, b'SELECT current_user, session_user')
                    try:
                        assert pq.PQresultStatus(result) == 2, command
                        assert pq.PQgetvalue(result, 0, 0) == pq.PQgetvalue(result, 0, 1) == b'lemo_reader', command
                    finally:
                        pq.PQclear(result)
            if subcase in (None, 'schema_usage_revocation'):
                usage_sql = "SELECT has_schema_privilege('lemo_reader','business','USAGE')"
                assert query(usage_sql) == [['t']]
                try:
                    tags = []
                    rows, errors, description, _ = client.query(
                        'REVOKE USAGE ON SCHEMA business FROM lemo_reader', command_tags=tags
                    )
                    assert not errors and rows == [] and description is None and tags == ['REVOKE'], (
                        rows, errors, description, tags
                    )
                    assert query(usage_sql) == [['f']]
                    assert query("SELECT has_table_privilege('lemo_reader','business.orders','SELECT')") == [['t']]
                    result = pq.PQexec(reader, count_orders.encode())
                    try:
                        assert pq.PQresultStatus(result) == 7
                        assert pq.PQresultErrorField(result, ord('C')) == b'42501'
                    finally:
                        pq.PQclear(result)
                finally:
                    tags = []
                    rows, errors, description, _ = client.query(
                        'GRANT USAGE ON SCHEMA business TO lemo_reader', command_tags=tags
                    )
                    assert not errors and rows == [] and description is None and tags == ['GRANT'], (
                        rows, errors, description, tags
                    )
                assert query(usage_sql) == [['t']]
                result = pq.PQexec(reader, count_orders.encode())
                try:
                    assert pq.PQresultStatus(result) == 2 and pq.PQgetvalue(result, 0, 0) == b'1000'
                finally:
                    pq.PQclear(result)
            if subcase in (None, *session_identity_cases):
                original_role = query('SELECT current_user')
                original_session_user = query('SELECT session_user')
                identity_sql = 'SELECT USER, CURRENT_ROLE, CURRENT_USER, SESSION_USER'
                session_user = original_session_user[0][0]
                initial_identity = [[original_role[0][0]] * 3 + [session_user]]
                switched_identity = [['lemo_reader'] * 3 + [session_user]]
                assert query(identity_sql) == initial_identity
                for case_id, restore_role in (
                    ('session_role_restore_none', 'SET ROLE NONE'),
                    ('session_role_restore_reset', 'RESET ROLE'),
                ):
                    if subcase not in (None, case_id):
                        continue
                    query('SET ROLE lemo_reader')
                    try:
                        assert query(identity_sql) == switched_identity, restore_role
                        assert query(count_orders) == [['1000']], restore_role
                    finally:
                        query(restore_role)
                    assert query(identity_sql) == initial_identity, restore_role
                for case_id, finish, expected in (
                    ('session_role_commit', 'COMMIT', switched_identity),
                    ('session_role_rollback', 'ROLLBACK', initial_identity),
                ):
                    if subcase not in (None, case_id):
                        continue
                    try:
                        query('BEGIN READ ONLY')
                        try:
                            tags = []
                            rows, errors, description, _ = client.query('SET ROLE lemo_reader', command_tags=tags)
                            assert not errors and rows == [] and description is None and tags == ['SET'], (
                                rows, errors, description, tags
                            )
                            assert query(identity_sql) == switched_identity, finish
                        except BaseException:
                            query('ROLLBACK')
                            raise
                        query(finish)
                        assert query(identity_sql) == expected, finish
                        assert query(count_orders) == [['1000']], finish
                    finally:
                        query('RESET ROLE')
                    assert query(identity_sql) == initial_identity, finish
                if subcase in (None, 'session_authorization_reset'):
                    query('SET SESSION AUTHORIZATION lemo_reader')
                    try:
                        assert query(identity_sql) == [['lemo_reader'] * 4]
                        assert query(count_orders) == [['1000']]
                    finally:
                        query('RESET SESSION AUTHORIZATION')
                    assert query(identity_sql) == initial_identity
                authorized_identity = [['lemo_reader'] * 4]
                for case_id, finish, expected in (
                    ('session_authorization_commit', 'COMMIT', authorized_identity),
                    ('session_authorization_rollback', 'ROLLBACK', initial_identity),
                ):
                    if subcase not in (None, case_id):
                        continue
                    try:
                        query('BEGIN READ ONLY')
                        try:
                            query('SET SESSION AUTHORIZATION lemo_reader')
                            assert query(identity_sql) == authorized_identity, finish
                            assert query(count_orders) == [['1000']], finish
                        except BaseException:
                            query('ROLLBACK')
                            raise
                        query(finish)
                        assert query(identity_sql) == expected, finish
                    finally:
                        query('RESET SESSION AUTHORIZATION')
                    assert query(identity_sql) == initial_identity, finish
                if subcase in (None, 'session_local_role_commit'):
                    query('BEGIN READ ONLY; SET LOCAL ROLE lemo_reader')
                    assert query('SELECT current_user') == [['lemo_reader']]
                    assert query(count_orders) == [['1000']]
                    query('COMMIT')
                    assert query('SELECT current_user') == original_role
            if subcase in (None, 'table_revoke_local_role', 'table_revoke_connected_reader'):
                tags = []
                rows, errors, description, _ = client.query(
                    'REVOKE SELECT ON business.orders FROM lemo_reader', command_tags=tags
                )
                assert not errors and rows == [] and description is None and tags == ['REVOKE'], (
                    rows, errors, description, tags
                )
                assert query(select_privilege_sql) == [['f']]
            if subcase in (None, 'table_revoke_local_role'):
                original_role = query('SELECT current_user')
                query('BEGIN READ ONLY; SET LOCAL ROLE lemo_reader')
                try:
                    assert query('SELECT current_user') == [['lemo_reader']]
                    failed(count_orders, '42501')
                finally:
                    query('ROLLBACK')
                assert query('SELECT current_user') == original_role
                assert query(count_orders) == [['1000']]
            if subcase in (None, 'table_revoke_connected_reader'):
                result = pq.PQexec(reader, b'SELECT COUNT(*) FROM business.orders')
                try:
                    assert pq.PQresultStatus(result) == 7
                    assert pq.PQresultErrorField(result, ord('C')) == b'42501'
                    assert pq.PQcmdStatus(result) == b''
                finally:
                    pq.PQclear(result)
            if subcase in (None, 'table_regrant_and_revoke_connected_reader'):
                query('GRANT SELECT ON TABLE business.orders TO lemo_reader')
                try:
                    result = pq.PQexec(reader, count_orders.encode())
                    try:
                        assert pq.PQresultStatus(result) == 2 and pq.PQgetvalue(result, 0, 0) == b'1000'
                    finally:
                        pq.PQclear(result)
                finally:
                    query('REVOKE SELECT ON TABLE business.orders FROM lemo_reader')
                result = pq.PQexec(reader, count_orders.encode())
                try:
                    assert pq.PQresultStatus(result) == 7
                    assert pq.PQresultErrorField(result, ord('C')) == b'42501'
                finally:
                    pq.PQclear(result)
            if subcase in (None, *column_permission_cases, 'direct_column_select_revocation', 'prepared_column_select_revocation'):
                query('GRANT SELECT (user_id) ON business.orders TO lemo_reader')
                column_privilege_sql = (
                    "SELECT has_column_privilege('lemo_reader','business.orders','user_id','SELECT'),"
                    "has_column_privilege('lemo_reader','business.orders','amount','SELECT')"
                )
                assert query(column_privilege_sql) == [['t', 'f']]
                assert query(select_privilege_sql) == [['f']]
            allowed_sql = b'SELECT user_id FROM business.orders WHERE user_id=1'
            if subcase in (None, 'column_select_allowed'):
                result = pq.PQexec(reader, allowed_sql)
                try:
                    assert pq.PQresultStatus(result) == 2 and pq.PQgetvalue(result, 0, 0) == b'1'
                    assert pq.PQcmdStatus(result) == b'SELECT 1'
                finally:
                    pq.PQclear(result)
            for case_id, aggregate_sql, expected_count in (
                ('column_count_star_allowed', b'SELECT COUNT(*) FROM business.orders', b'1000'),
                ('column_count_constant_allowed', b'SELECT COUNT(1) FROM business.orders', b'1000'),
                ('column_count_granted_allowed', b'SELECT COUNT(user_id) FROM business.orders WHERE user_id=1', b'1'),
            ):
                if subcase in (None, case_id):
                    result = pq.PQexec(reader, aggregate_sql)
                    try:
                        assert pq.PQresultStatus(result) == 2, aggregate_sql
                        assert pq.PQgetvalue(result, 0, 0) == expected_count, aggregate_sql
                        assert pq.PQcmdStatus(result) == b'SELECT 1', aggregate_sql
                    finally:
                        pq.PQclear(result)
            for case_id, denied_sql in (
                ('column_count_denied', b'SELECT COUNT(amount) FROM business.orders'),
                ('column_order_by_denied', b'SELECT user_id FROM business.orders ORDER BY amount'),
                ('column_group_by_denied', b'SELECT COUNT(*) FROM business.orders GROUP BY amount'),
                ('column_having_denied', b'SELECT COUNT(*) FROM business.orders HAVING COUNT(amount)>0'),
                ('column_projection_denied', b'SELECT amount FROM business.orders WHERE user_id=1'),
                ('column_filter_denied', b'SELECT user_id FROM business.orders WHERE amount=1'),
                ('column_star_denied', b'SELECT * FROM business.orders WHERE user_id=1'),
                ('column_qualified_star_denied', b'SELECT o.* FROM business.orders AS o WHERE o.user_id=1'),
            ):
                if subcase in (None, case_id):
                    result = pq.PQexec(reader, denied_sql)
                    try:
                        assert pq.PQresultStatus(result) == 7, denied_sql
                        assert pq.PQresultErrorField(result, ord('C')) == b'42501', denied_sql
                        assert pq.PQcmdStatus(result) == b'', denied_sql
                    finally:
                        pq.PQclear(result)
            prepared_sql = b'EXECUTE column_acl_lookup'
            if subcase in (None, 'prepared_column_select_revocation'):
                result = pq.PQexec(reader, b'PREPARE column_acl_lookup AS ' + allowed_sql)
                try:
                    assert pq.PQresultStatus(result) == 1 and pq.PQcmdStatus(result) == b'PREPARE'
                finally:
                    pq.PQclear(result)
                result = pq.PQexec(reader, prepared_sql)
                try:
                    assert pq.PQresultStatus(result) == 2 and pq.PQgetvalue(result, 0, 0) == b'1'
                    assert pq.PQcmdStatus(result) == b'SELECT 1'
                finally:
                    pq.PQclear(result)
            if subcase in (None, 'direct_column_select_revocation', 'prepared_column_select_revocation'):
                query('REVOKE SELECT (user_id) ON business.orders FROM lemo_reader')
                assert query(column_privilege_sql) == [['f', 'f']]
                for case_id, sql in (
                    ('direct_column_select_revocation', allowed_sql),
                    ('prepared_column_select_revocation', prepared_sql),
                ):
                    if subcase not in (None, case_id):
                        continue
                    result = pq.PQexec(reader, sql)
                    try:
                        assert pq.PQresultStatus(result) == 7, sql
                        assert pq.PQresultErrorField(result, ord('C')) == b'42501', sql
                        assert pq.PQcmdStatus(result) == b'', sql
                    finally:
                        pq.PQclear(result)
            if subcase in (None, 'prepared_column_select_revocation'):
                query('GRANT SELECT (user_id) ON business.orders TO lemo_reader')
                try:
                    assert query(column_privilege_sql) == [['t', 'f']]
                    assert query(select_privilege_sql) == [['f']]
                    result = pq.PQexec(reader, prepared_sql)
                    try:
                        assert pq.PQresultStatus(result) == 2 and pq.PQgetvalue(result, 0, 0) == b'1'
                        assert pq.PQcmdStatus(result) == b'SELECT 1'
                    finally:
                        pq.PQclear(result)
                finally:
                    query('REVOKE SELECT (user_id) ON business.orders FROM lemo_reader')
                assert query(column_privilege_sql) == [['f', 'f']]
                result = pq.PQexec(reader, b'DEALLOCATE column_acl_lookup')
                try:
                    assert pq.PQresultStatus(result) == 1 and pq.PQcmdStatus(result) == b'DEALLOCATE'
                finally:
                    pq.PQclear(result)
        finally:pq.PQfinish(reader)
        empty_registry()

    if subcase in (None, 'explain_without_dispatch'):
        if subcase is not None:
            assert query(count_orders) == [['1000']]
        session_root=next((fixture_root/'master/tmp').glob('session-*'));before_dispatch=(fixture_root/'master'/'logs'/'scheduling.log').read_bytes()
        explain=query('EXPLAIN SELECT SUM(amount) AS total FROM business.orders');assert any('Lemo Portal' in row[0] for row in explain)
        empty_registry();assert (fixture_root/'master'/'logs'/'scheduling.log').read_bytes()==before_dispatch

    if subcase is None or subcase.startswith('explain_analyze_cardinality_'):
        for case_id, (select_sql, row_count) in (
            ('explain_analyze_cardinality_aggregate', ('SELECT COUNT(*) FROM business.orders', 1)),
            ('explain_analyze_cardinality_nonempty', ('SELECT user_id FROM business.orders WHERE user_id<2', 2)),
            ('explain_analyze_cardinality_empty', ('SELECT user_id FROM business.orders WHERE user_id<0', 0)),
        ):
            if subcase not in (None, case_id):
                continue
            starts = engine_stats()['portal_starts']
            analyzed = query('EXPLAIN ANALYZE ' + select_sql)
            lines = [row[0].strip() for row in analyzed]
            assert any('Lemo Portal' in line for line in lines), (select_sql, analyzed)
            assert f'Actual Rows: {row_count}' in lines, (select_sql, analyzed)
            assert engine_stats()['portal_starts'] == starts + 1, select_sql

    if subcase in (None, 'explain_prepared_preview', 'explain_prepared_analyze'):
        query('PREPARE explain_lookup(bigint) AS '
              'SELECT user_id FROM business.orders WHERE user_id<$1')
        try:
            starts = engine_stats()['portal_starts']
            if subcase in (None, 'explain_prepared_preview'):
                preview = json.loads(query('EXPLAIN (FORMAT JSON) EXECUTE explain_lookup(2)')[0][0])[0]
                assert preview['Planning Path'] == 'native' and 'Actual Rows' not in preview, preview
                assert engine_stats()['portal_starts'] == starts
            if subcase in (None, 'explain_prepared_analyze'):
                analyzed = json.loads(query('EXPLAIN (ANALYZE, FORMAT JSON) EXECUTE explain_lookup(2)')[0][0])[0]
                assert analyzed['Planning Path'] == 'native' and analyzed['Actual Rows'] == 2, analyzed
                assert engine_stats()['portal_starts'] == starts + 1
                assert query('EXECUTE explain_lookup(1)') == [['0']]
        finally:
            query('DEALLOCATE explain_lookup')

    if subcase is None or subcase.startswith('explain_output_formats_'):
        body = 'SELECT user_id FROM business.orders WHERE user_id<2'
        before = engine_stats()
        if subcase in (None, 'explain_output_formats_json_preview'):
            plan = json.loads(query('EXPLAIN (FORMAT JSON) ' + body)[0][0])[0]
            assert plan['Planning Path'] == 'native' and 'Distributed Plan' in plan, plan
            assert 'Actual Rows' not in plan and engine_stats()['portal_starts'] == before['portal_starts'], plan
        if subcase in (None, 'explain_output_formats_yaml_preview'):
            yaml_plan = yaml.safe_load(query('EXPLAIN (FORMAT YAML) ' + body)[0][0])[0]
            assert yaml_plan['Planning Path'] == 'native', yaml_plan
            assert 'planning_path native' in yaml_plan['Distributed Plan'], yaml_plan
            assert 'Actual Rows' not in yaml_plan and engine_stats()['portal_starts'] == before['portal_starts'], yaml_plan
        if subcase in (None, 'explain_output_formats_xml_preview'):
            xml_plan = ET.fromstring(query('EXPLAIN (FORMAT XML) ' + body)[0][0])
            fields = {element.tag.rsplit('}', 1)[-1]: element.text for element in xml_plan.iter()}
            assert fields['Planning-Path'] == 'native', fields
            assert 'planning_path native' in fields['Distributed-Plan'], fields
            assert 'Actual-Rows' not in fields and engine_stats()['portal_starts'] == before['portal_starts'], fields
        if subcase in (None, 'explain_output_formats_explicit_preview'):
            preview = json.loads(query('EXPLAIN (ANALYZE FALSE, COSTS FALSE, FORMAT JSON) ' + body)[0][0])[0]
            assert preview['Planning Path'] == 'native' and 'Actual Rows' not in preview, preview
            assert engine_stats()['portal_starts'] == before['portal_starts'], preview
        for case_id, (options, sqlstate) in (
            ('explain_output_formats_timing_without_analyze', ("ANALYZE FALSE, TIMING TRUE", "22023")),
            ('explain_output_formats_wal_without_analyze', ("ANALYZE FALSE, WAL TRUE", "22023")),
            ('explain_output_formats_serialize_without_analyze', ("ANALYZE FALSE, SERIALIZE TEXT", "22023")),
            ('explain_output_formats_generic_with_analyze', ("ANALYZE TRUE, GENERIC_PLAN TRUE", "22023")),
            ('explain_output_formats_invalid_format', ("FORMAT 'csv'", "22023")),
            ('explain_output_formats_invalid_serialize', ("ANALYZE TRUE, SERIALIZE 'invalid'", "22023")),
            ('explain_output_formats_unknown_option', ("unrecognized_option TRUE", "42601")),
        ):
            if subcase not in (None, case_id):
                continue
            sql = f"EXPLAIN ({options}) {body}"
            tags = []
            rows, errors, description, _ = client.query(sql, command_tags=tags)
            assert [error["C"] for error in errors] == [sqlstate], (sql, errors)
            assert not rows and description is None and not tags, (sql, rows, description, tags)
            assert engine_stats()['portal_starts'] == before['portal_starts'], sql
        empty_registry()
        for case_id, options in (('explain_output_formats_timing_off', "TIMING OFF"), ('explain_output_formats_summary_off', "SUMMARY OFF"), ('explain_output_formats_timing_and_summary_off', "TIMING OFF, SUMMARY OFF")):
            if subcase not in (None, case_id):
                continue
            sql = f"EXPLAIN (ANALYZE TRUE, {options}, FORMAT JSON) {body}"
            before = engine_stats()
            observed = json.loads(query(sql)[0][0])[0]
            assert observed['Planning Path'] == 'native' and observed['Actual Rows'] == 2, (sql, observed)
            assert engine_stats()['portal_starts'] == before['portal_starts'] + 1, (sql, observed)
            empty_registry()
        for case_id, (bound, expected_rows) in (('explain_output_formats_json_nonempty', (2, 2)), ('explain_output_formats_json_empty', (0, 0))):
            if subcase not in (None, case_id):
                continue
            before = engine_stats()
            sql = ('EXPLAIN (ANALYZE, FORMAT JSON) SELECT user_id FROM business.orders '
                   f'WHERE user_id<{bound}')
            plan = json.loads(query(sql)[0][0])[0]
            assert plan['Planning Path'] == 'native' and plan['Actual Rows'] == expected_rows, (sql, plan)
            assert engine_stats()['portal_starts'] == before['portal_starts'] + 1, (sql, plan)
            empty_registry()
        if subcase in (None, 'explain_output_formats_analyze_yaml'):
            before = engine_stats()
            analyzed_yaml = yaml.safe_load(query('EXPLAIN (ANALYZE TRUE, FORMAT YAML) ' + body)[0][0])[0]
            assert analyzed_yaml['Planning Path'] == 'native' and analyzed_yaml['Actual Rows'] == 2, analyzed_yaml
            assert engine_stats()['portal_starts'] == before['portal_starts'] + 1
            empty_registry()
        if subcase in (None, 'explain_output_formats_analyze_xml'):
            before = engine_stats()
            analyzed_xml = ET.fromstring(query('EXPLAIN (ANALYZE TRUE, FORMAT XML) ' + body)[0][0])
            fields = {element.tag.rsplit('}', 1)[-1]: element.text for element in analyzed_xml.iter()}
            assert fields['Planning-Path'] == 'native' and fields['Actual-Rows'] == '2', fields
            assert engine_stats()['portal_starts'] == before['portal_starts'] + 1
            empty_registry()

    if subcase is None or subcase.startswith('negative_forward_count_'):
        query('BEGIN READ ONLY; DECLARE forward_cursor NO SCROLL CURSOR FOR SELECT id FROM business.items')
        assert len(query('FETCH FORWARD 2 FROM forward_cursor'))==2
        for operation in ('FETCH', 'MOVE'):
            if subcase not in (None, f'negative_forward_count_{operation.lower()}'):
                continue
            query('SAVEPOINT negative_fetch')
            sql = f'{operation} FORWARD -1 FROM forward_cursor'
            tags = []
            rows, errors, description, _ = client.query(sql, command_tags=tags)
            assert [error['C'] for error in errors] == ['0A000'], (sql, errors)
            assert not rows and description is None and not tags, (sql, rows, description, tags)
            query('ROLLBACK TO SAVEPOINT negative_fetch')
            query('RELEASE SAVEPOINT negative_fetch')
        assert len(query('FETCH FORWARD ALL FROM forward_cursor')) == 21
        query('CLOSE forward_cursor; COMMIT');empty_registry()

    if subcase in (None, *cursor_metadata_cases):
        if subcase is not None:
            query('SET lemo.query_result_batch_rows=4; SET lemo.query_result_batch_bytes=2048')
        cursor_body = 'CURSOR FOR SELECT user_id FROM business.orders WHERE user_id<3 ORDER BY user_id'
        if subcase in (None, 'cursor_declare_outside_transaction'):
            tags = []
            rows, errors, description, _ = client.query(
                f'DECLARE basic_cursor NO SCROLL {cursor_body}', command_tags=tags,
            )
            assert [error['C'] for error in errors] == ['25P01'], errors
            assert not rows and description is None and tags == [], (rows, description, tags)
            failed('FETCH NEXT FROM basic_cursor', '34000')
        if subcase == 'cursor_declare_outside_transaction':
            empty_registry()
            return
        query('BEGIN READ ONLY')
        if subcase in (None, 'cursor_fetch_zero_metadata', 'cursor_duplicate_preserves_position', 'cursor_close_all_open'):
            declare_sql = f'DECLARE basic_cursor {cursor_body}'
            tags = []
            rows, errors, description, _ = client.query(declare_sql, command_tags=tags)
            assert not errors and rows == [] and description is None, (declare_sql, rows, errors, description)
            assert tags == ['DECLARE CURSOR'], (declare_sql, tags)
        if subcase in (None, 'cursor_fetch_zero_metadata'):
            tags = []
            rows, errors, description, _ = client.query('FETCH FORWARD 0 FROM basic_cursor', command_tags=tags)
            assert not errors and rows == [] and tags == ['FETCH 0'], (rows, errors, tags)
            assert description and struct.unpack_from("!H", description)[0] == 1, description
            end = description.index(b"\0", 2)
            assert description[2:end] == b"user_id", description
            assert struct.unpack_from("!I", description, end + 7)[0] == 20, description
        if subcase in (None, 'cursor_duplicate_preserves_position'):
            for expected in ([['0']], [['1']]):
                query('SAVEPOINT duplicate_cursor')
                tags = []
                rows, errors, description, _ = client.query(
                    'DECLARE basic_cursor CURSOR FOR SELECT user_id FROM business.orders WHERE user_id=9',
                    command_tags=tags,
                )
                assert [error['C'] for error in errors] == ['42P03'], errors
                assert not rows and description is None and tags == [], (rows, description, tags)
                query('ROLLBACK TO SAVEPOINT duplicate_cursor')
                query('RELEASE SAVEPOINT duplicate_cursor')
                assert query('FETCH NEXT FROM basic_cursor') == expected
            assert query('FETCH ALL FROM basic_cursor') == [['2']]
            assert query('FETCH NEXT FROM basic_cursor') == []
        close_all_names = 'SELECT name FROM pg_catalog.pg_cursors ORDER BY name'
        if subcase in (None, 'cursor_close_all_open'):
            query(f'DECLARE unopened_cursor {cursor_body}')
            if subcase is not None:
                query('FETCH ALL FROM basic_cursor')
            query(f'DECLARE partial_close_all_cursor {cursor_body}')
            assert query('FETCH NEXT FROM partial_close_all_cursor') == [['0']]
            assert query(close_all_names) == [
                ['basic_cursor'], ['partial_close_all_cursor'], ['unopened_cursor'],
            ]
        for case_id, phase in (
            ('cursor_close_all_open', 'with_open_cursors'),
            ('cursor_close_all_empty', 'without_open_cursors'),
        ):
            if subcase not in (None, case_id):
                continue
            tags = []
            rows, errors, description, _ = client.query('CLOSE ALL', command_tags=tags)
            assert not errors and rows == [] and description is None, (phase, rows, errors, description)
            assert tags == ['CLOSE CURSOR ALL'], (phase, tags)
            assert query(close_all_names) == [], phase
        if subcase in (None, 'cursor_close_all_open'):
            for cursor in ('basic_cursor', 'unopened_cursor', 'partial_close_all_cursor'):
                query('SAVEPOINT closed_cursor')
                failed(f'FETCH NEXT FROM {cursor}', '34000')
                query('ROLLBACK TO SAVEPOINT closed_cursor')
                query('RELEASE SAVEPOINT closed_cursor')
        query('COMMIT')
        empty_registry()

    if subcase in (None, 'session_cursor_isolation'):
        cursor_peer = Client(sockets/'.s.PGSQL.55439')
        try:
            query('BEGIN READ ONLY')
            query('DECLARE "QuotedCursor" CURSOR FOR SELECT user_id FROM business.orders WHERE user_id=1')
            query('DECLARE QuotedCursor CURSOR FOR SELECT user_id FROM business.orders WHERE user_id=2')
            names_sql = "SELECT name FROM pg_catalog.pg_cursors WHERE name IN ('QuotedCursor','quotedcursor')"
            assert sorted(query(names_sql)) == [['QuotedCursor'], ['quotedcursor']]
            rows, errors, _, _ = cursor_peer.query(names_sql)
            assert not errors and rows == [], (rows, errors)
            for sql in (
                'BEGIN READ ONLY',
                'DECLARE "QuotedCursor" CURSOR FOR '
                'SELECT user_id FROM business.orders WHERE user_id BETWEEN 3 AND 4 ORDER BY user_id',
            ):
                rows, errors, _, _ = cursor_peer.query(sql)
                assert not errors and rows == [], (sql, rows, errors)
            rows, errors, _, _ = cursor_peer.query(names_sql)
            assert not errors and rows == [['QuotedCursor']], (rows, errors)
            rows, errors, _, _ = cursor_peer.query('FETCH NEXT FROM "QuotedCursor"')
            assert not errors and rows == [['3']], (rows, errors)
            assert query('FETCH NEXT FROM "QuotedCursor"') == [['1']]
            query('CLOSE "QuotedCursor"')
            assert query(names_sql) == [['quotedcursor']]
            rows, errors, _, _ = cursor_peer.query('FETCH NEXT FROM "QuotedCursor"')
            assert not errors and rows == [['4']], (rows, errors)
            rows, errors, _, _ = cursor_peer.query('ROLLBACK')
            assert not errors and rows == [], (rows, errors)
            assert query('FETCH NEXT FROM QuotedCursor') == [['2']]
            failed('FETCH NEXT FROM "QuotedCursor"', '34000')
        finally:
            cursor_peer.close()
            query('ROLLBACK')
        empty_registry()

    if subcase is None or subcase in (
        *cursor_fetch_syntax_cases,
        'cursor_fetch_exact',
        'cursor_fetch_oversized',
        'cursor_fetch_int_max',
        'cursor_move_default',
        'cursor_move_next',
        'cursor_move_forward',
        'cursor_move_explicit_one',
        'cursor_move_position',
        'cursor_move_exact_remaining',
        'cursor_move_oversized',
        'cursor_move_int_max',
        'cursor_move_all',
        'cursor_empty_move',
        'cursor_empty_fetch_all',
        'cursor_empty_fetch_next',
    ):
        if subcase is not None:
            query('SET lemo.query_result_batch_rows=4; SET lemo.query_result_batch_bytes=2048')
        cursor_body = 'CURSOR FOR SELECT user_id FROM business.orders WHERE user_id<3 ORDER BY user_id'
        query('BEGIN READ ONLY')
        def check_move(statement, count):
            tags = []
            rows, errors, description, _ = client.query(statement, command_tags=tags)
            assert not rows and not errors and description is None, (statement, rows, errors, description)
            assert tags == [f'MOVE {count}'], (statement, tags)

        if subcase in (None, *cursor_fetch_syntax_cases):
            query(
                'DECLARE fetch_syntax_cursor NO SCROLL CURSOR WITHOUT HOLD '
                'FOR SELECT user_id FROM business.orders WHERE user_id<3 ORDER BY user_id'
            )
            cursor_catalog = (
                "SELECT name,is_holdable,is_binary,is_scrollable,statement,creation_time "
                "FROM pg_catalog.pg_cursors "
                "WHERE name='fetch_syntax_cursor'"
            )
            cursor_entry = query(cursor_catalog)
            assert len(cursor_entry) == 1, cursor_entry
            name, holdable, is_binary, scrollable, statement, creation_time = cursor_entry[0]
            assert (name, holdable, is_binary, scrollable) == ('fetch_syntax_cursor', 'f', 'f', 'f'), cursor_entry
            assert 'SELECT user_id FROM business.orders WHERE user_id<3 ORDER BY user_id' in statement, cursor_entry
            assert creation_time, cursor_entry
            for case_id, consumed, statement, expected in (
                ('cursor_fetch_default_from', 0, 'FETCH FROM fetch_syntax_cursor', [['0']]),
                ('cursor_fetch_forward_in', 1, 'FETCH FORWARD IN fetch_syntax_cursor', [['1']]),
                ('cursor_fetch_one_in', 2, 'FETCH 1 IN fetch_syntax_cursor', [['2']]),
                ('cursor_fetch_exhausted', 3, 'FETCH FROM fetch_syntax_cursor', []),
            ):
                if subcase not in (None, case_id):
                    continue
                if subcase is not None and consumed:
                    query(f'FETCH FORWARD {consumed} FROM fetch_syntax_cursor')
                tags = []
                actual, errors, description, _ = client.query(statement, command_tags=tags)
                assert not errors and actual == expected, (statement, actual, errors)
                assert tags == [f'FETCH {len(expected)}'], (statement, tags)
                assert description and struct.unpack_from('!H', description)[0] == 1, (statement, description)
                end = description.index(b'\0', 2)
                assert description[2:end] == b'user_id', (statement, description)
                assert struct.unpack_from('!I', description, end + 7)[0] == 20, (statement, description)
            assert query(cursor_catalog) == cursor_entry
            if subcase in (None, 'cursor_close_and_redeclare'):
                if subcase is not None:
                    query('FETCH ALL FROM fetch_syntax_cursor')
                close_sql = 'CLOSE fetch_syntax_cursor'
                tags = []
                rows, errors, description, _ = client.query(close_sql, command_tags=tags)
                assert not errors and rows == [] and description is None, (rows, errors, description)
                assert tags == ['CLOSE CURSOR'], tags
                assert query(cursor_catalog) == []
                query('SAVEPOINT closed_single_cursor')
                tags = []
                rows, errors, description, _ = client.query(close_sql, command_tags=tags)
                assert [error['C'] for error in errors] == ['34000'], errors
                assert rows == [] and description is None and tags == [], (rows, description, tags)
                query('ROLLBACK TO SAVEPOINT closed_single_cursor')
                query('RELEASE SAVEPOINT closed_single_cursor')
                declare_sql = (
                    'DECLARE fetch_syntax_cursor NO SCROLL CURSOR FOR '
                    'SELECT user_id FROM business.orders WHERE user_id BETWEEN 1 AND 2 ORDER BY user_id'
                )
                tags = []
                rows, errors, description, _ = client.query(declare_sql, command_tags=tags)
                assert not errors and rows == [] and description is None, (declare_sql, rows, errors, description)
                assert tags == ['DECLARE CURSOR'], (declare_sql, tags)
                for statement, expected, tag in (
                    ('FETCH NEXT IN fetch_syntax_cursor', [['1']], 'FETCH 1'),
                    ('FETCH FORWARD ALL IN fetch_syntax_cursor', [['2']], 'FETCH 1'),
                    ('FETCH ALL FROM fetch_syntax_cursor', [], 'FETCH 0'),
                ):
                    tags = []
                    rows, errors, description, _ = client.query(statement, command_tags=tags)
                    assert not errors and rows == expected and tags == [tag], (statement, rows, errors, tags)
                    assert description and struct.unpack_from("!H", description)[0] == 1, (statement, description)
                    end = description.index(b"\0", 2)
                    assert description[2:end] == b"user_id", (statement, description)
                    assert struct.unpack_from("!I", description, end + 7)[0] == 20, (statement, description)
            query('CLOSE fetch_syntax_cursor')
        if subcase in (None, 'cursor_fetch_exact', 'cursor_fetch_oversized', 'cursor_fetch_int_max'):
            for case_id, requested in (
                ('cursor_fetch_exact', 3),
                ('cursor_fetch_oversized', 10),
                ('cursor_fetch_int_max', 2147483647),
            ):
                if subcase not in (None, case_id):
                    continue
                query(f'DECLARE bounded_fetch_cursor NO SCROLL {cursor_body}')
                sql = f'FETCH FORWARD {requested} FROM bounded_fetch_cursor'
                for expected in ([['0'], ['1'], ['2']], []):
                    tags = []
                    rows, errors, _, _ = client.query(sql, command_tags=tags)
                    assert not errors and rows == expected, (sql, rows, errors)
                    assert tags == [f'FETCH {len(expected)}'], (sql, tags)
                query('CLOSE bounded_fetch_cursor')
        if subcase in (None, 'cursor_move_default', 'cursor_move_next', 'cursor_move_forward', 'cursor_move_explicit_one'):
            for case_id, statement in (
                ('cursor_move_default', 'MOVE FROM move_syntax_cursor'),
                ('cursor_move_next', 'MOVE NEXT IN move_syntax_cursor'),
                ('cursor_move_forward', 'MOVE FORWARD IN move_syntax_cursor'),
                ('cursor_move_explicit_one', 'MOVE 1 IN move_syntax_cursor'),
            ):
                if subcase not in (None, case_id):
                    continue
                query(f'DECLARE move_syntax_cursor NO SCROLL {cursor_body}')
                check_move(statement, 1)
                assert query('FETCH ALL FROM move_syntax_cursor') == [['1'], ['2']], statement
                query('CLOSE move_syntax_cursor')

        if subcase in (None, 'cursor_move_position'):
            query(f'DECLARE moving_cursor NO SCROLL {cursor_body}')
            check_move('MOVE FORWARD 0 FROM moving_cursor', 0)
            assert query('FETCH NEXT FROM moving_cursor') == [['0']]
            check_move('MOVE FORWARD 1 FROM moving_cursor', 1)
            assert query('FETCH NEXT FROM moving_cursor') == [['2']]
            assert query('FETCH NEXT FROM moving_cursor') == []
        if subcase in (None, 'cursor_move_exact_remaining', 'cursor_move_oversized', 'cursor_move_int_max'):
            for case_id, requested in (
                ('cursor_move_exact_remaining', 2),
                ('cursor_move_oversized', 10),
                ('cursor_move_int_max', 2147483647),
            ):
                if subcase not in (None, case_id):
                    continue
                query(f'DECLARE bounded_move_cursor NO SCROLL {cursor_body}')
                assert query('FETCH NEXT FROM bounded_move_cursor') == [['0']]
                sql = f'MOVE FORWARD {requested} FROM bounded_move_cursor'
                check_move(sql, 2)
                check_move(sql, 0)
                assert query('FETCH NEXT FROM bounded_move_cursor') == [], sql
                query('CLOSE bounded_move_cursor')
        if subcase in (None, 'cursor_move_all'):
            query(f'DECLARE move_all_cursor NO SCROLL {cursor_body}')
            check_move('MOVE FORWARD ALL FROM move_all_cursor', 3)
            assert query('FETCH NEXT FROM move_all_cursor') == []
        if subcase is None or subcase.startswith('cursor_empty_'):
            query(
                'DECLARE empty_cursor NO SCROLL CURSOR FOR '
                'SELECT user_id::BIGINT AS cursor_key, NULL::TEXT AS label FROM business.orders WHERE FALSE'
            )
            if subcase in (None, 'cursor_empty_move'):
                check_move('MOVE FORWARD ALL FROM empty_cursor', 0)
            for case_id, statement in (
                ('cursor_empty_fetch_all', 'FETCH ALL FROM empty_cursor'),
                ('cursor_empty_fetch_next', 'FETCH NEXT FROM empty_cursor'),
            ):
                if subcase not in (None, case_id):
                    continue
                tags = []
                rows, errors, description, _ = client.query(statement, command_tags=tags)
                assert not errors and rows == [] and tags == ['FETCH 0'], (statement, rows, errors, tags)
                assert description and struct.unpack_from("!H", description)[0] == 2, (statement, description)
                offset = 2
                for name, oid in ((b"cursor_key", 20), (b"label", 25)):
                    end = description.index(b"\0", offset)
                    assert description[offset:end] == name, (statement, description)
                    assert struct.unpack_from("!I", description, end + 7)[0] == oid, (statement, description)
                    offset = end + 19
        query('COMMIT')
        if subcase in (None, 'cursor_move_position'):
            failed('FETCH NEXT FROM moving_cursor', '34000')

    if subcase is None or subcase.startswith('cursor_direction_admission_'):
        cursor_body = 'CURSOR FOR SELECT user_id FROM business.orders WHERE user_id<3 ORDER BY user_id'
        cursor_select = 'SELECT user_id FROM business.orders WHERE user_id<3 ORDER BY user_id'
        for name, declaration in (
            ('scroll', f'DECLARE rejected_cursor SCROLL CURSOR FOR {cursor_select}'),
            ('hold', f'DECLARE rejected_cursor CURSOR WITH HOLD FOR {cursor_select}'),
        ):
            if subcase not in (None, f'cursor_direction_admission_{name}'):
                continue
            query('BEGIN READ ONLY')
            try:
                failed(declaration, '0A000')
            finally:
                query('ROLLBACK')
            failed('FETCH NEXT FROM rejected_cursor', '34000')
        for command in ('FETCH', 'MOVE'):
            for direction in ('BACKWARD 1', 'PRIOR', 'FIRST', 'LAST', 'ABSOLUTE 1', 'RELATIVE 1'):
                name = direction.split()[0].lower()
                if subcase not in (None, f'cursor_direction_admission_{command.lower()}_{name}'):
                    continue
                query('BEGIN READ ONLY')
                try:
                    query(f'DECLARE backward_cursor NO SCROLL {cursor_body}')
                    failed(f'{command} {direction} FROM backward_cursor', '0A000')
                finally:
                    query('ROLLBACK')
                empty_registry()

    if subcase in (None, 'cursor_savepoint_rollback'):
        cursor_body = 'CURSOR FOR SELECT user_id FROM business.orders WHERE user_id<3 ORDER BY user_id'
        savepoint_cursors = (
            "SELECT name FROM pg_catalog.pg_cursors "
            "WHERE name IN ('cursor_before_point','cursor_after_point') ORDER BY name"
        )
        query('BEGIN READ ONLY')
        try:
            query(f'DECLARE cursor_before_point NO SCROLL {cursor_body}')
            assert query('FETCH NEXT FROM cursor_before_point') == [['0']]
            query('SAVEPOINT cursor_point')
            query(f'DECLARE cursor_after_point NO SCROLL {cursor_body}')
            assert query('FETCH NEXT FROM cursor_after_point') == [['0']]
            assert query(savepoint_cursors) == [['cursor_after_point'], ['cursor_before_point']]
            query('ROLLBACK TO SAVEPOINT cursor_point')
            assert query(savepoint_cursors) == [['cursor_before_point']]
            assert query('FETCH NEXT FROM cursor_before_point') == [['1']]
            query('RELEASE SAVEPOINT cursor_point')
        finally:
            query('ROLLBACK')
        assert query(savepoint_cursors) == []
        empty_registry()

    if subcase in (None, 'cursor_savepoint_release'):
        cursor_body = 'CURSOR FOR SELECT user_id FROM business.orders WHERE user_id<3 ORDER BY user_id'
        savepoint_cursors = (
            "SELECT name FROM pg_catalog.pg_cursors "
            "WHERE name IN ('cursor_before_point','cursor_after_point') ORDER BY name"
        )
        query('BEGIN READ ONLY')
        try:
            query('SAVEPOINT cursor_point')
            query(f'DECLARE cursor_after_point NO SCROLL {cursor_body}')
            assert query('FETCH NEXT FROM cursor_after_point') == [['0']]
            query('RELEASE SAVEPOINT cursor_point')
            assert query(savepoint_cursors) == [['cursor_after_point']]
            assert query('FETCH NEXT FROM cursor_after_point') == [['1']]
            query('COMMIT')
        except BaseException:
            query('ROLLBACK')
            raise
        assert query(savepoint_cursors) == []
        empty_registry()

    if subcase is None or subcase.startswith('partial_cursor_cleanup_'):
        if subcase is not None:
            query('SET lemo.query_result_batch_rows=4; SET lemo.query_result_batch_bytes=2048')
        partial_cursor_catalog = "SELECT name FROM pg_catalog.pg_cursors WHERE name='partial_cursor'"
        for case_id, finish in (('partial_cursor_cleanup_close', 'CLOSE partial_cursor'), ('partial_cursor_cleanup_commit', 'COMMIT'), ('partial_cursor_cleanup_rollback', 'ROLLBACK')):
            if subcase not in (None, case_id):
                continue
            query('BEGIN READ ONLY')
            query('DECLARE partial_cursor NO SCROLL CURSOR FOR '
                  'SELECT user_id FROM business.orders WHERE user_id<10 ORDER BY user_id')
            assert query('FETCH NEXT FROM partial_cursor') == [['0']], finish
            assert query(partial_cursor_catalog) == [['partial_cursor']], finish
            query(finish)
            assert query(partial_cursor_catalog) == [], finish
            if finish.startswith('CLOSE '):
                query('COMMIT')
            empty_registry()
            failed('FETCH NEXT FROM partial_cursor', '34000')
            assert query('SELECT user_id FROM business.orders WHERE user_id=1') == [['1']]

    reuse_enabled = os.environ.get('LEMO_MASTER_READ_PLAN_REUSE_ENABLED') not in ('0', 'off', 'false')
    coordinator_log = fixture_root / 'coordinator.log'

    def check_reused_since(offset, count, *, wait_for_compile=False):
        # Serial Portal reads must see the end of compilation before sampling
        # and taking the next offset. The coordinator drains logs asynchronously.
        deadline = time.monotonic() + 5
        while True:
            with coordinator_log.open('rb') as stream:
                stream.seek(offset)
                observed = [json.loads(line) for line in stream
                            if line.startswith(b'{') and line.endswith(b'\n') and
                            (b'bound_result_reused' in line or b'spark_read.build_logical' in line
                             or b'query.compile' in line)]
            if not wait_for_compile or any(event.get('phase') == 'query.compile' for event in observed):
                break
            if time.monotonic() >= deadline:
                raise AssertionError(('missing query.compile', offset, observed))
            time.sleep(.05)
        hits = [event['trace_parent'] for event in observed if event['event'] == 'bound_result_reused']
        assert len(hits) == len(set(hits)) == (count if reuse_enabled else 0), hits
        return sum(event.get('phase') == 'spark_read.build_logical' for event in observed)

    if subcase in (None, 'native_execution_path'):
        if subcase is not None:
            # Observe a hit, eviction and a clean bind on the same connection.
            # All SELECTs must still traverse the native Portal with reuse off.
            previous_trace = query('SHOW trace')[0][0]

            def check_read(sql, expected, hit):
                offset = coordinator_log.stat().st_size
                assert query(sql) == expected, sql
                return check_reused_since(offset, int(hit), wait_for_compile=True)

            try:
                query('SET trace=on')
                # The Portal has to execute the same bound PG operator on
                # both paths. A CAST and a column keep the division in the Task.
                ratio = ('SELECT user_id::DOUBLE PRECISION / 2::DOUBLE PRECISION '
                         'FROM business.orders WHERE user_id>998')
                # Cold admission builds once. A real hit must bypass LP construction.
                cold = check_read(ratio, [['499.5']], False)
                warm = check_read(ratio, [['499.5']], True)
                assert (cold, warm) == (1, int(not reuse_enabled)), (cold, warm)
                repeated = 'SELECT user_id,user_id FROM business.orders WHERE user_id=999'
                check_read(repeated, [['999', '999']], False)
                check_read(repeated, [['999', '999']], True)
                for value in range(16):
                    sql = f'SELECT user_id FROM business.orders WHERE user_id={value}'
                    check_read(sql, [[str(value)]], False)
                check_read(repeated, [['999', '999']], False)
                check_read(repeated, [['999', '999']], True)
            finally:
                query('SET trace=' + previous_trace)

            assert query(count_orders) == [['1000']]
            peer = Client(sockets / '.s.PGSQL.55439')
            try:
                query('SET trace=on')
                _, errors, _, _ = peer.query('SET trace=on')
                assert not errors, errors
                offset = coordinator_log.stat().st_size
                identities = set()
                for _ in range(10):
                    for connection in (client, peer):
                        connection.socket.sendall(packet(b'Q', count_orders.encode() + b'\0'))
                    for connection in (client, peer):
                        rows, errors, _, _ = connection.read_until(b'Z')
                        assert not errors and rows == [['1000']], (rows, errors)
                        ids, errors, _, _ = connection.query('SHOW lemo.session_last_query_id')
                        assert not errors and ids[0][0], (ids, errors)
                        identities.add(ids[0][0])
                assert len(identities) == 20, identities
                check_reused_since(offset, 20)
                empty_registry()
            finally:
                peer.close()
                query('SET trace=' + previous_trace)
        path=engine_stats();assert path['portal_starts']>0 and path['portal_runs']>0
        assert path['executor_entries']==0 and path['custom_scan_plans']==0,path
        (root/'execution-path.json').write_text(json.dumps(path,indent=2)+'\n')

    if subcase in (None, 'parameterized_cancel'):
        # Real native cancellation and timeout while an owned test Worker is
        # stopped. No production fault-injection switches are installed.
        query('PREPARE cancel_bound AS SELECT COUNT(*) FROM business.orders WHERE user_id >= $1')
        for _ in range(2):
            assert query('EXECUTE cancel_bound(0)') == [['1000']]
        previous_trace = query('SHOW trace')[0][0]
        query('SET trace=on')
        offset = coordinator_log.stat().st_size
        os.kill(worker_process.pid,signal.SIGSTOP)
        try:
            client.socket.sendall(packet(b'Q',b'EXECUTE cancel_bound(0)\0'))
            deadline=time.monotonic()+3
            while ' running ' not in diagnostics():assert time.monotonic()<deadline;time.sleep(.01)
            if reuse_enabled:
                while b'bound_result_reused' not in coordinator_log.read_bytes()[offset:]:
                    assert time.monotonic() < deadline, diagnostics()
                    time.sleep(.01)
            client.cancel();time.sleep(.05)
        finally:os.kill(worker_process.pid,signal.SIGCONT)
        _,errors,_,_=client.read_until(b'Z');assert errors and errors[0]['C']=='57014',errors
        check_reused_since(offset, 1)
        query('SET trace=' + previous_trace)
        assert query('SELECT 1')==[['1']];empty_registry()

        assert query('EXECUTE cancel_bound(0)') == [['1000']]
        empty_registry()

    if subcase in (None, 'parameterized_timeout_savepoint'):
        if subcase is not None:
            query('PREPARE cancel_bound AS SELECT COUNT(*) FROM business.orders WHERE user_id >= $1')
        query("SET statement_timeout='150ms'; BEGIN READ ONLY; SAVEPOINT cancellation")
        os.kill(worker_process.pid,signal.SIGSTOP)
        try:
            client.socket.sendall(packet(b'Q',b'EXECUTE cancel_bound(0)\0'));time.sleep(.25)
        finally:os.kill(worker_process.pid,signal.SIGCONT)
        _,errors,_,_=client.read_until(b'Z');assert errors and errors[0]['C']=='57014',errors
        # Subtransaction abort must close remote state before ROLLBACK TO is sent.
        empty_registry();query('ROLLBACK TO SAVEPOINT cancellation; COMMIT; SET statement_timeout=0')
        assert query('SELECT COUNT(*) FROM business.orders')==[['1000']]
        cancel_path=engine_stats();assert cancel_path['executor_entries']==0 and cancel_path['custom_scan_plans']==0,cancel_path
        (root/'parameter-cancel-path.json').write_text(json.dumps(cancel_path,indent=2)+'\n')

    if subcase in (None, 'worker_replacement'):
        recovery_sql = 'SELECT COUNT(*) AS n,AVG(amount) AS mean FROM business.orders'
        expected = query(recovery_sql)
        assert expected[0][0] == '1000'
        assert query(recovery_sql) == expected
        empty_registry()
        from pg_worker_replacement import check_worker_replacement
        previous_trace = query('SHOW trace')[0][0]
        query('SET trace=on')
        offset = coordinator_log.stat().st_size
        worker_process = check_worker_replacement(
            binary=binary, root=root, endpoint=endpoint, start=start, run=run,
            children=children, client=client, db=db, worker_process=worker_process,
            diagnostics=diagnostics, empty_registry=empty_registry,
            gate_root=worker_replacement_gate)

        check_reused_since(offset, 1)
        query('SET trace=' + previous_trace)
        assert query(recovery_sql) == expected
        empty_registry()

    # Disconnect and SIGKILL cover both proactive cleanup and lease fallback.
    def suspended():
        c=Client(sockets/'.s.PGSQL.55439');clients.append(c)
        assert not c.query('SET lemo.query_result_batch_rows=4')[1]
        parse=b'held\0SELECT id FROM business.items\0'+struct.pack('!H',0);bind=b'held_portal\0held\0'+struct.pack('!HHH',0,0,0)
        c.socket.sendall(packet(b'P',parse)+packet(b'B',bind)+packet(b'E',b'held_portal\0'+struct.pack('!I',2))+packet(b'H'))
        rows,errors,_,kind=c.read_until(b's');assert len(rows)==2 and not errors and kind==b's';assert active_queries(diagnostics()) == 1;return c

    if subcase in (None, 'disconnect_cleanup'):
        disconnected=suspended();disconnected.close();empty_registry(timeout=2)

    if subcase in (None, 'backend_termination_cleanup'):
        # A backend SIGKILL makes PG restart sibling backends too. Retire
        # the idle control connection before the fault; reconnect below.
        client.close()
        killed=suspended();os.kill(killed.key[0],signal.SIGKILL);killed.socket.close();empty_registry(timeout=6)
        deadline=time.monotonic()+10
        while True:
            try:replacement=Client(sockets/'.s.PGSQL.55439');break
            except (OSError,RuntimeError):assert time.monotonic()<deadline;time.sleep(.05)
        client=replacement;clients.append(client);replace_client(client);assert query('SELECT COUNT(*) FROM business.orders')==[['1000']]

    if subcase in (None, 'master_loss'):
        # Losing master reports a bounded native connection error; local PG
        # metadata/session queries remain usable after that statement fails.
        held=suspended()
        from test_pg_aqe_recovery import check_aqe_crash
        check_aqe_crash(binary,root,endpoint,master_process,client,db,run)
        held.socket.sendall(packet(b'E',b'held_portal\0'+struct.pack('!I',0))+packet(b'H'))
        _,errors,_,kind=held.read_until(b's');assert errors and errors[0]['C']=='08006',errors
        held.socket.sendall(packet(b'S'));held.read_until(b'Z')
        assert query('SELECT 1')==[['1']]
        assert (frontend/'tmp/data/postmaster.pid').read_text().splitlines()[0]==postmaster

    if subcase is None:
        (root/'result.json').write_text(json.dumps({'status':'passed','pg':'17.4','same_postmaster':True,'portal_engine':True,'pg_executor_bypassed':True,'no_custom_scan':True,'utility_and_recursive_local_side_effect_fences':True,'native_clients':['psql','libpq','raw protocol'],'scram_and_pg_permissions':True,'simple_and_parameterized_extended':True,'sql_prepare_parameters':True,'sum_integer_described_as_numeric':True,'datestyle_independent_date_constant':True,'cached_plan_and_portal_suspension':True,'native_cancel_timeout_subtransaction_cleanup':True,'worker_replacement':True,'disconnect_cleanup':True,'backend_sigkill_lease_cleanup':True,'master_loss_recovery_of_pg_session':True,'aqe_inflight_crash_query_restart_unsupported':True,'artifacts':str(root)},indent=2)+'\n')
        print('PASS resident PG Simple/Extended/Describe, typed rows, native SCRAM/permissions, cancellation/timeout/subtransaction cleanup, Worker replacement, disconnect, backend SIGKILL lease and master loss',root)


def check_chain_reference(oracle_client, root):
    chain_statements = ('COMMIT AND CHAIN', 'END AND CHAIN')
    def oracle_query(sql):
        rows, errors, _, _ = oracle_client.query(sql)
        assert not errors, (sql, errors)
        return rows
    assert oracle_query('SHOW shared_preload_libraries') == [['']]
    chain_settings = {}
    for statement in chain_statements:
        oracle_query('BEGIN ISOLATION LEVEL READ COMMITTED READ ONLY')
        try:
            _, errors, _, _ = oracle_client.query('ROLLBACK TO SAVEPOINT missing_chain_point')
            assert errors and errors[0]['C'] == '3B001', (statement, errors)
            oracle_tags = []
            rows, errors, description, _ = oracle_client.query(statement, command_tags=oracle_tags)
            assert not rows and not errors and description is None and oracle_tags == ['ROLLBACK'], (
                statement, rows, errors, description, oracle_tags
            )
            chain_settings[statement] = tuple(oracle_query('SHOW '+setting)
                for setting in ('transaction_read_only', 'transaction_isolation'))
        finally:
            oracle_query('ROLLBACK')
    (root/'aborted-chain-oracle.json').write_text(json.dumps(chain_settings, indent=2))
    return chain_settings
