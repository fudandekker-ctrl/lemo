"""Original Iceberg seed selection and read/COW assertions for both fixture paths."""
from collections import Counter
from decimal import Decimal
import json
import time

def prepare_typed_pruning(query, location, client, case=None):
    from metadata_partition_sql_cases import (
                            exercise_boolean_decimal, exercise_date, exercise_day, exercise_integer,
                            exercise_temporal_binary_float, exercise_text, exercise_time_uuid_smallint,
                        )
    table_filter = case.removeprefix('typed_pruning_').split('__', 1)[0] if case else None
    if table_filter in (None, 'events'):
        exercise_date(query, location)
    else:
        query('CREATE SCHEMA dates')
    if table_filter in (None, 'day_timestamps', 'day_instants'):
        exercise_day(query, location)
    if table_filter in (None, 'integers'):
        exercise_integer(query, location)
    if table_filter in (None, 'strings'):
        exercise_text(query, location)
    if table_filter in (None, 'booleans', 'decimals38'):
        exercise_boolean_decimal(query, location)
    if table_filter in (None, 'timestamps', 'instants', 'blobs', 'reals', 'doubles'):
        exercise_temporal_binary_float(query, location)
    if table_filter in (None, 'times', 'uuids', 'shortints'):
        exercise_time_uuid_smallint(query, location, client)

def check_cow_case(*, client, failed, json, location, oracle, query, read_write_case, reads_drained):
    before_cow = oracle()
    before_plan = location()
    unchanged = before_plan
    expected = before_cow.copy()
    if read_write_case is None or read_write_case.startswith('cow_statement_scope_'):
        for case_id, (statement, scope) in (
            ('cow_statement_scope_update', ('UPDATE business.orders SET amount=0.00 WHERE user_id=1', None)),
            ('cow_statement_scope_delete', ('DELETE FROM business.orders WHERE user_id=2', 'DELETE retained-row query')),
        ):
            if read_write_case not in (None, case_id):
                continue
            plan = json.loads(query('EXPLAIN (FORMAT JSON) ' + statement)[0][0])[0]
            assert plan['Planning Path'] == 'native' and 'Distributed Plan' in plan, (statement, plan)
            if scope is not None:
                assert plan['Planning Scope'] == scope, (statement, plan)
            assert 'Actual Rows' not in plan and location() == before_plan, (statement, plan)
            failed('EXPLAIN ANALYZE ' + statement, '0A000')
            assert location() == before_plan and oracle() == before_cow, statement
    if read_write_case in (
        None, 'cow_update_integer_key', 'cow_update_bigint_key_without_value_change',
        'cow_update_smallint_key_to_null', 'cow_delete_smallint_key', 'cow_delete_integer_key',
    ):
        updated = sum(count for (key, _), count in before_cow.items() if key == 1)
    if read_write_case in (None, 'cow_update_integer_key', 'cow_update_bigint_key_without_value_change'):
        sql = 'UPDATE business.orders SET amount=0.00 WHERE user_id=1::INTEGER'
        rows, errors, description, _ = client.query(sql)
        assert not errors and rows == [] and description is None, (sql, rows, errors, description)
        assert client.tags == ['UPDATE ' + str(updated)], client.tags
        expected = Counter()
        for (key, amount), count in before_cow.items():
            expected[(key, Decimal('0') if key == 1 else amount)] += count
        assert oracle() == expected
        assert updated > 0
    if read_write_case in (None, 'cow_update_bigint_key_without_value_change'):
        query('UPDATE business.orders SET amount=0.00 WHERE user_id=1::BIGINT')
        assert client.tags == ['UPDATE ' + str(updated)] and oracle() == expected
    if read_write_case in (None, 'cow_update_smallint_key_to_null', 'cow_delete_smallint_key', 'cow_delete_integer_key'):
        query('UPDATE business.orders AS target SET amount=NULL::NUMERIC WHERE target.user_id=1::SMALLINT')
        assert client.tags == ['UPDATE ' + str(updated)], client.tags
        expected = Counter({row: count for row, count in expected.items() if row[0] != 1})
        expected[(1, None)] = updated
        assert oracle() == expected
        assert query('SELECT COUNT(*) FROM business.orders WHERE user_id=1 AND amount IS NULL') == [
            [str(updated)],
        ]
    if read_write_case in (None, 'cow_delete_bigint_key', 'cow_delete_no_match_after_removal'):
        deleted = sum(count for (key, _), count in expected.items() if key == 2)
        assert deleted > 0
        query('DELETE FROM business.orders AS target WHERE target.user_id=2::BIGINT')
        assert client.tags == ['DELETE ' + str(deleted)], client.tags
        expected = Counter({row: count for row, count in expected.items() if row[0] != 2})
        assert oracle() == expected
    if read_write_case in (None, 'cow_delete_smallint_key', 'cow_delete_integer_key'):
        for case_id, key, key_type in (
            ('cow_delete_smallint_key', 9001, 'SMALLINT'),
            ('cow_delete_integer_key', 9002, 'INTEGER'),
        ):
            if read_write_case not in (None, case_id):
                continue
            assert all(existing_key != key for existing_key, _ in expected), key
            query(f'INSERT INTO business.orders SELECT {key}::BIGINT,amount '
                  'FROM business.orders WHERE user_id=1')
            assert client.tags == [f'INSERT 0 {updated}'], client.tags
            assert oracle() == expected + Counter({(key, None): updated}), (key, key_type)
            sql = f'DELETE FROM business.orders WHERE user_id={key}::{key_type}'
            rows, errors, description, _ = client.query(sql)
            assert not errors and rows == [] and description is None, (sql, rows, errors, description)
            assert client.tags == [f'DELETE {updated}'], client.tags
            assert oracle() == expected, (key, key_type)
    unchanged = location()
    if read_write_case in (None, 'cow_delete_no_match_after_removal'):
        unchanged = location()
        query('DELETE FROM business.orders WHERE user_id=2::SMALLINT')
        assert client.tags == ['DELETE 0'] and location() == unchanged and oracle() == expected
    if read_write_case is None or read_write_case.startswith('cow_unsupported_statement_'):
        for case_id, statement in (
            ('cow_unsupported_statement_delete_without_predicate', 'DELETE FROM business.orders'),
            ('cow_unsupported_statement_delete_returning_key', 'DELETE FROM business.orders WHERE user_id=1 RETURNING user_id'),
            ('cow_unsupported_statement_delete_returning_star', 'DELETE FROM business.orders WHERE user_id=1 RETURNING *'),
            ('cow_unsupported_statement_delete_returning_no_match', 'DELETE FROM business.orders WHERE user_id=999::BIGINT RETURNING *'),
            ('cow_unsupported_statement_delete_returning_expression', 'DELETE FROM business.orders WHERE user_id=1 RETURNING amount + 1 AS next_amount'),
            ('cow_unsupported_statement_delete_subquery_key', 'DELETE FROM business.orders WHERE user_id=(SELECT 1::BIGINT)'),
            ('cow_unsupported_statement_delete_is_null', 'DELETE FROM business.orders WHERE user_id IS NULL'),
            ('cow_unsupported_statement_delete_false', 'DELETE FROM business.orders WHERE FALSE'),
            ('cow_unsupported_statement_delete_null_boolean', 'DELETE FROM business.orders WHERE NULL::BOOLEAN'),
            ('cow_unsupported_statement_delete_equals_null', 'DELETE FROM business.orders WHERE user_id=NULL::BIGINT'),
            ('cow_unsupported_statement_delete_reverse_equality', 'DELETE FROM business.orders WHERE 1::BIGINT=user_id'),
            ('cow_unsupported_statement_delete_range', 'DELETE FROM business.orders WHERE user_id>1'),
            ('cow_unsupported_statement_delete_conjunction', 'DELETE FROM business.orders WHERE user_id=1 AND amount IS NULL'),
            ('cow_unsupported_statement_delete_disjunction', 'DELETE FROM business.orders WHERE user_id=1 OR user_id=2'),
            ('cow_unsupported_statement_delete_in', 'DELETE FROM business.orders WHERE user_id IN (1,2)'),
            ('cow_unsupported_statement_delete_between', 'DELETE FROM business.orders WHERE user_id BETWEEN 1 AND 2'),
            ('cow_unsupported_statement_delete_null_safe_equality', 'DELETE FROM business.orders WHERE user_id IS NOT DISTINCT FROM 1::BIGINT'),
            ('cow_unsupported_statement_merge_matched_update', 'MERGE INTO business.orders AS target USING (VALUES (1::BIGINT)) AS source(id) '
            'ON target.user_id=source.id WHEN MATCHED THEN UPDATE SET amount=0.00'),
            ('cow_unsupported_statement_merge_matched_delete', 'MERGE INTO business.orders AS target USING (VALUES (1::BIGINT)) AS source(id) '
            'ON target.user_id=source.id WHEN MATCHED THEN DELETE'),
            ('cow_unsupported_statement_merge_unmatched_insert', 'MERGE INTO business.orders AS target USING (VALUES (999::BIGINT)) AS source(id) '
            'ON target.user_id=source.id WHEN NOT MATCHED THEN INSERT (user_id,amount) VALUES (source.id,0.00)'),
            ('cow_unsupported_statement_merge_matched_noop', 'MERGE INTO business.orders AS target USING (VALUES (1::BIGINT)) AS source(id) '
            'ON target.user_id=source.id WHEN MATCHED THEN DO NOTHING'),
            ('cow_unsupported_statement_merge_unmatched_target_noop', 'MERGE INTO business.orders AS target USING (VALUES (1::BIGINT)) AS source(id) '
            'ON target.user_id=source.id WHEN NOT MATCHED BY TARGET THEN DO NOTHING'),
            ('cow_unsupported_statement_merge_unmatched_source_noop', 'MERGE INTO business.orders AS target USING (VALUES (1::BIGINT)) AS source(id) '
            'ON target.user_id=source.id WHEN NOT MATCHED BY SOURCE THEN DO NOTHING'),
            ('cow_unsupported_statement_merge_unmatched_source_update', 'MERGE INTO business.orders AS target USING (VALUES (1::BIGINT)) AS source(id) '
            'ON target.user_id=source.id WHEN NOT MATCHED BY SOURCE THEN UPDATE SET amount=0.00'),
            ('cow_unsupported_statement_merge_unmatched_source_delete', 'MERGE INTO business.orders AS target USING (VALUES (1::BIGINT)) AS source(id) '
            'ON target.user_id=source.id WHEN NOT MATCHED BY SOURCE THEN DELETE'),
            ('cow_unsupported_statement_merge_unmatched_target_insert', 'MERGE INTO business.orders AS target USING (VALUES (1::BIGINT)) AS source(id) '
            'ON target.user_id=source.id WHEN NOT MATCHED BY TARGET THEN INSERT (user_id,amount) VALUES (source.id,0.00)'),
            ('cow_unsupported_statement_truncate_plain', 'TRUNCATE business.orders'),
            ('cow_unsupported_statement_truncate_continue_identity', 'TRUNCATE TABLE business.orders CONTINUE IDENTITY'),
            ('cow_unsupported_statement_truncate_restart_identity', 'TRUNCATE TABLE business.orders RESTART IDENTITY'),
            ('cow_unsupported_statement_truncate_restrict', 'TRUNCATE TABLE business.orders RESTRICT'),
            ('cow_unsupported_statement_truncate_cascade', 'TRUNCATE TABLE business.orders CASCADE'),
            ('cow_unsupported_statement_truncate_only', 'TRUNCATE TABLE ONLY business.orders RESTART IDENTITY RESTRICT'),
            ('cow_unsupported_statement_truncate_star', 'TRUNCATE TABLE business.orders *'),
            ('cow_unsupported_statement_truncate_managed_first', 'TRUNCATE TABLE business.orders, business.input'),
            ('cow_unsupported_statement_truncate_input_first', 'TRUNCATE TABLE business.input, business.orders'),
            ('cow_unsupported_statement_update_without_predicate', 'UPDATE business.orders SET amount=0.00'),
            ('cow_unsupported_statement_update_returning_key', 'UPDATE business.orders SET amount=0.00 WHERE user_id=1 RETURNING user_id'),
            ('cow_unsupported_statement_update_returning_star', 'UPDATE business.orders SET amount=0.00 WHERE user_id=1 RETURNING *'),
            ('cow_unsupported_statement_update_returning_no_match', 'UPDATE business.orders SET amount=0.00 WHERE user_id=999::BIGINT RETURNING *'),
            ('cow_unsupported_statement_update_returning_expression', 'UPDATE business.orders SET amount=0.00 WHERE user_id=1 RETURNING amount + 1 AS next_amount'),
            ('cow_unsupported_statement_update_subquery_key', 'UPDATE business.orders SET amount=0.00 WHERE user_id=(SELECT 1::BIGINT)'),
            ('cow_unsupported_statement_update_is_null', 'UPDATE business.orders SET amount=0.00 WHERE user_id IS NULL'),
            ('cow_unsupported_statement_update_false', 'UPDATE business.orders SET amount=0.00 WHERE FALSE'),
            ('cow_unsupported_statement_update_null_boolean', 'UPDATE business.orders SET amount=0.00 WHERE NULL::BOOLEAN'),
            ('cow_unsupported_statement_update_equals_null', 'UPDATE business.orders SET amount=0.00 WHERE user_id=NULL::BIGINT'),
            ('cow_unsupported_statement_update_reverse_equality', 'UPDATE business.orders SET amount=0.00 WHERE 1::BIGINT=user_id'),
            ('cow_unsupported_statement_update_range', 'UPDATE business.orders SET amount=0.00 WHERE user_id>1'),
            ('cow_unsupported_statement_update_conjunction', 'UPDATE business.orders SET amount=0.00 WHERE user_id=1 AND amount IS NULL'),
            ('cow_unsupported_statement_update_disjunction', 'UPDATE business.orders SET amount=0.00 WHERE user_id=1 OR user_id=2'),
            ('cow_unsupported_statement_update_in', 'UPDATE business.orders SET amount=0.00 WHERE user_id IN (1,2)'),
            ('cow_unsupported_statement_update_between', 'UPDATE business.orders SET amount=0.00 WHERE user_id BETWEEN 1 AND 2'),
            ('cow_unsupported_statement_update_null_safe_equality', 'UPDATE business.orders SET amount=0.00 WHERE user_id IS NOT DISTINCT FROM 1::BIGINT'),
            ('cow_unsupported_statement_update_key', 'UPDATE business.orders SET user_id=3 WHERE user_id=1'),
            ('cow_unsupported_statement_update_value_expression', 'UPDATE business.orders SET amount=amount+1 WHERE user_id=1'),
            ('cow_unsupported_statement_update_multiple_columns', 'UPDATE business.orders SET amount=0.00,user_id=3 WHERE user_id=1'),
            ('cow_unsupported_statement_update_from', 'UPDATE business.orders AS target SET amount=0.00 '
            'FROM (VALUES (1)) AS source(id) WHERE target.user_id=1'),
            ('cow_unsupported_statement_delete_using', 'DELETE FROM business.orders AS target USING (VALUES (1)) AS source(id) WHERE target.user_id=1'),
            ('cow_unsupported_statement_update_with_cte', 'WITH source AS (SELECT 1) UPDATE business.orders SET amount=0.00 WHERE user_id=1'),
            ('cow_unsupported_statement_delete_with_cte', 'WITH source AS (SELECT 1) DELETE FROM business.orders WHERE user_id=1'),
        ):
            if read_write_case not in (None, case_id):
                continue
            rows, errors, description, _ = client.query(statement)
            assert [error['C'] for error in errors] == ['0A000'], (statement, errors)
            assert not rows and description is None and client.tags == [], (
                statement, rows, description, client.tags,
            )
            assert location() == unchanged and oracle() == expected, statement
    if read_write_case is None or read_write_case.startswith('cow_binding_error_'):
        for case_id, (statement, state) in (
            ('cow_binding_error_update_missing_target', ('UPDATE business.orders SET missing_amount=0.00 WHERE user_id=1', '42703')),
            ('cow_binding_error_update_missing_key', ('UPDATE business.orders SET amount=0.00 WHERE missing_key=1', '42703')),
            ('cow_binding_error_delete_missing_key', ('DELETE FROM business.orders WHERE missing_key=1', '42703')),
            ('cow_binding_error_update_quoted_target', ('UPDATE business.orders SET "AMOUNT"=0.00 WHERE user_id=1', '42703')),
            ('cow_binding_error_update_quoted_key', ('UPDATE business.orders SET amount=0.00 WHERE "USER_ID"=1', '42703')),
            ('cow_binding_error_delete_quoted_key', ('DELETE FROM business.orders WHERE "USER_ID"=1', '42703')),
            ('cow_binding_error_update_hidden_table_name', ('UPDATE business.orders AS target SET amount=0.00 WHERE orders.user_id=1', '42P01')),
            ('cow_binding_error_delete_hidden_table_name', ('DELETE FROM business.orders AS target WHERE orders.user_id=1', '42P01')),
            ('cow_binding_error_update_alias_case_mismatch', ('UPDATE business.orders AS "Target" SET amount=0.00 WHERE target.user_id=999', '42P01')),
            ('cow_binding_error_delete_alias_case_mismatch', ('DELETE FROM business.orders AS "Target" WHERE target.user_id=999', '42P01')),
        ):
            if read_write_case not in (None, case_id):
                continue
            rows, errors, description, _ = client.query(statement)
            assert [error['C'] for error in errors] == [state], (statement, errors)
            assert not rows and description is None and client.tags == [], (
                statement, rows, description, client.tags,
            )
            assert location() == unchanged and oracle() == expected, statement
    if read_write_case is None or read_write_case.startswith('cow_typed_no_match_'):
        for operation, prefix, tag in (
            ('update', 'UPDATE business.orders SET amount=0.00', 'UPDATE 0'),
            ('delete', 'DELETE FROM business.orders', 'DELETE 0'),
        ):
            for kind in ('smallint', 'integer', 'bigint'):
                if read_write_case not in (None, f'cow_typed_no_match_{operation}_{kind}'):
                    continue
                key = '999::'+kind.upper()
                statement = f'{prefix} WHERE user_id={key}'
                rows, errors, description, _ = client.query(statement)
                assert not errors and rows == [] and description is None, (statement, rows, errors, description)
                assert client.tags == [tag] and location() == unchanged and oracle() == expected, statement
    if read_write_case is None or read_write_case.startswith('cow_identifier_no_match_'):
        for case_id, (statement, tag) in (
            ('cow_identifier_no_match_update_casefold', ('UPDATE business.orders SET AMOUNT=0.00 WHERE USER_ID=999', 'UPDATE 0')),
            ('cow_identifier_no_match_update_quoted', ('UPDATE business.orders SET "amount"=0.00 WHERE "user_id"=999', 'UPDATE 0')),
            ('cow_identifier_no_match_delete_casefold', ('DELETE FROM business.orders WHERE USER_ID=999', 'DELETE 0')),
            ('cow_identifier_no_match_delete_quoted', ('DELETE FROM business.orders WHERE "user_id"=999', 'DELETE 0')),
            ('cow_identifier_no_match_update_alias_casefold', ('UPDATE business.orders AS TARGET SET amount=0.00 WHERE target.user_id=999', 'UPDATE 0')),
            ('cow_identifier_no_match_delete_alias_casefold', ('DELETE FROM business.orders AS TARGET WHERE target.user_id=999', 'DELETE 0')),
            ('cow_identifier_no_match_update_quoted_alias', ('UPDATE business.orders AS "Target" SET amount=0.00 WHERE "Target".user_id=999', 'UPDATE 0')),
            ('cow_identifier_no_match_delete_quoted_alias', ('DELETE FROM business.orders AS "Target" WHERE "Target".user_id=999', 'DELETE 0')),
        ):
            if read_write_case not in (None, case_id):
                continue
            rows, errors, description, _ = client.query(statement)
            assert not errors and rows == [] and description is None, (statement, rows, errors, description)
            assert client.tags == [tag] and location() == unchanged and oracle() == expected, statement
    if read_write_case is None or read_write_case.startswith('cow_explicit_transaction_'):
        for mode, begin in (('default', 'BEGIN'), ('read_only', 'BEGIN READ ONLY')):
            for operation, statement in (
                ('update', 'UPDATE business.orders SET amount=1.00 WHERE user_id=1'),
                ('delete', 'DELETE FROM business.orders WHERE user_id=1'),
            ):
                if read_write_case not in (None, f'cow_explicit_transaction_{mode}_{operation}'):
                    continue
                query(begin)
                try:
                    failed(statement, '25006')
                    assert client.tags == [], (begin, statement, client.tags)
                finally:
                    query('ROLLBACK')
                assert location() == unchanged and oracle() == expected, (begin, statement)
    if read_write_case in (None, 'cow_permissions'):
        assert query('SELECT COUNT(*) FROM business.orders') == [[str(sum(expected.values()))]]
        reads_drained()
        query('CREATE ROLE basic_cow_writer; GRANT USAGE ON SCHEMA business TO basic_cow_writer')
        no_match_update = 'UPDATE business.orders SET amount=0.00 WHERE user_id=999'
        no_match_delete = 'DELETE FROM business.orders WHERE user_id=999'
        query('GRANT UPDATE (amount) ON business.orders TO basic_cow_writer')
        query('SET ROLE basic_cow_writer')
        try:
            failed(no_match_update, '42501')
        finally:
            query('RESET ROLE')
        query('GRANT SELECT (user_id) ON business.orders TO basic_cow_writer')
        query('SET ROLE basic_cow_writer')
        try:
            query(no_match_update)
            assert client.tags == ['UPDATE 0'], client.tags
            failed(no_match_delete, '42501')
        finally:
            query('RESET ROLE')
        query('GRANT DELETE ON business.orders TO basic_cow_writer')
        query('REVOKE UPDATE (amount) ON business.orders FROM basic_cow_writer')
        query('SET ROLE basic_cow_writer')
        try:
            failed(no_match_update, '42501')
            query(no_match_delete)
            assert client.tags == ['DELETE 0'], client.tags
        finally:
            query('RESET ROLE')
        assert location() == unchanged and oracle() == expected
        query('DROP OWNED BY basic_cow_writer; DROP ROLE basic_cow_writer')
    if read_write_case is not None:
        return


def check_basic_read_case(case, *, query, failed, location, first, faults):
    """Original normal-workflow assertions, with a fresh session per shared case."""
    insert = 'INSERT INTO business.orders SELECT user_id,amount FROM business.input'
    if case == 'insert_explain_admission':
        query('EXPLAIN ' + insert)
        assert location() == first
        failed('EXPLAIN ANALYZE ' + insert, '0A000')
    elif case == 'out_of_range_pruning':
        faults['scan_counts'] = []
        assert query('SELECT COUNT(*) FROM business.orders WHERE user_id = 999::bigint') == [['0']]
        scan_counts = faults.pop('scan_counts')
        assert scan_counts == [(True, 0)], ('Iceberg planned a file outside its BIGINT bounds', scan_counts)
    elif case == 'matching_key_read':
        assert query('SELECT COUNT(*) FROM business.orders WHERE user_id = 1::bigint') == [['1']]
    elif case == 'read_write_transaction_rejection':
        failed('BEGIN; ' + insert, '25006')
        query('ROLLBACK')
    else:
        raise ValueError(f'Unknown basic Iceberg read case: {case}')


RANGE_READ_SQL = ('SELECT a.user_id FROM business.orders a JOIN business.orders b '
                  'ON a.user_id=b.user_id ORDER BY a.user_id')


def range_read_rows(expected):
    counts = Counter()
    for (key, _), count in expected.items():
        if key is not None:
            counts[key] += count
    return [[str(key)] for key in sorted(counts) for _ in range(counts[key] ** 2)]


def _range_events(path):
    if not path.exists():
        return
    for line in path.read_text().splitlines():
        try:
            yield json.loads(line[line.index('{'):])
        except ValueError:
            continue  # Non-JSON diagnostics or an incomplete final log line.


def _release_range_request(endpoint, request_id, timeout):
    import grpc
    from grpc_transport import call, channel, message_class, method_descriptor

    request_type = message_class(method_descriptor('Cluster', 'ReleaseQuery').input_type)
    with channel(endpoint) as peer:
        try:
            reply = call(peer, 'Cluster', 'ReleaseQuery', request_type(request_id=request_id), timeout=timeout)
        except grpc.RpcError as error:
            if error.code() == grpc.StatusCode.RESOURCE_EXHAUSTED:
                return False  # Admission was busy. Retry only the same request.
            # A timed-out call may own cleanup, or PG may have won the race.
            # Stop issuing RPCs and require the matching release record.
            if error.code() == grpc.StatusCode.DEADLINE_EXCEEDED:
                return True
            if error.code() == grpc.StatusCode.INVALID_ARGUMENT and error.details() in (
                    'query cleanup already in progress', 'unknown query (released or expired)'):
                return True
            raise
    assert reply.state == 'released', reply
    return True


def _finish_cancelled_range(master_log, master_endpoint, query_id):
    # PG can exhaust its release attempts while the Workers are stopped. After
    # terminal cancellation the fixture can release the exact consumer handle.
    deadline = time.monotonic() + 40
    awaiting_receipt = False
    while True:
        records = [r for r in _range_events(master_log) if r.get('query_id') == query_id
                   and r.get('event') in ('planning_job_started', 'query_cancel_requested',
                                          'query_state', 'query_released')]
        requests = {r['request_id'] for r in records}
        assert len(requests) == 1, ('ambiguous Range request', query_id, requests)
        request_id, = requests
        events = {r['event'] for r in records}
        assert request_id and {'planning_job_started', 'query_cancel_requested'} <= events, records
        terminal = any(r['event'] == 'query_state' and r['state'] == 'cancelled' for r in records)
        if 'query_released' in events:
            assert terminal and all(r['state'] == 'cancelled' for r in records if r['event'] == 'query_released'), records
            return
        remaining = deadline - time.monotonic()
        assert remaining > 0, ('cancelled query retained', query_id, request_id, events)
        if terminal and not awaiting_receipt:
            awaiting_receipt = _release_range_request(master_endpoint, request_id, min(5, remaining))
        time.sleep(.1)


def check_read_fault_case(case, *, client, query, reads_drained, store, faults, expected, master_log=None,
                          workers=(), master_endpoint=None):
    """Original terminal read failure assertions; unknown cleanup retires the host."""
    import sqlite3
    if case in ('read_range_preparation_holds', 'read_range_end_response_loss', 'read_range_preparation_cancel', 'read_range_version_mismatch'):
        # Request a distributed full sort without the TopN shortcut. Require
        # an actual preparation event as well as one shared TM acquisition;
        # sorted rows alone cannot establish the preparation path.
        reads_drained()
        def transactions():
            with sqlite3.connect(store / 'catalog.db') as db:
                return {row[0]: row[1:] for row in db.execute(
                    "SELECT t.transaction_id,t.state,i.table_id,i.metadata "
                    "FROM ice_read_transactions t JOIN ice_read_identity i "
                    "ON i.catalog=t.catalog AND i.transaction_id=t.transaction_id "
                    "WHERE t.ns='default' AND t.name='orders'")}
        assert master_log is not None, 'Range evidence requires the real QueryService log'
        def event_ids(event, path=master_log):
            return {r['query_id'] for r in _range_events(path) if r.get('event') == event}
        def preparation_ids():
            return event_ids('planning_job_started')
        before_jobs = preparation_ids()
        before = transactions()
        previous_partitions = int(query('SHOW lemo.query_partitions')[0][0])
        sql = RANGE_READ_SQL
        cancelled = case == 'read_range_preparation_cancel'
        mismatched = case == 'read_range_version_mismatch'
        stopped = []
        query_pending = False
        try:
            query('SET lemo.query_partitions=3')
            if mismatched:
                faults['range_read_version_mismatch'] = True
            if case == 'read_range_end_response_loss':
                faults['drop_read_end'] = True
            if cancelled:
                import os
                import signal
                from test_pg_custom_scan import packet
                assert workers, 'cancellation requires real Worker processes'
                try:
                    for worker in workers:
                        assert worker.poll() is None, worker.returncode
                        os.kill(worker.pid, signal.SIGSTOP)
                        stopped.append(worker)
                    query_pending = True
                    client.socket.sendall(packet(b'Q', sql.encode() + b'\0'))
                    deadline = time.monotonic() + 10
                    while not preparation_ids() - before_jobs:
                        assert time.monotonic() < deadline, 'cancellation did not reach preparation execution'
                        time.sleep(.02)
                    scheduling_log = master_log.parent / 'master/logs/scheduling.log'
                    while not (event_ids('dispatch', scheduling_log) & (preparation_ids() - before_jobs)):
                        assert time.monotonic() < deadline, 'preparation did not reach actual dispatch'
                        time.sleep(.02)
                    acquired_inflight = {identity: value for identity, value in transactions().items()
                                         if identity not in before}
                    assert len(acquired_inflight) == 1 and next(iter(acquired_inflight.values()))[0] == 'active', acquired_inflight
                    client.cancel()
                    deadline = time.monotonic() + 10
                    while not (event_ids('query_cancel_requested') & (preparation_ids() - before_jobs)):
                        assert time.monotonic() < deadline, 'Master did not accept cancellation of the preparation Job'
                        time.sleep(.02)
                    held_after_cancel = {identity: value for identity, value in transactions().items()
                                         if identity not in before}
                    assert held_after_cancel == acquired_inflight, (
                        'cancellation released a read before the stopped Worker confirmed exit', held_after_cancel)
                finally:
                    for worker in stopped:
                        if worker.poll() is None:
                            os.kill(worker.pid, signal.SIGCONT)
                rows, errors, _, _ = client.read_until(b'Z')
                query_pending = False
                assert not rows and errors and errors[0]['C'] == '57014', (rows, errors)
            elif mismatched:
                rows, errors, _, _ = client.query(sql)
                assert not rows and errors and not faults['range_read_version_mismatch'], (rows, errors)
                assert errors[0]['C'] == 'XX000' and 'metadata read differs' in errors[0]['M'], errors
                assert not preparation_ids() - before_jobs, 'mismatched preparation dispatched a Job'
            else:
                rows = query(sql)
        finally:
            faults.pop('range_read_version_mismatch', None)
            if query_pending:
                # A timeout before ReadyForQuery retires this session. Never
                # issue a SET on a connection that still owns an active query.
                try:
                    client.cancel()
                except Exception:
                    pass
                # The fixture owns closing the failed connection.
            else:
                query(f'SET lemo.query_partitions={previous_partitions}')
        if not cancelled and not mismatched:
            assert rows == range_read_rows(expected), rows
        reads_drained()
        deadline = time.monotonic() + 10
        while not mismatched and not preparation_ids() - before_jobs:
            assert time.monotonic() < deadline, 'ordered read did not execute a real preparation Job'
            time.sleep(.02)
        acquired = {identity: value for identity, value in transactions().items() if identity not in before}
        assert len(acquired) == 1, ('expected one shared Range read', acquired)
        if cancelled or mismatched:
            assert any(value[0] == 'aborted' for value in acquired.values()), acquired
            assert query('SELECT 1') == [['1']], 'cancelled session was not reusable'
        else:
            assert all(value[0] == 'committed' for value in acquired.values()), acquired
        if case == 'read_range_end_response_loss':
            assert not faults['drop_read_end'], 'read end response loss was not reached'
        if cancelled:
            assert acquired.keys() == acquired_inflight.keys(), acquired
            cancelled_ids = event_ids('query_cancel_requested') & (preparation_ids() - before_jobs)
            assert len(cancelled_ids) == 1, cancelled_ids
            assert master_endpoint, 'Range cancellation requires the fixture Master'
            _finish_cancelled_range(master_log, master_endpoint, cancelled_ids.pop())
    elif case == 'read_execution_abort':
        reads_drained()
        with sqlite3.connect(store / 'catalog.db') as db:
            aborted_before = db.execute("SELECT count(*) FROM ice_read_transactions WHERE state='aborted'").fetchone()[0]
        _, errors, _, _ = client.query("SELECT user_id + 9223372036854775807 FROM business.orders")
        assert errors, 'source-dependent integer overflow unexpectedly succeeded'
        reads_drained()
        with sqlite3.connect(store / 'catalog.db') as db:
            assert db.execute("SELECT count(*) FROM ice_read_transactions WHERE state='aborted'").fetchone()[0] > aborted_before, 'failed source execution did not abort its acquired read'
    elif case == 'read_begin_response_loss':
        faults['drop_read_begin'] = True
        rows, errors, _, _ = client.query('SELECT COUNT(*) FROM business.orders')
        assert errors and not rows and not faults['drop_read_begin'], 'lost acquisition did not fail planning'
        reads_drained()
    elif case == 'read_end_response_loss':
        faults['drop_read_end'] = True
        assert query('SELECT COUNT(*) FROM business.orders') == [[str(sum(expected.values()))]]
        reads_drained()
        assert not faults['drop_read_end'], 'read end response loss not injected'
    else:
        raise ValueError(f'Unknown Iceberg read fault case: {case}')
