"""Native PG aggregate execution scenarios."""
from collections import Counter
from datetime import datetime
from decimal import Decimal
import struct
from test_pg_custom_scan import packet

def run_aggregate_execution(*, assert_composition, client, db, distributed_explain, file, literal, native_expected, native_files, native_stats, query, subcase=None):
    def check_distinct_with_sum():
        distinct_with_sum = (
            'SELECT count(DISTINCT user_id),CAST(sum(amount) AS NUMERIC(38,4)) FROM business.native_values'
        )
        for case_id, predicate in (
            ('distinct_with_sum_all', ''),
            ('distinct_with_sum_null_key', ' WHERE user_id IS NULL'),
            ('distinct_with_sum_empty', ' WHERE user_id < -1000000'),
        ):
            if subcase not in (None, 'distinct_with_sum', case_id):
                continue
            sql = distinct_with_sum + predicate
            assert Counter(map(tuple, query(sql))) == native_expected(sql), sql

        print('PASS single DISTINCT with ordinary SUM: duplicate keys, NULL keys and empty input', flush=True)

    def check_decimal_average_reuse():
        decimal_input = 'CAST(CASE WHEN amount=10 THEN 0.13 WHEN amount IS NOT NULL THEN 0 END AS NUMERIC(12,2))'
        decimal_source = ' FROM business.native_values'
        decimal_avg = f'CAST(avg({decimal_input}) AS DOUBLE PRECISION)'
        group_key = 'amount IS NULL'
        def decoded(row):
            return tuple(None if value is None else Decimal(value) for value in row)

        for case_id, (selection, suffix) in (
            ('decimal_average', (decimal_avg, '')),
            ('decimal_average_empty', (decimal_avg, ' WHERE user_id < -1000000')),
            ('decimal_average_null', (decimal_avg, ' WHERE amount IS NULL')),
            ('decimal_average_grouped', (decimal_avg, f' GROUP BY {group_key}')),
            ('decimal_average_count_reuse', (f'{decimal_avg},count({decimal_input})', f' GROUP BY {group_key}')),
            ('decimal_average_sum_reuse', (f'{decimal_avg},sum({decimal_input})', f' GROUP BY {group_key}')),
            ('decimal_average_distinct', (f'CAST(avg(DISTINCT {decimal_input}) AS DOUBLE PRECISION)', '')),
            ('decimal_average_filter', (f'CAST(avg({decimal_input}) FILTER (WHERE amount > 0) AS DOUBLE PRECISION)', '')),
        ):
            if subcase not in (None, 'decimal_average_reuse', case_id):
                continue
            sql = 'SELECT ' + selection + decimal_source + suffix
            # FLOAT8 text can omit a trailing .0. Compare decoded values exactly.
            actual = Counter(map(decoded, query(sql)))
            expected = Counter({decoded(row): count for row, count in native_expected(sql).items()})
            assert actual == expected, (sql, actual - expected, expected - actual)
        print('PASS decimal AVG matches DuckDB with and without aggregate reuse', flush=True)

    def check_aggregate_overflow_cleanup():
        single_overflow='SELECT CAST(sum(o.amount) AS SMALLINT) FROM business.orders o'
        single_before=native_stats()
        _,errors,_,_=client.query(single_overflow)
        assert errors and native_stats()['portal_starts']==single_before['portal_starts']+1,errors
        assert query('SELECT count(*) FROM business.orders')==[['1000']]

    def check_aggregate_join_plans():
        aggregate_from=' FROM business.orders l JOIN business.orders r ON l.user_id=r.user_id'
        aggregate_cases = (
            ('joined_global_merge', 'SELECT count(*),count(l.amount),min(l.amount),max(r.amount),CAST(sum(l.amount) AS NUMERIC(38,0)),CAST(avg(l.amount) AS DOUBLE PRECISION)'+aggregate_from),
            ('joined_grouped_merge', 'SELECT l.amount,count(*),count(r.amount),CAST(sum(r.amount) AS NUMERIC(38,0)),CAST(avg(r.amount) AS NUMERIC(18,2))'+aggregate_from+' GROUP BY l.amount HAVING count(*)>0'),
            ('joined_two_group_keys', 'SELECT l.amount,r.amount,count(*)'+aggregate_from+' GROUP BY l.amount,r.amount HAVING count(*)>=1'),
            ('joined_count_by_amount', 'SELECT count(*)'+aggregate_from+' GROUP BY l.amount'),
            ('joined_nullable_group', 'SELECT CASE WHEN l.user_id<500 THEN NULL::BIGINT ELSE 1::BIGINT END AS g,count(*),CAST(sum(r.amount) AS NUMERIC(38,0))'+aggregate_from+' GROUP BY CASE WHEN l.user_id<500 THEN NULL::BIGINT ELSE 1::BIGINT END HAVING count(*)>1'),
            ('joined_boolean_group', 'SELECT CASE WHEN l.user_id<500 THEN 0::BIGINT ELSE 1::BIGINT END AS g,l.amount IS NULL AS missing,count(*)'+aggregate_from+' GROUP BY CASE WHEN l.user_id<500 THEN 0::BIGINT ELSE 1::BIGINT END,l.amount IS NULL HAVING count(*)>10'),
            ('joined_having_empty', 'SELECT l.amount,count(*)'+aggregate_from+' GROUP BY l.amount HAVING count(*)>10000'),
            ('joined_global_empty', 'SELECT count(*),count(l.amount),CAST(sum(l.amount) AS NUMERIC(38,0)),min(l.amount),max(l.amount),CAST(avg(l.amount) AS DOUBLE PRECISION)'+aggregate_from+' WHERE false'),
            ('joined_grouped_empty', 'SELECT l.amount,count(*)'+aggregate_from+' WHERE false GROUP BY l.amount'),
            ('joined_global_having', 'SELECT count(*)'+aggregate_from+' HAVING count(*)>10000'),
            ('joined_null_amount', 'SELECT count(*),count(l.amount),min(l.amount),max(l.amount),CAST(sum(l.amount) AS NUMERIC(38,0)),CAST(avg(l.amount) AS DOUBLE PRECISION)'+aggregate_from+' WHERE l.amount IS NULL'),
            ('joined_global_count', 'SELECT count(*)'+aggregate_from),
            ('joined_grouped_min_having', 'SELECT l.amount,count(*)'+aggregate_from+' GROUP BY l.amount HAVING min(l.user_id)<20'),
        )
        for case_id, sql in aggregate_cases:
            if subcase not in (None, 'aggregate_join_plans', case_id):
                continue
            assert Counter(map(tuple,query(sql)))==native_expected(sql),sql
            if case_id in ('joined_global_merge', 'joined_grouped_merge'):
                distributed_explain(sql, join_strategy='shuffle')
            if case_id == 'joined_global_empty':
                distributed_explain(sql)
            if case_id == 'joined_global_merge':
                aggregate_shape=assert_composition(query('SELECT lemo_compile('+literal(sql)+')')[0][0])
                assert any(line.startswith('block ') and line.split()[5]=='1' for line in aggregate_shape) and any(line.startswith('aggregates ') and int(line.split()[1])>0 for line in aggregate_shape),aggregate_shape
        if subcase in (None, 'aggregate_join_plans', 'joined_grouping_reuses_partition'):
            reuse_sql='SELECT l.user_id,count(*)'+aggregate_from+' GROUP BY l.user_id HAVING count(*)>0'
            distributed_explain(reuse_sql,join_strategy='shuffle')
        for case_id, sql in (
            ('joined_distinct_count', 'SELECT count(DISTINCT l.amount)'+aggregate_from),
            ('joined_filtered_count', 'SELECT count(*) FILTER (WHERE l.amount>0)'+aggregate_from),
            ('joined_rollup', 'SELECT l.amount,count(*)'+aggregate_from+' GROUP BY ROLLUP(l.amount)'),
        ):
            if subcase in (None, 'aggregate_join_plans', case_id):
                assert Counter(map(tuple,query(sql)))==native_expected(sql),sql

    def check_native_sum_type_and_narrowing():
        aggregate_from=' FROM business.orders l JOIN business.orders r ON l.user_id=r.user_id'
        native_plain_sum='SELECT sum(l.amount)'+aggregate_from
        sum_rows,sum_errors,sum_desc,_=client.query(native_plain_sum)
        assert not sum_errors and Counter(map(tuple,sum_rows))==native_expected(native_plain_sum),(sum_rows,sum_errors)
        at=sum_desc.index(b'\0',2)+1
        assert struct.unpack_from('!I',sum_desc,at+6)[0]==1700 and struct.unpack_from('!i',sum_desc,at+12)[0]==(38<<16)+4,sum_desc
        for input_type in ('SMALLINT', 'INTEGER', 'BIGINT'):
            amount = f'CAST(l.user_id AS {input_type})'
            native_sum = f'sum({amount})'
            queries = [
                f'SELECT {native_sum}' + aggregate_from + f' HAVING {native_sum}>0',
                f'SELECT {native_sum} + 1' + aggregate_from,
                f'SELECT {native_sum} OVER (PARTITION BY l.user_id)' + aggregate_from,
            ]
            for sql in queries:
                rows, errors, desc, _ = client.query(sql)
                assert not errors and Counter(map(tuple, rows)) == native_expected(sql), (sql, errors)
                at = desc.index(b'\0', 2) + 1
                assert struct.unpack_from('!I', desc, at+6)[0] == 1700, (sql, desc)
                assert struct.unpack_from('!i', desc, at+12)[0] == (38<<16)+4, (sql, desc)

    def check_direct_bigint_to_text_binding():
        text_parameter = 'SELECT CAST($1 AS TEXT) AS value FROM business.orders WHERE user_id=1'
        statement = b'bigint_text_describe'
        client.socket.sendall(packet(b'P', statement + b'\0' + text_parameter.encode() + b'\0' + struct.pack('!HI', 1, 20))
                              + packet(b'D', b'S' + statement + b'\0') + packet(b'S'))
        rows, errors, statement_desc, _ = client.read_until(b'Z')
        assert not errors and not rows and statement_desc, (rows, errors)
        client.socket.sendall(packet(b'C', b'S' + statement + b'\0') + packet(b'S'))
        client.read_until(b'Z')
        query('PREPARE native_bigint_to_text(BIGINT) AS ' + text_parameter)
        for value in [-(1 << 63), -123, 0, (1 << 63) - 1, None]:
            argument = 'NULL' if value is None else str(value)
            rows, errors, desc, _ = client.query('EXECUTE native_bigint_to_text(' + argument + ')')
            assert not errors and desc, (argument, errors)
            assert Counter(map(tuple, rows)) == native_expected(text_parameter, [value]), (argument, rows)
            for description in (statement_desc, desc):
                at = description.index(b'\0', 2) + 1
                assert struct.unpack_from('!I', description, at+6)[0] == 25 and struct.unpack_from('!i', description, at+12)[0] == -1, description
        query('DEALLOCATE native_bigint_to_text')
        for widened in ['(user_id::BIGINT / 2::BIGINT)', 'sum(user_id::INTEGER)']:
            _, errors, desc, _ = client.query(
                f'PREPARE native_widened_to_text AS SELECT {widened}::TEXT FROM business.orders')
            assert errors and not desc and 'requires a BIGINT source after binding' in errors[0]['M'], (widened, errors)
        _, errors, desc, _ = client.query(
            'SELECT t.v FROM (VALUES ((3::BIGINT / 2::BIGINT)::TEXT)) t(v) '
            'CROSS JOIN business.orders o WHERE o.user_id=1')
        assert errors and not desc and 'requires a BIGINT source after binding' in errors[0]['M'], errors

    def check_real_and_double_aggregate_types():
        for expression, functions, oids in [
            ("(user_id % 8)::REAL", ("sum", "avg"), (701, 701)),
            ("(user_id % 8)::DOUBLE PRECISION", ("sum", "avg"), (701, 701)),
            ("(user_id % 8)::DECIMAL(18,4)", ("sum", "avg"), (1700, 701)),
            ("(user_id % 16)::BIGINT::TEXT", ("min", "max"), (25, 25)),
            ("CASE WHEN user_id % 8 < 4 THEN DATE '2024-02-29' ELSE DATE '2024-03-01' END", ("min", "max"), (1082, 1082)),
            ("CASE WHEN user_id % 8 < 4 THEN TIME '12:00:00.000001' ELSE TIME '12:00:00.000002' END", ("min", "max"), (1083, 1083)),
            ("CASE WHEN user_id % 8 < 4 THEN TIMESTAMP '2024-02-29 00:00:00.000001' ELSE TIMESTAMP '2024-03-01 00:00:00.000002' END", ("min", "max"), (1114, 1114)),
            ("CASE WHEN user_id % 8 < 4 THEN TIMESTAMPTZ '2024-02-29 00:00:00.000001+08:00' ELSE TIMESTAMPTZ '2024-03-01 00:00:00.000002+08:00' END", ("min", "max"), (1184, 1184)),
        ]:
            first, second = functions
            sql = (f'SELECT a.lo,a.hi FROM (SELECT k,{first}(v) AS lo,{second}(v) AS hi '
                   f'FROM (SELECT user_id % 3 AS k,{expression} AS v FROM business.orders) t GROUP BY k) a '
                   'JOIN business.orders r ON a.k=r.user_id')
            rows, errors, desc, _ = client.query(sql)
            assert not errors and desc, (sql, errors)
            actual = []
            position = 2
            for oid in oids:
                position = desc.index(b'\0', position) + 1
                actual.append(struct.unpack_from('!I', desc, position + 6)[0])
                if oid == 1700:
                    assert struct.unpack_from('!i', desc, position + 12)[0] == ((38 << 16) | 4) + 4, (sql, desc)
                position += 18
            assert tuple(actual) == oids, (sql, actual)
            if oids[0] == 1184:
                # Compare instants without the DuckDB Python client's optional pytz conversion.
                oracle_sql = sql.replace('business.orders', 'read_parquet(' + literal(file) + ')')
                expected = db.execute('SELECT lo::VARCHAR,hi::VARCHAR FROM (' + oracle_sql + ') q').fetchall()
                normalize = lambda row: tuple(datetime.fromisoformat(value) for value in row)
                assert Counter(map(normalize, rows)) == Counter(map(normalize, expected)), sql
            elif first == "sum":
                expected = native_expected(sql)
                normalize = lambda row: tuple(Decimal(value) for value in row)
                assert Counter(map(normalize, rows)) == Counter(map(normalize, expected.elements())), (sql, rows, expected)
            else:
                assert Counter(map(tuple, rows)) == native_expected(sql), (sql, rows)
            physical = distributed_explain(sql)
            if expression.endswith("::BIGINT::TEXT"):
                # Explicitly select broadcast to verify a parallel keyed aggregate
                # stream alongside the replicated build.
                physical = distributed_explain(sql, join_strategy='broadcast-right')
                stages = {stage.splitlines()[0].split()[0]: stage for stage in physical.split("\nstage ")[1:]}
                result_stage = next(line.split()[1] for line in physical.splitlines() if line.startswith("result_stage "))
                consumers = stages[result_stage].splitlines()
                assert any(line.startswith("task_count ") and int(line.split()[1]) > 1 for line in consumers), physical
                assert any(line.startswith("input_summary ") and " kind 2 " in line for line in consumers), physical
                assert any(line.startswith("input_summary ") and " kind 3 " in line for line in consumers), physical

    def check_prepared_aggregate():
        aggregate_from=' FROM business.orders l JOIN business.orders r ON l.user_id=r.user_id'
        query('PREPARE native_aggregate_parameter(bigint) AS SELECT count(*),CAST(sum(l.amount) AS NUMERIC(38,0))'+aggregate_from+' WHERE l.amount>$1 HAVING count(*)>$1')
        for value in [0,998,None,2]:
            sql_value='NULL' if value is None else str(value)
            expected_aggregate=native_expected('SELECT count(*),CAST(sum(l.amount) AS NUMERIC(38,0))'+aggregate_from+' WHERE l.amount>$1 HAVING count(*)>$1',[value])
            assert Counter(map(tuple,query('EXECUTE native_aggregate_parameter('+sql_value+')')))==expected_aggregate

    def check_prepared_grouped_nulls():
        aggregate_from=' FROM business.orders l JOIN business.orders r ON l.user_id=r.user_id'
        grouped_parameter='SELECT CASE WHEN l.user_id<$1 THEN NULL::BIGINT ELSE 1::BIGINT END AS g,count(*)'+aggregate_from+' GROUP BY CASE WHEN l.user_id<$1 THEN NULL::BIGINT ELSE 1::BIGINT END'
        query('SET plan_cache_mode=force_generic_plan; PREPARE native_group_parameter(bigint) AS '+grouped_parameter)
        for value in [None,500,0,1000]:
            argument='NULL' if value is None else str(value)
            assert Counter(map(tuple,query('EXECUTE native_group_parameter('+argument+')')))==native_expected(grouped_parameter,[value])
        assert Counter(map(tuple,query('EXECUTE native_group_parameter(500)')))==native_expected(grouped_parameter,[500])
        query('SET plan_cache_mode=auto')

    def check_joined_aggregate_overflow_and_recovery():
        aggregate_from=' FROM business.orders l JOIN business.orders r ON l.user_id=r.user_id'
        overflow_sql='SELECT CAST(sum(l.amount) AS SMALLINT)'+aggregate_from
        overflow_before=native_stats()
        _,overflow_errors,_,_=client.query(overflow_sql);assert overflow_errors,overflow_sql
        assert native_stats()['portal_starts']==overflow_before['portal_starts']+1
        assert query('SELECT count(*)'+aggregate_from)==[['1000']]

    def check_empty_and_nullable_source_aggregates():
        for case_id, relation in (
            ('joined_nullable_source', 'native_values'),
            ('joined_empty_source', 'native_empty'),
        ):
            if subcase not in (None, 'empty_and_nullable_source_aggregates', case_id):
                continue
            extra='SELECT r.amount,count(*),count(l.amount),CAST(sum(l.amount) AS NUMERIC(38,0)),CAST(avg(l.amount) AS NUMERIC(18,2)) FROM business.orders l JOIN business.'+relation+' r ON l.user_id=r.user_id GROUP BY r.amount'
            expected_rows=db.execute(extra.replace('business.orders',"read_parquet("+literal(file)+")").replace('business.'+relation,"read_parquet("+literal(native_files[relation])+")")).fetchall()
            assert Counter(map(tuple,query(extra)))==Counter(tuple(None if value is None else str(value) for value in row) for row in expected_rows),extra

    checks = {
        'distinct_with_sum': check_distinct_with_sum,
        'decimal_average_reuse': check_decimal_average_reuse,
        'aggregate_overflow_cleanup': check_aggregate_overflow_cleanup,
        'aggregate_join_plans': check_aggregate_join_plans,
        'native_sum_type_and_narrowing': check_native_sum_type_and_narrowing,
        'direct_bigint_to_text_binding': check_direct_bigint_to_text_binding,
        'real_and_double_aggregate_types': check_real_and_double_aggregate_types,
        'prepared_aggregate': check_prepared_aggregate,
        'prepared_grouped_nulls': check_prepared_grouped_nulls,
        'joined_aggregate_overflow_and_recovery': check_joined_aggregate_overflow_and_recovery,
        'empty_and_nullable_source_aggregates': check_empty_and_nullable_source_aggregates,
    }
    individual_cases = {
        'distinct_with_sum_all': check_distinct_with_sum,
        'distinct_with_sum_null_key': check_distinct_with_sum,
        'distinct_with_sum_empty': check_distinct_with_sum,
        'decimal_average': check_decimal_average_reuse,
        'decimal_average_empty': check_decimal_average_reuse,
        'decimal_average_null': check_decimal_average_reuse,
        'decimal_average_grouped': check_decimal_average_reuse,
        'decimal_average_count_reuse': check_decimal_average_reuse,
        'decimal_average_sum_reuse': check_decimal_average_reuse,
        'decimal_average_distinct': check_decimal_average_reuse,
        'decimal_average_filter': check_decimal_average_reuse,
        'joined_global_merge': check_aggregate_join_plans,
        'joined_grouped_merge': check_aggregate_join_plans,
        'joined_two_group_keys': check_aggregate_join_plans,
        'joined_count_by_amount': check_aggregate_join_plans,
        'joined_nullable_group': check_aggregate_join_plans,
        'joined_boolean_group': check_aggregate_join_plans,
        'joined_having_empty': check_aggregate_join_plans,
        'joined_global_empty': check_aggregate_join_plans,
        'joined_grouped_empty': check_aggregate_join_plans,
        'joined_global_having': check_aggregate_join_plans,
        'joined_null_amount': check_aggregate_join_plans,
        'joined_global_count': check_aggregate_join_plans,
        'joined_grouped_min_having': check_aggregate_join_plans,
        'joined_grouping_reuses_partition': check_aggregate_join_plans,
        'joined_distinct_count': check_aggregate_join_plans,
        'joined_filtered_count': check_aggregate_join_plans,
        'joined_rollup': check_aggregate_join_plans,
        'joined_nullable_source': check_empty_and_nullable_source_aggregates,
        'joined_empty_source': check_empty_and_nullable_source_aggregates,
    }
    if subcase is not None:
        (checks | individual_cases)[subcase]()
        return
    for check in checks.values():
        check()
