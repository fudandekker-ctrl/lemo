"""Native PG aggregate execution scenarios."""
from collections import Counter
from datetime import datetime
from decimal import Decimal
import struct
from test_pg_custom_scan import packet

def run_aggregate_execution(*, assert_composition, client, db, distributed_explain, file, literal, native_expected, native_files, native_stats, query):
    distinct_with_sum = (
        'SELECT count(DISTINCT user_id),CAST(sum(amount) AS NUMERIC(38,4)) FROM business.native_values'
    )
    for predicate in ('', ' WHERE user_id IS NULL', ' WHERE user_id < -1000000'):
        sql = distinct_with_sum + predicate
        assert Counter(map(tuple, query(sql))) == native_expected(sql), sql

    print('PASS single DISTINCT with ordinary SUM: duplicate keys, NULL keys and empty input', flush=True)

    # Five non-null values sum to 0.13, so these inputs distinguish native
    # DECIMAL AVG from division after casting the DECIMAL SUM to DOUBLE.
    decimal_input = 'CAST(CASE WHEN amount=10 THEN 0.13 WHEN amount IS NOT NULL THEN 0 END AS NUMERIC(12,2))'
    decimal_source = ' FROM business.native_values'
    decimal_avg = f'CAST(avg({decimal_input}) AS DOUBLE PRECISION)'
    group_key = 'amount IS NULL'
    def decoded(row):
        return tuple(None if value is None else Decimal(value) for value in row)

    for selection, suffix in (
        (decimal_avg, ''),
        (decimal_avg, ' WHERE user_id < -1000000'),
        (decimal_avg, ' WHERE amount IS NULL'),
        (decimal_avg, f' GROUP BY {group_key}'),
        (f'{decimal_avg},count({decimal_input})', f' GROUP BY {group_key}'),
        (f'{decimal_avg},sum({decimal_input})', f' GROUP BY {group_key}'),
        (f'CAST(avg(DISTINCT {decimal_input}) AS DOUBLE PRECISION)', ''),
        (f'CAST(avg({decimal_input}) FILTER (WHERE amount > 0) AS DOUBLE PRECISION)', ''),
    ):
        sql = 'SELECT ' + selection + decimal_source + suffix
        # FLOAT8 text can omit a trailing .0. Compare decoded values exactly.
        actual = Counter(map(decoded, query(sql)))
        expected = Counter({decoded(row): count for row, count in native_expected(sql).items()})
        assert actual == expected, (sql, actual - expected, expected - actual)
    print('PASS decimal AVG matches DuckDB with and without aggregate reuse', flush=True)

    single_overflow='SELECT CAST(sum(o.amount) AS SMALLINT) FROM business.orders o'
    single_before=native_stats()
    _,errors,_,_=client.query(single_overflow)
    assert errors and native_stats()['portal_starts']==single_before['portal_starts']+1,errors
    assert query('SELECT count(*) FROM business.orders')==[['1000']]

    aggregate_from=' FROM business.orders l JOIN business.orders r ON l.user_id=r.user_id'
    aggregate_cases=[
        'SELECT count(*),count(l.amount),min(l.amount),max(r.amount),CAST(sum(l.amount) AS NUMERIC(38,0)),CAST(avg(l.amount) AS DOUBLE PRECISION)'+aggregate_from,
        'SELECT l.amount,count(*),count(r.amount),CAST(sum(r.amount) AS NUMERIC(38,0)),CAST(avg(r.amount) AS NUMERIC(18,2))'+aggregate_from+' GROUP BY l.amount HAVING count(*)>0',
        'SELECT l.amount,r.amount,count(*)'+aggregate_from+' GROUP BY l.amount,r.amount HAVING count(*)>=1',
        'SELECT count(*)'+aggregate_from+' GROUP BY l.amount',
        'SELECT CASE WHEN l.user_id<500 THEN NULL::BIGINT ELSE 1::BIGINT END AS g,count(*),CAST(sum(r.amount) AS NUMERIC(38,0))'+aggregate_from+' GROUP BY CASE WHEN l.user_id<500 THEN NULL::BIGINT ELSE 1::BIGINT END HAVING count(*)>1',
        'SELECT CASE WHEN l.user_id<500 THEN 0::BIGINT ELSE 1::BIGINT END AS g,l.amount IS NULL AS missing,count(*)'+aggregate_from+' GROUP BY CASE WHEN l.user_id<500 THEN 0::BIGINT ELSE 1::BIGINT END,l.amount IS NULL HAVING count(*)>10',
        'SELECT l.amount,count(*)'+aggregate_from+' GROUP BY l.amount HAVING count(*)>10000',

        'SELECT count(*),count(l.amount),CAST(sum(l.amount) AS NUMERIC(38,0)),min(l.amount),max(l.amount),CAST(avg(l.amount) AS DOUBLE PRECISION)'+aggregate_from+' WHERE false',
        'SELECT l.amount,count(*)'+aggregate_from+' WHERE false GROUP BY l.amount',
        'SELECT count(*)'+aggregate_from+' HAVING count(*)>10000',
        'SELECT count(*),count(l.amount),min(l.amount),max(l.amount),CAST(sum(l.amount) AS NUMERIC(38,0)),CAST(avg(l.amount) AS DOUBLE PRECISION)'+aggregate_from+' WHERE l.amount IS NULL',
        'SELECT count(*)'+aggregate_from,
        'SELECT l.amount,count(*)'+aggregate_from+' GROUP BY l.amount HAVING min(l.user_id)<20',
    ]
    for aggregate_sql in aggregate_cases:
        assert Counter(map(tuple,query(aggregate_sql)))==native_expected(aggregate_sql),aggregate_sql
    reuse_sql='SELECT l.user_id,count(*)'+aggregate_from+' GROUP BY l.user_id HAVING count(*)>0'
    distributed_explain(reuse_sql,join_strategy='shuffle')
    for body,strategy in [(aggregate_cases[1],'Hash Exchange / final state merge'),(aggregate_cases[0],'Gather / final state merge')]:
        distributed_explain(body,join_strategy='shuffle')
    distributed_explain(aggregate_cases[7])
    aggregate_wire=query('SELECT lemo_compile('+literal(aggregate_cases[0])+')')[0][0]
    aggregate_shape=assert_composition(aggregate_wire)
    assert any(line.startswith('block ') and line.split()[5]=='1' for line in aggregate_shape) and any(line.startswith('aggregates ') and int(line.split()[1])>0 for line in aggregate_shape),aggregate_shape
    for extended_join_aggregate in ['SELECT count(DISTINCT l.amount)'+aggregate_from,
                                     'SELECT count(*) FILTER (WHERE l.amount>0)'+aggregate_from]:
        assert Counter(map(tuple,query(extended_join_aggregate)))==native_expected(extended_join_aggregate),extended_join_aggregate
    native_grouping_join='SELECT l.amount,count(*)'+aggregate_from+' GROUP BY ROLLUP(l.amount)'
    assert Counter(map(tuple,query(native_grouping_join)))==native_expected(native_grouping_join),native_grouping_join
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
    query('PREPARE native_aggregate_parameter(bigint) AS SELECT count(*),CAST(sum(l.amount) AS NUMERIC(38,0))'+aggregate_from+' WHERE l.amount>$1 HAVING count(*)>$1')
    for value in [0,998,None,2]:
        sql_value='NULL' if value is None else str(value)
        expected_aggregate=native_expected('SELECT count(*),CAST(sum(l.amount) AS NUMERIC(38,0))'+aggregate_from+' WHERE l.amount>$1 HAVING count(*)>$1',[value])
        assert Counter(map(tuple,query('EXECUTE native_aggregate_parameter('+sql_value+')')))==expected_aggregate
    grouped_parameter='SELECT CASE WHEN l.user_id<$1 THEN NULL::BIGINT ELSE 1::BIGINT END AS g,count(*)'+aggregate_from+' GROUP BY CASE WHEN l.user_id<$1 THEN NULL::BIGINT ELSE 1::BIGINT END'
    query('SET plan_cache_mode=force_generic_plan; PREPARE native_group_parameter(bigint) AS '+grouped_parameter)
    for value in [None,500,0,1000]:
        argument='NULL' if value is None else str(value)
        assert Counter(map(tuple,query('EXECUTE native_group_parameter('+argument+')')))==native_expected(grouped_parameter,[value])
    assert Counter(map(tuple,query('EXECUTE native_group_parameter(500)')))==native_expected(grouped_parameter,[500])
    query('SET plan_cache_mode=auto')
    overflow_sql='SELECT CAST(sum(l.amount) AS SMALLINT)'+aggregate_from
    overflow_before=native_stats()
    _,overflow_errors,_,_=client.query(overflow_sql);assert overflow_errors,overflow_sql
    assert native_stats()['portal_starts']==overflow_before['portal_starts']+1
    assert query('SELECT count(*)'+aggregate_from)==[['1000']]
    for relation in ['native_values','native_empty']:
        extra='SELECT r.amount,count(*),count(l.amount),CAST(sum(l.amount) AS NUMERIC(38,0)),CAST(avg(l.amount) AS NUMERIC(18,2)) FROM business.orders l JOIN business.'+relation+' r ON l.user_id=r.user_id GROUP BY r.amount'
        expected_rows=db.execute(extra.replace('business.orders',"read_parquet("+literal(file)+")").replace('business.'+relation,"read_parquet("+literal(native_files[relation])+")")).fetchall()
        assert Counter(map(tuple,query(extra)))==Counter(tuple(None if value is None else str(value) for value in row) for row in expected_rows),extra
    print('PASS native grouped Hash Exchange and global Gather: groups, HAVING, NULL, empty and parameter rebinding',flush=True)
