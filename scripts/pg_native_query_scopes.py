"""Native PG scopes scenarios, independent of other scenario sessions."""
from collections import Counter
from decimal import Decimal
import duckdb

def run_scopes(*, assert_composition, client, distributed_explain, failed, literal, native_expected, native_ordered_expected, numeric_bag, query):
    # Native query scopes retain bag, dedup and local ordering boundaries.
    composition_cases=[
        'SELECT d.user_id FROM (SELECT user_id,abs(user_id-9223372036854775807::BIGINT-2::BIGINT) AS unused_failure FROM business.native_values) d',
        'SELECT d.user_id,d.safe_value FROM (SELECT user_id,abs(user_id-9223372036854775807::BIGINT-2::BIGINT) AS safe_value FROM business.native_values) d WHERE d.user_id>1',
        'SELECT d.x,d.y FROM (SELECT user_id AS x,amount AS y FROM business.native_values WHERE amount>0 OR amount IS NULL) d WHERE d.x<10 OR d.x IS NULL',
        'SELECT d.x,d.n,o.amount FROM (SELECT user_id AS x,count(*) AS n FROM business.native_values GROUP BY user_id HAVING count(*)>1) d LEFT JOIN business.orders o ON d.x=o.user_id',
        'SELECT d.user_id,o.amount FROM (SELECT user_id FROM business.native_values ORDER BY user_id NULLS LAST LIMIT 4 OFFSET 1) d JOIN business.orders o ON d.user_id=o.user_id',
        'SELECT DISTINCT user_id FROM business.native_values',
        'SELECT DISTINCT user_id,amount FROM business.native_values',
        'SELECT DISTINCT a.user_id,b.amount FROM business.native_values a LEFT JOIN business.orders b ON a.user_id=b.user_id',
        'SELECT DISTINCT d.user_id FROM (SELECT user_id FROM business.native_values ORDER BY user_id NULLS LAST LIMIT 5 OFFSET 1) d',
        'SELECT user_id AS x FROM business.native_values UNION ALL SELECT user_id AS y FROM business.native_values',
        'SELECT user_id FROM business.native_values UNION ALL SELECT NULL::BIGINT',
        'SELECT user_id FROM business.native_values UNION SELECT 1::BIGINT UNION SELECT NULL::BIGINT',
        'SELECT user_id AS x FROM business.native_values UNION SELECT user_id AS y FROM business.native_values',
        'SELECT user_id FROM business.native_empty UNION ALL SELECT user_id FROM business.native_values',
        'SELECT user_id FROM business.native_values UNION SELECT user_id FROM business.native_empty',
        'SELECT user_id FROM business.native_empty UNION SELECT user_id FROM business.native_empty',
        'SELECT CAST(user_id AS BIGINT) AS x FROM business.native_values UNION ALL SELECT CAST(user_id AS INTEGER) FROM business.orders WHERE user_id<3',
        'SELECT u.x,count(*),CAST(sum(u.y) AS NUMERIC(38,0)) FROM (SELECT user_id AS x,amount AS y FROM business.native_values UNION ALL SELECT user_id,amount FROM business.native_values) u GROUP BY u.x HAVING count(*)>1',
        'SELECT u.x,o.amount FROM (SELECT user_id AS x FROM business.native_values UNION SELECT user_id FROM business.native_empty) u LEFT JOIN business.orders o ON u.x=o.user_id',
        '(SELECT user_id FROM business.native_values ORDER BY user_id NULLS LAST LIMIT 3) UNION ALL (SELECT user_id FROM business.orders ORDER BY user_id DESC LIMIT 2)',
        'WITH x AS (SELECT user_id,amount FROM business.native_values) SELECT x.user_id,x.amount FROM x WHERE x.amount IS NULL OR x.amount>0',
        'WITH x AS NOT MATERIALIZED (SELECT user_id FROM business.native_values) SELECT user_id FROM x UNION ALL SELECT user_id FROM x',
        'WITH x AS MATERIALIZED (SELECT user_id,amount FROM business.native_values) SELECT a.user_id,a.amount,b.amount FROM x a LEFT JOIN x b ON a.user_id=b.user_id',
        'WITH x AS MATERIALIZED (SELECT DISTINCT user_id FROM business.native_values) SELECT user_id FROM x UNION ALL SELECT user_id FROM x',
        'WITH x AS MATERIALIZED (SELECT user_id FROM business.native_values ORDER BY user_id NULLS LAST LIMIT 3), y AS (SELECT user_id FROM x) SELECT user_id FROM y UNION SELECT user_id FROM x',
        'WITH x AS (SELECT user_id FROM business.native_values) SELECT d.user_id FROM (WITH x AS (SELECT user_id FROM business.orders WHERE user_id<3) SELECT user_id FROM x) d UNION ALL SELECT user_id FROM x']
    for body in composition_cases:
        actual=query(body);expected_composition=native_expected(body)
        assert numeric_bag(actual)==numeric_bag(expected_composition.elements()),(body,actual,expected_composition)
        composition_wire=query('SELECT cspark_compile('+literal(body)+')')[0][0]
        assert_composition(composition_wire)
    composition_ordered=[
        'SELECT DISTINCT user_id,amount FROM business.native_values ORDER BY user_id NULLS LAST,amount NULLS FIRST LIMIT 6 OFFSET 1',
        'SELECT user_id AS x FROM business.native_values UNION SELECT user_id FROM business.orders WHERE user_id<4 ORDER BY x NULLS LAST LIMIT 5 OFFSET 1',
        'SELECT u.x FROM ((SELECT user_id AS x FROM business.native_values ORDER BY user_id NULLS LAST LIMIT 3) UNION ALL (SELECT user_id FROM business.orders ORDER BY user_id DESC LIMIT 2)) u ORDER BY u.x NULLS LAST',
        'WITH x AS MATERIALIZED (SELECT user_id FROM business.native_values ORDER BY user_id NULLS LAST LIMIT 4) SELECT user_id FROM x UNION ALL SELECT user_id FROM x ORDER BY user_id NULLS LAST LIMIT 5 OFFSET 1']
    for body in composition_ordered:
        actual=query(body)
        assert [tuple(None if value is None else Decimal(value) for value in row) for row in actual]==native_ordered_expected(body),(body,actual)
        assert 'planning_path native' in distributed_explain(body)
    # Non-UNION set operators own complete tuple/bag domains. The
    # native engine retains NULL-safe equality and ALL multiplicities.
    native_set_cases=[]
    for native_set_op in ['INTERSECT','INTERSECT ALL','EXCEPT','EXCEPT ALL']:
        native_set_cases.extend([
            ('SELECT user_id,amount FROM business.native_values '+native_set_op+' SELECT user_id,amount FROM business.orders WHERE user_id<4',True),
            ('SELECT user_id,amount FROM business.native_empty '+native_set_op+' SELECT user_id,amount FROM business.native_values',False),
            ('SELECT user_id,amount FROM business.native_values '+native_set_op+' SELECT user_id,amount FROM business.native_empty',False),
            ('SELECT user_id,amount FROM business.native_empty '+native_set_op+' SELECT user_id,amount FROM business.native_empty',False)])
    native_set_cases.extend([
        ('(SELECT user_id FROM business.native_values INTERSECT ALL SELECT user_id FROM business.orders WHERE user_id<4) UNION ALL SELECT NULL::BIGINT',True),
        ('WITH x AS MATERIALIZED (SELECT user_id,amount FROM business.native_values) SELECT user_id,amount FROM x EXCEPT ALL SELECT user_id,amount FROM business.orders WHERE user_id<4',True),
        ('SELECT d.user_id,count(*),CAST(sum(d.amount) AS NUMERIC(38,0)) FROM (SELECT user_id,amount FROM business.native_values EXCEPT ALL SELECT user_id,amount FROM business.orders WHERE user_id<4) d GROUP BY d.user_id',True),
        ('SELECT d.user_id,o.amount FROM (SELECT user_id FROM business.native_values INTERSECT SELECT user_id FROM business.orders WHERE user_id<4) d LEFT JOIN business.orders o ON d.user_id=o.user_id',True),
        ('SELECT CAST(user_id AS BIGINT) AS x FROM business.native_values EXCEPT ALL SELECT CAST(user_id AS INTEGER) FROM business.orders WHERE user_id<3',True)])
    for native_set_sql,native_set_expected_graph in native_set_cases:
        native_set_rows=query(native_set_sql)
        native_set_expected=native_expected(native_set_sql)
        assert numeric_bag(native_set_rows)==numeric_bag(native_set_expected.elements()),(native_set_sql,native_set_rows,native_set_expected)
        native_set_wire=query('SELECT cspark_compile('+literal(native_set_sql)+')')[0][0]
        assert_composition(native_set_wire)
        native_set_plan=distributed_explain(native_set_sql)
        if native_set_expected_graph:
            assert 'required_task_protocol 18' in native_set_plan and 'scope 0' in native_set_plan,(native_set_sql,native_set_plan)
    native_set_ordered='SELECT user_id,amount FROM business.native_values EXCEPT ALL SELECT user_id,amount FROM business.orders WHERE user_id<4 ORDER BY user_id NULLS LAST,amount NULLS FIRST LIMIT 5 OFFSET 1'
    native_set_ordered_rows=query(native_set_ordered)
    assert [tuple(None if value is None else Decimal(value) for value in row) for row in native_set_ordered_rows]==native_ordered_expected(native_set_ordered),(native_set_ordered,native_set_ordered_rows)
    native_set_parameter='SELECT user_id,amount FROM business.native_values WHERE user_id<=$1 OR user_id IS NULL EXCEPT ALL SELECT user_id,amount FROM business.orders WHERE user_id<4 AND $2 ORDER BY user_id NULLS LAST,amount NULLS FIRST'
    for native_set_cache in ['force_generic_plan','force_custom_plan']:
        native_set_name='native_set_'+native_set_cache
        query('SET plan_cache_mode='+native_set_cache+'; PREPARE '+native_set_name+'(bigint,boolean) AS '+native_set_parameter)
        for native_set_limit,native_set_enabled in [(2,True),(4,True),(None,True),(2,False),(2,None)]:
            native_set_args=('NULL' if native_set_limit is None else str(native_set_limit))+','+('NULL' if native_set_enabled is None else 'TRUE' if native_set_enabled else 'FALSE')
            native_set_rows=query('EXECUTE '+native_set_name+'('+native_set_args+')')
            native_set_expected=native_ordered_expected(native_set_parameter,[native_set_limit,native_set_enabled])
            assert [tuple(None if value is None else Decimal(value) for value in row) for row in native_set_rows]==native_set_expected,(native_set_cache,native_set_args,native_set_rows,native_set_expected)
        if native_set_cache=='force_generic_plan':
            native_set_rows=query('EXECUTE '+native_set_name+'(2,TRUE)')
            assert [tuple(None if value is None else Decimal(value) for value in row) for row in native_set_rows]==native_ordered_expected(native_set_parameter,[2,True]),native_set_rows
            assert 'planning_path native' in distributed_explain('EXECUTE '+native_set_name+'(2,TRUE)')
    query('SET plan_cache_mode=auto')
    print('PASS native INTERSECT/EXCEPT DISTINCT/ALL: complete tuples, duplicate counts, NULL/empty domains, nested consumers and cached parameter rebinding',flush=True)
    # Distributed set operations retain complete key groups without a central merge.
    distributed_sets=[
        ('SELECT DISTINCT user_id FROM business.native_values',True),
        ('SELECT DISTINCT user_id,amount FROM business.native_values',True),
        ("SELECT DISTINCT CASE WHEN user_id IS NULL THEN NULL::TEXT WHEN user_id<3 THEN 'a'::TEXT ELSE '你好'::TEXT END AS k FROM business.native_values",False),
        ('SELECT DISTINCT CAST(amount AS NUMERIC(18,2)) AS k FROM business.native_values',True),
        ('SELECT DISTINCT CAST(user_id AS DOUBLE PRECISION) AS k FROM business.native_values',True),
        ('SELECT user_id,amount FROM business.native_values UNION SELECT user_id,amount FROM business.orders WHERE user_id<4',True),
        ('SELECT DISTINCT u.user_id,u.amount FROM (SELECT user_id,amount FROM business.native_values UNION ALL SELECT user_id,amount FROM business.orders WHERE user_id<4) u',True)]
    for body,numeric in distributed_sets:
        actual=query(body);expected_sets=native_expected(body)
        assert (numeric_bag(actual)==numeric_bag(expected_sets.elements()) if numeric else Counter(map(tuple,actual))==expected_sets),(body,actual)
        distributed=distributed_explain(body)
        assert 'bucket-local complete tuple deduplication' in distributed and 'required_task_protocol 13' in distributed,(body,distributed)
        assert all(line.split()[line.split().index('kind')+1]!='2' for line in distributed.splitlines() if line.startswith('exchange ')),(body,distributed)
    distributed_union='SELECT user_id,amount FROM business.native_values UNION ALL SELECT user_id,amount FROM business.orders WHERE user_id<4'
    assert numeric_bag(query(distributed_union))==numeric_bag(native_expected(distributed_union).elements())
    union_plan=distributed_explain(distributed_union)
    assert 'narrow branch partitions / no Gather' in union_plan and 'dependency_group ' in union_plan,union_plan
    assert all(line.split()[line.split().index('kind')+1]!='2' for line in union_plan.splitlines() if line.startswith('exchange ')),union_plan
    distributed_shared='WITH x AS MATERIALIZED (SELECT user_id FROM business.native_values) SELECT user_id FROM x WHERE user_id<3 UNION ALL SELECT user_id FROM x WHERE user_id>=2 OR user_id IS NULL'
    assert numeric_bag(query(distributed_shared))==numeric_bag(native_expected(distributed_shared).elements())
    shared_plan=distributed_explain(distributed_shared);shared_users={};consumer_stage=None
    for line in shared_plan.splitlines():
        if line.startswith('stage '):consumer_stage=int(line.split()[1])
        if line.startswith('producer '):shared_users.setdefault(int(line.split()[1]),set()).add(consumer_stage)
    assert any(len(users)>=2 for users in shared_users.values()),shared_plan
    assert 'native materialized CTE region / complete Gather' not in shared_plan,shared_plan
    fallible_shared='WITH x AS MATERIALIZED (SELECT CASE WHEN amount>8192 THEN abs(0::BIGINT-amount-9223372036854767615::BIGINT) ELSE amount END AS v FROM business.native_hot) (SELECT v FROM x LIMIT 1) UNION ALL (SELECT v FROM x LIMIT 1)'
    # Direct CTE producer prefetch can race LIMIT cancellation. Retain
    # the exact LIMIT graph as an Explain-only boundary check; require
    # deterministic runtime failure only when all producer rows are demanded.
    fallible_plan=distributed_explain(fallible_shared)
    assert 'materialized CTE region / complete Gather' in fallible_plan,fallible_plan
    demanded_shared=fallible_shared.replace(' LIMIT 1','')
    demanded_rows,demanded_errors,_,_=client.query(demanded_shared)
    assert demanded_errors and not demanded_rows and 'Overflow' in demanded_errors[0]['M'],(demanded_rows,demanded_errors)
    demanded_oracle_error=None
    try:native_expected(demanded_shared)
    except duckdb.OutOfRangeException as error:demanded_oracle_error=str(error)
    assert demanded_oracle_error and 'Overflow' in demanded_oracle_error,demanded_oracle_error
    pruned_shared='WITH x AS MATERIALIZED (SELECT user_id,abs(user_id-9223372036854775807::BIGINT-2::BIGINT) AS unused_failure FROM business.native_values) SELECT user_id FROM x UNION ALL SELECT user_id FROM x'
    assert numeric_bag(query(pruned_shared))==numeric_bag(native_expected(pruned_shared).elements())
    composition_parameter='WITH x AS MATERIALIZED (SELECT user_id FROM business.orders WHERE user_id<$1) SELECT DISTINCT u.user_id FROM (SELECT user_id FROM x UNION ALL SELECT user_id FROM x) u ORDER BY u.user_id NULLS LAST LIMIT $2 OFFSET $3'
    query('SET plan_cache_mode=force_generic_plan; PREPARE native_composition(bigint,bigint,bigint) AS '+composition_parameter)
    for values in [(6,3,1),(0,5,0),(None,3,0),(6,None,999),(6,0,0)]:
        args_text=','.join('NULL' if value is None else str(value) for value in values)
        actual=query('EXECUTE native_composition('+args_text+')')
        assert [tuple(None if value is None else Decimal(value) for value in row) for row in actual]==native_ordered_expected(composition_parameter,list(values)),(values,actual)
    composition_cache=distributed_explain('EXECUTE native_composition(6,3,1)')
    assert distributed_explain('EXECUTE native_composition(6,3,1)')==composition_cache
    assert query('EXECUTE native_composition(6,3,1)')==[['1'],['2'],['3']]
    query('SET plan_cache_mode=auto')
    query('CREATE ROLE cspark_reader LOGIN; GRANT USAGE ON SCHEMA business TO cspark_reader; GRANT SELECT ON business.orders TO cspark_reader')
    query('RESET ROLE; REVOKE SELECT ON business.orders FROM cspark_reader; SET ROLE cspark_reader')
    failed('EXECUTE native_composition(6,3,1)','42501')
    failed('EXPLAIN EXECUTE native_composition(6,3,1)','42501')
    query('RESET ROLE; GRANT SELECT ON business.orders TO cspark_reader')
