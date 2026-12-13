"""Native PG set operations scenarios, independent of other scenario sessions."""
from collections import Counter
from decimal import Decimal

def run_set_operations(*, assert_composition, distributed_explain, literal, native_expected, native_ordered_expected, numeric_bag, query):
    wide_union = ('SELECT SUM(CAST(9223372036854775807 AS bigint)) AS x FROM business.orders WHERE user_id<2 '
                  'UNION ALL SELECT SUM(amount) FROM business.orders WHERE user_id<0 ORDER BY x NULLS LAST')
    wide_rows = query(wide_union)
    assert [tuple(None if value is None else Decimal(value) for value in row) for row in wide_rows] == (
        native_ordered_expected(wide_union)), (wide_union, wide_rows)

    intersect_nulls = (
        'SELECT CAST(user_id AS TEXT) FROM business.native_values WHERE user_id<=1 OR user_id IS NULL '
        'INTERSECT '
        'SELECT CAST(user_id AS TEXT) FROM business.native_values WHERE user_id>=1 OR user_id IS NULL'
    )
    observed = numeric_bag(query(intersect_nulls))
    expected = numeric_bag(native_expected(intersect_nulls).elements())
    assert expected == numeric_bag([['1'], [None]]), expected
    assert observed == expected, observed
    print('PASS native INTERSECT DISTINCT with duplicate and NULL inputs', flush=True)

    except_chain = (
        'SELECT CAST(user_id AS TEXT) FROM business.native_values '
        'EXCEPT SELECT CAST(user_id AS TEXT) FROM business.native_values WHERE user_id IS NULL OR user_id<0 '
        'EXCEPT SELECT CAST(user_id AS TEXT) FROM business.native_values WHERE user_id>2'
    )
    expected_chain = Counter({('1',): 1, ('2',): 1})
    assert native_expected(except_chain) == expected_chain
    assert Counter(map(tuple, query(except_chain))) == expected_chain
    print('PASS chained EXCEPT DISTINCT with duplicate and NULL inputs', flush=True)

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
        native_set_wire=query('SELECT lemo_compile('+literal(native_set_sql)+')')[0][0]
        assert_composition(native_set_wire)
        distributed_explain(native_set_sql)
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
            distributed_explain('EXECUTE '+native_set_name+'(2,TRUE)',pending_range=True)
    query('SET plan_cache_mode=auto')
    print('PASS native INTERSECT/EXCEPT DISTINCT/ALL: complete tuples, duplicate counts, NULL/empty domains, nested consumers and cached parameter rebinding',flush=True)
