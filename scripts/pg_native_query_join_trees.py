"""Native PG join trees scenarios, independent of other scenario sessions."""
from decimal import Decimal

def run_inner_partition_lineage(*, distributed_explain, native_expected, numeric_bag, query):
    prefix = ('SELECT a.user_id,a.amount,b.amount,c.amount FROM business.native_values a '
              'JOIN business.orders b ON a.user_id=b.user_id '
              'JOIN business.native_values c ON ')
    plans = []
    for condition in ('b.user_id=c.user_id', 'a.amount=c.amount'):
        body = prefix + condition
        expected = native_expected(body)
        actual = query(body)
        assert expected and numeric_bag(actual) == numeric_bag(expected.elements()), (body, actual, expected)
        plans.append(distributed_explain(body))

    def hash_exchanges(plan):
        return sum(' kind 0 buckets ' in line for line in plan.splitlines() if line.startswith('exchange '))

    reused, repartitioned = plans
    lineage_protocol = 'required_task_protocol 110'
    assert lineage_protocol in reused.splitlines(), reused
    assert lineage_protocol not in repartitioned.splitlines(), repartitioned
    assert hash_exchanges(repartitioned) > hash_exchanges(reused), (reused, repartitioned)
    print('PASS nonempty Inner SMJ chain reuses the same key and repartitions for a different key', flush=True)


def run_join_trees(*, assert_composition, distributed_explain, failed, literal, native_expected, native_ordered_expected, numeric_bag, query):
    # Each FROM leaf has its own identity, including repeated base mappings.
    multi_inner=' FROM business.native_values a JOIN business.orders b ON a.user_id=b.user_id JOIN business.native_values c ON b.user_id=c.user_id'
    multi_right_deep=' FROM business.native_values a JOIN (business.orders b JOIN business.native_values c ON b.user_id=c.user_id) ON a.user_id=b.user_id'
    multi_outer=' FROM (business.native_values a FULL JOIN business.orders b ON a.user_id=b.user_id) LEFT JOIN business.native_values c ON b.user_id=c.user_id'
    multi_right=' FROM business.native_values a RIGHT JOIN (business.orders b LEFT JOIN business.native_values c ON b.user_id=c.user_id AND c.amount>10) ON a.user_id=b.user_id'
    multi_bushy=' FROM (business.native_values a JOIN business.orders b ON a.user_id=b.user_id) JOIN (business.native_values c JOIN business.orders d ON c.user_id=d.user_id) ON b.user_id=c.user_id'
    multi_projection='SELECT a.user_id,a.amount,b.user_id,b.amount,c.user_id,c.amount'
    multi_group='SELECT c.user_id,count(*) AS n,count(a.user_id),CAST(sum(b.amount) AS NUMERIC(38,0)),CAST(avg(c.amount) AS DOUBLE PRECISION)'
    multi_cases=[
        multi_projection+multi_inner,multi_projection+multi_right_deep,
        multi_projection+multi_inner+' AND a.amount<c.amount WHERE b.amount>0',
        multi_projection+multi_outer,multi_projection+multi_right,
        multi_projection+multi_outer+' WHERE c.user_id IS NULL',
        multi_projection+multi_outer+' WHERE a.user_id IS NULL',
        multi_group+multi_inner+' GROUP BY c.user_id HAVING count(*)>1',
        multi_group+multi_outer+' GROUP BY c.user_id HAVING count(*)>0',
        multi_group+multi_right+' GROUP BY c.user_id',
        multi_projection+multi_inner.replace('business.orders b','business.native_empty b'),
        multi_projection+multi_outer.replace('business.orders b','business.native_empty b'),
        multi_projection+multi_right.replace('business.native_values a','business.native_empty a'),
        'SELECT count(*),count(a.user_id),CAST(sum(b.amount) AS NUMERIC(38,0))'+multi_outer.replace('business.native_values c','business.native_empty c'),
        multi_projection+multi_bushy,
        multi_projection+multi_outer+' AND false',
        multi_group+multi_outer+' AND false GROUP BY c.user_id',
        multi_projection+multi_outer+' WHERE false']
    for body in multi_cases:
        actual=query(body);expected_multi=native_expected(body)
        assert numeric_bag(actual)==numeric_bag(expected_multi.elements()),(body,actual,expected_multi)
    for body in [multi_projection+multi_inner,multi_projection+multi_bushy,multi_projection+multi_outer]:
        multi_wire=query('SELECT lemo_compile('+literal(body)+')')[0][0]
        assert_composition(multi_wire)
        distributed_explain(body)
    multi_ordered=[
        multi_projection+multi_inner+' ORDER BY a.user_id NULLS LAST,a.amount,b.amount,c.amount LIMIT 5 OFFSET 2',
        multi_group+multi_outer+' GROUP BY c.user_id ORDER BY n DESC,c.user_id NULLS LAST LIMIT 4 OFFSET 1',
        multi_projection+multi_bushy+' ORDER BY a.user_id,a.amount,b.amount,c.amount LIMIT 5']
    for body in multi_ordered:
        actual=query(body)
        assert [tuple(None if value is None else Decimal(value) for value in row) for row in actual]==native_ordered_expected(body),(body,actual)
    multi_parameter=multi_projection+multi_outer+' AND $1 ORDER BY COALESCE(a.user_id,b.user_id,c.user_id) NULLS LAST,a.user_id NULLS FIRST,b.user_id NULLS FIRST,a.amount,b.amount,c.amount LIMIT $2 OFFSET $3'
    query('SET plan_cache_mode=force_generic_plan; PREPARE native_multi(boolean,bigint,bigint) AS '+multi_parameter)
    for values in [(True,5,2),(False,7,0),(None,7,1),(True,None,999),(True,0,0)]:
        args_text=','.join('NULL' if value is None else ('TRUE' if value else 'FALSE') if isinstance(value,bool) else str(value) for value in values)
        actual=query('EXECUTE native_multi('+args_text+')')
        assert [tuple(None if value is None else Decimal(value) for value in row) for row in actual]==native_ordered_expected(multi_parameter,list(values)),(values,actual)
    multi_cache=distributed_explain('EXECUTE native_multi(TRUE,5,2)')
    assert distributed_explain('EXECUTE native_multi(TRUE,5,2)')==multi_cache
    assert query('EXECUTE native_multi(TRUE,5,2)')
    query('SET plan_cache_mode=auto')
    query('CREATE ROLE lemo_reader LOGIN; GRANT USAGE ON SCHEMA business TO lemo_reader; GRANT SELECT ON business.orders TO lemo_reader')
    query('RESET ROLE; REVOKE SELECT ON business.orders FROM lemo_reader; SET ROLE lemo_reader')
    failed('EXECUTE native_multi(TRUE,5,2)','42501')
    failed('EXPLAIN EXECUTE native_multi(TRUE,5,2)','42501')
    query('RESET ROLE; GRANT SELECT ON business.orders TO lemo_reader')
