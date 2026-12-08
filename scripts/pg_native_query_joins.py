"""Native PG joins scenarios, independent of other scenario sessions."""
from decimal import Decimal

def run_joins(*, assert_composition, distributed_explain, failed, literal, native_expected, native_ordered_expected, numeric_bag, query):
    for join_type in ['LEFT', 'RIGHT', 'FULL']:
        for predicate in ['l.user_id<r.user_id', 'l.user_id<r.user_id OR l.amount=r.amount']:
            body=('SELECT l.user_id,l.amount,r.user_id,r.amount FROM business.native_values l '
                  +join_type+' JOIN business.orders r ON '+predicate)
            assert numeric_bag(query(body))==numeric_bag(native_expected(body).elements()),body
            distributed_explain(body)
    for predicate in ['EXISTS', 'NOT EXISTS']:
        body=('SELECT l.user_id,l.amount FROM business.native_values l WHERE '+predicate+
              ' (SELECT 1 FROM business.orders r WHERE l.user_id<r.user_id)')
        assert numeric_bag(query(body))==numeric_bag(native_expected(body).elements()),body
    # A grouped projection supplies an alias constraint to EliminateOuterJoin.
    aliased_left = (
        'SELECT l.user_id,r.max_amount FROM business.native_values l LEFT JOIN '
        '(SELECT user_id,max(amount) AS max_amount FROM business.orders GROUP BY user_id) r '
        'ON l.user_id=r.user_id WHERE '
    )
    for predicate in ('r.max_amount>10', 'r.max_amount IS NULL'):
        body = aliased_left + predicate
        assert numeric_bag(query(body)) == numeric_bag(native_expected(body).elements()), body
    print("PASS outer join filters over a grouped alias match DuckDB", flush=True)
    left_from=' FROM business.native_values l LEFT JOIN business.orders r ON l.user_id=r.user_id'
    left_cases=[
        'SELECT l.user_id,l.amount,r.user_id,r.amount'+left_from,
        'SELECT l.user_id,r.amount'+left_from+' AND r.amount>10',
        'SELECT l.user_id,r.amount'+left_from+' WHERE r.amount>10',
        'SELECT l.user_id,r.amount'+left_from+' WHERE r.user_id IS NULL',
        'SELECT l.user_id,r.amount'+left_from+' AND l.amount>10 AND l.amount>r.amount',
        'SELECT r.user_id,count(*),count(r.amount),CAST(sum(r.amount) AS NUMERIC(38,0)),CAST(avg(r.amount) AS DOUBLE PRECISION)'+left_from+' GROUP BY r.user_id HAVING count(*)>0',
        'SELECT l.user_id,count(*),count(r.amount)'+left_from+' GROUP BY l.user_id',
        'SELECT l.user_id,r.amount FROM business.native_values l LEFT JOIN business.native_empty r ON l.user_id=r.user_id',
        'SELECT l.user_id,r.amount FROM business.native_empty l LEFT JOIN business.orders r ON l.user_id=r.user_id',
        'SELECT count(*),count(r.amount),CAST(sum(r.amount) AS NUMERIC(38,0)) FROM business.native_empty l LEFT JOIN business.orders r ON l.user_id=r.user_id',
        'SELECT l.user_id,r.amount'+left_from+' AND false',
        'SELECT count(*),count(r.amount)'+left_from+' AND false',
        'SELECT l.user_id,r.amount'+left_from+' AND r.amount>10000']
    for body in left_cases:
        actual=query(body);expected_left=native_expected(body)
        assert numeric_bag(actual)==numeric_bag(expected_left.elements()),(body,actual,expected_left)
    left_wire=query('SELECT lemo_compile('+literal(left_cases[0])+')')[0][0]
    assert_composition(left_wire)
    distributed_explain(left_cases[0])
    distributed_explain(left_cases[5])
    distributed_explain(left_cases[10])
    for body in [left_cases[0]+' ORDER BY l.user_id NULLS LAST,l.amount,r.amount LIMIT 5 OFFSET 1',
                 'SELECT r.user_id,count(*) AS n'+left_from+' GROUP BY r.user_id ORDER BY n DESC,r.user_id NULLS LAST LIMIT 3']:
        actual=query(body)
        assert [tuple(None if value is None else Decimal(value) for value in row) for row in actual]==native_ordered_expected(body),(body,actual)
    left_parameter='SELECT l.user_id,r.amount FROM business.native_values l LEFT JOIN business.orders r ON l.user_id=r.user_id AND $1 ORDER BY l.user_id NULLS LAST,l.amount,r.amount'
    query('SET plan_cache_mode=force_generic_plan; PREPARE native_left(boolean) AS '+left_parameter)
    for value in ['TRUE','FALSE','NULL']:
        actual=query('EXECUTE native_left('+value+')')
        expected_left=native_ordered_expected(left_parameter,[None if value=='NULL' else value=='TRUE'])
        assert [tuple(None if cell is None else Decimal(cell) for cell in row) for row in actual]==expected_left,(value,actual)
    assert query('EXECUTE native_left(FALSE)')
    query('SET plan_cache_mode=auto')
    for outer_kind in ['RIGHT','FULL']:
        outer_from=' FROM business.orders l '+outer_kind+' JOIN business.native_values r ON l.user_id=r.user_id'
        outer_cases=[
            'SELECT l.user_id,l.amount,r.user_id,r.amount'+outer_from,
            'SELECT l.user_id,r.user_id,r.amount'+outer_from+' AND l.amount>10',
            'SELECT l.user_id,r.user_id,r.amount'+outer_from+' WHERE l.amount>10',
            'SELECT l.user_id,r.user_id'+outer_from+' WHERE l.user_id IS NULL',
            'SELECT l.user_id,r.user_id'+outer_from+' WHERE r.user_id IS NULL',
            'SELECT l.user_id,count(*),count(r.amount),CAST(sum(r.amount) AS NUMERIC(38,0)),CAST(avg(r.amount) AS DOUBLE PRECISION)'+outer_from+' GROUP BY l.user_id',
            'SELECT r.user_id,count(*),count(l.amount)'+outer_from+' GROUP BY r.user_id',
            'SELECT l.user_id,r.amount FROM business.orders l '+outer_kind+' JOIN business.native_empty r ON l.user_id=r.user_id',
            'SELECT l.user_id,r.amount FROM business.native_empty l '+outer_kind+' JOIN business.native_values r ON l.user_id=r.user_id',
            'SELECT count(*),count(l.amount),CAST(sum(r.amount) AS NUMERIC(38,0)) FROM business.native_empty l '+outer_kind+' JOIN business.native_empty r ON l.user_id=r.user_id',
            'SELECT l.user_id,r.user_id,r.amount'+outer_from+' AND false']
        for body in outer_cases:
            actual=query(body);expected_outer=native_expected(body)
            assert numeric_bag(actual)==numeric_bag(expected_outer.elements()),(body,actual,expected_outer)
        outer_wire=query('SELECT lemo_compile('+literal(outer_cases[0])+')')[0][0]
        assert_composition(outer_wire)
        distributed_explain(outer_cases[0])
        distributed_explain(outer_cases[6])
        for body in [outer_cases[0]+' ORDER BY COALESCE(l.user_id,r.user_id) NULLS LAST,l.user_id NULLS FIRST,r.user_id NULLS FIRST,r.amount LIMIT 9 OFFSET 2',
                     'SELECT r.user_id,count(*) AS n'+outer_from+' GROUP BY r.user_id ORDER BY n DESC,r.user_id NULLS LAST LIMIT 4']:
            actual=query(body)
            assert [tuple(None if value is None else Decimal(value) for value in row) for row in actual]==native_ordered_expected(body),(body,actual)
        prepared_name='native_'+outer_kind.lower()
        prepared_outer='SELECT l.user_id,r.user_id,r.amount'+outer_from+' AND $1 ORDER BY COALESCE(l.user_id,r.user_id) NULLS LAST,l.user_id NULLS FIRST,r.user_id NULLS FIRST,r.amount LIMIT 9 OFFSET 2'
        query('SET plan_cache_mode=force_generic_plan; PREPARE '+prepared_name+'(boolean) AS '+prepared_outer)
        for argument in ['TRUE','FALSE','NULL']:
            actual=query('EXECUTE '+prepared_name+'('+argument+')')
            expected_outer=native_ordered_expected(prepared_outer,[None if argument=='NULL' else argument=='TRUE'])
            assert [tuple(None if value is None else Decimal(value) for value in row) for row in actual]==expected_outer,(outer_kind,argument,actual)
        assert query('EXECUTE '+prepared_name+'(TRUE)')
        assert 'planning_path native' in distributed_explain('EXECUTE '+prepared_name+'(FALSE)')
        query('SET plan_cache_mode=auto')
    query('CREATE ROLE lemo_reader LOGIN; GRANT USAGE ON SCHEMA business TO lemo_reader; GRANT SELECT ON business.orders TO lemo_reader')
    query('RESET ROLE; REVOKE SELECT ON business.orders FROM lemo_reader; SET ROLE lemo_reader')
    failed('EXECUTE native_left(TRUE)','42501')
    failed('EXPLAIN EXECUTE native_left(TRUE)','42501')
    failed('EXECUTE native_right(TRUE)','42501')
    failed('EXPLAIN EXECUTE native_full(TRUE)','42501')
    query('RESET ROLE; GRANT SELECT ON business.orders TO lemo_reader')
