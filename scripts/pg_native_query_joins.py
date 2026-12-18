"""Native PG joins scenarios, independent of other scenario sessions."""
from decimal import Decimal

def run_joins(*, assert_composition, distributed_explain, failed, literal, native_expected, native_ordered_expected, numeric_bag, query, subcase=None):
    def selected(case_id):
        return subcase is None or subcase == case_id

    def rows(sql, *, ordered=False):
        result = query(sql)
        if ordered:
            normalized = [tuple(None if value is None else Decimal(value) for value in row) for row in result]
            assert normalized == native_ordered_expected(sql), (sql, result)
        else:
            assert numeric_bag(result) == numeric_bag(native_expected(sql).elements()), (sql, result)

    def check_plan(sql, *, composition=False):
        if composition:
            assert_composition(query('SELECT lemo_compile('+literal(sql)+')')[0][0])
        distributed_explain(sql)

    known = set()
    for join_type in ('LEFT', 'RIGHT', 'FULL'):
        for predicate_id, predicate in (
            ('inequality', 'l.user_id<r.user_id'),
            ('disjunction', 'l.user_id<r.user_id OR l.amount=r.amount'),
        ):
            case_id = f'{join_type.lower()}_{predicate_id}'
            known.add(case_id)
            if subcase not in (None, 'outer_join_kinds', case_id):
                continue
            body = ('SELECT l.user_id,l.amount,r.user_id,r.amount FROM business.native_values l '
                    +join_type+' JOIN business.orders r ON '+predicate)
            rows(body)
            check_plan(body)

    for case_id, predicate in (('exists_inequality', 'EXISTS'), ('not_exists_inequality', 'NOT EXISTS')):
        known.add(case_id)
        if subcase in (None, 'exists_on_outer_join', case_id):
            rows('SELECT l.user_id,l.amount FROM business.native_values l WHERE '+predicate+
                 ' (SELECT 1 FROM business.orders r WHERE l.user_id<r.user_id)')

    aliased_left = (
        'SELECT l.user_id,r.max_amount FROM business.native_values l LEFT JOIN '
        '(SELECT user_id,max(amount) AS max_amount FROM business.orders GROUP BY user_id) r '
        'ON l.user_id=r.user_id WHERE '
    )
    for case_id, predicate in (('grouped_alias_positive', 'r.max_amount>10'), ('grouped_alias_null', 'r.max_amount IS NULL')):
        known.add(case_id)
        if subcase in (None, 'grouped_alias_filters', case_id):
            rows(aliased_left+predicate)

    left_from=' FROM business.native_values l LEFT JOIN business.orders r ON l.user_id=r.user_id'
    left_cases = (
        ('equality', 'SELECT l.user_id,l.amount,r.user_id,r.amount'+left_from),
        ('right_on_filter', 'SELECT l.user_id,r.amount'+left_from+' AND r.amount>10'),
        ('right_where_filter', 'SELECT l.user_id,r.amount'+left_from+' WHERE r.amount>10'),
        ('unmatched_right', 'SELECT l.user_id,r.amount'+left_from+' WHERE r.user_id IS NULL'),
        ('mixed_residual', 'SELECT l.user_id,r.amount'+left_from+' AND l.amount>10 AND l.amount>r.amount'),
        ('grouped_right', 'SELECT r.user_id,count(*),count(r.amount),CAST(sum(r.amount) AS NUMERIC(38,0)),CAST(avg(r.amount) AS DOUBLE PRECISION)'+left_from+' GROUP BY r.user_id HAVING count(*)>0'),
        ('grouped_left', 'SELECT l.user_id,count(*),count(r.amount)'+left_from+' GROUP BY l.user_id'),
        ('empty_right', 'SELECT l.user_id,r.amount FROM business.native_values l LEFT JOIN business.native_empty r ON l.user_id=r.user_id'),
        ('empty_left', 'SELECT l.user_id,r.amount FROM business.native_empty l LEFT JOIN business.orders r ON l.user_id=r.user_id'),
        ('empty_left_aggregate', 'SELECT count(*),count(r.amount),CAST(sum(r.amount) AS NUMERIC(38,0)) FROM business.native_empty l LEFT JOIN business.orders r ON l.user_id=r.user_id'),
        ('false_on', 'SELECT l.user_id,r.amount'+left_from+' AND false'),
        ('false_on_aggregate', 'SELECT count(*),count(r.amount)'+left_from+' AND false'),
        ('nonmatching_right_predicate', 'SELECT l.user_id,r.amount'+left_from+' AND r.amount>10000'),
    )
    for kind, sql in left_cases:
        case_id = 'left_' + kind
        known.add(case_id)
        if subcase in (None, 'left_join_boundaries', case_id):
            rows(sql)
            if kind in ('equality', 'grouped_right', 'false_on'):
                check_plan(sql, composition=kind == 'equality')
    for case_id, sql in (
        ('left_ordered_slice', left_cases[0][1]+' ORDER BY l.user_id NULLS LAST,l.amount,r.amount LIMIT 5 OFFSET 1'),
        ('left_grouped_ordered_limit', 'SELECT r.user_id,count(*) AS n'+left_from+' GROUP BY r.user_id ORDER BY n DESC,r.user_id NULLS LAST LIMIT 3'),
    ):
        known.add(case_id)
        if subcase in (None, 'left_join_order_and_limit', case_id):
            rows(sql, ordered=True)

    prepared_bodies = {}
    prepared_case = 'prepared_outer_join_and_permissions'
    known.add(prepared_case)
    if selected(prepared_case):
        left_parameter='SELECT l.user_id,r.amount FROM business.native_values l LEFT JOIN business.orders r ON l.user_id=r.user_id AND $1 ORDER BY l.user_id NULLS LAST,l.amount,r.amount'
        query('SET plan_cache_mode=force_generic_plan; PREPARE native_left(boolean) AS '+left_parameter)
        prepared_bodies['native_left'] = left_parameter
        for value in ['TRUE','FALSE','NULL']:
            actual=query('EXECUTE native_left('+value+')')
            expected_left=native_ordered_expected(left_parameter,[None if value=='NULL' else value=='TRUE'])
            assert [tuple(None if cell is None else Decimal(cell) for cell in row) for row in actual]==expected_left,(value,actual)
        assert query('EXECUTE native_left(FALSE)')
        query('SET plan_cache_mode=auto')
    for outer_kind in ('RIGHT', 'FULL'):
        outer_from=' FROM business.orders l '+outer_kind+' JOIN business.native_values r ON l.user_id=r.user_id'
        outer_cases = (
            ('equality', 'SELECT l.user_id,l.amount,r.user_id,r.amount'+outer_from),
            ('left_on_filter', 'SELECT l.user_id,r.user_id,r.amount'+outer_from+' AND l.amount>10'),
            ('left_where_filter', 'SELECT l.user_id,r.user_id,r.amount'+outer_from+' WHERE l.amount>10'),
            ('unmatched_left', 'SELECT l.user_id,r.user_id'+outer_from+' WHERE l.user_id IS NULL'),
            ('unmatched_right', 'SELECT l.user_id,r.user_id'+outer_from+' WHERE r.user_id IS NULL'),
            ('grouped_left', 'SELECT l.user_id,count(*),count(r.amount),CAST(sum(r.amount) AS NUMERIC(38,0)),CAST(avg(r.amount) AS DOUBLE PRECISION)'+outer_from+' GROUP BY l.user_id'),
            ('grouped_right', 'SELECT r.user_id,count(*),count(l.amount)'+outer_from+' GROUP BY r.user_id'),
            ('empty_right', 'SELECT l.user_id,r.amount FROM business.orders l '+outer_kind+' JOIN business.native_empty r ON l.user_id=r.user_id'),
            ('empty_left', 'SELECT l.user_id,r.amount FROM business.native_empty l '+outer_kind+' JOIN business.native_values r ON l.user_id=r.user_id'),
            ('both_empty_aggregate', 'SELECT count(*),count(l.amount),CAST(sum(r.amount) AS NUMERIC(38,0)) FROM business.native_empty l '+outer_kind+' JOIN business.native_empty r ON l.user_id=r.user_id'),
            ('false_on', 'SELECT l.user_id,r.user_id,r.amount'+outer_from+' AND false'),
        )
        for kind, sql in outer_cases:
            case_id = outer_kind.lower() + '_' + kind
            known.add(case_id)
            if selected(case_id):
                rows(sql)
                if kind in ('equality', 'grouped_right'):
                    check_plan(sql, composition=kind == 'equality')
        for suffix, sql in (
            ('ordered_slice', outer_cases[0][1]+' ORDER BY COALESCE(l.user_id,r.user_id) NULLS LAST,l.user_id NULLS FIRST,r.user_id NULLS FIRST,r.amount LIMIT 9 OFFSET 2'),
            ('grouped_ordered_limit', 'SELECT r.user_id,count(*) AS n'+outer_from+' GROUP BY r.user_id ORDER BY n DESC,r.user_id NULLS LAST LIMIT 4'),
        ):
            case_id = outer_kind.lower() + '_' + suffix
            known.add(case_id)
            if selected(case_id):
                rows(sql, ordered=True)
        if selected(prepared_case):
            prepared_name='native_'+outer_kind.lower()
            prepared_outer='SELECT l.user_id,r.user_id,r.amount'+outer_from+' AND $1 ORDER BY COALESCE(l.user_id,r.user_id) NULLS LAST,l.user_id NULLS FIRST,r.user_id NULLS FIRST,r.amount LIMIT 9 OFFSET 2'
            query('SET plan_cache_mode=force_generic_plan; PREPARE '+prepared_name+'(boolean) AS '+prepared_outer)
            prepared_bodies[prepared_name] = prepared_outer
            for argument in ['TRUE','FALSE','NULL']:
                actual=query('EXECUTE '+prepared_name+'('+argument+')')
                expected_outer=native_ordered_expected(prepared_outer,[None if argument=='NULL' else argument=='TRUE'])
                assert [tuple(None if value is None else Decimal(value) for value in row) for row in actual]==expected_outer,(outer_kind,argument,actual)
            assert query('EXECUTE '+prepared_name+'(TRUE)')
            assert 'planning_path native' in distributed_explain('EXECUTE '+prepared_name+'(FALSE)')
            query('SET plan_cache_mode=auto')
    if selected(prepared_case):
        owned_role = False
        try:
            query('CREATE ROLE lemo_reader LOGIN')
            owned_role = True
            query('GRANT USAGE ON SCHEMA business TO lemo_reader; GRANT SELECT ON business.orders,business.native_values TO lemo_reader; SET ROLE lemo_reader')
            def reader_results():
                for name, body in prepared_bodies.items():
                    actual=query('EXECUTE '+name+'(TRUE)')
                    assert [tuple(None if value is None else Decimal(value) for value in row) for row in actual]==native_ordered_expected(body,[True]),(name,actual)
            reader_results()
            query('RESET ROLE; REVOKE SELECT ON business.orders FROM lemo_reader; SET ROLE lemo_reader')
            failed('EXECUTE native_left(TRUE)','42501')
            failed('EXPLAIN EXECUTE native_left(TRUE)','42501')
            failed('EXECUTE native_right(TRUE)','42501')
            failed('EXPLAIN EXECUTE native_full(TRUE)','42501')
            query('RESET ROLE; GRANT SELECT ON business.orders TO lemo_reader; SET ROLE lemo_reader')
            reader_results()
        finally:
            query('RESET ROLE')
            for name in prepared_bodies:
                query('DEALLOCATE '+name)
            if owned_role:
                query('DROP OWNED BY lemo_reader; DROP ROLE lemo_reader')

    if subcase is not None and subcase not in known and subcase not in (
        'outer_join_kinds', 'exists_on_outer_join', 'grouped_alias_filters',
        'left_join_boundaries', 'left_join_order_and_limit',
    ):
        raise ValueError(f'unknown native outer join subcase: {subcase}')
