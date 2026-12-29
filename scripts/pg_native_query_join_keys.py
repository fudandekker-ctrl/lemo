"""Native PG join keys scenarios, independent of other scenario sessions."""
from decimal import Decimal
import json


def run_join_keys(*, distributed_explain, native_expected, native_ordered_expected, numeric_bag, query, query_errors, subcase=None):
    def check_join_key_shapes_and_full_join_rejections():
        complete_join_from=' FROM business.native_values l {kind} JOIN business.native_values r ON '
        complete_join_cases = []
        for kind in ('INNER', 'LEFT', 'RIGHT', 'FULL'):
            base = 'SELECT l.user_id,l.amount,r.user_id,r.amount' + complete_join_from.format(kind=kind)
            for key_id, predicate in (
                ('inequality', 'l.user_id<r.user_id'),
                ('double_cast', 'CAST(l.user_id AS DOUBLE PRECISION)=CAST(r.user_id AS DOUBLE PRECISION)'),
                ('case_text', "CASE WHEN l.user_id<2 THEN 'low'::TEXT ELSE 'high'::TEXT END=CASE WHEN r.user_id<2 THEN 'low'::TEXT ELSE 'high'::TEXT END"),
                ('bigint_arithmetic', 'l.user_id+1::BIGINT=r.user_id'),
                ('fixed_numeric_cast', 'CAST(l.user_id AS NUMERIC(18,2))=CAST(r.user_id AS NUMERIC(18,2))'),
            ):
                complete_join_cases.append((kind.lower()+'_'+key_id, base+predicate, kind, key_id))
        complete_join_cases.extend((key, sql, None, None) for key, sql in (
            ('full_constant_false', 'SELECT l.user_id,l.amount,r.user_id,r.amount FROM business.native_values l FULL JOIN business.native_values r ON FALSE'),
            ('full_constant_null', 'SELECT l.user_id,l.amount,r.user_id,r.amount FROM business.native_values l FULL JOIN business.native_values r ON NULL::BOOLEAN'),
            ('inequality_left_filter_on', 'SELECT l.user_id,l.amount,r.user_id,r.amount FROM business.native_values l LEFT JOIN business.native_values r ON l.user_id<=r.user_id AND l.amount>10'),
            ('inequality_left_filter_where', 'SELECT l.user_id,l.amount,r.user_id,r.amount FROM business.native_values l LEFT JOIN business.native_values r ON l.user_id<=r.user_id WHERE l.amount>10'),
            ('full_empty_right', 'SELECT l.user_id,r.amount FROM business.native_values l FULL JOIN business.native_empty r ON l.user_id<r.user_id'),
            ('right_empty_left', 'SELECT l.user_id,r.amount FROM business.native_empty l RIGHT JOIN business.native_values r ON l.user_id<r.user_id'),
            ('full_empty_aggregate', 'SELECT count(*),count(l.amount),count(r.amount) FROM business.native_empty l FULL JOIN business.native_empty r ON l.user_id<r.user_id'),
            ('three_way_inequality', 'SELECT a.user_id,b.amount,c.amount FROM business.native_values a JOIN business.native_values b ON a.user_id=b.user_id LEFT JOIN business.native_values c ON b.amount<c.amount'),
            ('full_inequality_grouping', 'SELECT l.user_id,count(*),count(r.amount),CAST(sum(r.amount) AS NUMERIC(38,0)) FROM business.native_values l FULL JOIN business.native_values r ON l.user_id<r.user_id GROUP BY l.user_id'),
        ))
        for case_id, sql, kind, key_id in complete_join_cases:
            if subcase not in (None, 'join_key_shapes_and_full_join_rejections', case_id):
                continue
            if kind == 'FULL' and key_id in ('bigint_arithmetic', 'fixed_numeric_cast'):
                errors = query_errors(sql)
                assert any(error['C'] == '0A000' and 'Full BNLJ requires a consistent nonthrowing nonvolatile predicate without subqueries' in error['M'] for error in errors), (sql, errors)
                continue
            actual = query(sql)
            expected = native_expected(sql)
            assert numeric_bag(actual) == numeric_bag(expected.elements()), (sql, actual, expected)
            if key_id == 'case_text':
                distributed_explain(sql, join_strategy='shuffle')
            else:
                distributed_explain(sql)
        return tuple(key for key, _, _, _ in complete_join_cases)

    def check_date_expression_keys():
        date_keys = """
            SELECT l.user_id, r.user_id
            FROM business.native_values l JOIN business.native_values r
            ON CAST(CASE WHEN l.user_id < 2 THEN '2024-02-29'::TEXT
                         ELSE NULL::TEXT END AS DATE)
               = CASE WHEN r.user_id < 2 THEN DATE '2024-02-29' ELSE NULL END
        """
        date_actual = query(date_keys)
        date_expected = native_expected(date_keys)
        assert date_expected and numeric_bag(date_actual) == numeric_bag(date_expected.elements()), (
            date_actual, date_expected)
        distributed_explain(date_keys, join_strategy='shuffle')

    def check_mixed_decimal_keys():
        # Addition produces a derived key. Assignment to two places must
        # round before comparison with the wider three-place key.
        body = ("SELECT l.user_id,l.amount,r.user_id,r.amount FROM business.native_values l "
                "JOIN business.native_values r ON "
                "CAST(CAST(l.amount AS NUMERIC(18,2)) + 0.005 AS NUMERIC(18,2)) = "
                "CAST(r.amount AS NUMERIC(24,3)) + 0.010")
        expected = native_expected(body)
        assert expected and numeric_bag(query(body)) == numeric_bag(expected.elements()), expected
        distributed_explain(body)
        # No key comparison is demanded on an empty build. The same cast
        # must report overflow once the build is populated.
        probe = ("SELECT l.user_id FROM business.native_values l JOIN business.{} r ON "
                 "CAST(l.amount AS NUMERIC(2,1)) = CAST(r.amount AS NUMERIC(18,2))")
        assert query(probe.format('native_empty')) == []
        errors = query_errors(probe.format('native_values'))
        assert any('Could not cast value' in e['M'] and 'to DECIMAL(2,1)' in e['M'] for e in errors), errors
        assert numeric_bag(query(body)) == numeric_bag(expected.elements())

    def check_ordered_computed_keys():
        complete_join_ordered='SELECT l.user_id,l.amount,r.user_id,r.amount FROM business.native_values l FULL JOIN business.native_values r ON l.user_id<r.user_id ORDER BY COALESCE(l.user_id,r.user_id) NULLS LAST,l.amount NULLS FIRST,r.user_id NULLS FIRST,r.amount NULLS FIRST LIMIT 7 OFFSET 2'
        complete_join_actual=query(complete_join_ordered)
        assert [tuple(None if value is None else Decimal(value) for value in row) for row in complete_join_actual]==native_ordered_expected(complete_join_ordered),(complete_join_ordered,complete_join_actual)

    def check_prepared_computed_keys():
        complete_join_parameter='SELECT l.user_id,l.amount,r.user_id,r.amount FROM business.native_values l FULL JOIN business.native_values r ON l.user_id<r.user_id AND r.user_id>$1 AND $2 ORDER BY COALESCE(l.user_id,r.user_id) NULLS LAST,l.amount NULLS FIRST,r.user_id NULLS FIRST,r.amount NULLS FIRST'
        for case_id, complete_join_cache in (
            ('prepared_generic_keys', 'force_generic_plan'), ('prepared_custom_keys', 'force_custom_plan'),
        ):
            if subcase not in (None, 'prepared_computed_keys', case_id):
                continue
            complete_join_name='native_complete_'+complete_join_cache
            query('SET plan_cache_mode='+complete_join_cache+'; PREPARE '+complete_join_name+'(bigint,boolean) AS '+complete_join_parameter)
            for complete_join_offset,complete_join_enabled in [(0,True),(2,True),(None,True),(0,False),(0,None)]:
                complete_join_arguments=('NULL' if complete_join_offset is None else str(complete_join_offset))+','+('NULL' if complete_join_enabled is None else 'TRUE' if complete_join_enabled else 'FALSE')
                complete_join_actual=query('EXECUTE '+complete_join_name+'('+complete_join_arguments+')')
                complete_join_expected=native_ordered_expected(complete_join_parameter,[complete_join_offset,complete_join_enabled])
                assert [tuple(None if value is None else Decimal(value) for value in row) for row in complete_join_actual]==complete_join_expected,(complete_join_cache,complete_join_arguments,complete_join_actual,complete_join_expected)
            # A forced custom plan is rebuilt on every Execute; only the
            # cached generic PlannedStmt has a retained native payload.
            if complete_join_cache=='force_generic_plan':
                complete_join_actual=query('EXECUTE '+complete_join_name+'(0,TRUE)')
                assert [tuple(None if value is None else Decimal(value) for value in row) for row in complete_join_actual]==native_ordered_expected(complete_join_parameter,[0,True]),(complete_join_cache,complete_join_actual)
                execute_sql = 'EXECUTE '+complete_join_name+'(0,TRUE)'
                distributed_explain(execute_sql, pending_range=True)
                analyzed = json.loads(query('EXPLAIN (ANALYZE, FORMAT JSON) '+execute_sql)[0][0])[0]
                assert analyzed['Planning Path'] == 'native' and analyzed['Fallback'].startswith('disabled'), analyzed
                assert 'range_boundaries pending execution-time sampling' in analyzed['Distributed Plan'], analyzed
                assert analyzed['Actual Rows'] == len(complete_join_actual), analyzed
            query('SET plan_cache_mode=auto')

    checks = {
        'mixed_decimal_keys': check_mixed_decimal_keys,
        'date_expression_keys': check_date_expression_keys,
        'ordered_computed_keys': check_ordered_computed_keys,
    }
    if subcase in checks:
        checks[subcase]()
        return
    shape_ids = check_join_key_shapes_and_full_join_rejections()
    if subcase is None:
        for check in checks.values():
            check()
    if subcase in (None, 'prepared_computed_keys', 'prepared_generic_keys', 'prepared_custom_keys'):
        check_prepared_computed_keys()
    elif subcase not in (*shape_ids, 'join_key_shapes_and_full_join_rejections'):
        raise ValueError(f'unknown native join key subcase: {subcase}')
