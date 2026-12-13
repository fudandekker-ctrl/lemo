"""Native PG join keys scenarios, independent of other scenario sessions."""
from decimal import Decimal
import json


def run_join_keys(*, distributed_explain, native_expected, native_ordered_expected, numeric_bag, query, query_errors):
    # Non-Hash Join domains are complete native regions, never a
    # per-file approximation or an automatic retry through the old route.
    complete_join_from=' FROM business.native_values l {kind} JOIN business.native_values r ON '
    complete_join_cases=[]
    rejected_full_joins=[]
    for complete_join_kind in ['INNER','LEFT','RIGHT','FULL']:
        complete_join_base=complete_join_from.format(kind=complete_join_kind)
        complete_join_cases.extend([
            ('SELECT l.user_id,l.amount,r.user_id,r.amount'+complete_join_base+'l.user_id<r.user_id',True),
            ('SELECT l.user_id,l.amount,r.user_id,r.amount'+complete_join_base+'CAST(l.user_id AS DOUBLE PRECISION)=CAST(r.user_id AS DOUBLE PRECISION)',False),
            ("SELECT l.user_id,l.amount,r.user_id,r.amount"+complete_join_base+
             "CASE WHEN l.user_id<2 THEN 'low'::TEXT ELSE 'high'::TEXT END=CASE WHEN r.user_id<2 THEN 'low'::TEXT ELSE 'high'::TEXT END",'computed_hash')])
        computed_keys = [
            'SELECT l.user_id,l.amount,r.user_id,r.amount'+complete_join_base+'l.user_id+1::BIGINT=r.user_id',
            'SELECT l.user_id,l.amount,r.user_id,r.amount'+complete_join_base+
            'CAST(l.user_id AS NUMERIC(18,2))=CAST(r.user_id AS NUMERIC(18,2))',
        ]
        if complete_join_kind == 'FULL':
            rejected_full_joins.extend(computed_keys)
        else:
            complete_join_cases.extend((sql, False) for sql in computed_keys)
    for sql in rejected_full_joins:
        errors = query_errors(sql)
        assert any(error['C'] == '0A000' and
                   'Full BNLJ requires a consistent nonthrowing nonvolatile predicate without subqueries' in error['M']
                   for error in errors), (sql, errors)
    complete_join_cases.extend([
        ('SELECT l.user_id,l.amount,r.user_id,r.amount FROM business.native_values l FULL JOIN business.native_values r ON FALSE',True),
        ('SELECT l.user_id,l.amount,r.user_id,r.amount FROM business.native_values l FULL JOIN business.native_values r ON NULL::BOOLEAN',True),
        ('SELECT l.user_id,l.amount,r.user_id,r.amount FROM business.native_values l LEFT JOIN business.native_values r ON l.user_id<=r.user_id AND l.amount>10',True),
        ('SELECT l.user_id,l.amount,r.user_id,r.amount FROM business.native_values l LEFT JOIN business.native_values r ON l.user_id<=r.user_id WHERE l.amount>10',True),
        ('SELECT l.user_id,r.amount FROM business.native_values l FULL JOIN business.native_empty r ON l.user_id<r.user_id',False),
        ('SELECT l.user_id,r.amount FROM business.native_empty l RIGHT JOIN business.native_values r ON l.user_id<r.user_id',False),
        ('SELECT count(*),count(l.amount),count(r.amount) FROM business.native_empty l FULL JOIN business.native_empty r ON l.user_id<r.user_id',False),
        ('SELECT a.user_id,b.amount,c.amount FROM business.native_values a JOIN business.native_values b ON a.user_id=b.user_id LEFT JOIN business.native_values c ON b.amount<c.amount',True),
        ('SELECT l.user_id,count(*),count(r.amount),CAST(sum(r.amount) AS NUMERIC(38,0)) FROM business.native_values l FULL JOIN business.native_values r ON l.user_id<r.user_id GROUP BY l.user_id',False)])
    for complete_join_body,complete_join_needs_gather in complete_join_cases:
        complete_join_actual=query(complete_join_body)
        complete_join_expected=native_expected(complete_join_body)
        assert numeric_bag(complete_join_actual)==numeric_bag(complete_join_expected.elements()),(complete_join_body,complete_join_actual,complete_join_expected)
        if complete_join_needs_gather=='computed_hash':
            # Keep the public Shuffle override path; default rows were checked above.
            distributed_explain(complete_join_body,join_strategy='shuffle')
        else:
            distributed_explain(complete_join_body)
    # The explicit cast of a row-dependent text value must reach DuckDB.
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
    complete_join_ordered='SELECT l.user_id,l.amount,r.user_id,r.amount FROM business.native_values l FULL JOIN business.native_values r ON l.user_id<r.user_id ORDER BY COALESCE(l.user_id,r.user_id) NULLS LAST,l.amount NULLS FIRST,r.user_id NULLS FIRST,r.amount NULLS FIRST LIMIT 7 OFFSET 2'
    complete_join_actual=query(complete_join_ordered)
    assert [tuple(None if value is None else Decimal(value) for value in row) for row in complete_join_actual]==native_ordered_expected(complete_join_ordered),(complete_join_ordered,complete_join_actual)
    complete_join_parameter='SELECT l.user_id,l.amount,r.user_id,r.amount FROM business.native_values l FULL JOIN business.native_values r ON l.user_id<r.user_id AND r.user_id>$1 AND $2 ORDER BY COALESCE(l.user_id,r.user_id) NULLS LAST,l.amount NULLS FIRST,r.user_id NULLS FIRST,r.amount NULLS FIRST'
    for complete_join_cache in ['force_generic_plan','force_custom_plan']:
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
    print('PASS native distributed Join regions: unsupported FULL planning errors, non-equi/computed keys, outer NULL/duplicates/empty, ON/WHERE, aggregate/Top-N and generic/custom parameter rebinding',flush=True)
