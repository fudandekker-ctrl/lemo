"""Read-only resident assertions shared by isolated and pooled execution."""
from collections import Counter
from decimal import Decimal
import json
import math
import struct
from test_pg_custom_scan import packet
from pg_native_query_checks import assert_composition as assert_native_wire_composition
import shlex


def run_conditional_decimal_avg(*, subcase, native_baseline, native_oracle, root):
    average_evidence=[]
    # Unconstrained NULL must not turn fractional CASE/COALESCE input
    # into DECIMAL(38,0) before SUM. Explicit fixed types still bind.
    for precision,scale in [(5,2),(7,2),(9,9),(18,18)]:
        value='d'+str(precision)+'_'+str(scale)
        for case_id, expression in (
            ('searched_case_nullable_else', 'CASE WHEN id=0 THEN '+value+' ELSE NULL END'),
            ('searched_case_nullable_then', 'CASE WHEN id=0 THEN NULL ELSE '+value+' END'),
            ('simple_case', 'CASE id WHEN 0 THEN '+value+' ELSE NULL END'),
            ('coalesce_nullable_rhs', 'COALESCE('+value+',NULL)'),
            ('coalesce_nullable_lhs', 'COALESCE(NULL,'+value+')'),
            ('explicit_scale_zero_null', 'CASE WHEN id=0 THEN '+value+' ELSE NULL::DECIMAL(38,0) END'),
            ('explicit_scale_zero_cast', 'CAST(CASE WHEN id=0 THEN '+value+' ELSE NULL END AS DECIMAL(38,0))'),
        ):
            if subcase not in (None, value + '_' + case_id):
                continue
            sql='SELECT SUM('+expression+') FROM business.demand_avg'
            average_evidence.append(native_baseline(sql,reference=sql.replace('business.demand_avg','demand_avg')))
        for case_id, predicate in (
            ('all_null_rows', 'id=2'),
            ('empty_input', 'id<0'),
        ):
            if subcase not in (None, value + '_' + case_id):
                continue
            sql='SELECT SUM(CASE WHEN id>=0 THEN '+value+' ELSE NULL END) FROM business.demand_avg WHERE '+predicate
            average_evidence.append(native_baseline(sql,reference=sql.replace('business.demand_avg','demand_avg')))
    for precision,scale in [(5,2),(7,2),(9,9),(18,0),(18,18)]:
        value='d'+str(precision)+'_'+str(scale)
        for aggregate_id, aggregate in (
            ('avg', 'AVG('+value+')'),
            ('distinct_avg', 'AVG(DISTINCT '+value+')'),
            ('filtered_avg', 'AVG('+value+') FILTER(WHERE id<>1)'),
        ):
            producer='SELECT '+aggregate+' FROM business.demand_avg'
            for case_id, sql in (
                ('case_with_global_count', 'SELECT CASE WHEN (SELECT COUNT(*) FROM business.demand_avg)>0 THEN ('+producer+') ELSE 7 END'),
                ('case_with_row_predicate', 'SELECT CASE WHEN id=0 THEN ('+producer+') ELSE 7 END FROM business.demand_avg ORDER BY id'),
                ('coalesce_empty_then_aggregate', 'SELECT COALESCE(('+producer+' WHERE id<0),('+producer+'))'),
                ('scalar_all_null_rows', 'SELECT ('+producer+' WHERE id=2)'),
                ('values_coalesce', 'VALUES (COALESCE(('+producer+' WHERE id<0),('+producer+')))'),
            ):
                if subcase not in (None, f'{value}_{aggregate_id}_{case_id}'):
                    continue
                average_evidence.append(native_baseline(sql,reference=sql.replace('business.demand_avg','demand_avg')))
    # Native Binder owns accumulator typing and conditional evaluation.
    for case_id, accumulator in (
        ('unadmitted_narrow_avg', 'AVG(d4_2)'),
        ('unadmitted_wide_avg', 'AVG(d19_2)'),
        ('unadmitted_max_precision_avg', 'AVG(d38_0)'),
        ('skipped_decimal_sum', 'SUM(d7_2)'),
        ('skipped_cast_avg', 'AVG(CAST(d18_0 AS DECIMAL(7,2)))'),
        ('skipped_throwing_cast_avg', 'AVG(CAST(MOD(id,0) AS DECIMAL(7,2)))'),
    ):
        if subcase not in (None, case_id):
            continue
        sql='SELECT CASE WHEN (SELECT COUNT(*) FROM business.demand_avg)>0 THEN 7 ELSE (SELECT '+accumulator+' FROM business.demand_avg) END'
        average_evidence.append(native_baseline(sql,reference=sql.replace('business.demand_avg','demand_avg')))
    grouped='SELECT AVG(d7_2) FROM business.demand_avg GROUP BY id'
    for case_id, condition in (
        ('skipped_grouped_scalar', '>0'),
        ('demanded_grouped_scalar', '=0'),
    ):
        if subcase not in (None, case_id):
            continue
        sql='SELECT CASE WHEN (SELECT COUNT(*) FROM business.demand_avg)'+condition+' THEN 7 ELSE ('+grouped+') END'
        reference = sql.replace('business.demand_avg', 'demand_avg')
        if case_id == 'demanded_grouped_scalar':
            average_evidence.append(native_oracle(sql, reference=reference,
                error=('21000', 'SCALAR_SUBQUERY_TOO_MANY_ROWS'), reference_error='more than one row'))
        else:
            average_evidence.append(native_baseline(sql, reference=reference))
    if subcase is not None and not average_evidence:
        raise ValueError(f'unknown conditional-decimal-avg subcase: {subcase}')
    (root/'conditional-decimal-avg-acceptance.json').write_text(json.dumps(average_evidence,indent=2)+'\n')
    print('PASS conditional bounded DECIMAL AVG and retained error boundaries',flush=True)


def run_quantified_subquery(*, subcase, db, typed, literal, query, root, worker_endpoint, peer_endpoint, money, real_file):
    evidence=[]
    operators = (
        ('equal', '='), ('not_equal', '<>'), ('less_than', '<'),
        ('less_or_equal', '<='), ('greater_than', '>'), ('greater_or_equal', '>='),
    )
    routing_evidence=[]
    outer=' FROM business.items a JOIN business.items c ON a.id=c.id CROSS JOIN business.money m'
    rhs='SELECT b.id FROM business.items b WHERE b.id<3'
    routing_queries = [
        ('in_filter', 'SELECT a.id,m.id'+outer+' WHERE a.id IN ('+rhs+') ORDER BY 1,2'),
        ('not_in_filter', 'SELECT a.id,m.id'+outer+' WHERE a.id NOT IN ('+rhs+') ORDER BY 1,2'),
        ('in_and_not_in_projection', 'SELECT a.id,m.id,a.id IN ('+rhs+'),a.id NOT IN ('+rhs+')'+outer+' ORDER BY 1,2'),
        ('disjunctive_filter', 'SELECT a.id,m.id'+outer+' WHERE a.id=8 OR a.id IN ('+rhs+') ORDER BY 1,2'),
        ('false_conjunction', 'SELECT a.id,m.id'+outer+' WHERE false AND a.id IN ('+rhs+') ORDER BY 1,2'),
        ('nested_in', 'SELECT a.id,m.id'+outer+' WHERE a.id IN (SELECT b.id FROM business.items b WHERE b.id IN (SELECT id FROM business.money)) ORDER BY 1,2'),
        ('shared_materialized_rhs', 'WITH x AS MATERIALIZED (SELECT id FROM business.items WHERE id<3) SELECT a.id,m.id'+outer+' WHERE a.id IN (SELECT id FROM x) AND a.id IN (SELECT id FROM x) ORDER BY 1,2'),
    ]
    for quantifier in ['ANY','ALL']:
        for rhs_id, condition in (('empty_rhs', 'false'), ('first_row', 'id=0'), ('first_four_rows', 'id<4')):
            sql = ('SELECT a.id,m.id,a.amount = '+quantifier+
                   ' (SELECT amount FROM business.items WHERE '+condition+')'+outer+' ORDER BY 1,2')
            routing_queries.append((quantifier.lower() + '_' + rhs_id, sql))
    for case_id, sql in routing_queries:
        if subcase not in (None, case_id):
            continue
        wanted=db.execute(sql.replace('business.items','read_parquet('+literal(typed)+')').replace('business.money','money')).fetchall()
        expected=[[None if v is None else 't' if v is True else 'f' if v is False else str(v) for v in row] for row in wanted]
        actual=query(sql);assert actual==expected,(sql,actual,expected)
        saved=query('SELECT pg_catalog.lemo_compile('+literal(sql)+')')[0][0]
        assert '__parameter_' not in saved and '__domain_' not in saved,(sql,saved)
        routing_evidence.append({'sql':sql,'rows':len(actual),'no_generated_parameter_domain':True})
    # Real RHS references still take the existing correlated lowering.
    for quantifier in ['ANY','ALL']:
        if subcase not in (None, quantifier.lower() + '_correlated_rhs'):
            continue
        sql='SELECT a.id,a.amount = '+quantifier+' (SELECT b.amount FROM business.items b WHERE b.active=a.active) FROM business.items a ORDER BY a.id'
        expected=[[str(row[0]),None if row[1] is None else 't' if row[1] else 'f'] for row in db.execute(sql.replace('business.items','read_parquet('+literal(typed)+')')).fetchall()]
        actual=query(sql);assert actual==expected,(sql,actual,expected)
        routing_evidence.append({'sql':sql,'rows':len(actual),'correlated_rhs':True})
    (root/'in-subquery-routing-acceptance.json').write_text(json.dumps(routing_evidence,indent=2)+'\n')
    for quantifier in ['ANY','ALL']:
        for op_id, operator in operators:
            for rhs_id, condition in (
                ('mixed_values', 'id<6'), ('empty_rhs', 'false'), ('first_row', 'id=0'),
                ('first_three_rows', 'id<3'), ('second_row', 'id=1'),
            ):
                case_id = f'{quantifier.lower()}_{op_id}_{rhs_id}'
                if subcase not in (None, case_id):
                    continue
                sql='SELECT id,amount '+operator+' '+quantifier+' (SELECT amount FROM business.items WHERE '+condition+') AS result FROM business.items ORDER BY id'
                oracle=sql.replace('business.items','read_parquet('+literal(typed)+')')
                wanted=[[str(r[0]),None if r[1] is None else 't' if r[1] else 'f'] for r in db.execute(oracle).fetchall()]
                actual=query(sql)
                assert actual==wanted,(sql,actual,wanted)
                evidence.append(sql)
    for quantifier in ['ANY','ALL']:
        for rhs_id, condition in (('empty_rhs', 'false'), ('first_three_rows', 'id<3'), ('first_row', 'id=0')):
            if subcase not in (None, 'null_operand_' + quantifier.lower() + '_' + rhs_id):
                continue
            sql='SELECT id,NULL::bigint = '+quantifier+' (SELECT amount FROM business.items WHERE '+condition+') AS result FROM business.items ORDER BY id'
            wanted=[[str(r[0]),None if r[1] is None else 't' if r[1] else 'f'] for r in db.execute(sql.replace('business.items','read_parquet('+literal(typed)+')')).fetchall()]
            assert query(sql)==wanted,sql;evidence.append(sql)
    for type_id, table, path, value in (
        ('label', 'items', typed, 'label'), ('day', 'items', typed, 'day'),
        ('price', 'money', money, 'price'), ('real', 'real_numbers', real_file, 'value'),
    ):
        for quantifier in ['ANY','ALL']:
            for op_id, operator in operators:
                case_id = f'{type_id}_{quantifier.lower()}_{op_id}'
                if subcase not in (None, case_id):
                    continue
                sql='SELECT id,'+value+' '+operator+' '+quantifier+' (SELECT '+value+' FROM business.'+table+' WHERE id<3) AS result FROM business.'+table+' ORDER BY id'
                wanted=[[str(r[0]),None if r[1] is None else 't' if r[1] else 'f'] for r in db.execute(sql.replace('business.'+table,'read_parquet('+literal(path)+')')).fetchall()]
                assert query(sql)==wanted,sql;evidence.append(sql)
    if subcase in (None, 'materialized_cte_all_filter_and_slice'):
        sql='WITH x AS MATERIALIZED (SELECT amount FROM business.items WHERE id<5) SELECT id FROM business.items WHERE amount>=ALL(SELECT amount FROM x WHERE amount IS NOT NULL) ORDER BY id LIMIT 3'
        wanted=[[str(r[0])] for r in db.execute(sql.replace('business.items','read_parquet('+literal(typed)+')')).fetchall()]
        assert query(sql)==wanted,sql;evidence.append(sql)
    if subcase is not None and not (evidence or routing_evidence):
        raise ValueError(f'unknown quantified-subquery subcase: {subcase}')
    (root/'quantified-subquery-acceptance.json').write_text(json.dumps({'queries':evidence,'workers':[worker_endpoint,peer_endpoint],'partitions':3},indent=2)+'\n')
    print('PASS comparison ANY/ALL '+str(len(evidence))+' NULL/empty/duplicate/CTE queries',flush=True)


def run_window_frames(*, subcase, db, client, query, literal, typed, native_baseline, root, worker_endpoint, peer_endpoint):
    import duckdb
    evidence=[]
    exclusions=['NO OTHERS','CURRENT ROW','GROUP','TIES']
    frames = (
        ('unbounded_prefix', 'UNBOUNDED PRECEDING AND CURRENT ROW', None, 0),
        ('one_preceding', '1 PRECEDING AND CURRENT ROW', -1, 0),
        ('one_following', 'CURRENT ROW AND 1 FOLLOWING', 0, 1),
        ('neighbors', '1 PRECEDING AND 1 FOLLOWING', -1, 1),
        ('current_group', 'CURRENT ROW AND CURRENT ROW', 0, 0),
        ('previous_groups', '2 PRECEDING AND 1 PRECEDING', -2, -1),
        ('reversed_empty', '1 PRECEDING AND 2 PRECEDING', -1, -2),
        ('saturated_following', '9223372036854775807 FOLLOWING AND UNBOUNDED FOLLOWING', 9223372036854775807, None),
    )
    group_formula_count = 0
    base = None
    for descending in [False,True]:
        direction = 'desc' if descending else 'asc'
        if subcase is not None and not subcase.startswith(direction + '_'):
            continue
        # Derive peer groups from the fixture, independently of the PG scan under test.
        if base is None:
            base = db.execute('SELECT id, amount, active FROM read_parquet(?)', [str(typed)]).fetchall()
        ordered = sorted(base, key=lambda row: (row[2] is not None, row[2]), reverse=descending)
        peers=[]
        for row in ordered:
            if not peers or peers[-1][0][2]!=row[2]:peers.append([])
            peers[-1].append(row)
        for frame_id, frame, start, end in frames:
            for exclusion in exclusions:
                case_id = f"{direction}_{frame_id}_{exclusion.lower().replace(' ', '_')}"
                if subcase not in (None, case_id):
                    continue
                group_formula_count += 1
                expected={}
                for group,rows in enumerate(peers):
                    lo=0 if start is None else max(0,group+start)
                    hi=len(peers)-1 if end is None else min(len(peers)-1,group+end)
                    selected=[row for g in range(lo,hi+1) for row in peers[g]] if lo<=hi else []
                    for row in rows:
                        chosen=[candidate[1] for candidate in selected if
                                (exclusion!='CURRENT ROW' or candidate[0]!=row[0]) and
                                (exclusion!='GROUP' or candidate[2]!=row[2]) and
                                (exclusion!='TIES' or candidate[2]!=row[2] or candidate[0]==row[0])]
                        expected[row[0]]=[None if not chosen else str(sum(chosen)),str(len(chosen)),None if not chosen else str(min(chosen)),None if not chosen else str(max(chosen))]
                spec='ORDER BY active '+('DESC NULLS LAST' if descending else 'ASC NULLS FIRST')+' GROUPS BETWEEN '+frame+' EXCLUDE '+exclusion
                sql='SELECT id,SUM(amount) OVER w,COUNT(*) OVER w,MIN(amount) OVER w,MAX(amount) OVER w FROM business.items WINDOW w AS ('+spec+') ORDER BY id'
                wanted=[[str(i)]+expected[i] for i in sorted(expected)]
                actual=query(sql);assert actual==wanted,(sql,actual,wanted);evidence.append(sql)
    for frame_id, unit, frame in (
        ('rows_full', 'ROWS', 'UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING'),
        ('rows_current', 'ROWS', 'CURRENT ROW AND CURRENT ROW'),
        ('range_prefix', 'RANGE', 'UNBOUNDED PRECEDING AND CURRENT ROW'),
    ):
        for exclusion in exclusions:
            case_id = f"{frame_id}_{exclusion.lower().replace(' ', '_')}"
            if subcase not in (None, case_id):
                continue
            sql='SELECT id,SUM(amount) OVER w,COUNT(*) OVER w,RANK() OVER w,CUME_DIST() OVER w FROM business.items WINDOW w AS (ORDER BY active NULLS FIRST '+unit+' BETWEEN '+frame+' EXCLUDE '+exclusion+') ORDER BY id'
            wanted=db.execute(sql.replace('business.items','read_parquet('+literal(typed)+')')).fetchall()
            actual=query(sql)
            normalized=[[int(r[0]),None if r[1] is None else Decimal(r[1]),int(r[2]),int(r[3]),float(r[4])] for r in actual]
            assert normalized==[list(r) for r in wanted],(sql,actual,wanted);evidence.append(sql)
    if subcase in (None, 'mixed_partitioned_group_window'):
        sql='SELECT id,SUM(amount) OVER w,LAG(id) OVER w,ROW_NUMBER() OVER w FROM business.items WINDOW w AS (PARTITION BY active ORDER BY id GROUPS BETWEEN 1 PRECEDING AND 1 FOLLOWING EXCLUDE CURRENT ROW) ORDER BY id'
        wanted=db.execute(sql.replace('business.items','read_parquet('+literal(typed)+')')).fetchall()
        actual=query(sql);assert [[int(r[0]),None if r[1] is None else Decimal(r[1]),None if r[2] is None else int(r[2]),int(r[3])] for r in actual]==[list(r) for r in wanted],(actual,wanted);evidence.append(sql)
        saved=query('SELECT pg_catalog.lemo_compile('+literal(sql)+')')[0][0]
        envelope=shlex.split(saved)
        assert len(envelope)==2 and envelope[0]=='LEMO_NATIVE_QUERY',saved[:100]
        assert envelope[1].splitlines()[0]=='LEMO_NATIVE_COMPOSITION',saved[:100]
        (root/'window-frames.bound').write_text(saved)
    if subcase in (None, 'prepared_group_offsets_and_invalid_values'):
        query('PREPARE group_offset(bigint) AS SELECT id,COUNT(*) OVER(ORDER BY active GROUPS BETWEEN $1 PRECEDING AND CURRENT ROW EXCLUDE TIES) FROM business.items ORDER BY id')
        for offset in ['0','1','9223372036854775807']:
            wanted=db.execute('SELECT id,COUNT(*) OVER(ORDER BY active GROUPS BETWEEN '+offset+' PRECEDING AND CURRENT ROW EXCLUDE TIES) FROM read_parquet('+literal(typed)+') ORDER BY id').fetchall()
            assert [[int(v) for v in row] for row in query('EXECUTE group_offset('+offset+')')]==[list(row) for row in wanted]
        reference='SELECT id,COUNT(*) OVER(ORDER BY active GROUPS BETWEEN CAST(NULL AS BIGINT) PRECEDING AND CURRENT ROW EXCLUDE TIES) FROM read_parquet('+literal(typed)+') ORDER BY id'
        evidence.append(native_baseline('EXECUTE group_offset(NULL)',reference=reference))
        try:
            db.execute(reference.replace('CAST(NULL AS BIGINT)','CAST(-1 AS BIGINT)')).fetchall()
        except duckdb.OutOfRangeException as failure:
            assert 'Invalid GROUPS PRECEDING value' in str(failure),failure
        else:
            raise AssertionError('native GROUPS oracle accepted a negative offset')
        rows,errors,_,_=client.query('EXECUTE group_offset(-1)')
        assert not rows and len(errors)==1 and errors[0]['C']=='XX000' and \
            'Invalid GROUPS PRECEDING value' in errors[0]['M'],(rows,errors)
        evidence.append('EXECUTE group_offset(-1)')
        query('DEALLOCATE group_offset')
    for case_id, condition in (('empty_input', 'false'), ('singleton_excludes_own_group', 'id=0')):
        if subcase not in (None, case_id):
            continue
        request='SELECT id,SUM(amount) OVER(ORDER BY id GROUPS BETWEEN 1 PRECEDING AND CURRENT ROW EXCLUDE GROUP) FROM business.items WHERE '+condition+' ORDER BY id'
        wanted=db.execute(request.replace('business.items','read_parquet('+literal(typed)+')')).fetchall()
        assert [[int(row[0]),None if row[1] is None else Decimal(row[1])] for row in query(request)]==[list(row) for row in wanted];evidence.append(request)
    if subcase is not None and not (evidence):
        raise ValueError(f'unknown window-frames subcase: {subcase}')
    (root/'window-frames-acceptance.json').write_text(json.dumps({'queries':evidence,'independent_group_formulas':group_formula_count,'workers':[worker_endpoint,peer_endpoint],'partitions':3},indent=2)+'\n')
    print('PASS GROUPS/EXCLUDE '+str(len(evidence))+' SQL cases, independent peers, parameters, errors, mixed windows',flush=True)




def run_native_generators(*, subcase, client, db, failed, file, literal, query, root):
    if subcase is not None and subcase not in (
        'series_ordinality_integer_default_step',
        'series_ordinality_integer_ascending_step',
        'series_ordinality_integer_descending_step',
        'series_ordinality_integer_equal_positive_step',
        'series_ordinality_integer_equal_negative_step',
        'series_ordinality_integer_inverted_ascending',
        'series_ordinality_integer_inverted_descending',
        'series_ordinality_integer_null_start',
        'series_ordinality_integer_null_stop',
        'series_ordinality_integer_null_start_with_step',
        'series_ordinality_integer_null_stop_with_step',
        'series_ordinality_integer_null_step',
        'series_ordinality_bigint_default_step',
        'series_ordinality_bigint_ascending_step',
        'series_ordinality_bigint_descending_step',
        'series_ordinality_bigint_equal_positive_step',
        'series_ordinality_bigint_equal_negative_step',
        'series_ordinality_bigint_inverted_ascending',
        'series_ordinality_bigint_inverted_descending',
        'series_ordinality_bigint_null_start',
        'series_ordinality_bigint_null_stop',
        'series_ordinality_bigint_null_start_with_step',
        'series_ordinality_bigint_null_stop_with_step',
        'series_ordinality_bigint_null_step',
        'typed_series_and_ordinality', 'series_rows_from_integer_ascending_value',
        'series_rows_from_integer_ascending_ordinality',
        'series_rows_from_integer_descending_value',
        'series_rows_from_integer_descending_ordinality',
        'series_rows_from_integer_empty_value',
        'series_rows_from_integer_empty_ordinality',
        'series_rows_from_integer_null_start_value',
        'series_rows_from_integer_null_start_ordinality',
        'series_rows_from_bigint_ascending_value',
        'series_rows_from_bigint_ascending_ordinality',
        'series_rows_from_bigint_descending_value',
        'series_rows_from_bigint_descending_ordinality',
        'series_rows_from_bigint_empty_value',
        'series_rows_from_bigint_empty_ordinality',
        'series_rows_from_bigint_null_start_value',
        'series_rows_from_bigint_null_start_ordinality',
        'rows_from_protocol', 'series_qualified_integer_singleton_direct',
        'series_qualified_integer_singleton_rows_from',
        'series_qualified_integer_empty_direct',
        'series_qualified_integer_empty_rows_from',
        'series_qualified_bigint_empty_direct',
        'series_qualified_bigint_empty_rows_from',
        'series_qualified_bigint_null_stop_direct',
        'series_qualified_bigint_null_stop_rows_from',
        'qualified_series_column_names', 'series_mixed_integer_controls_ascending',
        'series_mixed_integer_controls_descending',
        'mixed_integer_controls',
        'series_descending_integer_ordinality',
        'series_descending_integer_filtered',
        'series_descending_bigint_ordinality',
        'series_descending_bigint_filtered',
        'descending_ordinality_and_filter', 'series_bigint_descending_upper',
        'series_bigint_descending_lower',
        'bigint_descending_boundaries', 'series_extrema_integer_upper_ascending',
        'series_extrema_integer_upper_descending',
        'series_extrema_integer_lower_ascending',
        'series_extrema_integer_lower_descending',
        'series_extrema_bigint_upper_ascending',
        'series_extrema_bigint_upper_descending',
        'series_extrema_bigint_lower_ascending',
        'series_extrema_bigint_lower_descending',
        'typed_integer_extrema', 'ascending_step',
        'descending_step', 'single_value_ordinality', 'ordinality_column_oids', 'ordinality_column_oids_integer', 'ordinality_column_oids_bigint', 'bigint_upper_boundary',
        'bigint_lower_boundary', 'unsupported_unnest', 'project_set_zero_step', 'count_requires_project_set_evaluation',
        'input_cast_error_precedes_zero_step_and_session_recovers', 'series_multiple_projection_rejected',
        'series_multiple_rows_from_rejected',
        'rows_from_supported_after_multiple_generators_rejected', 'unsupported_numeric_series', 'unsupported_numeric_step',
        'unsupported_timestamp_series', 'unsupported_timestamptz_series', 'unsupported_timestamptz_with_timezone', 'null_integer_start_with_zero_step',
        'null_bigint_stop_with_zero_step', 'null_step', 'from_limit_zero_step', 'from_filtered_zero_step',
        'from_ordinality_limit_zero_step', 'count_demands_from_zero_step', 'demanded_bigint_ordinality_zero_step', 'project_set_filtered_zero_step',
        'project_set_limit_zero_step', 'from_zero_step', 'scalar_projection_zero_step', 'window_single_partition',
        'materialized_series_shared_gather', 'distinct_on_unspecified_tie', 'sort_after_global_aggregation', 'sort_after_empty_global_aggregation',
        'group_by_expanded_value', 'carry_original_window_row_numbers', 'window_over_expanded_values', 'distinct_expanded_values',
        'distinct_on_then_project_set', 'count_expanded_values', 'count_empty_zero_step_projection', 'distinct_on_expanded_values',
        'expanded_values_offset', 'count_large_correlated_expansion', 'default_series', 'descending_series',
        'empty_series', 'negative_step_ordinality', 'sparse_filter', 'aggregate_series',
        'window_multiple_partitions', 'cross_join_series', 'ordered_slice', 'left_join_empty_series',
        'cross_join_series_sources', 'filter_per_input_ordinality', 'repeat_and_null_bounds', 'null_control_with_input',
        'bare_series_projection', 'command_tag_and_type_for_empty_or_singleton', 'series_projection_integer_singleton', 'series_projection_integer_empty', 'series_projection_integer_null_start', 'series_projection_bigint_singleton', 'series_projection_bigint_empty', 'series_projection_bigint_null_start', 'carry_input_rows', 'null_control_suppresses_zero_step',
        'arithmetic_and_global_order', 'descending_global_order', 'global_order_with_empty_input', 'cast_expanded_value',
        'reuse_identical_generators', 'sorted_billion_row_series_limit', 'billion_row_series_limit', 'prepared_series_reuse_and_error_recovery', 'prepared_series_custom_integer_2_arguments', 'prepared_series_custom_integer_3_arguments', 'prepared_series_custom_bigint_2_arguments', 'prepared_series_custom_bigint_3_arguments', 'prepared_series_generic_integer_2_arguments', 'prepared_series_generic_integer_3_arguments', 'prepared_series_generic_bigint_2_arguments', 'prepared_series_generic_bigint_3_arguments',
        'prepared_series_permission_revocation', 'prepared_series_permission_revocation_execute', 'prepared_series_permission_revocation_limit_zero',
    ):
        raise ValueError(f'unknown native-generators subcase: {subcase}')
    query('SET lemo.query_partitions=5')
    evidence=[]
    def generator_check(sql,reference=None,expected=None):
        rows,errors,desc,_=client.query(sql);assert not errors,(sql,errors)
        if expected is None:expected=db.execute((reference or sql).replace('business.orders','read_parquet('+literal(file)+')')).fetchall()
        wanted=[[None if value is None else 't' if value is True else 'f' if value is False else str(value) for value in row] for row in expected]
        assert rows==wanted,(sql,rows,wanted)
        evidence.append({'sql':sql,'rows':len(rows)})
        return desc
    if subcase in (None, 'typed_series_and_ordinality') or subcase.startswith('series_ordinality_'):
        for sql_type, oid in (('INTEGER', 23), ('BIGINT', 20)):
            for shape, arguments, expected in (
                ('default_step', (1, 3), [(1,), (2,), (3,)]),
                ('ascending_step', (1, 4, 2), [(1,), (3,)]),
                ('descending_step', (4, 1, -2), [(4,), (2,)]),
                ('equal_positive_step', (2, 2, 3), [(2,)]),
                ('equal_negative_step', (2, 2, -3), [(2,)]),
                ('inverted_ascending', (3, 1, 2), []),
                ('inverted_descending', (1, 3, -2), []),
                ('null_start', (None, 3), []),
                ('null_stop', (1, None), []),
                ('null_start_with_step', (None, 3, 1), []),
                ('null_stop_with_step', (1, None, 1), []),
                ('null_step', (1, 3, None), []),
            ):
                if subcase not in (None, 'typed_series_and_ordinality', f'series_ordinality_{sql_type.lower()}_{shape}'):
                    continue
                controls = ','.join(f"CAST({'NULL' if value is None else value} AS {sql_type})"
                                    for value in arguments)
                sql = f'SELECT v FROM generate_series({controls}) WITH ORDINALITY AS s(v,n) ORDER BY n'
                desc = generator_check(sql, expected=expected)
                assert struct.unpack_from('!H', desc)[0] == 1, (sql, desc)
                name_end = desc.index(b'\0', 2)
                assert struct.unpack_from('!I', desc, name_end + 7)[0] == oid, (sql, desc)
    if subcase in (None, 'rows_from_protocol') or subcase.startswith('series_rows_from_'):
        for shape, controls, value_oid, expected in (
            ('integer_ascending', "1,3", 23, [(1, 1), (2, 2), (3, 3)]),
            ('integer_descending', "3,1,-1", 23, [(3, 1), (2, 2), (1, 3)]),
            ('integer_empty', "3,1", 23, []),
            ('integer_null_start', "NULL::INTEGER,1", 23, []),
            ('bigint_ascending', "1::BIGINT,3::BIGINT", 20, [(1, 1), (2, 2), (3, 3)]),
            ('bigint_descending', "3::BIGINT,1::BIGINT,-1::BIGINT", 20, [(3, 1), (2, 2), (1, 3)]),
            ('bigint_empty', "3::BIGINT,1::BIGINT", 20, []),
            ('bigint_null_start', "NULL::BIGINT,1::BIGINT", 20, []),
        ):
            for ordinality, projection, alias in (
                ("", "v", "s(v)"),
                (" WITH ORDINALITY", "v,n", "s(v,n)"),
            ):
                form = 'ordinality' if ordinality else 'value'
                if subcase not in (None, 'rows_from_protocol', f'series_rows_from_{shape}_{form}'):
                    continue
                ordering = "n" if ordinality else ("v DESC" if ",-1" in controls else "v")
                sql = (
                    f"SELECT {projection} FROM ROWS FROM(generate_series({controls}))"
                    f"{ordinality} AS {alias} ORDER BY {ordering}"
                )
                columns = ((b"v", value_oid), (b"n", 20)) if ordinality else ((b"v", value_oid),)
                wanted = expected if ordinality else [(value,) for value, _ in expected]
                desc = generator_check(sql, expected=wanted)
                assert struct.unpack_from("!H", desc)[0] == len(columns), (sql, desc)
                offset = 2
                for name, oid in columns:
                    end = desc.index(b"\0", offset)
                    assert desc[offset:end] == name, (sql, desc)
                    assert struct.unpack_from("!I", desc, end + 7)[0] == oid, (sql, desc)
                    offset = end + 19
    if subcase in (None, 'qualified_series_column_names') or subcase.startswith('series_qualified_'):
        for shape, controls, value_oid, expected in (
            ('integer_singleton', '2,2', 23, [(2, 1)]),
            ('integer_empty', '2,1', 23, []),
            ('bigint_empty', '2::BIGINT,1::BIGINT', 20, []),
            ('bigint_null_stop', '1,NULL::BIGINT', 20, []),
        ):
            function = f"pg_catalog.generate_series({controls})"
            for form, source in (('direct', function), ('rows_from', f"ROWS FROM({function})")):
                if subcase not in (None, 'qualified_series_column_names', f'series_qualified_{shape}_{form}'):
                    continue
                sql = f"SELECT * FROM {source} WITH ORDINALITY"
                desc = generator_check(sql, expected=expected)
                assert desc and struct.unpack_from('!H', desc)[0] == 2, (sql, desc)
                offset = 2
                for expected_name, oid in ((b'generate_series', value_oid), (b'ordinality', 20)):
                    end = desc.index(b'\0', offset)
                    assert desc[offset:end] == expected_name, (sql, desc)
                    assert struct.unpack_from('!I', desc, end + 7)[0] == oid, (sql, desc)
                    offset = end + 19
    if subcase in (None, 'mixed_integer_controls') or subcase.startswith('series_mixed_integer_controls_'):
        for shape, controls, expected in (
            ('ascending', '1::INTEGER,3::BIGINT', [(1, 1), (2, 2), (3, 3)]),
            ('descending', '3::BIGINT,1::INTEGER,-2::INTEGER', [(3, 1), (1, 2)]),
        ):
            if subcase not in (None, 'mixed_integer_controls', f'series_mixed_integer_controls_{shape}'):
                continue
            sql = (f'SELECT s.value,s.ordinality FROM generate_series({controls}) '
                   'WITH ORDINALITY AS s(value) ORDER BY s.ordinality')
            desc = generator_check(sql, expected=expected)
            offset = 2
            for expected_name in (b'value', b'ordinality'):
                end = desc.index(b'\0', offset)
                assert desc[offset:end] == expected_name, (sql, desc)
                assert struct.unpack_from('!I', desc, end + 7)[0] == 20, (sql, desc)
                offset = end + 19
    if subcase in (None, 'descending_ordinality_and_filter') or subcase.startswith('series_descending_'):
        for sql_type in ('INTEGER', 'BIGINT'):
            controls = f'4::{sql_type},-4::{sql_type},-2::{sql_type}'
            source = f'FROM generate_series({controls}) WITH ORDINALITY AS s(v,n)'
            if subcase in (None, 'descending_ordinality_and_filter', f'series_descending_{sql_type.lower()}_ordinality'):
                generator_check(
                    f'SELECT v,n {source} ORDER BY n',
                    expected=[(4, 1), (2, 2), (0, 3), (-2, 4), (-4, 5)],
                )
            if subcase in (None, 'descending_ordinality_and_filter', f'series_descending_{sql_type.lower()}_filtered'):
                generator_check(
                    f'SELECT v,n {source} WHERE v<>0 ORDER BY v',
                    expected=[(-4, 5), (-2, 4), (2, 2), (4, 1)],
                )
    if subcase in (None, 'bigint_descending_boundaries') or subcase.startswith('series_bigint_descending_'):
        for boundary, start, stop in (
            ('upper', 9223372036854775807, 9223372036854775805),
            ('lower', -9223372036854775806, -9223372036854775808),
        ):
            if subcase not in (None, 'bigint_descending_boundaries', f'series_bigint_descending_{boundary}'):
                continue
            generator_check(
                f"SELECT v,n FROM generate_series('{start}'::BIGINT,'{stop}'::BIGINT,-2::BIGINT) "
                "WITH ORDINALITY AS s(v,n) ORDER BY n",
                expected=[(start, 1), (stop, 2)],
            )
    if subcase in (None, 'typed_integer_extrema') or subcase.startswith('series_extrema_'):
        for kind, bits, oid in (("INTEGER", 32, 23), ("BIGINT", 64, 20)):
            lower, upper = -(1 << (bits - 1)), (1 << (bits - 1)) - 1
            for boundary, start, stop, step in (
                ('upper_ascending', upper - 1, upper, 1),
                ('upper_descending', upper, upper - 1, -1),
                ('lower_ascending', lower, lower + 1, 1),
                ('lower_descending', lower + 1, lower, -1),
            ):
                if subcase not in (None, 'typed_integer_extrema', f'series_extrema_{kind.lower()}_{boundary}'):
                    continue
                sql = (
                    f"SELECT v,n FROM generate_series('{start}'::{kind},'{stop}'::{kind},{step}::{kind}) "
                    "WITH ORDINALITY AS s(v,n) ORDER BY n"
                )
                desc = generator_check(sql, expected=[(start, 1), (stop, 2)])
                assert desc and struct.unpack_from("!H", desc)[0] == 2, (sql, desc)
                first_end = desc.index(b"\0", 2)
                assert struct.unpack_from("!I", desc, first_end + 7)[0] == oid, (sql, desc)
                second_end = desc.index(b"\0", first_end + 19)
                assert struct.unpack_from("!I", desc, second_end + 7)[0] == 20, (sql, desc)
    if subcase in (None, 'unsupported_unnest'):
        failed('SELECT * FROM pg_catalog.unnest(ARRAY[1,NULL,2])', '0A000')
    for case_id, scenario in (
        ('unsupported_numeric_series', "1.0::NUMERIC,2.0::NUMERIC"),
        ('unsupported_numeric_step', "1.0::NUMERIC,2.0::NUMERIC,0.5::NUMERIC"),
        ('unsupported_timestamp_series', "TIMESTAMP '2024-01-01',TIMESTAMP '2024-01-02',INTERVAL '1 day'"),
        ('unsupported_timestamptz_series', "TIMESTAMPTZ '2024-01-01 00:00:00+00',TIMESTAMPTZ '2024-01-02 00:00:00+00',INTERVAL '1 day'"),
        ('unsupported_timestamptz_with_timezone', "TIMESTAMPTZ '2024-01-01 00:00:00+00',TIMESTAMPTZ '2024-01-02 00:00:00+00',INTERVAL '1 day','UTC'"),
    ):
        if subcase not in (None, case_id):
            continue
        arguments = scenario
        sql = f"SELECT * FROM pg_catalog.generate_series({arguments})"
        tags = []
        rows, errors, description, _ = client.query(sql, command_tags=tags)
        assert [error["C"] for error in errors] == ["0A000"], (sql, errors)
        assert not rows and description is None and tags == [], (sql, rows, description, tags)
    range_window_sql=(
        'SELECT v,row_number() OVER(ORDER BY v),'
        'count(*) OVER(ORDER BY v ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING) '
        'FROM generate_series(-3,3) t(v) ORDER BY v')
    if subcase in (None, 'window_single_partition'):
        query('SET lemo.query_partitions=1')
        generator_check(range_window_sql)
        print('PASS native-generators Range Window with one partition',flush=True)
        query('SET lemo.query_partitions=5')
    for case_id, scenario in (
        ('default_series', 'SELECT * FROM generate_series(1,3)'),
        ('descending_series', 'SELECT * FROM generate_series(3,1,-1)'),
        ('empty_series', 'SELECT * FROM generate_series(3,1)'),
        ('negative_step_ordinality', 'SELECT * FROM generate_series(5,-5,-2) WITH ORDINALITY t(v,n) ORDER BY n'),
        ('sparse_filter', 'SELECT v FROM generate_series(-3000,3000) t(v) WHERE v%997=0 ORDER BY v'),
        ('aggregate_series', 'SELECT count(*),min(v),max(v) FROM generate_series(-3,3) t(v)'),
        ('window_multiple_partitions', range_window_sql),
        ('cross_join_series', 'SELECT o.user_id,s.v FROM business.orders o CROSS JOIN generate_series(1,3) s(v) WHERE o.user_id<2 ORDER BY 1,2'),
        ('ordered_slice', 'SELECT v FROM generate_series(1,7,2) t(v) ORDER BY v DESC LIMIT 2 OFFSET 1'),
    ):
        if subcase not in (None, case_id):
            continue
        sql = scenario
        generator_check(sql)
    if subcase in (None, 'materialized_series_shared_gather'):
        generator_check(
            'WITH x AS MATERIALIZED(SELECT v FROM generate_series(1,3) t(v)) '
            'SELECT v FROM x UNION ALL SELECT v FROM x ORDER BY v',
            expected=[(1,), (1,), (2,), (2,), (3,), (3,)])
        print('PASS native-generators shared Gather preserves both UNION ALL branches', flush=True)
    for case_id, scenario in (
        ('bigint_upper_boundary', "SELECT * FROM generate_series('9223372036854775806'::bigint,'9223372036854775807'::bigint)"),
        ('bigint_lower_boundary', "SELECT * FROM generate_series('-9223372036854775808'::bigint,'-9223372036854775807'::bigint)"),
    ):
        if subcase not in (None, case_id):
            continue
        sql = scenario
        generator_check(sql)
    if subcase in (None, 'left_join_empty_series'):
        for lateral in ("", "LATERAL "):
            generator_check(
                "SELECT o.user_id,s.v,s.n FROM business.orders o "
                f"LEFT JOIN {lateral}generate_series(2,1) WITH ORDINALITY AS s(v,n) ON TRUE "
                "WHERE o.user_id<2 ORDER BY o.user_id",
                expected=[(0, None, None), (1, None, None)],
            )
    if subcase in (None, 'cross_join_series_sources'):
        for lateral_source in ('generate_series(1,3) AS s(v)',
                               '(SELECT generate_series(1,3) AS v) AS s'):
            generator_check(
                'SELECT o.user_id,s.v FROM business.orders o CROSS JOIN LATERAL '
                f'{lateral_source} WHERE o.user_id<2 ORDER BY 1,2',
                expected=[(0, 1), (0, 2), (0, 3), (1, 1), (1, 2), (1, 3)],
            )
    for case_id, scenario in (
        ('null_integer_start_with_zero_step', 'SELECT * FROM generate_series(NULL::integer,3,0)'),
        ('null_bigint_stop_with_zero_step', 'SELECT * FROM generate_series(1,NULL::bigint,0)'),
        ('null_step', 'SELECT * FROM generate_series(1,3,NULL::integer)'),
        ('from_limit_zero_step', 'SELECT * FROM generate_series(1,3,0) LIMIT 0'),
        ('from_filtered_zero_step', 'SELECT * FROM generate_series(1,3,0) WHERE false'),
        ('from_ordinality_limit_zero_step', 'SELECT * FROM generate_series(1::bigint,3::bigint,0::bigint) WITH ORDINALITY LIMIT 0'),
    ):
        if subcase not in (None, case_id):
            continue
        sql = scenario
        generator_check(sql,expected=[])
    for case_id, scenario in (
        ('count_demands_from_zero_step', 'SELECT count(*) FROM generate_series(1,3,0)'),
        ('demanded_bigint_ordinality_zero_step', 'SELECT * FROM generate_series(1::bigint,3::bigint,0::bigint) WITH ORDINALITY'),
    ):
        if subcase not in (None, case_id):
            continue
        sql = scenario
        rows,errors,_,_=client.query(sql)
        assert not rows and errors and 'interval cannot be 0' in errors[0]['M'],(sql,rows,errors)
    if subcase is None:
        print('PASS native-generators FROM zero step errors only on demand', flush=True)
    for case_id, scenario in (
        ('project_set_filtered_zero_step', 'SELECT generate_series(1,3,0) FROM business.orders WHERE user_id<0'),
        ('project_set_limit_zero_step', 'SELECT generate_series(1,3,0) FROM business.orders LIMIT 0'),
    ):
        if subcase not in (None, case_id):
            continue
        sql = scenario
        generator_check(sql,expected=[])
    if subcase in (None, 'ascending_step'):
        generator_check(
            'SELECT v FROM generate_series(1,4,2) AS t(v) ORDER BY v',
            expected=[(1,), (3,)])
    if subcase in (None, 'descending_step'):
        generator_check(
            'SELECT v FROM generate_series(4::bigint,1::bigint,-2::bigint) AS t(v) ORDER BY v DESC',
            expected=[(4,), (2,)])
    if subcase in (None, 'single_value_ordinality'):
        generator_check(
            'SELECT v,n FROM generate_series(7,7,2) WITH ORDINALITY AS t(v,n)',
            expected=[(7, 1)])
    if subcase in (None, 'null_control_with_input'):
        generator_check(
            'SELECT generate_series(NULL::integer,3) FROM business.orders WHERE user_id=1',
            expected=[])
    if subcase in (None, 'bare_series_projection'):
        generator_check('SELECT generate_series(1,3)',expected=[(1,),(2,),(3,)])
    if subcase in (None, 'command_tag_and_type_for_empty_or_singleton') or subcase.startswith('series_projection_'):
        for kind, oid in (("INTEGER", 23), ("BIGINT", 20)):
            for shape, start, stop, expected in (
                ('singleton', '2', '2', [['2']]), ('empty', '2', '1', []), ('null_start', 'NULL', '1', []),
            ):
                if subcase not in (None, 'command_tag_and_type_for_empty_or_singleton',
                                        f'series_projection_{kind.lower()}_{shape}'):
                    continue
                sql = f"SELECT generate_series({start}::{kind},{stop}::{kind}) AS v"
                tags = []
                rows, errors, description, _ = client.query(sql, command_tags=tags)
                assert not errors and rows == expected, (sql, rows, errors)
                assert tags == [f"SELECT {len(expected)}"], (sql, tags)
                assert struct.unpack_from("!H", description)[0] == 1, (sql, description)
                end = description.index(b"\0", 2)
                assert description[2:end] == b"v", (sql, description)
                assert struct.unpack_from("!I", description, end + 7)[0] == oid, (sql, description)
    if subcase in (None, 'carry_input_rows'):
        generator_check('SELECT user_id,generate_series(1,user_id) FROM business.orders WHERE user_id=2',
                        expected=[(2,1),(2,2)])
    if subcase in (None, 'null_control_suppresses_zero_step'):
        generator_check('SELECT generate_series(NULL::bigint,3,0)',expected=[])
    if subcase in (None, 'project_set_zero_step'):
        rows,errors,_,_=client.query('SELECT generate_series(1,3,0) FROM business.orders WHERE user_id=1')
        assert not rows and errors and 'interval cannot be 0' in errors[0]['M'],(rows,errors)
        print('PASS native-generators single integer ProjectSet demand and carried rows',flush=True)
    if subcase in (None, 'arithmetic_and_global_order'):
        generator_check('SELECT generate_series(1,3)+1 AS v ORDER BY v',expected=[(2,),(3,),(4,)])
    if subcase in (None, 'descending_global_order'):
        generator_check('SELECT generate_series(1,2) AS v FROM business.orders WHERE user_id<3 ORDER BY v DESC',
                        expected=[(2,),(2,),(2,),(1,),(1,),(1,)])
    if subcase in (None, 'global_order_with_empty_input'):
        generator_check('SELECT generate_series(1,2) AS v FROM business.orders WHERE user_id<0 ORDER BY v',
                        expected=[])
        print('PASS native-generators ProjectSet global sort preserves expanded rows',flush=True)
    if subcase in (None, 'cast_expanded_value'):
        generator_check('SELECT CAST(generate_series(1,3) AS bigint) AS v ORDER BY v',expected=[(1,),(2,),(3,)])
    if subcase in (None, 'reuse_identical_generators'):
        generator_check('SELECT generate_series(1,3) AS a,generate_series(1,3) AS b ORDER BY a',expected=[(1,1),(2,2),(3,3)])
    if subcase in (None, 'filter_per_input_ordinality'):
        generator_check(
            'SELECT o.user_id,s.v,s.n FROM business.orders o '
            'LEFT JOIN LATERAL generate_series(1::bigint,o.user_id) WITH ORDINALITY s(v,n) ON s.n>1 '
            'WHERE o.user_id<4 ORDER BY o.user_id,s.n',
            expected=[(0,None,None),(1,None,None),(2,2,2),(3,2,2),(3,3,3)])
    if subcase in (None, 'repeat_and_null_bounds'):
        generator_check(
            'SELECT o.id,s.v,s.n FROM (VALUES (1,2::bigint),(2,2::bigint),(3,NULL::bigint)) o(id,bound) '
            'LEFT JOIN LATERAL generate_series(3::bigint,o.bound,-1::bigint) WITH ORDINALITY s(v,n) '
            'ON s.n=2 ORDER BY o.id,s.n',
            expected=[(1,2,2),(2,2,2),(3,None,None)])
        print("PASS native-generators LEFT LATERAL preserves per-input ordinality",flush=True)
    if subcase in (None, 'distinct_on_unspecified_tie'):
        rows,errors,_,_=client.query('SELECT DISTINCT ON(user_id) user_id,generate_series(1,3) AS v FROM business.orders WHERE user_id<2')
        assert not errors and len(rows)==2 and {row[0] for row in rows}=={'0','1'} and all(row[1] in ('1','2','3') for row in rows),(rows,errors)
        evidence.append({'sql':'DISTINCT ON(user_id) without explicit ORDER BY','rows':len(rows),'comparison':'one expanded row per key; unspecified tie winner'})

    if subcase in (None, 'sort_after_global_aggregation'):
        generator_check('SELECT count(*),generate_series(1,2) AS v FROM business.orders WHERE user_id<3 ORDER BY v',expected=[(3,1),(3,2)])
    if subcase in (None, 'sort_after_empty_global_aggregation'):
        generator_check('SELECT count(*),generate_series(1,2) AS v FROM business.orders WHERE user_id<0 ORDER BY v DESC',
                        expected=[(0,2),(0,1)])
        print('PASS native-generators single-partition ProjectSet sort after global aggregation',flush=True)
    if subcase in (None, 'group_by_expanded_value'):
        generator_check('SELECT generate_series(1,2) AS v,count(*) FROM business.orders WHERE user_id<3 GROUP BY v ORDER BY v',expected=[(1,3),(2,3)])
    if subcase in (None, 'carry_original_window_row_numbers'):
        generator_check('SELECT generate_series(1,2) AS v,row_number() OVER(ORDER BY user_id) FROM business.orders WHERE user_id<2 ORDER BY user_id,v',expected=[(1,1),(2,1),(1,2),(2,2)])
        print('PASS native-generators ProjectSet carries original Window row numbers',flush=True)
    if subcase in (None, 'window_over_expanded_values'):
        generator_check('SELECT generate_series(1,2) AS v,row_number() OVER(ORDER BY generate_series(1,2)) FROM business.orders WHERE user_id=0 ORDER BY v',expected=[(1,1),(2,2)])
    if subcase in (None, 'distinct_expanded_values'):
        generator_check('SELECT DISTINCT generate_series(1,2) AS v FROM business.orders WHERE user_id<3 ORDER BY v',expected=[(1,),(2,)])
    if subcase in (None, 'distinct_on_then_project_set'):
        generator_check('SELECT DISTINCT ON(user_id) user_id,generate_series(1,2) AS v FROM business.orders WHERE user_id<2 ORDER BY user_id',expected=[(0,1),(0,2),(1,1),(1,2)])
    if subcase in (None, 'sorted_billion_row_series_limit'):
        generator_check('SELECT user_id,generate_series(1,1000000000) AS v FROM business.orders WHERE user_id<2 ORDER BY user_id DESC LIMIT 1',expected=[(1,1)])
    if subcase in (None, 'billion_row_series_limit'):
        generator_check('SELECT generate_series(1,1000000000) FROM business.orders WHERE user_id=0 LIMIT 1',expected=[(1,)])
    if subcase in (None, 'prepared_series_reuse_and_error_recovery') or (
        subcase.startswith('prepared_series_') and subcase.endswith('_arguments')
    ):
        for plan, mode in (('custom', 'force_custom_plan'), ('generic', 'force_generic_plan')):
            query('SET plan_cache_mode=' + mode)
            for kind, oid, first in (('integer', 23, 1), ('bigint', 20, 9007199254740992)):
                last = first + 2
                for arity in (2, 3):
                    case_id = f'prepared_series_{plan}_{kind}_{arity}_arguments'
                    if subcase not in (None, 'prepared_series_reuse_and_error_recovery', case_id):
                        continue
                    types = ','.join([kind] * arity)
                    parameters = '$1,$2' if arity == 2 else '$1,$2,$3'
                    query(f'PREPARE native_series({types}) AS SELECT v,n '
                          f'FROM generate_series({parameters}) WITH ORDINALITY AS t(v,n) ORDER BY n')
                    if arity == 2:
                        calls = (
                            (f'{first},{last}', [(first, 1), (first + 1, 2), (last, 3)]),
                            (f'{last},{first}', []), ('NULL,3', []), ('1,NULL', []),
                        )
                        final_arguments = '2,2'
                    else:
                        calls = (
                            (f'{first},{last},2', [(first, 1), (last, 2)]),
                            (f'{last},{first},-2', [(last, 1), (first, 2)]),
                            ('NULL,3,0', []), ('1,NULL,2', []), ('1,3,NULL', []), ('3,1,1', []),
                        )
                        final_arguments = '2,2,1'
                    try:
                        for arguments, expected in calls:
                            sql = f'EXECUTE native_series({arguments})'
                            desc = generator_check(sql, expected=expected)
                            offset = 2
                            for expected_oid in (oid, 20):
                                end = desc.index(b'\0', offset)
                                assert struct.unpack_from('!I', desc, end + 7)[0] == expected_oid, (sql, desc)
                                offset = end + 19
                        if arity == 3:
                            rows, errors, _, _ = client.query('EXECUTE native_series(1,3,0)')
                            assert not rows and errors and 'interval cannot be 0' in errors[0]['M'], (rows, errors)
                        generator_check(f'EXECUTE native_series({final_arguments})', expected=[(2, 1)])
                    finally:
                        query('DEALLOCATE native_series')
    if subcase in (None, 'ordinality_column_oids') or subcase.startswith('ordinality_column_oids_'):
        for kind, arguments, oids in (
            ('integer', '1,3', [23, 20]), ('bigint', '1::bigint,3::bigint', [20, 20]),
        ):
            if subcase not in (None, 'ordinality_column_oids', f'ordinality_column_oids_{kind}'):
                continue
            desc=generator_check('SELECT * FROM generate_series('+arguments+') WITH ORDINALITY t(v,n) ORDER BY n')
            offset=2;actual_oids=[]
            for _ in range(struct.unpack('!H',desc[:2])[0]):
                offset=desc.index(b'\0',offset)+1
                _,_,oid,_,_,_=struct.unpack('!IhIhiH',desc[offset:offset+18]);offset+=18;actual_oids.append(oid)
            assert actual_oids==oids,(actual_oids,oids)
    if subcase in (None, 'count_expanded_values'):
        generator_check('SELECT count(*) FROM (SELECT generate_series(1,3) FROM business.orders WHERE user_id<2) s',expected=[(6,)])
    if subcase in (None, 'count_empty_zero_step_projection'):
        generator_check('SELECT count(*) FROM (SELECT generate_series(1,3,0) FROM business.orders WHERE user_id<0) s',expected=[(0,)])
    if subcase in (None, 'distinct_on_expanded_values'):
        generator_check('SELECT DISTINCT ON(user_id) user_id,generate_series(1,2) AS v FROM business.orders WHERE user_id<2 ORDER BY user_id,v DESC',expected=[(0,2),(1,2)])
    if subcase in (None, 'expanded_values_offset'):
        generator_check('SELECT user_id,generate_series(1,3) AS v FROM business.orders WHERE user_id<2 ORDER BY user_id,v LIMIT 2 OFFSET 1',expected=[(0,2),(0,3)])
    if subcase in (None, 'prepared_series_permission_revocation', 'prepared_series_permission_revocation_execute', 'prepared_series_permission_revocation_limit_zero'):
        owned_role = owned_statement = function_revoked = False
        try:
            query('CREATE ROLE lemo_generator_reader')
            owned_role = True
            query('SET ROLE lemo_generator_reader; PREPARE native_series_acl AS SELECT * FROM generate_series(1,3)')
            owned_statement = True
            query('RESET ROLE')
            query('REVOKE EXECUTE ON FUNCTION pg_catalog.generate_series(integer,integer) FROM PUBLIC')
            function_revoked = True
            query('SET ROLE lemo_generator_reader')
            if subcase in (None, 'prepared_series_permission_revocation', 'prepared_series_permission_revocation_execute'):
                failed('EXECUTE native_series_acl', '42501')
            if subcase in (None, 'prepared_series_permission_revocation', 'prepared_series_permission_revocation_limit_zero'):
                failed('SELECT * FROM generate_series(1,3) LIMIT 0', '42501')
            query('RESET ROLE; GRANT EXECUTE ON FUNCTION pg_catalog.generate_series(integer,integer) TO PUBLIC')
            function_revoked = False
            query('SET ROLE lemo_generator_reader')
            generator_check('EXECUTE native_series_acl',expected=[(1,),(2,),(3,)])
        finally:
            query('RESET ROLE')
            if function_revoked:
                query('GRANT EXECUTE ON FUNCTION pg_catalog.generate_series(integer,integer) TO PUBLIC')
            if owned_statement:
                query('DEALLOCATE native_series_acl')
            if owned_role:
                query('DROP OWNED BY lemo_generator_reader; DROP ROLE lemo_generator_reader')
    if subcase in (None, 'count_requires_project_set_evaluation'):
        rows,errors,_,_=client.query('SELECT count(*) FROM (SELECT generate_series(1,3,0) FROM business.orders WHERE user_id=0) s')
        assert not rows and errors and 'interval cannot be 0' in errors[0]['M'],(rows,errors)
    for case_id, scenario in (
        ('from_zero_step', 'SELECT * FROM generate_series(1,3,0)'),
        ('scalar_projection_zero_step', 'SELECT generate_series(1,3,0) FROM business.orders WHERE user_id=0'),
    ):
        if subcase not in (None, case_id):
            continue
        sql = scenario
        rows,errors,_,_=client.query(sql);assert not rows and errors and 'interval cannot be 0' in errors[0]['M'],(sql,rows,errors)
    if subcase in (None, 'input_cast_error_precedes_zero_step_and_session_recovers'):
        rows,errors,_,_=client.query('SELECT generate_series(1,3,0) FROM (SELECT CAST(user_id+2147483647 AS integer) AS x FROM business.orders WHERE user_id=1) s WHERE x>0')
        assert not rows and errors and 'out of range' in errors[0]['M'].lower() and 'interval cannot be 0' not in errors[0]['M'],(rows,errors)
        generator_check('SELECT 7',expected=[(7,)])
    if subcase in (None, 'count_large_correlated_expansion'):
        generator_check('SELECT count(*) FROM (SELECT generate_series(1,user_id) FROM business.orders) s',
                        expected=[(499500,)])
    if subcase in (None, 'rows_from_supported_after_multiple_generators_rejected') or subcase.startswith('series_multiple_'):
        for case_id, sql in (
            ('series_multiple_projection_rejected', 'SELECT generate_series(1,2),generate_series(1,3)'),
            ('series_multiple_rows_from_rejected', 'SELECT * FROM ROWS FROM(generate_series(1,2),generate_series(1,3)) t(a,b)'),
        ):
            if subcase not in (None, 'rows_from_supported_after_multiple_generators_rejected', case_id):
                continue
            tags = []
            rows, errors, _, _ = client.query(sql, command_tags=tags)
            assert [error['C'] for error in errors] == ['0A000'], (sql, errors)
            assert not rows and not tags, (sql, rows, tags)
        generator_check('SELECT * FROM ROWS FROM(generate_series(1,1)) AS s(v)', expected=[(1,)])
    (root/'native-generators-acceptance.json').write_text(json.dumps({'queries':evidence,'semantics':'native streaming integer series; retained single-SRF frontend scope'},indent=2)+'\n')
    print('PASS native streaming integer series and ProjectSet phases',flush=True)


def run_lag_lead(*, subcase, client, db, failed, floating_file, lag_types, literal, money, native_baseline, native_oracle, peer_endpoint, query, real_file, root, small_file, typed, worker_endpoint):
    if subcase is not None and subcase not in (
        'items_id_lag_implicit_offset', 'items_id_lag_zero_offset', 'items_id_lag_explicit_default', 'items_amount_lag_implicit_offset',
        'items_amount_lag_zero_offset', 'items_amount_lag_explicit_default', 'items_label_lag_implicit_offset', 'items_label_lag_zero_offset',
        'items_label_lag_explicit_default', 'items_active_lag_implicit_offset', 'items_active_lag_zero_offset', 'items_active_lag_explicit_default',
        'items_day_lag_implicit_offset', 'items_day_lag_zero_offset', 'items_day_lag_explicit_default', 'money_price_lag_implicit_offset',
        'money_price_lag_zero_offset', 'money_price_lag_explicit_default', 'money_wide_lag_implicit_offset', 'money_wide_lag_zero_offset',
        'money_wide_lag_explicit_default', 'small_numbers_value_lag_implicit_offset', 'small_numbers_value_lag_zero_offset', 'small_numbers_value_lag_explicit_default',
        'real_numbers_value_lag_implicit_offset', 'real_numbers_value_lag_zero_offset', 'real_numbers_value_lag_explicit_default', 'floating_value_lag_implicit_offset',
        'floating_value_lag_zero_offset', 'floating_value_lag_explicit_default', 'items_id_lead_implicit_offset', 'items_id_lead_zero_offset',
        'items_id_lead_explicit_default', 'items_amount_lead_implicit_offset', 'items_amount_lead_zero_offset', 'items_amount_lead_explicit_default',
        'items_label_lead_implicit_offset', 'items_label_lead_zero_offset', 'items_label_lead_explicit_default', 'items_active_lead_implicit_offset',
        'items_active_lead_zero_offset', 'items_active_lead_explicit_default', 'items_day_lead_implicit_offset', 'items_day_lead_zero_offset',
        'items_day_lead_explicit_default', 'money_price_lead_implicit_offset', 'money_price_lead_zero_offset', 'money_price_lead_explicit_default',
        'money_wide_lead_implicit_offset', 'money_wide_lead_zero_offset', 'money_wide_lead_explicit_default', 'small_numbers_value_lead_implicit_offset',
        'small_numbers_value_lead_zero_offset', 'small_numbers_value_lead_explicit_default', 'real_numbers_value_lead_implicit_offset', 'real_numbers_value_lead_zero_offset',
        'real_numbers_value_lead_explicit_default', 'floating_value_lead_implicit_offset', 'floating_value_lead_zero_offset', 'floating_value_lead_explicit_default',
        'native_uuid', 'native_blob', 'native_timestamp', 'native_time',
        'native_timestamptz', 'native_tinyint', 'native_utinyint', 'native_usmallint',
        'native_uinteger', 'native_ubigint', 'lag_negative', 'lag_null',
        'lag_max_int', 'lag_min_int', 'lag_row_dependent', 'lead_negative',
        'lead_null', 'lead_max_int', 'lead_min_int', 'lead_row_dependent',
        'lag_lead_ignore_rows', 'lag_lead_ignore_range', 'lag_lead_ignore_groups_exclusion', 'negative_rows_bound',
        'null_groups_bound', 'null_range_bound', 'mixed_range_independent_oracle', 'partitioned_mixed_window',
        'empty_input', 'null_numeric_default', 'nested_lead_of_lag', 'nested_lag_of_lag',
        'nested_lead_of_lead', 'nested_filter_and_slice', 'materialized_aggregate_before_lag', 'materialized_division_before_lead',
        'peer_order_shared_by_row_number_and_offsets', 'unordered_neighbor_identity', 'prepared_offsets_and_defaults', 'narrowed_frame_error_and_recovery',
        'cached_function_permission_revocation', 'describe_integer_lag', 'describe_text_lead', 'describe_decimal_lag',
        'throwing_lag_value', 'throwing_lead_default', 'throwing_lag_offset',
    ):
        raise ValueError(f'unknown lag-lead subcase: {subcase}')
    evidence=[];schemas=[]
    sources={'items':typed,'money':money,'small_numbers':small_file,'real_numbers':real_file,'floating':floating_file}
    def lag_fields(description):
        offset=2;fields=[]
        for _ in range(struct.unpack('!H',description[:2])[0]):
            end=description.index(b'\0',offset);name=description[offset:end].decode();offset=end+1
            _,_,oid,_,typmod,_=struct.unpack('!IhIhiH',description[offset:offset+18]);offset+=18
            fields.append((name,oid,typmod))
        return fields
    def lag_check(sql,oracle=None,ordered=True):
        reference=oracle or sql
        for name,path in sources.items():reference=reference.replace('business.'+name,'read_parquet('+literal(path)+')')
        expected=db.execute(reference);columns=expected.description;wanted=expected.fetchall()
        rows,errors,desc,_=client.query(sql);assert not errors,(sql,errors)
        fields=lag_fields(desc);assert [f[0] for f in fields]==[f[0] for f in columns],(sql,fields,columns)
        def normalize(values):
            result=[]
            for value,(_,kind,*_) in zip(values,columns):
                if value is None:result.append(None)
                elif str(kind)=='BOOLEAN':result.append('t' if value in (True,'t') else 'f')
                elif str(kind) in ('VARCHAR','DATE'):result.append(str(value))
                elif str(kind) in ('FLOAT','DOUBLE'):
                    number=float(value)
                    result.append('NaN' if math.isnan(number) else str(number) if math.isinf(number) else struct.pack('!f',number) if str(kind)=='FLOAT' else number)
                else:result.append(Decimal(str(value)))
            return result
        actual=[tuple(normalize(row)) for row in rows]
        reference_rows=[tuple(normalize(row)) for row in wanted]
        assert (actual==reference_rows if ordered else Counter(actual)==Counter(reference_rows)),(sql,rows,wanted)
        evidence.append({'sql':sql,'fields':fields,'rows':len(rows),'ordered':ordered})
        return rows,fields
    types=[('items','id','id','-1'),('items','amount','id','-9'),('items','label','id',"'missing'"),
           ('items','active','id','false'),('items','day','id',"DATE '2000-01-01'"),
           ('money','price','id','CAST(-9 AS NUMERIC(18,2))'),('money','wide','id','CAST(0 AS NUMERIC(38,0))'),
           ('small_numbers','value','id','CAST(0 AS SMALLINT)'),('real_numbers','value','id','CAST(0 AS REAL)'),
           ('floating','value','value NULLS FIRST','CAST(0 AS DOUBLE PRECISION)')]
    for table,value,order,fallback in types:
        for name in ('LAG','LEAD'):
            for call_id, call_arguments in (
                ('implicit_offset', value), ('zero_offset', value+',0'),
                ('explicit_default', value+',2,'+fallback),
            ):
                case_id = f'{table}_{value}_{name.lower()}_{call_id}'
                if subcase not in (None, case_id):
                    continue
                lag_check('SELECT '+value+' AS v,'+name+'('+call_arguments+') OVER(ORDER BY '+order+') AS shifted FROM business.'+table+' ORDER BY '+order)
    for name in lag_types:
        if subcase not in (None, 'native_' + name):
            continue
        table='business.lag_'+name
        base=query('SELECT id,value FROM '+table+' ORDER BY id')
        request='SELECT id,LAG(value) OVER(ORDER BY id),LEAD(value,2) OVER(ORDER BY id) FROM '+table+' ORDER BY id'
        actual=query(request)
        expected=[[row[0],base[i-1][1] if i else None,base[i+2][1] if i+2<len(base) else None] for i,row in enumerate(base)]
        assert actual==expected,(request,actual,expected)
        evidence.append({'sql':request,'rows':len(actual),'oracle':'source positions'})
    dynamic='CASE id WHEN 0 THEN NULL WHEN 1 THEN 0 WHEN 2 THEN -1 ELSE 2 END'
    for name in ('LAG','LEAD'):
        for offset_id, offset in (
            ('negative', '-1'), ('null', 'NULL'), ('max_int', '2147483647'),
            ('min_int', '(-2147483648)'), ('row_dependent', dynamic),
        ):
            if subcase not in (None, name.lower() + '_' + offset_id):
                continue
            lag_check('SELECT id,'+name+'(amount,'+offset+',amount) OVER(PARTITION BY active ORDER BY id) AS shifted FROM business.items ORDER BY id')
    for case_id, frame in (
        ('lag_lead_ignore_rows', 'ROWS BETWEEN CURRENT ROW AND CURRENT ROW'),
        ('lag_lead_ignore_range', 'RANGE BETWEEN 2 PRECEDING AND CURRENT ROW'),
        ('lag_lead_ignore_groups_exclusion', 'GROUPS BETWEEN 1 PRECEDING AND CURRENT ROW EXCLUDE GROUP'),
    ):
        if subcase not in (None, case_id):
            continue
        lag_check('SELECT id,LAG(id) OVER w AS previous,LEAD(id) OVER w AS following FROM business.items WINDOW w AS (ORDER BY id '+frame+') ORDER BY id')
    for case_id, frame in (
        ('negative_rows_bound', 'ROWS BETWEEN (-1) PRECEDING AND CURRENT ROW'),
        ('null_groups_bound', 'GROUPS BETWEEN NULL PRECEDING AND CURRENT ROW'),
        ('null_range_bound', 'RANGE BETWEEN NULL PRECEDING AND CURRENT ROW'),
    ):
        if subcase not in (None, case_id):
            continue
        lag_check('SELECT LAG(id) OVER(ORDER BY id '+frame+') AS lag FROM business.items',
                  'SELECT LAG(id) OVER(ORDER BY id '+frame.replace('NULL PRECEDING','NULL::BIGINT PRECEDING')+') AS lag FROM business.items',ordered=False)
    if subcase in (None, 'partitioned_mixed_window'):
        lag_check('SELECT id,LAG(amount) OVER w AS previous,SUM(amount) OVER w AS total,ROW_NUMBER() OVER w AS n FROM business.items WINDOW w AS (PARTITION BY active ORDER BY id ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) ORDER BY id')
    if subcase in (None, 'empty_input'):
        lag_check('SELECT id,LAG(label,1,NULL) OVER(ORDER BY id) AS previous FROM business.items WHERE false ORDER BY id')
    if subcase in (None, 'null_numeric_default'):
        lag_check('SELECT id,LAG(price,1,NULL) OVER(ORDER BY id) AS previous FROM business.money ORDER BY id')
    if subcase in (None, 'nested_lead_of_lag'):
        lag_check('SELECT id,LEAD(previous) OVER(ORDER BY id) AS following FROM (SELECT id,LAG(amount) OVER(ORDER BY id) AS previous FROM business.items) s ORDER BY id')
    if subcase in (None, 'nested_lag_of_lag'):
        lag_check('SELECT id,LAG(previous) OVER(ORDER BY id) AS previous FROM (SELECT id,LAG(amount) OVER(ORDER BY id) AS previous FROM business.items) s ORDER BY id')
    if subcase in (None, 'nested_lead_of_lead'):
        lag_check('SELECT id,LEAD(following) OVER(ORDER BY id) AS following FROM (SELECT id,LEAD(amount) OVER(ORDER BY id) AS following FROM business.items) s ORDER BY id')
    if subcase in (None, 'nested_filter_and_slice'):
        lag_check('SELECT id,previous FROM (SELECT id,LAG(amount) OVER(ORDER BY id) AS previous FROM business.items) s WHERE id>10 ORDER BY id DESC LIMIT 3')
    if subcase in (None, 'materialized_aggregate_before_lag'):
        lag_check('WITH a AS MATERIALIZED (SELECT active,AVG(id) AS v FROM business.items GROUP BY active) SELECT active,LAG(v,1,CAST(0 AS DOUBLE PRECISION)) OVER(ORDER BY active NULLS FIRST) AS previous FROM a ORDER BY active NULLS FIRST')
    if subcase in (None, 'materialized_division_before_lead'):
        lag_check('WITH a AS MATERIALIZED (SELECT id,id/2 AS v FROM business.items) SELECT id,LEAD(v) OVER(ORDER BY id) AS following FROM a ORDER BY id')
    if subcase in (None, 'peer_order_shared_by_row_number_and_offsets'):
        # Same-spec ties must use one row order for rank and both offsets.
        peer_sql='SELECT id,ROW_NUMBER() OVER w AS n,LAG(id) OVER w AS previous,LEAD(id) OVER w AS following FROM business.items WINDOW w AS (ORDER BY label NULLS FIRST) ORDER BY n'
        peer_rows=query(peer_sql)
        assert len(peer_rows)==23
        for i,row in enumerate(peer_rows):assert row[1:]==[str(i+1),None if i==0 else peer_rows[i-1][0],None if i==22 else peer_rows[i+1][0]],(i,row,peer_rows)
        bound=query('SELECT pg_catalog.lemo_compile('+literal(peer_sql)+')')[0][0];(root/'lag-lead.bound').write_text(bound)
        assert_native_wire_composition(bound)
    if subcase in (None, 'unordered_neighbor_identity'):
        unordered=query('SELECT id,ROW_NUMBER() OVER() AS n,LAG(id) OVER() AS previous,LEAD(id) OVER() AS following FROM business.items ORDER BY n')
        assert len(unordered)==23
        for i,row in enumerate(unordered):assert row[1:]==[str(i+1),None if i==0 else unordered[i-1][0],None if i==22 else unordered[i+1][0]],(i,row,unordered)
    if subcase in (None, 'prepared_offsets_and_defaults'):
        sql='SELECT id,LAG(amount,$1,$2) OVER(ORDER BY id) AS shifted FROM business.items ORDER BY id'
        query('PREPARE lag_parameters(integer,bigint) AS '+sql)
        for offset,fallback in [('1','-9'),('0','-9'),('-1','-9'),('NULL','-9'),('2','NULL')]:
            lag_check('EXECUTE lag_parameters('+offset+','+fallback+')',sql.replace('$1',offset).replace('$2',fallback))
        query('DEALLOCATE lag_parameters')
    if subcase in (None, 'narrowed_frame_error_and_recovery'):
        query('PREPARE lag_narrow_frame(bigint) AS SELECT LAG(id) OVER(ORDER BY id ROWS BETWEEN CAST($1 AS INTEGER) PRECEDING AND CURRENT ROW) FROM business.items')
        narrow_error=native_oracle('EXECUTE lag_narrow_frame(2147483648)',reference='SELECT LAG(id) OVER(ORDER BY id ROWS BETWEEN CAST(2147483648 AS INTEGER) PRECEDING AND CURRENT ROW) AS lag FROM read_parquet('+literal(typed)+')',error=('XX000','out of range'))
        assert 'remote task error' in narrow_error['actual_message'],narrow_error
        evidence.append(narrow_error)
        lag_check('EXECUTE lag_narrow_frame(1)','SELECT LAG(id) OVER(ORDER BY id ROWS BETWEEN CAST(1 AS INTEGER) PRECEDING AND CURRENT ROW) AS lag FROM business.items',ordered=False)
        query('DEALLOCATE lag_narrow_frame')
    for i, (case_id, request) in enumerate((
        ('describe_integer_lag', 'SELECT LAG(id) OVER(ORDER BY id) AS previous FROM business.items'),
        ('describe_text_lead', "SELECT LEAD(label,1,'missing') OVER(ORDER BY id) AS following FROM business.items"),
        ('describe_decimal_lag', 'SELECT LAG(price) OVER(ORDER BY id) AS previous FROM business.money'),
    )):
        if subcase not in (None, case_id):
            continue
        _,fields=lag_check(request,ordered=False);statement=('lag_schema'+str(i)).encode();portal=('lag_portal'+str(i)).encode()
        client.socket.sendall(packet(b'P',statement+b'\0'+request.encode()+b'\0'+struct.pack('!H',0))+packet(b'D',b'S'+statement+b'\0')+packet(b'S'))
        _,errors,desc,_=client.read_until(b'Z');assert not errors and lag_fields(desc)==fields,(request,errors)
        client.socket.sendall(packet(b'B',portal+b'\0'+statement+b'\0'+struct.pack('!HHH',0,0,0))+packet(b'D',b'P'+portal+b'\0')+packet(b'S'))
        _,errors,desc,_=client.read_until(b'Z');assert not errors and lag_fields(desc)==fields,(request,errors)
        client.socket.sendall(packet(b'C',b'P'+portal+b'\0')+packet(b'C',b'S'+statement+b'\0')+packet(b'S'));client.read_until(b'Z');schemas.append(fields)
    for case_id, request in (
        ('throwing_lag_value', 'SELECT LAG(SUBSTRING(label,1,-id)) OVER(ORDER BY id) FROM business.items'),
        ('throwing_lead_default', 'SELECT LEAD(label,1,SUBSTRING(label,1,-id)) OVER(ORDER BY id) FROM business.items'),
        ('throwing_lag_offset', 'SELECT LAG(id,MOD(id,0)) OVER(ORDER BY id) FROM business.items'),
    ):
        if subcase not in (None, case_id):
            continue
        evidence.append(native_baseline(request,ordered=False))
    if subcase in (None, 'mixed_range_independent_oracle'):
        sql='SELECT LAG(id) OVER w,SUM(id) OVER w FROM business.items WINDOW w AS (ORDER BY id RANGE BETWEEN 1 PRECEDING AND CURRENT ROW)'
        wanted=[(None if i==0 else str(i-1),str(sum(range(max(0,i-1),i+1)))) for i in range(23)]
        assert Counter(map(tuple,query(sql)))==Counter(wanted),sql
    if subcase in (None, 'cached_function_permission_revocation'):
        owned_role = owned_statement = function_revoked = False
        try:
            query('CREATE ROLE lemo_reader LOGIN')
            owned_role = True
            query('GRANT USAGE ON SCHEMA business TO lemo_reader; GRANT SELECT ON business.items TO lemo_reader; SET ROLE lemo_reader')
            body = 'SELECT LAG(id) OVER(ORDER BY id) AS value FROM business.items'
            lag_check(body, ordered=False)
            query('PREPARE lag_acl AS '+body)
            owned_statement = True
            query('RESET ROLE')
            query('REVOKE EXECUTE ON FUNCTION pg_catalog.lag(anyelement) FROM PUBLIC')
            function_revoked = True
            query('SET ROLE lemo_reader')
            failed('EXECUTE lag_acl','42501')
            query('RESET ROLE; GRANT EXECUTE ON FUNCTION pg_catalog.lag(anyelement) TO PUBLIC')
            function_revoked = False
            query('SET ROLE lemo_reader')
            lag_check('EXECUTE lag_acl', body, ordered=False)
        finally:
            query('RESET ROLE')
            if function_revoked:
                query('GRANT EXECUTE ON FUNCTION pg_catalog.lag(anyelement) TO PUBLIC')
            if owned_statement:
                query('DEALLOCATE lag_acl')
            if owned_role:
                query('DROP OWNED BY lemo_reader; DROP ROLE lemo_reader')
    (root/'lag-lead-acceptance.json').write_text(json.dumps({'checks':evidence,'same_spec_peer_order':subcase in (None, 'peer_order_shared_by_row_number_and_offsets'),'describe_checks':schemas,'fallible_argument_errors':subcase in (None, 'throwing_lag_value', 'throwing_lead_default', 'throwing_lag_offset'),'function_acl_cached_revoke':subcase in (None, 'cached_function_permission_revocation'),'workers':[worker_endpoint,peer_endpoint],'partitions':3},ensure_ascii=False,indent=2)+'\n')

    print('PASS resident LAG/LEAD: '+str(len(evidence))+' SQL comparisons, types, NULLs, dynamic offsets/defaults, shared peers, parameters, Describe and ACL',flush=True)


def run_expression_exists(*, subcase, check, client, error_evidence, evidence, grouping_series_ids, grouping_series_sql, literal, native_baseline, oracle, oracle_client, query, root):
    if subcase is not None and subcase not in (
        'coalesced_labels_and_range', 'inner_case_comparison', 'outer_case_equality', 'cast_equality_and_range',
        'outer_only_predicate', 'disjoined_coalesce_and_cast', 'null_and_duplicate_outer_values', 'cte_exists_aggregate_filter',
        'coalesced_values_rhs', 'materialized_values_rhs', 'correlated_count_values', 'empty_values_rhs',
        'exists_distinct_label', 'not_exists_distinct_on', 'exists_distinct_equality', 'unused_distinct_projection_error',
        'exists_distinct_values', 'scalar_distinct_integer', 'scalar_distinct_null', 'scalar_distinct_text',
        'scalar_distinct_on_integer', 'scalar_distinct_on_null', 'scalar_distinct_on_text', 'scalar_distinct_timestamp',
        'scalar_distinct_on_with_tie_order', 'positive_limit', 'not_exists_positive_limit', 'distinct_null_limit',
        'unsupported_computed_limit', 'offset_zero', 'null_offset', 'offset_over_duplicates',
        'unsupported_computed_offset', 'zero_and_computed_zero_limit', 'distinct_zero_limit', 'grouped_not_exists_zero_limit',
        'coalesced_count', 'case_min', 'cast_max', 'values_count_having',
        'empty_count_having', 'grouped_coalesced_count', 'grouped_case_min_having', 'grouped_values_exists_having',
        'grouped_cast_max', 'outer_label_group_count', 'outer_boolean_group_max', 'outer_boolean_group_nested_having',
        'outer_having_correlated_count', 'cte_join_group_order_slice', 'cte_union_with_scalar', 'window_over_scalar_cte',
        'intersect_exists_except', 'distinct_coalesced_scalar_slice', 'scalar_value_match', 'scalar_value_or_empty',
        'scalar_coalesced_values', 'case_skips_multiple_rows', 'unordered_limit_skips_multiple_rows', 'sorted_limit_skips_multiple_rows',
        'zero_limit_skips_multiple_rows', 'coalesce_skips_multiple_rows', 'filter_skips_multiple_rows', 'scalar_boolean',
        'scalar_boolean_or_empty', 'scalar_offset_skips_multiple_rows', 'grouped_scalar_amount', 'grouped_scalar_boolean',
        'grouped_case_skips_multiple_rows', 'grouped_having_scalar', 'rollup_scalar', 'grouping_sets_scalar',
        'rollup_case_skips_multiple_rows', 'rollup_coalesced_scalar', 'rollup_coalesced_count', 'grouping_sets_case_min',
        'rollup_cast_scalar', 'grouping_sets_cast_count', 'rollup_negated_boolean', 'offset_requires_multiple_rows',
        'distinct_on_requires_multiple_rows', 'distinct_requires_multiple_rows', 'grouped_multiple_rows', 'rollup_multiple_rows',
        'conflicting_boolean_rows', 'duplicate_integer_rows', 'duplicate_null_rows', 'grouped_count_returns_multiple_rows',
        'bare_series', 'sorted_series_limit', 'series_zero_limit', 'series_false_filter',
        'series_text_and_null_companions', 'series_integer_companion_slice', 'series_boolean_companion_zero_limit', 'series_single_input',
        'series_descending_carried_values', 'series_empty_input', 'series_null_controls', 'series_carried_value_slice',
        'series_inline_cte', 'series_materialized_cte', 'series_cte_self_join', 'series_materialized_distinct_on',
        'series_empty_cte', 'series_global_count', 'series_grouped_aggregates', 'series_empty_global_count',
        'series_empty_grouped_count', 'series_grouped_distinct_count', 'series_distinct_on_boolean', 'series_distinct_on_id_order',
        'series_distinct_boolean', 'series_distinct_constant_tag', 'series_rollup', 'series_cube',
        'series_empty_rollup', 'series_duplicate_grouping_sets', 'series_having_rollup', 'rollup_outer_coalesce',
        'narrowing_cast_in_key', 'division_by_zero_in_key', 'mixed_scope_arithmetic', 'zero_limit_still_checks_column_permissions',
        'division_by_zero_in_values', 'prepared_coalesce_and_case', 'prepared_boolean_controls', 'prepared_simple_case_controls',
        'prepared_clamp_controls', 'prepared_target_series', 'prepared_target_companion',
    ):
        raise ValueError(f'unknown expression-exists subcase: {subcase}')
    for case_id, sql in (
        ('coalesced_labels_and_range', "SELECT a.id,EXISTS(SELECT 1 FROM business.items b WHERE COALESCE(b.label,'x')<>COALESCE(a.label,'x') AND b.id<=a.id) AS matched FROM business.items a ORDER BY a.id"),
        ('inner_case_comparison', 'SELECT a.id,EXISTS(SELECT 1 FROM business.items b WHERE CASE WHEN b.active THEN b.id ELSE 0 END<COALESCE(a.id,0)) AS matched FROM business.items a ORDER BY a.id'),
        ('outer_case_equality', 'SELECT a.id,EXISTS(SELECT 1 FROM business.items b WHERE b.id=CASE WHEN a.active THEN a.id ELSE -1 END) AS matched FROM business.items a ORDER BY a.id'),
        ('cast_equality_and_range', 'SELECT a.id,EXISTS(SELECT 1 FROM business.items b WHERE CAST(b.id AS BIGINT)=CAST(a.id AS BIGINT)) AS same,EXISTS(SELECT 1 FROM business.items b WHERE CAST(b.id AS BIGINT)<CAST(a.id AS BIGINT)) AS smaller FROM business.items a ORDER BY a.id'),
        ('outer_only_predicate', 'SELECT a.id,EXISTS(SELECT 1 FROM business.items b WHERE COALESCE(a.active,false)=true AND b.id<2) AS present,EXISTS(SELECT 1 FROM business.items b WHERE COALESCE(a.active,false)=true AND b.id<0) AS empty FROM business.items a ORDER BY a.id'),
        ('disjoined_coalesce_and_cast', "SELECT a.id,EXISTS(SELECT 1 FROM business.items b WHERE COALESCE(b.label,'x')<>COALESCE(a.label,'x') OR CAST(b.id AS BIGINT)<CAST(a.id AS BIGINT)) AS matched FROM business.items a ORDER BY a.id"),
        ('null_and_duplicate_outer_values', 'SELECT a.id,EXISTS(SELECT 1 FROM business.items b WHERE b.id=COALESCE(a.id,0)) AS matched FROM (VALUES (NULL::integer),(0),(2),(2)) a(id) ORDER BY a.id NULLS FIRST'),
        ('cte_exists_aggregate_filter', "WITH s AS MATERIALIZED(SELECT id,label FROM business.items WHERE id<5) SELECT a.active,COUNT(*) FILTER(WHERE EXISTS(SELECT 1 FROM s b WHERE COALESCE(b.label,'x')=COALESCE(a.label,'x') AND b.id<CASE WHEN a.active THEN a.id ELSE 0 END)) FROM business.items a GROUP BY a.active ORDER BY a.active NULLS FIRST"),
    ):
        if subcase not in (None, case_id):
            continue
        check(sql)
    for case_id, sql in (
        ('coalesced_values_rhs', 'SELECT a.id,EXISTS(SELECT 1 FROM (VALUES (NULL::integer),(0),(2),(2)) b(id) WHERE COALESCE(b.id,0)<a.id) FROM business.items a ORDER BY a.id'),
        ('materialized_values_rhs', 'WITH s AS MATERIALIZED(SELECT * FROM (VALUES (NULL::integer),(0),(2),(2)) t(id)) SELECT a.id,EXISTS(SELECT 1 FROM s b WHERE b.id<a.id OR b.id=a.id) FROM business.items a ORDER BY a.id'),
        ('correlated_count_values', 'SELECT a.id,(SELECT COUNT(*) FROM (VALUES (NULL::integer),(0),(2),(2)) b(id) WHERE b.id=a.id) FROM business.items a ORDER BY a.id'),
        ('empty_values_rhs', 'SELECT a.id,EXISTS(SELECT 1 FROM (VALUES (0),(2)) b(id) WHERE b.id<0 AND b.id<a.id) FROM business.items a ORDER BY a.id'),
    ):
        if subcase not in (None, case_id):
            continue
        check(sql)
    for case_id, sql in (
        ('exists_distinct_label', 'SELECT a.id,EXISTS(SELECT DISTINCT b.label FROM business.items b WHERE b.id<a.id) FROM business.items a ORDER BY a.id'),
        ('not_exists_distinct_on', 'SELECT a.id,NOT EXISTS(SELECT DISTINCT ON(b.label) b.label FROM business.items b WHERE b.id<a.id ORDER BY b.label,b.id DESC) FROM business.items a ORDER BY a.id'),
        ('exists_distinct_equality', 'SELECT a.id,EXISTS(SELECT DISTINCT b.id FROM business.items b WHERE b.id=a.id) FROM business.items a ORDER BY a.id'),
        ('unused_distinct_projection_error', 'SELECT a.id,EXISTS(SELECT DISTINCT MOD(b.id,0) FROM business.items b WHERE b.id<a.id OR b.id=a.id) FROM business.items a ORDER BY a.id'),
        ('exists_distinct_values', 'SELECT a.id,EXISTS(SELECT DISTINCT b.id FROM (VALUES (NULL::integer),(2),(2)) b(id) WHERE b.id<a.id) FROM business.items a ORDER BY a.id'),
    ):
        if subcase not in (None, case_id):
            continue
        check(sql)
    for case_id, sql in (
        ('positive_limit', 'SELECT a.id,EXISTS(SELECT 1 FROM business.items b WHERE b.id<a.id LIMIT 1) FROM business.items a ORDER BY a.id'),
        ('not_exists_positive_limit', 'SELECT a.id,NOT EXISTS(SELECT 1 FROM business.items b WHERE b.id=a.id LIMIT 3) FROM business.items a ORDER BY a.id'),
        ('distinct_null_limit', 'SELECT a.id,EXISTS(SELECT DISTINCT b.label FROM business.items b WHERE b.id<a.id OR b.id=a.id LIMIT NULL) FROM business.items a ORDER BY a.id'),
        ('unsupported_computed_limit', 'SELECT a.id,EXISTS(SELECT 1 FROM (VALUES (NULL::integer),(2),(2)) b(id) WHERE b.id<a.id LIMIT (1+1)) FROM business.items a ORDER BY a.id'),
    ):
        if subcase not in (None, case_id):
            continue
        check(sql)
    for case_id, sql in (
        ('offset_zero', 'SELECT a.id,EXISTS(SELECT 1 FROM business.items b WHERE b.id<a.id OFFSET 0) FROM business.items a ORDER BY a.id'),
        ('null_offset', 'SELECT a.id,EXISTS(SELECT 1 FROM business.items b WHERE b.id<a.id LIMIT 1 OFFSET NULL) FROM business.items a ORDER BY a.id'),
        ('offset_over_duplicates', 'SELECT a.id,EXISTS(SELECT 1 FROM (VALUES (NULL::integer),(2),(2),(3)) b(id) WHERE b.id=a.id OFFSET 1),NOT EXISTS(SELECT 1 FROM (VALUES (NULL::integer),(2),(2),(3)) b(id) WHERE b.id=a.id LIMIT 1 OFFSET 2) FROM business.items a ORDER BY a.id'),
        ('unsupported_computed_offset', 'SELECT a.active,EXISTS(SELECT 1 FROM business.items b WHERE b.active=a.active LIMIT NULL OFFSET (1+1)) FROM business.items a GROUP BY a.active ORDER BY a.active NULLS FIRST'),
    ):
        if subcase not in (None, case_id):
            continue
        check(sql)
    for case_id, sql in (
        ('zero_and_computed_zero_limit', 'SELECT a.id,EXISTS(SELECT 1 FROM business.items b WHERE b.id<a.id LIMIT 0),NOT EXISTS(SELECT 1 FROM business.items b WHERE b.id=a.id LIMIT (1-1)) FROM business.items a ORDER BY a.id'),
        ('distinct_zero_limit', 'SELECT a.id,EXISTS(SELECT DISTINCT b.label FROM business.items b WHERE b.id<a.id OR b.id=a.id LIMIT 0) FROM business.items a ORDER BY a.id'),
        ('grouped_not_exists_zero_limit', 'SELECT a.active,COUNT(*) FILTER(WHERE NOT EXISTS(SELECT 1 FROM business.items b WHERE b.active=a.active LIMIT 0)) FROM business.items a GROUP BY a.active ORDER BY a.active NULLS FIRST'),
    ):
        if subcase not in (None, case_id):
            continue
        check(sql)
    for case_id, sql in (
        ('coalesced_count', "SELECT a.id,(SELECT COUNT(*) FROM business.items b WHERE COALESCE(b.label,'x')=COALESCE(a.label,'x')) FROM business.items a ORDER BY a.id"),
        ('case_min', 'SELECT a.id,(SELECT MIN(b.amount) FROM business.items b WHERE CASE WHEN b.active THEN b.id ELSE 0 END=COALESCE(a.id,0)) FROM business.items a ORDER BY a.id'),
        ('cast_max', 'SELECT a.id,(SELECT MAX(b.amount) FROM business.items b WHERE CAST(b.id AS BIGINT)=CAST(a.id AS BIGINT)) FROM business.items a ORDER BY a.id'),
        ('values_count_having', 'SELECT a.id,(SELECT COUNT(*) FROM (VALUES (NULL::integer),(2),(2)) b(id) WHERE COALESCE(b.id,0)=COALESCE(a.id,0) HAVING COUNT(*)>1) FROM (VALUES (NULL::integer),(0),(2),(2),(3)) a(id) ORDER BY a.id NULLS FIRST'),
        ('empty_count_having', 'SELECT a.id,EXISTS(SELECT 1 FROM business.items b WHERE COALESCE(b.id,0)=COALESCE(a.id,0) HAVING COUNT(*)=0) FROM business.items a ORDER BY a.id'),
    ):
        if subcase not in (None, case_id):
            continue
        check(sql)
    for case_id, sql in (
        ('grouped_coalesced_count', "SELECT a.id,(SELECT COUNT(*) FROM business.items b WHERE COALESCE(b.label,'x')=COALESCE(a.label,'x') GROUP BY COALESCE(b.label,'x')) FROM business.items a ORDER BY a.id"),
        ('grouped_case_min_having', 'SELECT a.id,(SELECT MIN(b.amount) FROM business.items b WHERE CASE WHEN b.active THEN b.id ELSE 0 END=COALESCE(a.id,0) GROUP BY CASE WHEN b.active THEN b.id ELSE 0 END HAVING COUNT(*)>1) FROM business.items a ORDER BY a.id'),
        ('grouped_values_exists_having', 'SELECT a.id,EXISTS(SELECT 1 FROM (VALUES (NULL::integer),(2),(2)) b(id) WHERE COALESCE(b.id,0)=COALESCE(a.id,0) GROUP BY COALESCE(b.id,0) HAVING COUNT(*)>1) FROM (VALUES (NULL::integer),(0),(2),(2),(3)) a(id) ORDER BY a.id NULLS FIRST'),
        ('grouped_cast_max', 'SELECT a.id,(SELECT MAX(b.amount) FROM business.items b WHERE CAST(b.id AS BIGINT)=CAST(a.id AS BIGINT) GROUP BY CAST(b.id AS BIGINT)) FROM business.items a ORDER BY a.id'),
    ):
        if subcase not in (None, case_id):
            continue
        check(sql)
    for case_id, sql in (
        ('outer_label_group_count', "SELECT a.label,(SELECT COUNT(*) FROM business.items b WHERE COALESCE(b.label,'x')=COALESCE(a.label,'x')) FROM business.items a GROUP BY a.label ORDER BY a.label NULLS FIRST"),
        ('outer_boolean_group_max', 'SELECT a.active,(SELECT MAX(b.amount) FROM business.items b WHERE COALESCE(b.active,false)=COALESCE(a.active,false)) FROM business.items a GROUP BY a.active ORDER BY a.active NULLS FIRST'),
        ('outer_boolean_group_nested_having', 'SELECT a.active,(SELECT COUNT(*) FROM business.items b WHERE COALESCE(b.active,false)=COALESCE(a.active,false) GROUP BY COALESCE(b.active,false) HAVING COUNT(*)>1) FROM business.items a GROUP BY a.active ORDER BY a.active NULLS FIRST'),
        ('outer_having_correlated_count', 'SELECT a.active,COUNT(*) FROM business.items a GROUP BY a.active HAVING (SELECT COUNT(*) FROM business.items b WHERE COALESCE(b.active,false)=COALESCE(a.active,false))>1 ORDER BY a.active NULLS FIRST'),
    ):
        if subcase not in (None, case_id):
            continue
        check(sql)
    for case_id, sql in (
        ('cte_join_group_order_slice', "WITH s AS MATERIALIZED(SELECT a.id,a.active,(SELECT COUNT(*) FROM business.items b WHERE COALESCE(b.label,'x')=COALESCE(a.label,'x')) AS n FROM business.items a) SELECT s.active,SUM(s.n),COUNT(t.id) FROM s LEFT JOIN (SELECT id FROM business.items WHERE id<4) t ON s.id=t.id GROUP BY s.active HAVING SUM(s.n)>0 ORDER BY s.active NULLS FIRST LIMIT 2 OFFSET 1"),
        ('cte_union_with_scalar', 'WITH s AS MATERIALIZED(SELECT a.id,(SELECT MAX(b.amount) FROM business.items b WHERE CAST(b.id AS BIGINT)=CAST(a.id AS BIGINT)) AS v FROM business.items a) SELECT id,v FROM (SELECT id,v FROM s WHERE id<4 UNION SELECT id,v FROM s WHERE id<2) u ORDER BY id DESC LIMIT 3'),
        ('window_over_scalar_cte', 'WITH s AS (SELECT a.id,(SELECT MIN(b.amount) FROM business.items b WHERE CASE WHEN b.active THEN b.id ELSE 0 END=COALESCE(a.id,0)) AS v FROM business.items a) SELECT id,v,ROW_NUMBER() OVER(ORDER BY id),COUNT(v) OVER(ORDER BY id ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) FROM s ORDER BY id LIMIT 8 OFFSET 1'),
        ('intersect_exists_except', 'SELECT id FROM (SELECT id FROM business.items WHERE id<5 INTERSECT SELECT a.id FROM business.items a WHERE EXISTS(SELECT 1 FROM (VALUES (0),(2),(2),(4)) b(id) WHERE b.id=a.id)) x EXCEPT SELECT id FROM business.items WHERE id=2 ORDER BY id'),
        ('distinct_coalesced_scalar_slice', 'SELECT DISTINCT a.active,COALESCE((SELECT MAX(b.amount) FROM business.items b WHERE COALESCE(b.active,false)=COALESCE(a.active,false)),0) AS v FROM business.items a ORDER BY a.active NULLS FIRST LIMIT 2'),
    ):
        if subcase not in (None, case_id):
            continue
        check(sql)
    for case_id, sql in (
        ('scalar_value_match', 'SELECT a.id,(SELECT b.amount FROM business.items b WHERE b.id=a.id) FROM business.items a ORDER BY a.id'),
        ('scalar_value_or_empty', 'SELECT a.id,(SELECT b.label FROM business.items b WHERE b.id=a.id AND b.id<2) FROM business.items a ORDER BY a.id'),
        ('scalar_coalesced_values', 'SELECT a.id,(SELECT b.id FROM (VALUES (NULL::integer),(2)) b(id) WHERE COALESCE(b.id,0)=COALESCE(a.id,0)) FROM (VALUES (NULL::integer),(0),(2),(3)) a(id) ORDER BY a.id NULLS FIRST'),
        ('case_skips_multiple_rows', 'SELECT a.id,CASE WHEN a.id=2 THEN NULL::integer ELSE (SELECT b.id FROM (VALUES (2),(2)) b(id) WHERE b.id=a.id) END FROM business.items a ORDER BY a.id'),
    ):
        if subcase not in (None, case_id):
            continue
        check(sql)
    for case_id, sql in (
        ('unordered_limit_skips_multiple_rows', 'SELECT a.id,(SELECT b.id FROM (VALUES (2),(2)) b(id) WHERE b.id=a.id) FROM business.items a LIMIT 1'),
        ('sorted_limit_skips_multiple_rows', 'SELECT a.id,(SELECT b.id FROM (VALUES (2),(2)) b(id) WHERE b.id=a.id) FROM business.items a ORDER BY a.id LIMIT 1'),
        ('zero_limit_skips_multiple_rows', 'SELECT a.id,(SELECT b.id FROM (VALUES (2),(2)) b(id) WHERE b.id=a.id) FROM business.items a LIMIT 0'),
        ('coalesce_skips_multiple_rows', 'SELECT a.id,COALESCE(a.id,(SELECT b.id FROM (VALUES (2),(2)) b(id) WHERE b.id=a.id)) FROM business.items a ORDER BY a.id'),
        ('filter_skips_multiple_rows', 'SELECT COUNT((SELECT b.id FROM (VALUES (2),(2)) b(id) WHERE b.id=a.id)) FILTER(WHERE a.id<>2) FROM business.items a'),
    ):
        if subcase not in (None, case_id):
            continue
        if 'ORDER BY a.id LIMIT 1' in sql:(root/'sorted-scalar-demand.bound').write_text(query('SELECT pg_catalog.lemo_compile('+literal(sql)+')')[0][0])
        check(sql)
    for case_id, sql in (
        ('grouped_scalar_amount', 'SELECT a.id,(SELECT b.amount FROM business.items b WHERE b.id=a.id) FROM business.items a GROUP BY a.id ORDER BY a.id'),
        ('grouped_scalar_boolean', 'SELECT a.id,(SELECT b.active FROM business.items b WHERE b.id=a.id AND b.id<2) FROM business.items a GROUP BY a.id ORDER BY a.id'),
        ('grouped_case_skips_multiple_rows', 'SELECT a.id,CASE WHEN a.id=2 THEN NULL::integer ELSE (SELECT b.id FROM (VALUES (2),(2)) b(id) WHERE b.id=a.id) END FROM business.items a GROUP BY a.id ORDER BY a.id'),
        ('grouped_having_scalar', 'SELECT a.id,COUNT(*) FROM business.items a GROUP BY a.id HAVING (SELECT b.amount FROM business.items b WHERE b.id=a.id)>100 ORDER BY a.id'),
    ):
        if subcase not in (None, case_id):
            continue
        check(sql)
    for case_id, sql in (
        ('rollup_scalar', 'SELECT a.id,GROUPING(a.id),(SELECT b.amount FROM business.items b WHERE b.id=a.id) FROM business.items a GROUP BY ROLLUP(a.id) ORDER BY GROUPING(a.id),a.id'),
        ('grouping_sets_scalar', 'SELECT a.id,GROUPING(a.id),(SELECT b.active FROM business.items b WHERE b.id=a.id) FROM business.items a GROUP BY GROUPING SETS ((a.id),()) ORDER BY GROUPING(a.id),a.id'),
        ('rollup_case_skips_multiple_rows', 'SELECT a.id,GROUPING(a.id),CASE WHEN GROUPING(a.id)=1 OR a.id=2 THEN NULL::integer ELSE (SELECT b.id FROM (VALUES (2),(2)) b(id) WHERE b.id=a.id) END FROM business.items a GROUP BY ROLLUP(a.id) ORDER BY GROUPING(a.id),a.id'),
    ):
        if subcase not in (None, case_id):
            continue
        check(sql)
    for case_id, sql in (
        ('rollup_coalesced_scalar', 'SELECT a.id,GROUPING(a.id),(SELECT b.id FROM (VALUES (NULL::integer),(2),(3)) b(id) WHERE COALESCE(b.id,0)=a.id) FROM business.items a GROUP BY ROLLUP(a.id) ORDER BY GROUPING(a.id),a.id'),
        ('rollup_coalesced_count', "SELECT a.label,GROUPING(a.label),(SELECT COUNT(*) FROM business.items b WHERE COALESCE(b.label,'x')=a.label) FROM business.items a GROUP BY ROLLUP(a.label) ORDER BY GROUPING(a.label),a.label NULLS FIRST"),
        ('grouping_sets_case_min', 'SELECT a.id,GROUPING(a.id),(SELECT MIN(b.amount) FROM business.items b WHERE CASE WHEN b.active THEN b.id ELSE -1 END=a.id) FROM business.items a GROUP BY GROUPING SETS ((a.id),()) ORDER BY GROUPING(a.id),a.id'),
    ):
        if subcase not in (None, case_id):
            continue
        check(sql)
    for case_id, sql in (
        ('rollup_cast_scalar', 'SELECT a.id,GROUPING(a.id),(SELECT b.amount FROM business.items b WHERE CAST(b.id AS BIGINT)=CAST(a.id AS BIGINT)) FROM business.items a GROUP BY ROLLUP(a.id) ORDER BY GROUPING(a.id),a.id'),
        ('grouping_sets_cast_count', 'SELECT a.id,GROUPING(a.id),(SELECT COUNT(*) FROM business.items b WHERE CAST(b.id AS BIGINT)=CAST(a.id AS BIGINT)) FROM business.items a GROUP BY GROUPING SETS ((a.id),()) ORDER BY GROUPING(a.id),a.id'),
        ('rollup_negated_boolean', 'SELECT a.active,GROUPING(a.active),(SELECT COUNT(*) FROM business.items b WHERE b.active=NOT a.active) FROM business.items a GROUP BY ROLLUP(a.active) ORDER BY GROUPING(a.active),a.active NULLS FIRST'),
    ):
        if subcase not in (None, case_id):
            continue
        check(sql)
    for case_id, sql in (
        ('scalar_distinct_integer', 'SELECT a.id,(SELECT DISTINCT b.id FROM (VALUES (2),(2)) b(id) WHERE b.id=a.id) FROM business.items a ORDER BY a.id'),
        ('scalar_distinct_null', 'SELECT a.id,(SELECT DISTINCT b.id FROM (VALUES (NULL::integer),(NULL::integer)) b(id) WHERE COALESCE(b.id,0)=a.id) FROM business.items a ORDER BY a.id'),
        ('scalar_distinct_text', "SELECT a.id,(SELECT DISTINCT b.label FROM (VALUES (2,'x'::text),(2,'x')) b(id,label) WHERE b.id=a.id) FROM business.items a ORDER BY a.id"),
    ):
        if subcase not in (None, case_id):
            continue
        check(sql)
    for case_id, sql in (
        ('scalar_distinct_on_integer', 'SELECT a.id,(SELECT DISTINCT ON(b.id) b.id FROM (VALUES (2),(2)) b(id) WHERE b.id=a.id ORDER BY b.id DESC) FROM business.items a ORDER BY a.id'),
        ('scalar_distinct_on_null', 'SELECT a.id,(SELECT DISTINCT ON(b.id) b.id FROM (VALUES (NULL::integer),(NULL::integer)) b(id) WHERE COALESCE(b.id,0)=a.id ORDER BY b.id NULLS FIRST) FROM business.items a ORDER BY a.id'),
        ('scalar_distinct_on_text', "SELECT a.id,(SELECT DISTINCT ON(b.label) b.label FROM (VALUES (2,'x'::text),(2,'x')) b(id,label) WHERE b.id=a.id ORDER BY b.label,b.id DESC) FROM business.items a ORDER BY a.id"),
        ('scalar_distinct_timestamp', "SELECT a.id,(SELECT DISTINCT b.ts FROM (VALUES (2,TIMESTAMP '2026-10-27 12:34:56.123456'),(2,TIMESTAMP '2026-10-27 12:34:56.123456')) b(id,ts) WHERE b.id=a.id) FROM business.items a ORDER BY a.id"),
    ):
        if subcase not in (None, case_id):
            continue
        check(sql)
    for case_id, sql in (
        ('scalar_boolean', 'SELECT a.id,(SELECT b.active FROM business.items b WHERE b.id=a.id) FROM business.items a ORDER BY a.id'),
        ('scalar_boolean_or_empty', 'SELECT a.id,(SELECT b.active FROM business.items b WHERE b.id=a.id AND b.id<2) FROM business.items a ORDER BY a.id'),
        ('scalar_offset_skips_multiple_rows', 'SELECT a.id,(SELECT b.id FROM (VALUES (2),(2)) b(id) WHERE b.id=a.id) FROM business.items a ORDER BY a.id LIMIT 1 OFFSET 1'),
    ):
        if subcase not in (None, case_id):
            continue
        check(sql)
    for case_id, sql in (
        ('offset_requires_multiple_rows', 'SELECT a.id,(SELECT b.id FROM (VALUES (2),(2)) b(id) WHERE b.id=a.id) FROM business.items a ORDER BY a.id LIMIT 1 OFFSET 3'),
        ('distinct_on_requires_multiple_rows', 'SELECT (SELECT DISTINCT ON(b.id) b.id FROM (VALUES (NULL::integer),(0)) b(id) WHERE COALESCE(b.id,0)=a.id ORDER BY b.id) FROM business.items a'),
        ('distinct_requires_multiple_rows', 'SELECT (SELECT DISTINCT b.id FROM (VALUES (NULL::integer),(0)) b(id) WHERE COALESCE(b.id,0)=a.id) FROM business.items a'),
        ('grouped_multiple_rows', 'SELECT a.id,(SELECT b.id FROM (VALUES (2),(2)) b(id) WHERE b.id=a.id) FROM business.items a GROUP BY a.id'),
        ('rollup_multiple_rows', 'SELECT a.id,(SELECT b.id FROM (VALUES (2),(2)) b(id) WHERE b.id=a.id) FROM business.items a GROUP BY ROLLUP(a.id)'),
        ('conflicting_boolean_rows', 'SELECT (SELECT b.active FROM (VALUES (2,true),(2,false)) b(id,active) WHERE b.id=a.id) FROM business.items a'),
        ('duplicate_integer_rows', 'SELECT (SELECT b.id FROM (VALUES (2),(2)) b(id) WHERE b.id=a.id) FROM business.items a'),
        ('duplicate_null_rows', 'SELECT (SELECT b.id FROM (VALUES (NULL::integer),(NULL::integer)) b(id) WHERE COALESCE(b.id,0)=a.id) FROM business.items a'),
    ):
        if subcase not in (None, case_id):
            continue
        rows,errors,_,_=client.query(sql);assert errors and errors[0]['C']=='XX000' and 'more than one row' in errors[0]['M'].casefold(),(sql,rows,errors)
        expected,oracle_errors,_,_=oracle_client.query(sql.replace('business.items','items'));assert oracle_errors and oracle_errors[0]['C']=='21000',(sql,expected,oracle_errors)
        error_evidence.append({'sql':sql,'code':errors[0]['C']})
    if subcase is None or subcase in (
        'prepared_coalesce_and_case',
        'prepared_boolean_controls',
        'prepared_simple_case_controls',
        'prepared_clamp_controls',
        'prepared_target_series',
        'prepared_target_companion',
    ):
        query('SET plan_cache_mode=force_generic_plan');oracle('SET plan_cache_mode=force_generic_plan')
    if subcase in (None, 'prepared_coalesce_and_case'):
        body='PREPARE series_expr(integer,integer,boolean) AS SELECT * FROM generate_series(COALESCE($1,1),CASE WHEN $3 THEN $2 ELSE COALESCE($2,3) END,CASE WHEN $1 IS NULL THEN 1 ELSE 1 END) WITH ORDINALITY t(v,n) ORDER BY n'
        query(body);oracle(body)
        for arguments in ('NULL,NULL,false','2,4,true','3,1,true','NULL,NULL,true','NULL,2,NULL'):
            check('EXECUTE series_expr('+arguments+')')
        query('DEALLOCATE series_expr');oracle('DEALLOCATE series_expr')
    if subcase in (None, 'prepared_boolean_controls'):
        body='PREPARE series_condition(integer,integer,boolean,boolean) AS SELECT * FROM generate_series($1,CASE WHEN ($3 AND $4) OR NOT $3 THEN $2 ELSE $1 END,CASE WHEN $1<=$2 THEN 1 ELSE -1 END) WITH ORDINALITY t(v,n) ORDER BY n'
        query(body);oracle(body)
        for arguments in ('1,3,true,true','3,1,false,NULL','1,3,NULL,false','1,3,true,NULL','NULL,3,false,true','1,NULL,false,true'):
            check('EXECUTE series_condition('+arguments+')')
        query('DEALLOCATE series_condition');oracle('DEALLOCATE series_condition')
    if subcase in (None, 'prepared_simple_case_controls'):
        body='PREPARE series_simple(integer,integer,boolean) AS SELECT * FROM generate_series(CASE WHEN $3 IS TRUE THEN COALESCE($1,1) WHEN $3 IS FALSE THEN 1 ELSE COALESCE($1,1) END,CASE $3 WHEN true THEN $2 WHEN false THEN COALESCE($2,3) ELSE $1 END,CASE WHEN $3 IS UNKNOWN THEN 1 WHEN $3 IS NOT FALSE THEN 1 ELSE 2 END) WITH ORDINALITY t(v,n) ORDER BY n'
        query(body);oracle(body)
        for arguments in ('1,3,true','2,4,false','2,4,NULL','NULL,3,true','NULL,NULL,false','NULL,3,NULL'):
            check('EXECUTE series_simple('+arguments+')')
        query('DEALLOCATE series_simple');oracle('DEALLOCATE series_simple')
    if subcase in (None, 'prepared_clamp_controls'):
        body='PREPARE series_clamp(integer,integer,integer) AS SELECT * FROM generate_series(GREATEST(0,$1),LEAST($2,5),NULLIF($3,0)) WITH ORDINALITY t(v,n) ORDER BY n'
        query(body);oracle(body)
        for arguments in ('-2,8,2','NULL,NULL,1','2,4,0','2,4,NULL','6,2,-2'):
            check('EXECUTE series_clamp('+arguments+')')
        query('DEALLOCATE series_clamp');oracle('DEALLOCATE series_clamp')
    for case_id, sql in (
        ('bare_series', 'SELECT generate_series(1,3)'),
        ('sorted_series_limit', 'SELECT generate_series(1,4) AS value ORDER BY 1 DESC LIMIT 2'),
        ('series_zero_limit', 'SELECT generate_series(1,3,0) LIMIT 0'),
        ('series_false_filter', 'SELECT generate_series(1,3,0) WHERE false'),
    ):
        if subcase not in (None, case_id):
            continue
        check(sql)
    if subcase in (None, 'prepared_target_series'):
        body='PREPARE target_series(integer,integer) AS SELECT generate_series(COALESCE($1,1),COALESCE($2,3)) AS value ORDER BY 1'
        query(body);oracle(body);check('EXECUTE target_series(NULL,2)');query('DEALLOCATE target_series');oracle('DEALLOCATE target_series')
    for case_id, sql in (
        ('series_text_and_null_companions', "SELECT 'x'::text AS tag,generate_series(1,3) AS value,NULL::bigint AS absent ORDER BY 2"),
        ('series_integer_companion_slice', 'SELECT 7 AS tag,generate_series(1,4) AS value ORDER BY 2 DESC LIMIT 2'),
        ('series_boolean_companion_zero_limit', 'SELECT true AS tag,generate_series(1,3,0) AS value LIMIT 0'),
    ):
        if subcase not in (None, case_id):
            continue
        check(sql)
    if subcase in (None, 'prepared_target_companion'):
        body='PREPARE target_companion(integer,boolean) AS SELECT CASE WHEN $2 IS TRUE THEN COALESCE($1,7) ELSE 9 END AS tag,generate_series(1,3) AS value ORDER BY 2'
        query(body);oracle(body)
        for arguments in ('NULL,true','2,false','2,NULL'):check('EXECUTE target_companion('+arguments+')')
        query('DEALLOCATE target_companion');oracle('DEALLOCATE target_companion')
    for case_id, sql in (
        ('series_single_input', 'SELECT id,generate_series(1,3) FROM business.items WHERE id=0'),
        ('series_descending_carried_values', 'SELECT a.id,a.label,generate_series(3,1,-1) AS value FROM business.items a WHERE a.id<2 ORDER BY a.id,value'),
        ('series_empty_input', 'SELECT a.id,generate_series(1,3) AS value FROM business.items a WHERE a.id<0 ORDER BY a.id,value'),
        ('series_null_controls', 'SELECT a.id,generate_series(NULL::integer,3) AS value FROM business.items a ORDER BY a.id,value'),
        ('series_carried_value_slice', 'SELECT a.id,generate_series(1,3) AS value FROM business.items a WHERE a.id<2 ORDER BY a.id,value LIMIT 2 OFFSET 1'),
    ):
        if subcase not in (None, case_id):
            continue
        check(sql)







    for case_id, sql in (
        ('series_inline_cte', 'WITH x AS (SELECT id,active FROM business.items WHERE id<2) SELECT id,generate_series(1,2) AS value FROM x ORDER BY id,value'),
        ('series_materialized_cte', 'WITH x AS MATERIALIZED(SELECT id,label FROM business.items WHERE id<2) SELECT id,label,generate_series(1,2) AS value FROM x ORDER BY id,value'),
        ('series_cte_self_join', 'WITH x AS MATERIALIZED(SELECT id FROM business.items WHERE id<2) SELECT a.id,generate_series(1,2) AS value FROM x a JOIN x b ON a.id=b.id ORDER BY a.id,value'),
        ('series_materialized_distinct_on', 'WITH x AS MATERIALIZED(SELECT id,active FROM business.items WHERE id<4) SELECT DISTINCT ON(active) active,id,generate_series(1,2) AS value FROM x ORDER BY active NULLS FIRST,id'),
        ('series_empty_cte', 'WITH x AS MATERIALIZED(SELECT id FROM business.items WHERE id<0) SELECT id,generate_series(1,2) AS value FROM x ORDER BY id,value'),
    ):
        if subcase not in (None, case_id):
            continue
        check(sql)
    if subcase in (None, 'series_distinct_constant_tag'):
        check('SELECT DISTINCT ON(tag) 7 AS tag,generate_series(1,3) AS value ORDER BY tag')
    for case_id, sql in zip(grouping_series_ids, grouping_series_sql, strict=True):
        if subcase in (None, case_id):
            check(sql)

    for case_id, sql in (
        ('series_global_count', 'SELECT COUNT(*),generate_series(1,2) AS value FROM business.items ORDER BY value'),
        ('series_grouped_aggregates', 'SELECT a.active,COUNT(*),MIN(a.amount),generate_series(1,2) AS value FROM business.items a GROUP BY a.active HAVING COUNT(*)>0 ORDER BY a.active NULLS FIRST,value'),
        ('series_empty_global_count', 'SELECT COUNT(*),generate_series(1,2) AS value FROM business.items WHERE id<0 ORDER BY value'),
        ('series_empty_grouped_count', 'SELECT active,COUNT(*),generate_series(1,2) AS value FROM business.items WHERE id<0 GROUP BY active ORDER BY active NULLS FIRST,value'),
        ('series_grouped_distinct_count', 'SELECT DISTINCT COUNT(*),generate_series(1,2) AS value FROM business.items GROUP BY id ORDER BY value'),
    ):
        if subcase not in (None, case_id):
            continue
        check(sql)

    for case_id, sql in (
        ('series_distinct_on_boolean', 'SELECT DISTINCT ON(a.active) a.active,a.id,generate_series(1,2) AS value FROM business.items a WHERE a.id<4 ORDER BY a.active NULLS FIRST,a.id'),
        ('series_distinct_on_id_order', 'SELECT DISTINCT ON(a.id) a.id,generate_series(1,3) AS value FROM business.items a WHERE a.id=0 ORDER BY a.id,value DESC'),
        ('series_distinct_boolean', 'SELECT DISTINCT a.active,generate_series(1,2) AS value FROM business.items a WHERE a.id<4 ORDER BY a.active NULLS FIRST,value'),
    ):
        if subcase not in (None, case_id):
            continue
        check(sql)

    if subcase in (None, 'scalar_distinct_on_with_tie_order'):
        check("SELECT (SELECT DISTINCT ON(b.id) b.label FROM (VALUES (2,'x'::text),(2,'y')) b(id,label) WHERE b.id=a.id ORDER BY b.id,b.label) FROM business.items a ORDER BY a.id")
    if subcase in (None, 'grouped_count_returns_multiple_rows'):
        scalar_many="SELECT (SELECT COUNT(*) FROM business.items b WHERE COALESCE(b.label,'x')=COALESCE(a.label,'x') GROUP BY b.id) FROM business.items a"
        rows,errors,_,_=client.query(scalar_many)
        assert not rows and errors and 'more than one row' in errors[0]['M'].casefold(),(rows,errors)
    pending=[]
    for case_id, sql in (
        ('rollup_outer_coalesce', 'SELECT a.id,(SELECT COUNT(*) FROM business.items b WHERE b.id=COALESCE(a.id,0)) FROM business.items a GROUP BY ROLLUP(a.id)'),
        ('narrowing_cast_in_key', 'SELECT EXISTS(SELECT 1 FROM business.items b WHERE CAST(b.amount AS SMALLINT)<a.id) FROM business.items a'),
        ('division_by_zero_in_key', 'SELECT EXISTS(SELECT 1 FROM business.items b WHERE MOD(b.id,0)<a.id) FROM business.items a'),
        ('mixed_scope_arithmetic', 'SELECT EXISTS(SELECT 1 FROM business.items b WHERE b.id+a.id<a.amount) FROM business.items a'),
    ):
        if subcase not in (None, case_id):
            continue
        pending.append(native_baseline(sql,ordered=False))
    if subcase in (None, 'zero_limit_still_checks_column_permissions'):
        owned_role = False
        try:
            query('CREATE ROLE lemo_reader')
            owned_role = True
            query('GRANT USAGE ON SCHEMA business TO lemo_reader; GRANT SELECT(id) ON business.items TO lemo_reader; SET ROLE lemo_reader')
            sql='SELECT a.id,EXISTS(SELECT 1 FROM business.items b WHERE b.amount<a.id LIMIT 0) FROM business.items a'
            rows,errors,_,_=client.query(sql);assert not rows and errors and errors[0]['C']=='42501',(sql,rows,errors)
            pending.append({'sql':sql,'reason':'retained inner relation column permission 42501'})
            query('RESET ROLE; GRANT SELECT(amount) ON business.items TO lemo_reader; SET ROLE lemo_reader')
            check(sql, ordered=False)
        finally:
            query('RESET ROLE')
            if owned_role:
                query('DROP OWNED BY lemo_reader; DROP ROLE lemo_reader')
    if subcase in (None, 'division_by_zero_in_values'):
        sql='SELECT EXISTS(SELECT 1 FROM (VALUES (MOD(1,0))) b(id) WHERE b.id<a.id) FROM business.items a'
        pending.append(native_baseline(sql,ordered=False))
    (root/'expression-exists-acceptance.json').write_text(json.dumps({'queries':evidence,'pending':pending,'cardinality_errors':error_evidence,'scope':'pure correlated expression paths and scalar guards; no unsafe arithmetic/cast or general Apply'},indent=2)+'\n')
    print('PASS pure expression correlation keys and casts',flush=True)


def run_lazy_offset(*, subcase, literal, native_baseline, peer_endpoint, query, root, worker_endpoint):
    if subcase is not None and subcase not in (
        'lag_negative_one_division_at_start_constant_default', 'lag_negative_one_division_at_start_expression_default', 'lag_negative_one_division_at_end_constant_default', 'lag_negative_one_division_at_end_expression_default',
        'lag_zero_division_at_start_constant_default', 'lag_zero_division_at_start_expression_default', 'lag_zero_division_at_end_constant_default', 'lag_zero_division_at_end_expression_default',
        'lag_one_division_at_start_constant_default', 'lag_one_division_at_start_expression_default', 'lag_one_division_at_end_constant_default', 'lag_one_division_at_end_expression_default',
        'lag_two_division_at_start_constant_default', 'lag_two_division_at_start_expression_default', 'lag_two_division_at_end_constant_default', 'lag_two_division_at_end_expression_default',
        'lag_null_division_at_start_constant_default', 'lag_null_division_at_start_expression_default', 'lag_null_division_at_end_constant_default', 'lag_null_division_at_end_expression_default',
        'lead_negative_one_division_at_start_constant_default', 'lead_negative_one_division_at_start_expression_default', 'lead_negative_one_division_at_end_constant_default', 'lead_negative_one_division_at_end_expression_default',
        'lead_zero_division_at_start_constant_default', 'lead_zero_division_at_start_expression_default', 'lead_zero_division_at_end_constant_default', 'lead_zero_division_at_end_expression_default',
        'lead_one_division_at_start_constant_default', 'lead_one_division_at_start_expression_default', 'lead_one_division_at_end_constant_default', 'lead_one_division_at_end_expression_default',
        'lead_two_division_at_start_constant_default', 'lead_two_division_at_start_expression_default', 'lead_two_division_at_end_constant_default', 'lead_two_division_at_end_expression_default',
        'lead_null_division_at_start_constant_default', 'lead_null_division_at_start_expression_default', 'lead_null_division_at_end_constant_default', 'lead_null_division_at_end_expression_default',
        'lag_row_dependent_offset', 'lead_row_dependent_null_or_zero', 'null_offset_skips_invalid_value_and_default', 'lead_negative_substring_skipped',
        'lag_default_only_when_needed', 'null_offset_skips_invalid_substrings', 'throwing_offset', 'empty_input',
        'singleton_skips_throwing_input', 'mixed_window_requires_throwing_default', 'mixed_window_preserves_neighbor_values', 'peer_order_preserves_neighbor_identity',
        'partitioned_default_first_in_each_partition', 'materialized_window_self_join',
    ):
        raise ValueError(f'unknown lazy-offset subcase: {subcase}')
    evidence=[]
    def check_lazy(sql,expected,error=False):
        evidence.append(native_baseline(sql))
    for name,direction in [('LAG',-1),('LEAD',1)]:
        for step in [-1,0,1,2,None]:
            for value,compute in [('CAST(CAST(100 AS DOUBLE PRECISION)/id AS INTEGER)',lambda i:round(100/i)),('CAST(CAST(100 AS DOUBLE PRECISION)/(22-id) AS INTEGER)',lambda i:round(100/(22-i)))]:
                for fallback,default in [('CAST(-9 AS INTEGER)',lambda i:-9),('CAST(CAST(100 AS DOUBLE PRECISION)/id AS INTEGER)',lambda i:round(100/i))]:
                    step_id = {-1: 'negative_one', 0: 'zero', 1: 'one', 2: 'two', None: 'null'}[step]
                    value_id = 'division_at_end' if '22-id' in value else 'division_at_start'
                    fallback_id = 'constant_default' if fallback == 'CAST(-9 AS INTEGER)' else 'expression_default'
                    case_id = f'{name.lower()}_{step_id}_{value_id}_{fallback_id}'
                    if subcase not in (None, case_id):
                        continue
                    sql='SELECT id,'+name+'('+value+','+('NULL' if step is None else str(step))+','+fallback+') OVER(ORDER BY id) AS v FROM business.items ORDER BY id'
                    expected=[];error=False
                    try:
                        for i in range(23):
                            target=None if step is None else i+direction*step
                            expected.append([i,None if target is None else compute(target) if 0<=target<23 else default(i)])
                    except ZeroDivisionError:error=True
                    check_lazy(sql,expected,error)
    requests=[
        ('SELECT id,LAG(CAST(1 AS DOUBLE PRECISION)/(22-id),MOD(id,3),CAST(CAST(100 AS DOUBLE PRECISION)/id AS INTEGER)) OVER(ORDER BY id) FROM business.items ORDER BY id',[[i,1/(22-(i-i%3))] for i in range(23)]),
        ('SELECT id,LEAD(CAST(1 AS DOUBLE PRECISION)/id,CASE WHEN id=0 THEN NULL ELSE 0 END,CAST(CAST(100 AS DOUBLE PRECISION)/(id-id) AS INTEGER)) OVER(ORDER BY id) FROM business.items ORDER BY id',[[i,None if i==0 else 1/i] for i in range(23)]),
        ('SELECT id,LAG(CAST(CAST(1 AS DOUBLE PRECISION)/id AS INTEGER),NULL,CAST(CAST(100 AS DOUBLE PRECISION)/(id-id) AS INTEGER)) OVER(ORDER BY id) FROM business.items ORDER BY id',[[i,None] for i in range(23)]),
    ]
    for case_id, (sql, expected) in zip(('lag_row_dependent_offset', 'lead_row_dependent_null_or_zero', 'null_offset_skips_invalid_value_and_default'), requests, strict=True):
        if subcase in (None, case_id):
            check_lazy(sql, expected)
    for case_id, sql in (
        ('lead_negative_substring_skipped', "SELECT id,LEAD(SUBSTRING('safe',1,id-1),1,'outside') OVER(ORDER BY id) FROM business.items ORDER BY id"),
        ('lag_default_only_when_needed', "SELECT id,LAG(label,1,SUBSTRING('safe',1,-id)) OVER(ORDER BY id) FROM business.items ORDER BY id"),
        ('null_offset_skips_invalid_substrings', "SELECT id,LAG(SUBSTRING('safe',1,id-1),NULL,SUBSTRING('safe',1,-id)) OVER(ORDER BY id) FROM business.items ORDER BY id"),
    ):
        if subcase not in (None, case_id):
            continue
        actual=query(sql)
        if 'LEAD' in sql:wanted=[[str(i),'safe'[:min(i,4)] if i<22 else 'outside'] for i in range(23)]
        elif ',NULL,' in sql:wanted=[[str(i),None] for i in range(23)]
        else:wanted=[[str(i),'' if i==0 else None if (i-1)%5==0 else '你好'] for i in range(23)]
        assert actual==wanted,(sql,actual,wanted);evidence.append({'sql':sql,'error_expected':False})
    mixed="SELECT id,ROW_NUMBER() OVER w,SUM(amount) OVER w,LAG(CAST(1 AS DOUBLE PRECISION)/(22-id),1,CAST(CAST(100 AS DOUBLE PRECISION)/(id-id) AS INTEGER)) OVER w,LAST_VALUE(id) OVER w,LEAD(id) OVER w FROM business.items WINDOW w AS (ORDER BY id ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING) ORDER BY id"
    if subcase in (None, 'mixed_window_requires_throwing_default'):
        # The first LAG default is required and must fail, even with other outputs.
        check_lazy(mixed,[],True)
    if subcase in (None, 'mixed_window_preserves_neighbor_values'):
        mixed=mixed.replace('CAST(CAST(100 AS DOUBLE PRECISION)/(id-id) AS INTEGER)','-9.0')
        rows=query(mixed)
        for i,row in enumerate(rows):
            expected=[str(i),str(i+1),str(sum(j*10 for j in range(max(0,i-1),min(23,i+2)))), -9.0 if i==0 else 1/(23-i),str(min(22,i+1)),None if i==22 else str(i+1)]
            assert row[:3]==expected[:3] and math.isclose(float(row[3]),expected[3],rel_tol=1e-14) and row[4:]==expected[4:],(i,row,expected)
        evidence.append({'sql':mixed,'error_expected':False})
        saved=query('SELECT pg_catalog.lemo_compile('+literal(mixed)+')')[0][0];assert_native_wire_composition(saved)
        (root/'lazy-offset.bound').write_text(saved)
    if subcase in (None, 'peer_order_preserves_neighbor_identity'):
        peers='SELECT id,ROW_NUMBER() OVER w AS n,LAG(ABS(id),1,CAST(100.0/(id+1) AS INTEGER)) OVER w,LEAD(ABS(id),1,CAST(100.0/(id+1) AS INTEGER)) OVER w,SUM(amount) OVER w FROM business.items WINDOW w AS (ORDER BY label NULLS FIRST ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) ORDER BY n'
        rows=query(peers)
        for i,row in enumerate(rows):
            current=int(row[0]);previous=int(rows[i-1][0]) if i else round(100/(current+1));following=int(rows[i+1][0]) if i+1<len(rows) else round(100/(current+1))
            assert row[1:]==[str(i+1),str(previous),str(following),str(current*10+(int(rows[i-1][0])*10 if i else 0))],(peers,i,rows)
        evidence.append({'sql':peers,'error_expected':False})
    if subcase in (None, 'partitioned_default_first_in_each_partition'):
        partitioned='SELECT id,LAG(CAST(100.0/(22-id) AS INTEGER),1,CAST(100.0/(CASE WHEN id<=2 THEN 1 ELSE 0 END) AS INTEGER)) OVER(PARTITION BY active ORDER BY id) FROM business.items ORDER BY id'
        groups={}
        for i in range(23):groups.setdefault(None if i%7==0 else i%2==0,[]).append(i)
        expected={}
        for members in groups.values():
            for position,i in enumerate(members):expected[i]=100 if position==0 else round(100/(22-members[position-1]))
        check_lazy(partitioned,[[i,expected[i]] for i in range(23)])
    if subcase in (None, 'materialized_window_self_join'):
        sql='WITH x AS MATERIALIZED (SELECT id,LEAD(CAST(1 AS DOUBLE PRECISION)/id) OVER(ORDER BY id) AS v FROM business.items) SELECT a.id,a.v FROM x a JOIN x b ON a.id=b.id WHERE a.id>3 ORDER BY a.id LIMIT 5'
        check_lazy(sql,[[i,1/(i+1)] for i in range(4,9)])
    if subcase in (None, 'throwing_offset'):
        check_lazy('SELECT id,LAG(CAST(1 AS DOUBLE PRECISION)/id,MOD(id,0),0) OVER(ORDER BY id) FROM business.items',[],True)
    for case_id, condition in (
        ('empty_input', 'false'),
        ('singleton_skips_throwing_input', 'id=22'),
    ):
        if subcase not in (None, case_id):
            continue
        sql='SELECT id,LAG(CAST(1 AS DOUBLE PRECISION)/(22-id),1,-9) OVER(ORDER BY id) FROM business.items WHERE '+condition+' ORDER BY id'
        check_lazy(sql,[] if condition=='false' else [[22,-9]])
    (root/'lazy-offset-acceptance.json').write_text(json.dumps({'checks':evidence,'workers':[worker_endpoint,peer_endpoint],'partitions':3},indent=2)+'\n')
    print('PASS lazy LAG/LEAD '+str(len(evidence))+' independent value/offset/default/error checks',flush=True)


def run_window_values_read(*, subcase, client, db, lag_types, literal, money, native_baseline, peer_endpoint, query, root, typed, worker_endpoint):
    if subcase is not None and subcase not in (
        'items_id', 'items_amount', 'items_label', 'items_active',
        'items_day', 'money_price', 'small_numbers_value', 'real_numbers_value',
        'lag_uuid_value', 'lag_blob_value', 'lag_timestamp_value', 'lag_time_value',
        'lag_timestamptz_value', 'lag_tinyint_value', 'lag_utinyint_value', 'lag_usmallint_value',
        'lag_uinteger_value', 'lag_ubigint_value', 'lag_double_value', 'rows_with_preceding_and_following_no_others',
        'rows_with_preceding_and_following_current_row', 'rows_with_preceding_and_following_group', 'rows_with_preceding_and_following_ties', 'rows_current_no_others',
        'rows_current_current_row', 'rows_current_group', 'rows_current_ties', 'rows_empty_no_others',
        'rows_empty_current_row', 'rows_empty_group', 'rows_empty_ties', 'range_prefix_no_others',
        'range_prefix_current_row', 'range_prefix_group', 'range_prefix_ties', 'groups_neighbors_no_others',
        'groups_neighbors_current_row', 'groups_neighbors_group', 'groups_neighbors_ties', 'nested_last_value',
        'nested_rank', 'mixed_partitioned_group_frame', 'empty_input_invalid_nth', 'nth_null_and_beyond_frame',
        'saturated_following', 'materialized_last_value_self_join', 'window_over_grouped_average', 'typed_null_values',
        'prepared_nth_valid_null_and_invalid_index', 'first_and_last_only_requested_values', 'first_and_last_skip_empty_frame', 'nth_only_requested_value',
        'nth_null_skips_throwing_value', 'last_value_excludes_current_error_row', 'nth_dynamic_index', 'first_value_skips_later_substring_error',
        'throwing_nth_index', 'throwing_index_even_with_empty_frame', 'first_value_requires_throwing_input', 'last_value_requires_throwing_substring',
        'group_neighbors_no_exclusion', 'group_neighbors_exclude_current', 'group_neighbors_exclude_group', 'group_neighbors_exclude_ties',
        'empty_excluded_group_skips_value_errors', 'empty_input_skips_nth_index_error', 'compile_lazy_frame_value', 'compile_mixed_partitioned_frame',
    ):
        raise ValueError(f'unknown window-values subcase: {subcase}')
    evidence=[];descriptions=[]
    def value_fields(description):
        offset=2;fields=[]
        for _ in range(struct.unpack('!H',description[:2])[0]):
            end=description.index(b'\0',offset);offset=end+1
            _,_,oid,_,typmod,_=struct.unpack('!IhIhiH',description[offset:offset+18]);offset+=18;fields.append((oid,typmod))
        return fields
    samples=[('items','id'),('items','amount'),('items','label'),('items','active'),('items','day'),('money','price'),('small_numbers','value'),('real_numbers','value')]+[('lag_'+name,'value') for name in lag_types]
    for table,value in samples:
        if subcase not in (None, f'{table}_{value}'):
            continue
        relation='business.'+table
        base,errors,desc,_=client.query('SELECT id,'+value+' FROM '+relation+' ORDER BY id');assert not errors,errors
        source_type=value_fields(desc)[1]
        spec='ORDER BY id ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING EXCLUDE CURRENT ROW'
        sql='SELECT id,FIRST_VALUE('+value+') OVER w,LAST_VALUE('+value+') OVER w,NTH_VALUE('+value+',2) OVER w FROM '+relation+' WINDOW w AS ('+spec+') ORDER BY id'
        actual,errors,desc,_=client.query(sql);assert not errors,(sql,errors)
        expected=[]
        for i,row in enumerate(base):
            chosen=[base[j][1] for j in range(max(0,i-1),min(len(base),i+2)) if j!=i]
            expected.append([row[0],chosen[0] if chosen else None,chosen[-1] if chosen else None,chosen[1] if len(chosen)>1 else None])
        assert actual==expected,(sql,actual,expected)
        assert value_fields(desc)[1:]==[source_type]*3,(sql,value_fields(desc),source_type)
        evidence.append(sql);descriptions.append(value_fields(desc))
    frame_ids = ('rows_with_preceding_and_following', 'rows_current', 'rows_empty', 'range_prefix', 'groups_neighbors')
    frames = ['ROWS BETWEEN 2 PRECEDING AND 1 FOLLOWING','ROWS BETWEEN CURRENT ROW AND CURRENT ROW','ROWS BETWEEN 1 PRECEDING AND 2 PRECEDING','RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW','GROUPS BETWEEN 1 PRECEDING AND 1 FOLLOWING']
    for frame_id, frame in zip(frame_ids, frames, strict=True):
        for exclusion in ['NO OTHERS','CURRENT ROW','GROUP','TIES']:
            case_id = frame_id + '_' + exclusion.lower().replace(' ', '_')
            if subcase not in (None, case_id):
                continue
            sql='SELECT id,FIRST_VALUE(active) OVER w,LAST_VALUE(active) OVER w,NTH_VALUE(active,2) OVER w FROM business.items WINDOW w AS (ORDER BY active NULLS FIRST '+frame+' EXCLUDE '+exclusion+') ORDER BY id'
            # ROWS offsets need a total order; GROUPS/RANGE peers retain Boolean identity.
            if frame.startswith('ROWS'):sql=sql.replace('ORDER BY active NULLS FIRST','ORDER BY id')
            wanted=[[None if v is None else 't' if v is True else 'f' if v is False else str(v) for v in row] for row in db.execute(sql.replace('business.items','read_parquet('+literal(typed)+')')).fetchall()]
            assert query(sql)==wanted,(sql,query(sql),wanted);evidence.append(sql)
    requests=[
        'SELECT id,previous,LAST_VALUE(previous) OVER(ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) AS following FROM (SELECT id,LAST_VALUE(amount) OVER(ORDER BY id DESC) AS previous FROM business.items) t ORDER BY id',
        'SELECT id,previous,RANK() OVER(ORDER BY id DESC) AS following FROM (SELECT id,RANK() OVER(ORDER BY id) AS previous FROM business.items) t ORDER BY id',
        'SELECT id,FIRST_VALUE(amount) OVER w,LAST_VALUE(amount) OVER w,NTH_VALUE(amount,CASE WHEN id=0 THEN NULL WHEN id=1 THEN 1 ELSE 2 END) OVER w,SUM(amount) OVER w,ROW_NUMBER() OVER w,LAG(amount) OVER w FROM business.items WINDOW w AS (PARTITION BY active ORDER BY id GROUPS BETWEEN 1 PRECEDING AND 1 FOLLOWING EXCLUDE TIES) ORDER BY id',
        'SELECT id,FIRST_VALUE(amount) OVER(ORDER BY id),LAST_VALUE(amount) OVER(ORDER BY id),NTH_VALUE(amount,0) OVER(ORDER BY id) FROM business.items WHERE false ORDER BY id',
        'SELECT id,NTH_VALUE(amount,NULL) OVER(ORDER BY id),NTH_VALUE(amount,2147483647) OVER(ORDER BY id) FROM business.items ORDER BY id',
        'SELECT id,FIRST_VALUE(amount) OVER(ORDER BY id ROWS BETWEEN 9223372036854775807 FOLLOWING AND UNBOUNDED FOLLOWING) FROM business.items ORDER BY id',
        'WITH x AS MATERIALIZED (SELECT id,LAST_VALUE(price) OVER(ORDER BY id) AS v FROM business.money) SELECT a.id,a.v,b.v FROM x a JOIN x b ON a.id=b.id ORDER BY a.id',
        'SELECT id,AVG(price),FIRST_VALUE(AVG(price)) OVER(ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING),LAST_VALUE(AVG(price)) OVER(ORDER BY id),NTH_VALUE(AVG(price),1) OVER(ORDER BY id) FROM business.money GROUP BY id ORDER BY id',
        'SELECT id,FIRST_VALUE(NULL::text) OVER(ORDER BY id),LAST_VALUE(NULL::text) OVER(ORDER BY id),NTH_VALUE(NULL::text,1) OVER(ORDER BY id) FROM business.items ORDER BY id',
    ]
    request_ids = (
        'nested_last_value',
        'nested_rank',
        'mixed_partitioned_group_frame',
        'empty_input_invalid_nth',
        'nth_null_and_beyond_frame',
        'saturated_following',
        'materialized_last_value_self_join',
        'window_over_grouped_average',
        'typed_null_values',
    )
    for case_id, sql in zip(request_ids, requests, strict=True):
        if subcase not in (None, case_id):
            continue
        oracle=sql.replace('business.items','read_parquet('+literal(typed)+')').replace('business.money','read_parquet('+literal(money)+')')
        if '9223372036854775807 FOLLOWING' in sql:wanted=[[str(i),None] for i in range(23)]
        else:wanted=[[None if v is None else str(v) for v in row] for row in db.execute(oracle).fetchall()]
        assert query(sql)==wanted,(sql,query(sql),wanted);evidence.append(sql)
    if subcase in (None, 'prepared_nth_valid_null_and_invalid_index'):
        query('PREPARE nth_parameters(integer) AS SELECT id,NTH_VALUE(label,$1) OVER(ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) FROM business.items ORDER BY id')
        for n in ['1','2','NULL']:
            wanted=[[None if v is None else str(v) for v in row] for row in db.execute('SELECT id,NTH_VALUE(label,'+n+') OVER(ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) FROM read_parquet('+literal(typed)+') ORDER BY id').fetchall()]
            assert query('EXECUTE nth_parameters('+n+')')==wanted
        for n in ['0','-1']:
            evidence.append(native_baseline('EXECUTE nth_parameters('+n+')',reference='SELECT id,NTH_VALUE(label,CAST('+n+' AS INTEGER)) OVER(ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) FROM read_parquet('+literal(typed)+') ORDER BY id'))
        query('DEALLOCATE nth_parameters')
    def frame_lazy(sql,expected,error=False):
        evidence.append(native_baseline(sql,ordered='ORDER BY id' in sql))
    full='ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING'
    if subcase in (None, 'first_and_last_only_requested_values'):
        for function,order in [('FIRST_VALUE','DESC'),('LAST_VALUE','ASC')]:
            frame_lazy('SELECT id,'+function+'(CAST(100.0/id AS INTEGER)) OVER(ORDER BY id '+order+' '+full+') FROM business.items ORDER BY id',[[str(i),str(round(100/22))] for i in range(23)])
    if subcase in (None, 'first_and_last_skip_empty_frame'):
        for function in ['FIRST_VALUE','LAST_VALUE']:
            frame_lazy('SELECT id,'+function+'(MOD(id,0)) OVER(ORDER BY id ROWS BETWEEN 1 PRECEDING AND 2 PRECEDING) FROM business.items ORDER BY id',[[str(i),None] for i in range(23)])
    if subcase in (None, 'nth_only_requested_value'):
        frame_lazy('SELECT id,NTH_VALUE(CAST(100.0/id AS INTEGER),2) OVER(ORDER BY id '+full+') FROM business.items ORDER BY id',[[str(i),'100'] for i in range(23)])
    if subcase in (None, 'nth_null_skips_throwing_value'):
        frame_lazy('SELECT id,NTH_VALUE(MOD(id,0),NULL) OVER(ORDER BY id '+full+') FROM business.items ORDER BY id',[[str(i),None] for i in range(23)])
    if subcase in (None, 'last_value_excludes_current_error_row'):
        frame_lazy('SELECT id,LAST_VALUE(CAST(100.0/(22-id) AS INTEGER)) OVER(ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING) FROM business.items ORDER BY id',[[str(i),None if i==0 else str(round(100/(23-i)))] for i in range(23)])
    if subcase in (None, 'nth_dynamic_index'):
        frame_lazy('SELECT id,NTH_VALUE(id,CAST(100.0/(id+1) AS INTEGER)) OVER(ORDER BY id '+full+') FROM business.items ORDER BY id',[[str(i),str(round(100/(i+1))-1) if round(100/(i+1))<=23 else None] for i in range(23)])
    if subcase in (None, 'first_value_skips_later_substring_error'):
        frame_lazy('SELECT FIRST_VALUE(SUBSTRING(label,1,-id)) OVER(ORDER BY id) FROM business.items',[[None] for _ in range(23)])
    for case_id, request in (
        ('throwing_nth_index', 'SELECT NTH_VALUE(amount,MOD(id,0)) OVER(ORDER BY id) FROM business.items'),
        ('throwing_index_even_with_empty_frame', 'SELECT NTH_VALUE(amount,MOD(id,0)) OVER(ORDER BY id ROWS BETWEEN 1 PRECEDING AND 2 PRECEDING) FROM business.items'),
        ('first_value_requires_throwing_input', 'SELECT FIRST_VALUE(CAST(100.0/id AS INTEGER)) OVER(ORDER BY id) FROM business.items'),
        ('last_value_requires_throwing_substring', 'SELECT LAST_VALUE(SUBSTRING(label,1,-id)) OVER(ORDER BY id) FROM business.items'),
    ):
        if subcase not in (None, case_id):
            continue
        frame_lazy(request,None,True)

    for case_id, exclusion in (
        ('group_neighbors_no_exclusion', 'NO OTHERS'),
        ('group_neighbors_exclude_current', 'CURRENT ROW'),
        ('group_neighbors_exclude_group', 'GROUP'),
        ('group_neighbors_exclude_ties', 'TIES'),
    ):
        if subcase not in (None, case_id):
            continue
        sql='SELECT id,FIRST_VALUE(id) OVER w,FIRST_VALUE(CAST(100.0/id AS INTEGER)) OVER w,LAST_VALUE(id) OVER w,LAST_VALUE(CAST(100.0/id AS INTEGER)) OVER w,NTH_VALUE(id,2) OVER w,NTH_VALUE(CAST(100.0/id AS INTEGER),2) OVER w,SUM(amount) OVER w,ROW_NUMBER() OVER w,LAG(id) OVER w FROM business.items WINDOW w AS (ORDER BY active NULLS FIRST GROUPS BETWEEN 1 FOLLOWING AND 1 FOLLOWING EXCLUDE '+exclusion+') ORDER BY id'
        evidence.append(native_baseline(sql))
    if subcase in (None, 'empty_excluded_group_skips_value_errors'):
        frame_lazy('SELECT id,FIRST_VALUE(MOD(id,0)) OVER w,LAST_VALUE(MOD(id,0)) OVER w,NTH_VALUE(MOD(id,0),1) OVER w FROM business.items WINDOW w AS (ORDER BY active NULLS FIRST GROUPS BETWEEN CURRENT ROW AND CURRENT ROW EXCLUDE GROUP) ORDER BY id',[[str(i),None,None,None] for i in range(23)])
    if subcase in (None, 'empty_input_skips_nth_index_error'):
        frame_lazy('SELECT NTH_VALUE(amount,MOD(id,0)) OVER(ORDER BY id) FROM business.items WHERE false',[])
    if subcase in (None, 'compile_lazy_frame_value'):
        lazy_sql='SELECT id,FIRST_VALUE(CAST(100.0/id AS INTEGER)) OVER(ORDER BY id DESC ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) FROM business.items ORDER BY id'
        lazy_saved=query('SELECT pg_catalog.lemo_compile('+literal(lazy_sql)+')')[0][0];assert_native_wire_composition(lazy_saved)
        (root/'lazy-frame-values.bound').write_text(lazy_saved)
    if subcase in (None, 'compile_mixed_partitioned_frame'):
        saved=query('SELECT pg_catalog.lemo_compile('+literal(requests[2])+')')[0][0];assert_native_wire_composition(saved)
        (root/'window-values.bound').write_text(saved)
    (root/'window-values-acceptance.json').write_text(json.dumps({'queries':evidence,'types':len(descriptions),'descriptions':descriptions,'workers':[worker_endpoint,peer_endpoint],'partitions':3},indent=2)+'\n')
    print('PASS FIRST/LAST/NTH '+str(len(evidence))+' queries; '+str(len(descriptions))+' type descriptions',flush=True)


def run_fractional_ranking(*, subcase, db, literal, peer_endpoint, query, root, typed, worker_endpoint):
    if subcase is not None and subcase not in (
        'global_amount_asc_default_frame', 'global_amount_asc_rows_prefix', 'global_amount_asc_groups_exclude_ties', 'global_amount_desc_default_frame',
        'global_amount_desc_rows_prefix', 'global_amount_desc_groups_exclude_ties', 'global_label_nulls_last_default_frame', 'global_label_nulls_last_rows_prefix',
        'global_label_nulls_last_groups_exclude_ties', 'global_day_id_default_frame', 'global_day_id_rows_prefix', 'global_day_id_groups_exclude_ties',
        'partitioned_amount_asc_default_frame', 'partitioned_amount_asc_rows_prefix', 'partitioned_amount_asc_groups_exclude_ties', 'partitioned_amount_desc_default_frame',
        'partitioned_amount_desc_rows_prefix', 'partitioned_amount_desc_groups_exclude_ties', 'partitioned_label_nulls_last_default_frame', 'partitioned_label_nulls_last_rows_prefix',
        'partitioned_label_nulls_last_groups_exclude_ties', 'partitioned_day_id_default_frame', 'partitioned_day_id_rows_prefix', 'partitioned_day_id_groups_exclude_ties',
        'singleton', 'empty_input', 'three_rows', 'mixed_partitioned_ranking_aggregate_offset',
        'filtered_nested_ranking_with_slice',
    ):
        raise ValueError(f'unknown fractional-ranking subcase: {subcase}')
    evidence=[]
    for partition_id, partition in (('global', ''), ('partitioned', 'PARTITION BY active ')):
        for order_id, order in (
            ('amount_asc', 'amount'), ('amount_desc', 'amount DESC NULLS FIRST'),
            ('label_nulls_last', 'label NULLS LAST'), ('day_id', 'day,id DESC'),
        ):
            spec=partition+'ORDER BY '+order
            for frame_id, frame in (
                ('default_frame', ''),
                ('rows_prefix', ' ROWS BETWEEN 1 PRECEDING AND CURRENT ROW'),
                ('groups_exclude_ties', ' GROUPS BETWEEN 1 PRECEDING AND CURRENT ROW EXCLUDE TIES'),
            ):
                if subcase not in (None, f'{partition_id}_{order_id}_{frame_id}'):
                    continue
                sql='SELECT id,PERCENT_RANK() OVER w AS p,CUME_DIST() OVER w AS c FROM business.items WINDOW w AS ('+spec+frame+') ORDER BY id'
                wanted=db.execute(sql.replace('business.items','read_parquet('+literal(typed)+')')).fetchall()
                actual=query(sql)
                assert [[int(r[0]),float(r[1]),float(r[2])] for r in actual]==[list(r) for r in wanted],(sql,actual,wanted)
                evidence.append(sql)
    for case_id, condition in (
        ('singleton', 'id=1'),
        ('empty_input', 'false'),
        ('three_rows', 'id<3'),
    ):
        if subcase not in (None, case_id):
            continue
        sql='SELECT id,PERCENT_RANK() OVER(ORDER BY id),CUME_DIST() OVER(ORDER BY id) FROM business.items WHERE '+condition+' ORDER BY id'
        wanted=db.execute(sql.replace('business.items','read_parquet('+literal(typed)+')')).fetchall()
        assert [[int(r[0]),float(r[1]),float(r[2])] for r in query(sql)]==[list(r) for r in wanted],sql
        evidence.append(sql)
    if subcase in (None, 'mixed_partitioned_ranking_aggregate_offset'):
        mixed='SELECT id,PERCENT_RANK() OVER w,CUME_DIST() OVER w,SUM(amount) OVER w,LAG(id) OVER w FROM business.items WINDOW w AS (PARTITION BY active ORDER BY id ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) ORDER BY id'
        wanted=db.execute(mixed.replace('business.items','read_parquet('+literal(typed)+')')).fetchall()
        actual=query(mixed)
        assert [[int(r[0]),float(r[1]),float(r[2]),None if r[3] is None else Decimal(r[3]),None if r[4] is None else int(r[4])] for r in actual]==[list(r) for r in wanted],(actual,wanted)
        evidence.append(mixed)
        saved=query('SELECT pg_catalog.lemo_compile('+literal(mixed)+')')[0][0]
        envelope = shlex.split(saved)
        assert len(envelope) == 2 and envelope[0] == 'LEMO_NATIVE_QUERY', saved
        assert envelope[1].splitlines()[0] == 'LEMO_NATIVE_COMPOSITION', saved
        (root/'fractional-ranking.bound').write_text(saved)
    if subcase in (None, 'filtered_nested_ranking_with_slice'):
        nested='SELECT id,p,c FROM (SELECT id,PERCENT_RANK() OVER(ORDER BY amount) p,CUME_DIST() OVER(ORDER BY amount) c FROM business.items) t WHERE p>=0.5 ORDER BY c,id LIMIT 7 OFFSET 1'
        wanted=db.execute(nested.replace('business.items','read_parquet('+literal(typed)+')')).fetchall()
        assert [[int(r[0]),float(r[1]),float(r[2])] for r in query(nested)]==[list(r) for r in wanted],nested
        evidence.append(nested)
    (root/'fractional-ranking-acceptance.json').write_text(json.dumps({'queries':evidence,'workers':[worker_endpoint,peer_endpoint],'partitions':3},indent=2)+'\n')
    print('PASS PERCENT_RANK/CUME_DIST '+str(len(evidence))+' queries, peer/NULL/frame/empty/singleton/mixed/nested',flush=True)


def run_integer_types(*, subcase, client, db, failed, inspected_native_plan, integer_files, integer_types, literal, peer_endpoint, query, root, worker_endpoint):
    if subcase is not None and subcase not in (
        'tinyint_sort_ascending_nulls_first', 'tinyint_sort_descending_nulls_last', 'tinyint_group_by_value', 'tinyint_equality_join',
        'tinyint_aggregate_values', 'tinyint_distinct_values', 'tinyint_union_values', 'tinyint_window_row_number',
        'tinyint_conditional_values', 'tinyint_literal_equality', 'tinyint_empty_source_result', 'tinyint_sign_with_result_oid',
        'tinyint_comparisons', 'tinyint_window_value_functions', 'tinyint_parameter_roundtrip', 'utinyint_parameter_roundtrip',
        'usmallint_parameter_roundtrip', 'uinteger_parameter_roundtrip', 'ubigint_parameter_roundtrip', 'ubigint_max_numeric_description',
        'tinyint_foreign_mapping_rejection_and_restore', 'utinyint_foreign_mapping_rejection_and_restore', 'usmallint_foreign_mapping_rejection_and_restore', 'uinteger_foreign_mapping_rejection_and_restore',
        'ubigint_foreign_mapping_rejection_and_restore', 'ubigint_numeric_precision_rejection_and_restore', 'utinyint_sort_ascending_nulls_first', 'utinyint_sort_descending_nulls_last',
        'utinyint_group_by_value', 'utinyint_equality_join', 'utinyint_aggregate_values', 'utinyint_distinct_values',
        'utinyint_union_values', 'utinyint_window_row_number', 'utinyint_conditional_values', 'utinyint_literal_equality',
        'utinyint_empty_source_result', 'utinyint_sign_with_result_oid', 'utinyint_comparisons', 'utinyint_window_value_functions',
        'usmallint_sort_ascending_nulls_first', 'usmallint_sort_descending_nulls_last', 'usmallint_group_by_value', 'usmallint_equality_join',
        'usmallint_aggregate_values', 'usmallint_distinct_values', 'usmallint_union_values', 'usmallint_window_row_number',
        'usmallint_conditional_values', 'usmallint_literal_equality', 'usmallint_empty_source_result', 'usmallint_sign_with_result_oid',
        'usmallint_comparisons', 'usmallint_window_value_functions', 'uinteger_sort_ascending_nulls_first', 'uinteger_sort_descending_nulls_last',
        'uinteger_group_by_value', 'uinteger_equality_join', 'uinteger_aggregate_values', 'uinteger_distinct_values',
        'uinteger_union_values', 'uinteger_window_row_number', 'uinteger_conditional_values', 'uinteger_literal_equality',
        'uinteger_empty_source_result', 'uinteger_sign_with_result_oid', 'uinteger_comparisons', 'uinteger_window_value_functions',
        'ubigint_sort_ascending_nulls_first', 'ubigint_sort_descending_nulls_last', 'ubigint_group_by_value', 'ubigint_equality_join',
        'ubigint_aggregate_values', 'ubigint_distinct_values', 'ubigint_union_values', 'ubigint_window_row_number',
        'ubigint_conditional_values', 'ubigint_literal_equality', 'ubigint_empty_source_result', 'ubigint_sign_with_result_oid',
        'ubigint_comparisons', 'ubigint_window_value_functions',
    ):
        raise ValueError(f"unknown integer-types subcase: {subcase}")
    if subcase in (None, 'ubigint_max_numeric_description'):
        rows, errors, desc, _ = client.query(
            'SELECT value FROM business.ubigint_values WHERE value=18446744073709551615'
        )
        assert not errors and rows and all(row == ['18446744073709551615'] for row in rows), (rows, errors)
        at = desc.index(b'\0', 2) + 1
        assert struct.unpack_from('!I', desc, at + 6)[0] == 1700
        assert struct.unpack_from('!i', desc, at + 12)[0] == (20 << 16) + 4
        print('PASS UBIGINT maximum with PG NUMERIC(20,0) output', flush=True)
    evidence=[];parameter_cases=0
    def numeric_binary(value):
        if value==0:return struct.pack('!hhhh',0,0,0,0)
        text=str(value);text='0'*((-len(text))%4)+text
        digits=[int(text[i:i+4]) for i in range(0,len(text),4)]
        return struct.pack('!hhhh',len(digits),len(digits)-1,0,0)+b''.join(struct.pack('!h',d) for d in digits)
    def decode_integer(raw,oid):
        if oid!=1700:return int.from_bytes(raw,'big',signed=True)
        count,weight,sign,scale=struct.unpack_from('!hhhh',raw)
        assert sign==0 and scale==0,(sign,scale)
        return sum(struct.unpack_from('!h',raw,8+2*i)[0]*10000**(weight-i) for i in range(count))
    for typ,(pg_type,oid,low,high) in integer_types.items():
        name=typ+'_values';relation='business.'+name
        if subcase in (None, typ + '_comparisons'):
            compare = (
                f'SELECT value={high} AS eq,value<>{high} AS ne,'
                f'value<{high} AS lt,value<={high} AS le,value>{high} AS gt,value>={high} AS ge,'
                f'value IS DISTINCT FROM {high} AS distinct_high,'
                f'value IS NOT DISTINCT FROM {high} AS same_high FROM {relation} ORDER BY id'
            )
            below = ['f', 't', 't', 't', 'f', 'f', 't', 'f']
            equal = ['t', 'f', 'f', 't', 'f', 't', 'f', 't']
            null = [None, None, None, None, None, None, 't', 'f']
            actual = query(compare)
            assert actual == [below, equal, below, below, below, below, null, below], (compare, actual)
            evidence.append({'sql': compare, 'rows': len(actual)})
        if subcase in (None, typ + '_window_value_functions'):
            frame = 'ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING'
            windows = (
                'SELECT LAG(value) OVER (ORDER BY id) AS lag_one, LEAD(value) OVER (ORDER BY id) AS lead_one,'
                ' LAG(value,2) OVER (ORDER BY id) AS lag_two, LEAD(value,2) OVER (ORDER BY id) AS lead_two,'
                f" LAG(value,2,CAST('{high}' AS {pg_type})) OVER (ORDER BY id) AS lag_default,"
                f" LEAD(value,2,CAST('{low}' AS {pg_type})) OVER (ORDER BY id) AS lead_default,"
                f' FIRST_VALUE(value) OVER ({frame}), LAST_VALUE(value) OVER ({frame}),'
                f' NTH_VALUE(value,2) OVER ({frame}) FROM {relation} WHERE id IN (0,1,6) ORDER BY id'
            )
            actual, errors, description, _ = client.query(windows)
            lo, hi = str(low), str(high)
            expected = [[None, hi, None, None, hi, None, lo, None, hi],
                        [lo, None, None, None, hi, lo, lo, None, hi],
                        [hi, None, lo, None, lo, lo, lo, None, hi]]
            assert not errors and actual == expected, (windows, actual, errors)
            offset = 2
            window_oids = []
            for _ in range(struct.unpack_from('!H', description)[0]):
                end = description.index(b'\0', offset)
                window_oids.append(struct.unpack_from('!I', description, end + 7)[0])
                offset = end + 19
            assert window_oids == [oid] * 9, (typ, window_oids, oid)
            evidence.append({'sql': windows, 'rows': len(actual), 'oids': window_oids})
        query_ids = (
            'sort_ascending_nulls_first',
            'sort_descending_nulls_last',
            'group_by_value',
            'equality_join',
            'aggregate_values',
            'distinct_values',
            'union_values',
            'window_row_number',
            'conditional_values',
            'literal_equality',
            'empty_source_result',
            'sign_with_result_oid',
        )
        queries=[
            'SELECT id,value FROM '+relation+' ORDER BY value NULLS FIRST,id',
            'SELECT id,value FROM '+relation+' ORDER BY value DESC NULLS LAST,id',
            'SELECT value,COUNT(*) FROM '+relation+' GROUP BY value ORDER BY value NULLS FIRST',
            'SELECT a.id,b.id FROM '+relation+' a JOIN '+relation+' b ON a.value=b.value ORDER BY a.id,b.id',
            'SELECT MIN(value),MAX(value),SUM(value),COUNT(value),COUNT(DISTINCT value) FROM '+relation,
            'SELECT DISTINCT value FROM '+relation+' ORDER BY value NULLS LAST',
            'SELECT value FROM '+relation+' UNION SELECT value FROM '+relation+' ORDER BY value NULLS FIRST',
            'SELECT id,value,ROW_NUMBER() OVER (ORDER BY value NULLS FIRST,id) FROM '+relation+' ORDER BY id',
            'SELECT id,CASE WHEN id<3 THEN value ELSE NULL END,COALESCE(value,0) FROM '+relation+' ORDER BY id',
            'SELECT id FROM '+relation+' WHERE value='+str(high)+' ORDER BY id',
            'SELECT id,value FROM '+relation+' WHERE id<0',
            'SELECT id,SIGN(value) AS direction FROM '+relation+' ORDER BY id',
        ]
        for index, (case_id, sql) in enumerate(zip(query_ids, queries, strict=True)):
            if subcase not in (None, typ + '_' + case_id):
                continue
            oracle=sql.replace(relation,name);width=len(db.execute(oracle).description)
            expected=[list(row) for row in db.execute('SELECT '+','.join('CAST(c'+str(i)+' AS VARCHAR)' for i in range(width))+' FROM ('+oracle+') q('+','.join('c'+str(i) for i in range(width))+')').fetchall()]
            if index == 4:
                (root/(typ+'-aggregate.bound')).write_text(query('SELECT pg_catalog.lemo_compile('+literal(sql)+')')[0][0])
            actual=query(sql);assert actual==expected,(sql,actual,expected)
            record={'sql':sql,'rows':len(actual)}
            if index == 11:
                _,errors,description,_=client.query(sql+' LIMIT 1')
                assert not errors,errors
                offset=2;sign_types=[]
                for _ in range(struct.unpack_from('!H',description)[0]):
                    offset=description.index(b'\0',offset)+1
                    sign_types.append(struct.unpack_from('!I',description,offset+6)[0]);offset+=18
                assert sign_types[-1]==21,sign_types
            if index in (0,2,3):
                saved=root/(typ+'-plan-'+str(index)+'.bound');saved.write_text(query('SELECT pg_catalog.lemo_compile('+literal(sql)+')')[0][0])
                envelope = shlex.split(saved.read_text())
                assert len(envelope) == 2 and envelope[0] == 'LEMO_NATIVE_QUERY', envelope
                composition = envelope[1]
                assert composition.splitlines()[0] == 'LEMO_NATIVE_COMPOSITION', composition
                source_kind={'tinyint':14,'utinyint':15,'usmallint':16,'uinteger':17,'ubigint':18}[typ]
                assert 'field 2 "value" '+str(source_kind)+' ' in composition,composition
                options = ['--native-query', saved, '--partitions', '3', '--join-strategy', 'shuffle',
                           '--shared-table', name+'='+str(integer_files[name])]
                physical = inspected_native_plan(saved, options)
                saved.with_suffix('.txt').write_text(physical);record['plan']=str(saved.with_suffix('.txt'))
                # Native Gather is valid for these tiny sources; full row/type/binary checks remain.
                assert 'native_fragment' in physical and ' local_plan' not in physical,physical
            evidence.append(record)
        if subcase in (None, typ + '_parameter_roundtrip'):
            statement=(typ+'_echo').encode();sql=('SELECT $1::'+pg_type+' AS value FROM '+relation+' WHERE id=0').encode()
            client.socket.sendall(packet(b'P',statement+b'\0'+sql+b'\0'+struct.pack('!HI',1,oid))+packet(b'D',b'S'+statement+b'\0')+packet(b'S'))
            _,errors,desc,_=client.read_until(b'Z');assert not errors and desc is not None,errors
            at=desc.index(b'\0',2)+1;assert struct.unpack_from('!I',desc,at+6)[0]==oid,desc
            if oid==1700:assert struct.unpack_from('!i',desc,at+12)[0]==(20<<16)+4,desc
            for index,value in enumerate([None,low,high]):
                for binary_input in (False,True):
                    raw=None if value is None else str(value).encode() if not binary_input else numeric_binary(value) if oid==1700 else value.to_bytes({21:2,23:4,20:8}[oid],'big',signed=True)
                    portal=(typ+'_'+str(index)+'_'+str(int(binary_input))).encode()
                    bind=portal+b'\0'+statement+b'\0'+struct.pack('!HHH',1,int(binary_input),1)+struct.pack('!i',-1 if raw is None else len(raw))+(raw or b'')+struct.pack('!HH',1,1)
                    client.socket.sendall(packet(b'B',bind)+packet(b'D',b'P'+portal+b'\0')+packet(b'E',portal+b'\0'+struct.pack('!I',0))+packet(b'S'))
                    observed=[];errors=[];desc=None
                    while True:
                        kind=client.receive(1);data=client.receive(struct.unpack('!I',client.receive(4))[0]-4)
                        if kind==b'E':errors.append(data)
                        if kind==b'T':desc=data
                        if kind==b'D':
                            length=struct.unpack_from('!i',data,2)[0];observed.append(None if length<0 else decode_integer(data[6:6+length],oid))
                        if kind==b'Z':break
                    assert not errors and observed==[value],(typ,value,observed,errors)
                    at=desc.index(b'\0',2)+1;assert struct.unpack_from('!I',desc,at+6)[0]==oid and struct.unpack_from('!H',desc,at+16)[0]==1,desc
                    parameter_cases+=1
        if subcase in (None, typ + '_foreign_mapping_rejection_and_restore'):
            query('ALTER FOREIGN TABLE '+relation+' ALTER COLUMN value TYPE TEXT')
            failed('SELECT value FROM '+relation,'0A000')
            query('ALTER FOREIGN TABLE '+relation+' ALTER COLUMN value TYPE '+pg_type)
            assert len(query('SELECT value FROM '+relation))==8
    if subcase in (None, 'ubigint_numeric_precision_rejection_and_restore'):
        # The source stays unsigned; PG's visible NUMERIC domain is explicit and exact.
        query('ALTER FOREIGN TABLE business.ubigint_values ALTER COLUMN value TYPE numeric(19,0)')
        failed('SELECT value FROM business.ubigint_values','0A000')
        query('ALTER FOREIGN TABLE business.ubigint_values ALTER COLUMN value TYPE numeric(20,0)')
        assert query('SELECT MAX(value) FROM business.ubigint_values')==[['18446744073709551615']]
    (root/'integer-types-acceptance.json').write_text(json.dumps({'queries':evidence,'parameter_cases':parameter_cases,'mapping':integer_types,'workers':[worker_endpoint,peer_endpoint],'partitions':3},indent=2)+'\n')
    print('integer types acceptance passed',flush=True)


def run_temporal_types(*, subcase, client, db, failed, inspected_native_plan, literal, peer_endpoint, query, root, temporal_files, temporal_values, worker_endpoint):
    if subcase is not None and subcase not in (
        'time_sort_ascending_nulls_first', 'time_sort_descending_nulls_last', 'time_group_by_value', 'time_equality_join',
        'time_aggregate_values', 'time_distinct_values', 'time_union_values', 'time_window_row_number',
        'time_conditional_values', 'time_filtered_order', 'time_extract_fractional_seconds', 'time_parameter_roundtrip',
        'timestamptz_parameter_roundtrip', 'time_invalid_literal', 'time_foreign_precision_rejection_and_restore', 'timestamptz_invalid_literal',
        'timestamptz_foreign_precision_rejection_and_restore', 'unsupported_timetz', 'unsupported_epoch_and_session_recovery', 'unsupported_interval',
        'timestamptz_sort_ascending_nulls_first', 'timestamptz_sort_descending_nulls_last', 'timestamptz_group_by_value', 'timestamptz_equality_join',
        'timestamptz_aggregate_values', 'timestamptz_distinct_values', 'timestamptz_union_values', 'timestamptz_window_row_number',
        'timestamptz_conditional_values', 'timestamptz_filtered_order', 'timezone_output_and_literal', 'timezone_and_datestyle_output',
        'transaction_local_timezone_commit',
    ):
        raise ValueError(f"unknown temporal subcase: {subcase}")
    query("SET DateStyle='ISO, YMD'; SET TimeZone='UTC'");db.execute("SET TimeZone='UTC'")
    evidence=[];parameter_count=0
    for typ,oid in [('time',1083),('timestamptz',1184)]:
        name=typ+'_values';relation='business.'+name
        query_ids = (
            'sort_ascending_nulls_first',
            'sort_descending_nulls_last',
            'group_by_value',
            'equality_join',
            'aggregate_values',
            'distinct_values',
            'union_values',
            'window_row_number',
            'conditional_values',
            'filtered_order',
        )
        queries=[
            'SELECT id,value FROM '+relation+' ORDER BY value NULLS FIRST,id',
            'SELECT id,value FROM '+relation+' ORDER BY value DESC NULLS LAST,id',
            'SELECT value,COUNT(*) FROM '+relation+' GROUP BY value ORDER BY value NULLS FIRST',
            'SELECT a.id,b.id FROM '+relation+' a JOIN '+relation+' b ON a.value=b.value ORDER BY a.id,b.id',
            'SELECT MIN(value),MAX(value),COUNT(value),COUNT(DISTINCT value) FROM '+relation,
            'SELECT DISTINCT value FROM '+relation+' ORDER BY value NULLS LAST',
            'SELECT value FROM '+relation+' UNION SELECT value FROM '+relation+' ORDER BY value NULLS FIRST',
            'SELECT id,value,ROW_NUMBER() OVER (ORDER BY value NULLS FIRST,id) FROM '+relation+' ORDER BY id',
            'SELECT id,CASE WHEN id<3 THEN value ELSE NULL::'+typ+' END FROM '+relation+' ORDER BY id',
            'SELECT id,value FROM '+relation+' WHERE id<3 ORDER BY value,id',
        ]
        if typ == 'time':
            query_ids += ('extract_fractional_seconds',)
            queries.append(
                'SELECT EXTRACT(SECOND FROM value) FROM business.time_values '
                'WHERE id IN (1,2,4,5) ORDER BY id'
            )
        for index, (case_id, sql) in enumerate(zip(query_ids, queries, strict=True)):
            if subcase not in (None, typ + '_' + case_id):
                continue
            oracle=sql.replace(relation,name);width=len(db.execute(oracle).description)
            rows=db.execute('SELECT '+','.join('CAST(c'+str(i)+' AS VARCHAR)' for i in range(width))+' FROM ('+oracle+') q('+','.join('c'+str(i) for i in range(width))+')').fetchall()
            expected=[[v.replace(' (BC)','')+' BC' if v is not None and ' (BC)' in v else v for v in row] for row in rows]
            actual=query(sql);assert actual==expected,(sql,actual,expected)
            record={'sql':sql,'rows':len(actual)}
            if index in (0,2,3):
                saved=root/(typ+'-plan-'+str(index)+'.bound');saved.write_text(query('SELECT pg_catalog.lemo_compile('+literal(sql)+')')[0][0])
                options = ['--native-query', saved, '--partitions', '3', '--join-strategy', 'shuffle',
                           '--shared-table', name+'='+str(temporal_files[name])]
                physical = inspected_native_plan(saved, options)
                saved.with_suffix('.txt').write_text(physical);record['plan']=str(saved.with_suffix('.txt'))
                assert 'native_fragment' in physical and ' local_plan' not in physical,physical
            evidence.append(record)
        if subcase in (None, typ + '_parameter_roundtrip'):
            statement=(typ+'_echo').encode();sql=('SELECT $1::'+typ+' AS value FROM '+relation+' WHERE id=0').encode()
            client.socket.sendall(packet(b'P',statement+b'\0'+sql+b'\0'+struct.pack('!HI',1,oid))+packet(b'D',b'S'+statement+b'\0')+packet(b'S'))
            _,errors,desc,_=client.read_until(b'Z');assert not errors and desc is not None,errors
            at=desc.index(b'\0',2)+1;assert struct.unpack_from('!I',desc,at+6)[0]==oid,desc
            values=[(None,None),('00:00:00',0),('00:00:00.000001',1),('23:59:59.999999',86399999999),('24:00:00',86400000000)] if typ=='time' else [(None,None),('2000-01-01 01:00:00+01',0),('1999-12-31 18:59:59.999999-05',-1),('2000-01-01 00:00:00.000001+00',1),('1970-01-01 00:00:00+00',-946684800000000),('infinity',2**63-1),('-infinity',-2**63)]
            for index,(text,micros) in enumerate(values):
                for binary_input in (False,True):
                    raw=None if text is None else struct.pack('!q',micros) if binary_input else text.encode()
                    portal=(typ+'_'+str(index)+'_'+str(int(binary_input))).encode()
                    bind=portal+b'\0'+statement+b'\0'+struct.pack('!HHH',1,int(binary_input),1)+struct.pack('!i',-1 if raw is None else len(raw))+(raw or b'')+struct.pack('!HH',1,1)
                    client.socket.sendall(packet(b'B',bind)+packet(b'D',b'P'+portal+b'\0')+packet(b'E',portal+b'\0'+struct.pack('!I',0))+packet(b'S'))
                    observed=[];errors=[];desc=None
                    while True:
                        kind=client.receive(1);data=client.receive(struct.unpack('!I',client.receive(4))[0]-4)
                        if kind==b'E':errors.append(data)
                        if kind==b'T':desc=data
                        if kind==b'D':
                            length=struct.unpack_from('!i',data,2)[0];observed.append(None if length<0 else struct.unpack('!q',data[6:6+length])[0])
                        if kind==b'Z':break
                    assert not errors and observed==[micros],(typ,text,observed,errors)
                    at=desc.index(b'\0',2)+1;assert struct.unpack_from('!I',desc,at+6)[0]==oid and struct.unpack_from('!H',desc,at+16)[0]==1,desc
                    parameter_count+=1
        if subcase in (None, typ + '_invalid_literal'):
            failed("SELECT ''::"+typ+' FROM '+relation,'22007')
        if subcase in (None, typ + '_foreign_precision_rejection_and_restore'):
            column = ('SELECT atttypid,atttypmod,pg_catalog.format_type(atttypid,atttypmod) '
                      'FROM pg_catalog.pg_attribute WHERE attrelid='+literal(relation)+
                      "::regclass AND attname='value'")
            original = query(column)
            assert len(original) == 1 and len(original[0]) == 3, original
            query('ALTER FOREIGN TABLE '+relation+' ALTER COLUMN value TYPE '+typ+'(3)')
            rejected = query(column)
            failed('SELECT value FROM '+relation,'0A000')
            query('ALTER FOREIGN TABLE '+relation+' ALTER COLUMN value TYPE '+original[0][2])
            restored = query(column)
            assert restored == original, (original, rejected, restored)
            assert len(query('SELECT value FROM '+relation))==len(temporal_values[typ])
            (root/(typ+'-mapping-restoration.json')).write_text(json.dumps({
                'original': original, 'rejected': rejected, 'restored': restored,
            }, indent=2)+'\n')
    if subcase in (None, 'timezone_output_and_literal'):
        query("SET TimeZone='America/New_York'")
        assert query('SELECT value FROM business.timestamptz_values WHERE id<2 ORDER BY id')==[['1999-12-31 19:00:00.000001-05']]*2
        assert query("SELECT '2000-01-01 01:00:00.000001+01'::timestamptz FROM business.time_values WHERE id=0")==[['1999-12-31 19:00:00.000001-05']]
    if subcase in (None, 'timezone_and_datestyle_output'):
        query("SET TimeZone='Asia/Shanghai'; SET DateStyle='SQL, DMY'")
        assert query('SELECT value FROM business.timestamptz_values WHERE id=0')==[['01/01/2000 08:00:00.000001 CST']]
    if subcase in (None, 'transaction_local_timezone_commit'):
        query("SET TimeZone='UTC'; SET DateStyle='ISO, YMD'")
        instant_sql = 'SELECT value FROM business.timestamptz_values WHERE id=0'
        utc_rows = [['2000-01-01 00:00:00.000001+00']]
        assert query(instant_sql) == utc_rows
        query("BEGIN READ ONLY; SET LOCAL TIME ZONE 'America/New_York'")
        assert query(instant_sql) == [['1999-12-31 19:00:00.000001-05']]
        query('COMMIT')
        assert query('SHOW TimeZone') == [['UTC']]
        assert query(instant_sql) == utc_rows
    if subcase in (None, 'unsupported_timetz'):
        failed("SELECT '01:00:00+00'::timetz FROM business.time_values",'0A000')
    if subcase in (None, 'unsupported_epoch_and_session_recovery'):
        failed('SELECT EXTRACT(EPOCH FROM value) FROM business.timestamptz_values WHERE id=0', '0A000')
        assert query('SELECT value FROM business.timestamptz_values WHERE id=0') == [['2000-01-01 00:00:00.000001+00']]
    if subcase in (None, 'unsupported_interval'):
        failed("SELECT INTERVAL '1 microsecond' FROM business.time_values",'0A000')
    (root/'temporal-acceptance.json').write_text(json.dumps({'queries':evidence,'parameter_cases':parameter_count,'oids':[1083,1184],'workers':[worker_endpoint,peer_endpoint],'partitions':3},indent=2)+'\n')
    print('temporal acceptance passed',flush=True)


def run_timestamp_types(*, subcase, client, db, failed, inspected_native_plan, literal, peer_endpoint, query, root, timestamp_file, timestamp_values, worker_endpoint):
    if subcase is not None and subcase not in (
        'sort_ascending_nulls_first', 'sort_descending_nulls_last', 'group_by_value', 'equality_join',
        'aggregate_values', 'distinct_values', 'union_values', 'window_row_number',
        'conditional_values', 'literal_equality', 'extract_fractional_seconds', 'datestyle_transaction_rollback',
        'bc_timestamp_literal', 'text_binary_parameter_roundtrip', 'invalid_timestamp_literal', 'unsupported_timetz',
        'foreign_precision_rejection_and_restore',
    ):
        raise ValueError(f"unknown timestamp subcase: {subcase}")
    query("SET DateStyle='ISO, YMD'; SET TimeZone='Pacific/Honolulu'")
    def canonical(value):
        if value is None:return None
        if ' (BC)' in value:return value.replace(' (BC)','')+' BC'
        return value
    query_ids = (
        'sort_ascending_nulls_first',
        'sort_descending_nulls_last',
        'group_by_value',
        'equality_join',
        'aggregate_values',
        'distinct_values',
        'union_values',
        'window_row_number',
        'conditional_values',
        'literal_equality',
        'extract_fractional_seconds',
    )
    queries=[
        'SELECT id,value FROM business.timestamp_values ORDER BY value NULLS FIRST,id',
        'SELECT id,value FROM business.timestamp_values ORDER BY value DESC NULLS LAST,id',
        'SELECT value,COUNT(*) FROM business.timestamp_values GROUP BY value ORDER BY value NULLS FIRST',
        'SELECT a.id,b.id FROM business.timestamp_values a JOIN business.timestamp_values b ON a.value=b.value ORDER BY a.id,b.id',
        'SELECT MIN(value),MAX(value),COUNT(value),COUNT(DISTINCT value) FROM business.timestamp_values',
        'SELECT DISTINCT value FROM business.timestamp_values ORDER BY value NULLS LAST',
        'SELECT value FROM business.timestamp_values UNION SELECT value FROM business.timestamp_values ORDER BY value NULLS FIRST',
        'SELECT id,value,ROW_NUMBER() OVER (ORDER BY value NULLS FIRST,id) FROM business.timestamp_values ORDER BY id',
        "SELECT id,COALESCE(value,'1970-01-01'::timestamp),CASE WHEN id<3 THEN value ELSE NULL::timestamp END FROM business.timestamp_values ORDER BY id",
        "SELECT id FROM business.timestamp_values WHERE value='2000-02-29 12:34:56.123456'::timestamp ORDER BY id",
        'SELECT EXTRACT(SECOND FROM value) FROM business.timestamp_values '
        'WHERE id IN (0,1,2,4) ORDER BY id',
    ]
    evidence=[]
    parameter_values = []
    for index, (case_id, sql) in enumerate(zip(query_ids, queries, strict=True)):
        if subcase not in (None, case_id):
            continue
        oracle=sql.replace('business.timestamp_values','timestamp_values')
        columns=db.execute(oracle).description
        projection=','.join('CAST(c'+str(i)+' AS VARCHAR)' for i in range(len(columns)))
        rows=db.execute('SELECT '+projection+' FROM ('+oracle+') q('+','.join('c'+str(i) for i in range(len(columns)))+')').fetchall()
        expected=[[canonical(v) for v in row] for row in rows]
        actual=query(sql);assert actual==expected,(sql,actual,expected)
        if index in (0, 1, 2, 3):
            saved=root/('timestamp-plan-'+str(index)+'.bound');saved.write_text(query('SELECT pg_catalog.lemo_compile('+literal(sql)+')')[0][0])
            options = ['--native-query', saved, '--partitions', '3', '--join-strategy', 'shuffle',
                       '--shared-table', 'timestamp_values='+str(timestamp_file)]
            physical = inspected_native_plan(saved, options)
            saved.with_suffix('.txt').write_text(physical)
            assert 'native_fragment' in physical and ' local_plan' not in physical,physical
        evidence.append({'sql':sql,'rows':len(actual)})
    if subcase in (None, 'datestyle_transaction_rollback'):
        # Fixed canonical constants must survive other session output styles.
        date_sql = 'SELECT day FROM business.items WHERE id=0'
        timestamp_sql = ("SELECT '2000-02-29 12:34:56.123456'::timestamp "
                         "FROM business.timestamp_values WHERE id=0")
        assert query(date_sql) == [['2026-10-23']]
        assert query(timestamp_sql) == [['2000-02-29 12:34:56.123456']]
        query("BEGIN READ ONLY; SET LOCAL DateStyle='SQL, DMY'")
        assert query(date_sql) == [['23/10/2026']]
        assert query(timestamp_sql) == [['29/02/2000 12:34:56.123456']]
        query('ROLLBACK')
        assert query('SHOW DateStyle') == [['ISO, YMD']]
        assert query(date_sql) == [['2026-10-23']]
        assert query(timestamp_sql) == [['2000-02-29 12:34:56.123456']]
    if subcase in (None, 'bc_timestamp_literal'):
        assert query("SELECT '0001-01-01 01:02:03.000004 BC'::timestamp FROM business.timestamp_values WHERE id=0")==[['0001-01-01 01:02:03.000004 BC']]
    if subcase in (None, 'text_binary_parameter_roundtrip'):
        # PG binary timestamps use signed microseconds since 2000, including infinity sentinels.
        statement=b'timestamp_echo';sql=b'SELECT $1::timestamp AS value FROM business.timestamp_values WHERE id=0'
        client.socket.sendall(packet(b'P',statement+b'\0'+sql+b'\0'+struct.pack('!HI',1,1114))+packet(b'D',b'S'+statement+b'\0')+packet(b'S'))
        _,errors,desc,_=client.read_until(b'Z');assert not errors and desc is not None,errors
        at=desc.index(b'\0',2)+1;assert struct.unpack_from('!I',desc,at+6)[0]==1114,desc
        parameter_values=[(None,None),('2000-01-01 00:00:00',0),('1999-12-31 23:59:59.999999',-1),('2000-01-01 00:00:00.000001',1),('1970-01-01 00:00:00',-946684800000000),('infinity',2**63-1),('-infinity',-2**63)]
        for text in ('0001-01-01 01:02:03.000004 BC','10000-01-01 00:00:00'):
            native=text.replace(' BC','').split(' ')
            canonical_text=native[0]+' (BC) '+native[1] if text.endswith(' BC') else text
            micros=db.execute('SELECT epoch_us(?::TIMESTAMP)-946684800000000',[canonical_text]).fetchone()[0]
            parameter_values.append((text,micros))
        for index,(text,micros) in enumerate(parameter_values):
            for binary_input in (False,True):
                raw=None if text is None else struct.pack('!q',micros) if binary_input else text.encode()
                portal=('timestamp_'+str(index)+'_'+str(int(binary_input))).encode()
                bind=portal+b'\0'+statement+b'\0'+struct.pack('!HHH',1,int(binary_input),1)+struct.pack('!i',-1 if raw is None else len(raw))+(raw or b'')+struct.pack('!HH',1,1)
                client.socket.sendall(packet(b'B',bind)+packet(b'D',b'P'+portal+b'\0')+packet(b'E',portal+b'\0'+struct.pack('!I',0))+packet(b'S'))
                observed=[];errors=[];desc=None
                while True:
                    kind=client.receive(1);data=client.receive(struct.unpack('!I',client.receive(4))[0]-4)
                    if kind==b'E':errors.append(data)
                    if kind==b'T':desc=data
                    if kind==b'D':
                        length=struct.unpack_from('!i',data,2)[0];observed.append(None if length<0 else struct.unpack('!q',data[6:6+length])[0])
                    if kind==b'Z':break
                assert not errors and observed==[micros],(text,observed,errors)
                at=desc.index(b'\0',2)+1;assert struct.unpack_from('!I',desc,at+6)[0]==1114 and struct.unpack_from('!H',desc,at+16)[0]==1,desc
    if subcase in (None, 'invalid_timestamp_literal'):
        failed("SELECT ''::timestamp FROM business.timestamp_values",'22007')
    if subcase in (None, 'unsupported_timetz'):
        failed("SELECT '01:00:00+00'::timetz FROM business.timestamp_values",'0A000')
    if subcase in (None, 'foreign_precision_rejection_and_restore'):
        column = ("SELECT atttypid,atttypmod,pg_catalog.format_type(atttypid,atttypmod) "
                  "FROM pg_catalog.pg_attribute WHERE attrelid='business.timestamp_values'::regclass "
                  "AND attname='value'")
        original = query(column)
        assert len(original) == 1 and len(original[0]) == 3, original
        query('ALTER FOREIGN TABLE business.timestamp_values ALTER COLUMN value TYPE timestamp(3)')
        rejected = query(column)
        failed('SELECT value FROM business.timestamp_values','0A000')
        query('ALTER FOREIGN TABLE business.timestamp_values ALTER COLUMN value TYPE '+original[0][2])
        restored = query(column)
        assert restored == original, (original, rejected, restored)
        assert len(query('SELECT value FROM business.timestamp_values'))==len(timestamp_values)
        (root/'timestamp-mapping-restoration.json').write_text(json.dumps({
            'original': original, 'rejected': rejected, 'restored': restored,
        }, indent=2)+'\n')
    (root/'timestamp-acceptance.json').write_text(json.dumps({'queries':evidence,'parameter_cases':len(parameter_values)*2,'oid':1114,'workers':[worker_endpoint,peer_endpoint],'partitions':3},indent=2)+'\n')
    print('timestamp acceptance passed',flush=True)


def run_blob_types(*, subcase, blob_file, blob_values, client, db, failed, inspected_native_plan, literal, peer_endpoint, query, root, worker_endpoint):
    if subcase is not None and subcase not in (
        'sort_ascending_nulls_first', 'sort_ascending_nulls_last', 'sort_descending_nulls_first', 'sort_descending_nulls_last',
        'null_source_row', 'literal_equality', 'group_by_value', 'count_and_distinct_count',
        'distinct_values', 'equality_join', 'null_safe_join', 'left_join',
        'conditional_values', 'union_values', 'intersect_values', 'window_row_number',
        'empty_source_result', 'rollup_values', 'hex_output', 'escape_output',
        'slice_length_result_oid', 'concat_null_empty_and_nonempty', 'length_functions', 'unsupported_encoded_length',
        'null_count', 'unsupported_sum', 'foreign_mapping_rejection_and_restore', 'binary_roundtrip_size_bound_and_recovery',
    ):
        raise ValueError(f"unknown blob subcase: {subcase}")
    query('SET bytea_output=hex')
    output_sql = 'SELECT value FROM business.blob_values WHERE id IN (0,2,5,7) ORDER BY id'
    hex_rows = [[r'\x'], [r'\x00015c80ff'], [None], [r'\x616263']]
    if subcase in (None, 'hex_output'):
        assert query(output_sql) == hex_rows
    if subcase in (None, 'slice_length_result_oid'):
        for function in ('LENGTH', 'OCTET_LENGTH'):
            sql = (f'SELECT {function}(value) FROM business.blob_values '
                   'WHERE id IN (0,2,5,7) ORDER BY id')
            rows, errors, description, _ = client.query(sql)
            assert not errors and rows == [['0'], ['5'], [None], ['3']], (sql, rows, errors)
            assert struct.unpack_from('!H', description)[0] == 1, (sql, description)
            field = description.index(b'\0', 2) + 1
            assert struct.unpack_from('!I', description, field + 6)[0] == 23, (sql, description)
    if subcase in (None, 'concat_null_empty_and_nonempty'):
        for expression, expected in (
            (r"value||'\x00ff'::BYTEA", [r'\x00ff', r'\x00015c80ff00ff', None]),
            (r"'\x00ff'::BYTEA||value", [r'\x00ff', r'\x00ff00015c80ff', None]),
            (r"value||'\x'::BYTEA", [r'\x', r'\x00015c80ff', None]),
            (r"'\x'::BYTEA||value", [r'\x', r'\x00015c80ff', None]),
            ("value||NULL::BYTEA", [None, None, None]),
            ("NULL::BYTEA||value", [None, None, None]),
        ):
            concat_sql = (f"SELECT {expression} AS joined FROM business.blob_values "
                          "WHERE id IN (0,2,5) ORDER BY id")
            rows, errors, description, _ = client.query(concat_sql)
            assert not errors and rows == [[value] for value in expected], (concat_sql, rows, errors)
            field = description.index(b'\0', 2) + 1
            assert struct.unpack_from('!I', description, field + 6)[0] == 17, (concat_sql, description)
    query_ids = (
        'sort_ascending_nulls_first',
        'sort_ascending_nulls_last',
        'sort_descending_nulls_first',
        'sort_descending_nulls_last',
        'null_source_row',
        'literal_equality',
        'group_by_value',
        'count_and_distinct_count',
        'distinct_values',
        'equality_join',
        'null_safe_join',
        'left_join',
        'conditional_values',
        'union_values',
        'intersect_values',
        'window_row_number',
        'empty_source_result',
        'rollup_values',
    )
    queries=[
        'SELECT id,value FROM business.blob_values ORDER BY value NULLS FIRST,id',
        'SELECT id,value FROM business.blob_values ORDER BY value NULLS LAST,id',
        'SELECT id,value FROM business.blob_values ORDER BY value DESC NULLS FIRST,id DESC',
        'SELECT id,value FROM business.blob_values ORDER BY value DESC NULLS LAST,id DESC',
        'SELECT value FROM business.blob_values WHERE id=5 ORDER BY value',
        "SELECT id FROM business.blob_values WHERE value='\\x00015c80ff'::bytea ORDER BY id",
        'SELECT value,COUNT(*) AS n FROM business.blob_values GROUP BY value ORDER BY value NULLS FIRST',
        'SELECT COUNT(value),COUNT(DISTINCT value) FROM business.blob_values',
        'SELECT DISTINCT value FROM business.blob_values ORDER BY value NULLS LAST',
        'SELECT a.id,b.id FROM business.blob_values a JOIN business.blob_values b ON a.value=b.value ORDER BY a.id,b.id',
        'SELECT a.id,b.id FROM business.blob_values a JOIN business.blob_values b ON a.value IS NOT DISTINCT FROM b.value ORDER BY a.id,b.id',
        'SELECT a.id,b.id FROM business.blob_values a LEFT JOIN business.blob_values b ON a.value=b.value ORDER BY a.id,b.id NULLS FIRST',
        "SELECT id,COALESCE(value,'\\x'::bytea) AS c,CASE WHEN id<3 THEN value ELSE NULL::bytea END AS v FROM business.blob_values ORDER BY id",
        'SELECT value FROM business.blob_values UNION SELECT value FROM business.blob_values ORDER BY value NULLS FIRST',
        'SELECT value FROM business.blob_values INTERSECT SELECT value FROM business.blob_values ORDER BY value NULLS FIRST',
        'SELECT id,value,ROW_NUMBER() OVER (ORDER BY value NULLS FIRST,id) AS n FROM business.blob_values ORDER BY id',
        'SELECT value FROM business.blob_values WHERE id<0',
        'SELECT value,COUNT(*) FROM business.blob_values GROUP BY ROLLUP(value) ORDER BY value NULLS FIRST,COUNT(*)',
    ]
    evidence=[]
    values = []
    if subcase in (None, 'unsupported_encoded_length'):
        encoded_length = "SELECT LENGTH(value,'UTF8') FROM business.blob_values WHERE id=7"
        tags = []
        rows, errors, description, _ = client.query(encoded_length, command_tags=tags)
        assert [error['C'] for error in errors] == ['0A000'], (encoded_length, errors)
        assert not rows and description is None and not tags, (encoded_length, rows, description, tags)
    if subcase in (None, 'length_functions'):
        for function, factor in (('LENGTH', 1), ('OCTET_LENGTH', 1), ('BIT_LENGTH', 8)):
            sql = f'SELECT {function}(value) FROM business.blob_values ORDER BY id'
            expected = [[None if value is None else str(len(value) * factor)] for value in blob_values]
            rows, errors, description, _ = client.query(sql)
            assert not errors and rows == expected and description, (sql, rows, errors)
            assert struct.unpack_from('!H', description)[0] == 1, (sql, description)
            name_end = description.index(b'\0', 2)
            assert struct.unpack_from('!I', description, name_end + 7)[0] == 23, (sql, description)
            evidence.append({'sql': sql, 'rows': len(rows)})
    for index, (case_id, sql) in enumerate(zip(query_ids, queries, strict=True)):
        if subcase not in (None, case_id):
            continue
        oracle=sql.replace('business.blob_values','blob_values').replace("'\\x00015c80ff'::bytea","from_hex('00015c80ff')").replace("'\\x'::bytea","from_hex('')")
        expected=[[None if v is None else '\\x'+v.hex() if isinstance(v,bytes) else str(v) for v in row] for row in db.execute(oracle).fetchall()]
        actual=query(sql);assert actual==expected,(sql,actual,expected)
        record={'sql':sql,'rows':len(actual)}
        if index in (0, 6, 9):
            saved=root/('blob-plan-'+str(index)+'.bound');saved.write_text(query('SELECT pg_catalog.lemo_compile('+literal(sql)+')')[0][0])
            options = ['--native-query', saved, '--partitions', '3', '--join-strategy', 'shuffle',
                       '--shared-table', 'blob_values='+str(blob_file)]
            physical = inspected_native_plan(saved, options)
            plan_file=saved.with_suffix('.txt');plan_file.write_text(physical);record['physical_plan']=str(plan_file)
            assert 'native_fragment' in physical and ' local_plan' not in physical,physical
        evidence.append(record)
    if subcase in (None, 'escape_output'):
        query('SET bytea_output=escape')
        assert query(output_sql) == [[''], [r'\000\001\\\200\377'], [None], ['abc']]
    if subcase in (None, 'binary_roundtrip_size_bound_and_recovery'):
        query('SET bytea_output=escape')
        statement=b'blob_echo'
        sql=b'SELECT $1::bytea AS value FROM business.blob_values WHERE id=0'
        client.socket.sendall(packet(b'P',statement+b'\0'+sql+b'\0'+struct.pack('!HI',1,17))+packet(b'D',b'S'+statement+b'\0')+packet(b'S'))
        _,errors,desc,_=client.read_until(b'Z');assert not errors and desc is not None,errors
        at=desc.index(b'\0',2)+1;assert struct.unpack_from('!I',desc,at+6)[0]==17,desc
        values=[None,b'',b'\x00',bytes([0,1,92,128,255]),bytes(range(256)),bytes(range(256))*16]
        def echo(value,index,binary_input):
            raw=value if binary_input or value is None else ('\\x'+value.hex()).encode()
            portal=('blob_'+str(index)+'_'+str(int(binary_input))).encode()
            bind=portal+b'\0'+statement+b'\0'+struct.pack('!HHH',1,int(binary_input),1)+struct.pack('!i',-1 if raw is None else len(raw))+(raw or b'')+struct.pack('!HH',1,1)
            client.socket.sendall(packet(b'B',bind)+packet(b'D',b'P'+portal+b'\0')+packet(b'E',portal+b'\0'+struct.pack('!I',0))+packet(b'S'))
            observed=[];errors=[];description=None
            while True:
                kind=client.receive(1);data=client.receive(struct.unpack('!I',client.receive(4))[0]-4)
                if kind==b'E':errors.append(data)
                if kind==b'T':description=data
                if kind==b'D':
                    assert struct.unpack_from('!H',data)[0]==1;length=struct.unpack_from('!i',data,2)[0]
                    observed.append(None if length<0 else data[6:6+length])
                if kind==b'Z':break
            return observed,errors,description
        for index,value in enumerate(values):
            for binary_input in (False,True):
                observed,errors,desc=echo(value,index,binary_input);assert not errors and observed==[value],(value,observed,errors)
                at=desc.index(b'\0',2)+1;assert struct.unpack_from('!I',desc,at+6)[0]==17 and struct.unpack_from('!H',desc,at+16)[0]==1,desc
        observed,errors,_=echo(b'x'*4097,99,True);assert not observed and errors and b'4096' in errors[0],(observed,errors)
        query('SET bytea_output=hex')
        assert query(output_sql) == hex_rows
    if subcase in (None, 'null_count'):
        assert query('SELECT COUNT(*) FROM business.blob_values WHERE value IS NULL') == [['1']]
    if subcase in (None, 'unsupported_sum'):
        failed('SELECT SUM(value) FROM business.blob_values','42883')
    if subcase in (None, 'foreign_mapping_rejection_and_restore'):
        query('ALTER FOREIGN TABLE business.blob_values ALTER COLUMN value TYPE TEXT');failed('SELECT value FROM business.blob_values','0A000')
        query('ALTER FOREIGN TABLE business.blob_values ALTER COLUMN value TYPE BYTEA');assert len(query('SELECT value FROM business.blob_values'))==len(blob_values)
    (root/'blob-acceptance.json').write_text(json.dumps({'queries':evidence,'parameters':[None if v is None else v.hex() for v in values],'input_formats':['text','binary'],'output_format':'binary','bytea_output_escape':subcase in (None, 'escape_output'),'oid':17,'constant_parameter_limit':4096,'workers':[worker_endpoint,peer_endpoint],'partitions':3},indent=2)+'\n')
    print('PASS BLOB/bytea empty vs NULL, arbitrary bytes, Hash/Range, text/binary parameters/results and bounds',flush=True)


def run_uuid_types(*, subcase, client, db, failed, inspected_native_plan, literal, peer_endpoint, query, root, uuid_file, worker_endpoint):
    if subcase is not None and subcase not in (
        'sort_ascending_nulls_first', 'sort_ascending_nulls_last', 'sort_descending_nulls_first', 'sort_descending_nulls_last',
        'null_source_row', 'literal_equality', 'literal_order_boundary', 'group_by_value',
        'count_and_distinct_count', 'distinct_values', 'equality_join', 'null_safe_join',
        'left_join', 'conditional_values', 'union_values', 'intersect_values',
        'window_row_number', 'empty_source_result', 'rollup_values', 'result_description_oid',
        'binary_parameters_and_portal_description', 'invalid_literal', 'unsupported_sum', 'foreign_mapping_rejection_and_restore',
    ):
        raise ValueError(f"unknown uuid subcase: {subcase}")
    query_ids = (
        'sort_ascending_nulls_first',
        'sort_ascending_nulls_last',
        'sort_descending_nulls_first',
        'sort_descending_nulls_last',
        'null_source_row',
        'literal_equality',
        'literal_order_boundary',
        'group_by_value',
        'count_and_distinct_count',
        'distinct_values',
        'equality_join',
        'null_safe_join',
        'left_join',
        'conditional_values',
        'union_values',
        'intersect_values',
        'window_row_number',
        'empty_source_result',
        'rollup_values',
    )
    queries=[
        'SELECT id,value FROM business.uuid_values ORDER BY value NULLS FIRST,id',
        'SELECT id,value FROM business.uuid_values ORDER BY value NULLS LAST,id',
        'SELECT id,value FROM business.uuid_values ORDER BY value DESC NULLS FIRST,id DESC',
        'SELECT id,value FROM business.uuid_values ORDER BY value DESC NULLS LAST,id DESC',
        'SELECT value FROM business.uuid_values WHERE id=4 ORDER BY value',
        "SELECT id FROM business.uuid_values WHERE value='80000000-0000-0000-0000-000000000000'::uuid ORDER BY id",
        "SELECT id FROM business.uuid_values WHERE value>'7fffffff-ffff-ffff-ffff-ffffffffffff'::uuid ORDER BY id",
        'SELECT value,COUNT(*) AS n FROM business.uuid_values GROUP BY value ORDER BY value NULLS FIRST',
        'SELECT COUNT(value),COUNT(DISTINCT value) FROM business.uuid_values',
        'SELECT DISTINCT value FROM business.uuid_values ORDER BY value NULLS LAST',
        'SELECT a.id,b.id FROM business.uuid_values a JOIN business.uuid_values b ON a.value=b.value ORDER BY a.id,b.id',
        'SELECT a.id,b.id FROM business.uuid_values a JOIN business.uuid_values b ON a.value IS NOT DISTINCT FROM b.value ORDER BY a.id,b.id',
        'SELECT a.id,b.id FROM business.uuid_values a LEFT JOIN business.uuid_values b ON a.value=b.value ORDER BY a.id,b.id NULLS FIRST',
        "SELECT id,COALESCE(value,'00000000-0000-0000-0000-000000000000'::uuid) AS c,CASE WHEN id<3 THEN value ELSE NULL::uuid END AS v FROM business.uuid_values ORDER BY id",
        'SELECT value FROM business.uuid_values UNION SELECT value FROM business.uuid_values ORDER BY value NULLS FIRST',
        'SELECT value FROM business.uuid_values INTERSECT SELECT value FROM business.uuid_values ORDER BY value NULLS FIRST',
        'SELECT id,value,ROW_NUMBER() OVER (ORDER BY value NULLS FIRST,id) AS n FROM business.uuid_values ORDER BY id',
        'SELECT value FROM business.uuid_values WHERE id<0',
        'SELECT value,COUNT(*) FROM business.uuid_values GROUP BY ROLLUP(value) ORDER BY value NULLS FIRST,COUNT(*)',
    ]
    evidence=[]
    values = []
    for index, (case_id, sql) in enumerate(zip(query_ids, queries, strict=True)):
        if subcase not in (None, case_id):
            continue
        expected=[[None if v is None else str(v) for v in row] for row in db.execute(sql.replace('business.uuid_values','uuid_values')).fetchall()]
        actual=query(sql);assert actual==expected,(sql,actual,expected)
        record={'sql':sql,'rows':len(actual)}
        if index in (0, 7, 10):
            saved=root/('uuid-plan-'+str(index)+'.bound');saved.write_text(query('SELECT pg_catalog.lemo_compile('+literal(sql)+')')[0][0])
            options = ['--native-query', saved, '--partitions', '3', '--join-strategy', 'shuffle',
                       '--shared-table', 'uuid_values='+str(uuid_file)]
            physical = inspected_native_plan(saved, options)
            plan_file=saved.with_suffix('.txt');plan_file.write_text(physical);record['physical_plan']=str(plan_file)
            assert 'native_fragment' in physical and ' local_plan' not in physical,physical
        evidence.append(record)
    if subcase in (None, 'result_description_oid'):
        rows,errors,desc,_=client.query('SELECT value FROM business.uuid_values ORDER BY id LIMIT 1');assert not errors,errors
        at=desc.index(b'\0',2)+1;assert struct.unpack_from('!I',desc,at+6)[0]==2950,desc
    if subcase in (None, 'binary_parameters_and_portal_description'):
        # Statement and Portal Describe, native PG UUID binary parameters/results.
        sql=b'SELECT $1::uuid AS value FROM business.uuid_values WHERE id=0'
        client.socket.sendall(packet(b'P',b'uuid_binary\0'+sql+b'\0'+struct.pack('!HI',1,2950))+packet(b'D',b'Suuid_binary\0')+packet(b'S'))
        _,errors,desc,_=client.read_until(b'Z');assert not errors and desc is not None,errors
        at=desc.index(b'\0',2)+1;assert struct.unpack_from('!I',desc,at+6)[0]==2950,desc
        values=['00000000-0000-0000-0000-000000000000','80000000-0000-0000-0000-000000000000','ffffffff-ffff-ffff-ffff-ffffffffffff',None]
        for i,value in enumerate(values):
            raw=None if value is None else bytes.fromhex(value.replace('-',''));portal=('uuid_'+str(i)).encode()
            bind=portal+b'\0uuid_binary\0'+struct.pack('!HHH',1,1,1)+struct.pack('!i',-1 if raw is None else 16)+(raw or b'')+struct.pack('!HH',1,1)
            client.socket.sendall(packet(b'B',bind)+packet(b'D',b'P'+portal+b'\0')+packet(b'E',portal+b'\0'+struct.pack('!I',0))+packet(b'S'))
            observed=[];description=None
            while True:
                kind=client.receive(1);data=client.receive(struct.unpack('!I',client.receive(4))[0]-4)
                assert kind!=b'E',data
                if kind==b'T':description=data
                if kind==b'D':
                    assert struct.unpack_from('!H',data)[0]==1;length=struct.unpack_from('!i',data,2)[0]
                    assert length in (-1,16),data;observed.append(None if length<0 else data[6:])
                if kind==b'Z':break
            assert observed==[raw] and description is not None,(observed,description)
            at=description.index(b'\0',2)+1;assert struct.unpack_from('!I',description,at+6)[0]==2950 and struct.unpack_from('!H',description,at+16)[0]==1,description
    if subcase in (None, 'invalid_literal'):
        failed("SELECT 'invalid'::uuid FROM business.uuid_values",'22P02')
    if subcase in (None, 'unsupported_sum'):
        failed('SELECT SUM(value) FROM business.uuid_values','42883')
    if subcase in (None, 'foreign_mapping_rejection_and_restore'):
        query('ALTER FOREIGN TABLE business.uuid_values ALTER COLUMN value TYPE TEXT');failed('SELECT value FROM business.uuid_values','0A000')
        query('ALTER FOREIGN TABLE business.uuid_values ALTER COLUMN value TYPE UUID')
        assert len(query('SELECT value FROM business.uuid_values'))==7
    (root/'uuid-acceptance.json').write_text(json.dumps({'queries':evidence,'binary_parameters':values,'oid':2950,'workers':[worker_endpoint,peer_endpoint],'partitions':3},indent=2)+'\n')
    print('PASS UUID source/literals/NULL/comparison/group/Join/sort, native binary parameters/results and Describe',flush=True)

def run_nested_slice_distinct(*, case, subcase, check, client, oracle, oracle_client, query, root):
    results=[];failures=[];native_plans=[]
    if case=='nested-distinct-hash':query('SET enable_sort=off');oracle('SET enable_sort=off')
    inner='(SELECT c.v FROM (VALUES (1,7,1),(1,8,2),(2,NULL::integer,1)) c(k,v,s) WHERE c.k=b.k ORDER BY c.s LIMIT $1 OFFSET $2)'
    if case=='nested-distinct-hash':
        # Preserve the unordered inner plan needed by PG's hashed DISTINCT
        # proof, while making either legal LIMIT choice the same public value.
        inner=inner.replace('(1,8,2)', '(1,7,2)').replace(' ORDER BY c.s','')
    middle='(VALUES (1,1),(1,2),(1,3),(2,1),(2,2),(3,1)) b(k,s)'
    outer='(VALUES (1),(2),(3),(4)) a(k)'
    for hashed in (['on'] if case=='nested-distinct-hash' else ['on','off']):
        query('SET enable_hashagg='+hashed);oracle('SET enable_hashagg='+hashed)
        for mode in ['force_custom_plan','force_generic_plan']:
            query('SET plan_cache_mode='+mode);oracle('SET plan_cache_mode='+mode)
            for name,value,where,ordering in [
                ('duplicates',inner,'',''),
                ('ordered',inner,'',' ORDER BY 1'),
                ('null_and_value','CASE WHEN b.s=1 THEN '+inner+' ELSE 7 END','',''),
                ('empty',inner,' AND FALSE',''),
                ('unselected','CASE WHEN b.k>0 THEN 7 ELSE '+inner+' END','',''),
            ]:
                case_id = f'hashagg_{hashed}_{mode}_{name}'
                if subcase not in (None, case_id):
                    continue
                body=f'SELECT a.k,(SELECT DISTINCT {value} FROM {middle} WHERE b.k=a.k{where}{ordering}) FROM {outer} ORDER BY a.k'
                sql='PREPARE distinct_nested(bigint,bigint) AS '+body;query(sql);oracle(sql)
                if name=='duplicates':native_plans.append({'hashagg':hashed,'mode':mode,'plan':json.loads(oracle('EXPLAIN (FORMAT JSON) EXECUTE distinct_nested(1,0)')[0][0])})
                for arguments in ['1,0','0,0','NULL,0','1,-1','-1,0','-1,-1']:
                    execute='EXECUTE distinct_nested('+arguments+')'
                    state='2201X' if arguments in ('1,-1','-1,-1') else '2201W' if arguments=='-1,0' else 'XX000'
                    check(execute,error_state=state)
                    expected,pg_errors,_,_=oracle_client.query(execute)
                    results.append({'name':name,'hashagg':hashed,'mode':mode,'arguments':arguments,
                        'oracle':'DuckDB 2.0.0','pg_rows':expected,'pg_errors':pg_errors})
                query('DEALLOCATE distinct_nested');oracle('DEALLOCATE distinct_nested')
            for name,value,state in [
                ('third_row','CASE WHEN b.s=3 THEN '+inner+' ELSE 7 END','2201X'),
                ('first_limit','CASE WHEN b.s=1 THEN (SELECT c.v FROM (VALUES (1,7)) c(k,v) WHERE c.k=b.k LIMIT $1) ELSE '+inner+' END','2201W'),
            ]:
                case_id = f'hashagg_{hashed}_{mode}_{name}'
                if subcase not in (None, case_id):
                    continue
                body=f'SELECT (SELECT DISTINCT {value} FROM {middle} WHERE b.k=a.k) FROM (VALUES (1)) a(k)'
                sql='PREPARE distinct_error(bigint,bigint) AS '+body;query(sql);oracle(sql)
                rows,errors,_,_=client.query('EXECUTE distinct_error(-1,-1)');_,pg_errors,_,_=oracle_client.query('EXECUTE distinct_error(-1,-1)')
                message={'2201X':'OFFSET must not be negative','2201W':'LIMIT must not be negative'}[state]
                assert pg_errors and pg_errors[0]['C']==state and errors and message.casefold() in errors[0]['M'].casefold(),(name,hashed,mode,rows,errors,pg_errors)
                failures.append({'name':name,'hashagg':hashed,'mode':mode,'pg':state,'cpp':errors[0]['C']});query('DEALLOCATE distinct_error');oracle('DEALLOCATE distinct_error')
    # The original matrix leaves hash aggregation disabled in its sorted path.
    hashagg = 'on' if case == 'nested-distinct-hash' else 'off'
    query('SET enable_hashagg='+hashagg);oracle('SET enable_hashagg='+hashagg)
    for mode in ['force_custom_plan','force_generic_plan']:
        if subcase not in (None, mode + '_numeric38_cte_copy'):
            continue
        query('SET plan_cache_mode='+mode);oracle('SET plan_cache_mode='+mode)
        decimal='1234567890123456789012345678.1234567890'
        typed=inner.replace('(1,7,1),(1,8,2),(2,NULL::integer,1)',f'(1,{decimal}::numeric(38,10),1),(1,{decimal}::numeric(38,10),2),(2,NULL::numeric(38,10),1)')
        scalar=f'(SELECT DISTINCT {typed} FROM {middle} WHERE b.k=a.k)'
        body=f'WITH d AS NOT MATERIALIZED (SELECT a.k,{scalar} v FROM {outer}) SELECT k,v,v={decimal}::numeric(38,10),v=1234567890123456789012345678.1234567891::numeric(38,10) FROM d ORDER BY k'
        sql='PREPARE distinct_numeric(bigint,bigint) AS '+body;query(sql);oracle(sql)
        for arguments in ['1,0','1,1','0,0']:
            execute='EXECUTE distinct_numeric('+arguments+')';expected=oracle(execute);rows=query(execute)
            assert rows==expected,(mode,execute,rows,expected)
            results.append({'name':'numeric38_cte_copy','mode':mode,'arguments':arguments,'rows':rows})
        query('DEALLOCATE distinct_numeric');oracle('DEALLOCATE distinct_numeric')
    def native_nodes(value):
        if isinstance(value,dict):
            if 'Node Type' in value:yield value
            for child in value.values():yield from native_nodes(child)
        elif isinstance(value,list):
            for child in value:yield from native_nodes(child)
    for entry in native_plans:
        kinds={(n['Node Type'],n.get('Strategy')) for n in native_nodes(entry['plan'])}
        if case=='nested-distinct-hash':assert ('Aggregate','Hashed') in kinds,(entry,kinds)
        else:assert ('Unique',None) in kinds and ('Sort',None) in kinds,(entry,kinds)
    if subcase is not None and not (results or failures):
        raise ValueError(f'unknown {case} subcase: {subcase}')
    filename='nested-distinct-hash-acceptance.json' if case=='nested-distinct-hash' else 'nested-distinct-acceptance.json'
    (root/filename).write_text(json.dumps({'results':results,'errors':failures,'native_plans':native_plans},indent=2)+'\n')
    print('PASS nested DISTINCT '+str(len(results))+' native results and retained PG checks and '+str(len(failures))+' errors',flush=True)

def run_derived_slice_demand(*, subcase, check, client, evidence, oracle, oracle_client, query, root):
    rhs='(VALUES (1,70,1),(1,80,2),(2,90,1)) b(k,v,s)'
    lhs='(VALUES (1),(2),(3)) a(k)'
    base=f'SELECT a.k,(SELECT b.v FROM {rhs} WHERE b.k=a.k ORDER BY b.s LIMIT $1 OFFSET $2) v FROM {lhs}'
    failures=[]
    for mode in ['force_custom_plan','force_generic_plan']:
        query('SET plan_cache_mode='+mode);oracle('SET plan_cache_mode='+mode)
        for depth in [1,3,5]:
            body=base
            for layer in range(depth-1):body=f'SELECT k,v FROM ({body}) layer_{layer}'
            for name,projection in [('case','CASE WHEN k>0 THEN 7 ELSE v END'),('coalesce','COALESCE(k,v)'),('boolean','k>0 OR v>0')]:
                if subcase not in (None, f'{mode}_depth_{depth}_{name}'):
                    continue
                sql=f'PREPARE derived_{name}(bigint,bigint) AS SELECT k,{projection} FROM ({body}) input ORDER BY k';query(sql);oracle(sql)
                for arguments in ['1,0','-1,-1']:check(f'EXECUTE derived_{name}({arguments})',error_state='2201X' if arguments=='-1,-1' else 'XX000')
                query('DEALLOCATE derived_'+name);oracle('DEALLOCATE derived_'+name)
        if subcase in (None, mode + '_demanded_projection'):
            sql=f'PREPARE derived_used(bigint,bigint) AS SELECT k,CASE WHEN k=1 THEN v ELSE 7 END FROM ({base}) input ORDER BY k';query(sql);oracle(sql);check('EXECUTE derived_used(1,0)')
            rows,errors,_,_=client.query('EXECUTE derived_used(-1,-1)');_,pg_errors,_,_=oracle_client.query('EXECUTE derived_used(-1,-1)')
            assert errors and 'OFFSET must not be negative' in errors[0]['M'] and pg_errors and 'OFFSET must not be negative' in pg_errors[0]['M'],(rows,errors,pg_errors)
            failures.append({'mode':mode,'cpp':errors[0]['C'],'pg':pg_errors[0]['C']});query('DEALLOCATE derived_used');oracle('DEALLOCATE derived_used')
    admission=[]
    for case_id, sql in (
        ('recursive_cte_rejected', 'WITH RECURSIVE t(v) AS (SELECT id FROM business.items WHERE id=0 UNION ALL SELECT v+1 FROM t WHERE v<3) SELECT v FROM t'),
        ('write_cte_rejected', 'WITH changed AS (DELETE FROM business.items WHERE id<0 RETURNING id) SELECT id FROM changed'),
    ):
        if subcase not in (None, case_id):
            continue
        rows,errors,_,_=client.query(sql)
        assert not rows and errors and errors[0]['C']=='0A000',(sql,rows,errors)
        admission.append({'sql':sql,'state':errors[0]['C']})
    if subcase is not None and not (evidence or failures or admission):
        raise ValueError(f'unknown derived-slice-demand subcase: {subcase}')
    (root/'derived-slice-demand-acceptance.json').write_text(json.dumps({'queries':evidence,'errors':failures,'admission':admission},indent=2)+'\n')
    print('PASS derived slice demand '+str(len(evidence))+' PG results and '+str(len(failures))+' demand errors',flush=True)

def run_cte_slice_demand(*, subcase, check, client, evidence, oracle, oracle_client, query, root):
    rhs='(VALUES (1,70,1),(1,80,2),(2,90,1)) b(k,v,s)'
    lhs='(VALUES (1),(2),(3)) a(k)'
    value=f'(SELECT b.v FROM {rhs} WHERE b.k=a.k ORDER BY b.s LIMIT $1 OFFSET $2)'
    body=f'SELECT a.k,{value} v FROM {lhs}'
    failures=[]
    for mode in ['force_custom_plan','force_generic_plan']:
        query('SET plan_cache_mode='+mode);oracle('SET plan_cache_mode='+mode)
        cases=[
            ('case',f'WITH x AS ({body}) SELECT k,CASE WHEN k>0 THEN 7 ELSE v END FROM x ORDER BY k'),
            ('coalesce',f'WITH x AS ({body}) SELECT k,COALESCE(k,v) FROM x ORDER BY k'),
            ('boolean',f'WITH x AS ({body}) SELECT k,k>0 OR v>0 FROM x ORDER BY k'),
            ('explicit',f'WITH x AS NOT MATERIALIZED ({body}) SELECT k,CASE WHEN k>0 THEN 7 ELSE v END FROM x ORDER BY k'),
            ('columnalias',f'WITH x(external_k,external_v) AS ({body}) SELECT external_k,CASE WHEN external_k>0 THEN 7 ELSE external_v END FROM x ORDER BY external_k'),
            ('one_row',f'WITH x AS (SELECT 1 k,(SELECT b.v FROM {rhs} WHERE b.k=1 ORDER BY b.s LIMIT $1 OFFSET $2) v) SELECT k,CASE WHEN k>0 THEN 7 ELSE v END FROM x ORDER BY k'),
            ('mapped','WITH x AS (SELECT a.id k,(SELECT b.amount FROM business.items b WHERE b.id=a.id ORDER BY b.amount LIMIT $1 OFFSET $2) v FROM business.items a WHERE a.id BETWEEN 1 AND 2) SELECT k,CASE WHEN k>0 THEN 7 ELSE v END FROM x ORDER BY k'),
        ]
        for name,sql in cases:
            if subcase not in (None, f'{mode}_{name}'):
                continue
            prepare=f'PREPARE cte_{name}(bigint,bigint) AS '+sql;query(prepare);oracle(prepare.replace('business.items','items'))
            for arguments in ['1,0','0,1','-1,-1']:check(f'EXECUTE cte_{name}({arguments})',error_state='2201X' if arguments=='-1,-1' else 'XX000')
            query('DEALLOCATE cte_'+name);oracle('DEALLOCATE cte_'+name)
        for name,sql in [
            ('demand',f'WITH x AS ({body}) SELECT k,CASE WHEN k=1 THEN v ELSE 7 END FROM x ORDER BY k'),
            ('materialized',f'WITH x AS MATERIALIZED ({body}) SELECT k,CASE WHEN k>0 THEN 7 ELSE v END FROM x ORDER BY k'),
        ]:
            if subcase not in (None, f'{mode}_{name}'):
                continue
            prepare=f'PREPARE cte_{name}(bigint,bigint) AS '+sql;query(prepare);oracle(prepare);check(f'EXECUTE cte_{name}(1,0)')
            execute=f'EXECUTE cte_{name}(-1,-1)';rows,errors,_,_=client.query(execute);_,pg_errors,_,_=oracle_client.query(execute)
            assert errors and 'OFFSET must not be negative' in errors[0]['M'] and pg_errors and 'OFFSET must not be negative' in pg_errors[0]['M'],(execute,rows,errors,pg_errors)
            failures.append({'mode':mode,'sql':execute,'cpp':errors[0]['C'],'pg':pg_errors[0]['C']})
            query('DEALLOCATE cte_'+name);oracle('DEALLOCATE cte_'+name)
    if subcase is not None and not (evidence or failures):
        raise ValueError(f'unknown cte-slice-demand subcase: {subcase}')
    (root/'cte-slice-demand-acceptance.json').write_text(json.dumps({'queries':evidence,'errors':failures},indent=2)+'\n')
    print('PASS CTE slice demand '+str(len(evidence))+' PG results and '+str(len(failures))+' demand errors',flush=True)

def run_slice_combination_audit(*, subcase, client, oracle, oracle_client, query, root):
    rhs='(VALUES (1,7,1),(1,8,2),(2,9,1)) b(k,v,s)'
    lhs='(VALUES (1),(2),(3)) a(k)'
    value=f'(SELECT b.v FROM {rhs} WHERE b.k=a.k ORDER BY b.s LIMIT $1 OFFSET $2)'
    bodies=[
        ('inline',f'WITH x AS (SELECT a.k,{value} v FROM {lhs}) SELECT k,v FROM x ORDER BY k'),
        ('shared',f'WITH x AS MATERIALIZED (SELECT a.k,{value} v FROM {lhs}) SELECT l.k,l.v,r.v FROM x l JOIN x r ON l.k=r.k ORDER BY l.k'),
        ('set',f'SELECT a.k,{value} v FROM {lhs} UNION ALL SELECT 4,NULL::integer ORDER BY 1'),
        ('join',f'SELECT a.k,{value} v FROM {lhs} LEFT JOIN (VALUES (1),(2)) c(k) ON a.k=c.k ORDER BY a.k'),
        ('inline_unread',f'WITH x AS (SELECT a.k,{value} v FROM {lhs}) SELECT CASE WHEN l.k>0 THEN 7 ELSE l.v END FROM x l ORDER BY l.k'),
        ('nested',f'SELECT a.k,(SELECT (SELECT c.v FROM (VALUES (1,7,1),(1,8,2),(2,9,1)) c(k,v,s) WHERE c.k=b.k ORDER BY c.s LIMIT $1 OFFSET $2) FROM (VALUES (1),(2),(3)) b(k) WHERE b.k=a.k) FROM {lhs} ORDER BY a.k'),
        ('shared_prefix',f'WITH x AS MATERIALIZED (SELECT a.k,{value} v FROM {lhs}) SELECT k,v FROM x ORDER BY k DESC LIMIT 1'),
        ('shared_unread',f'WITH x AS MATERIALIZED (SELECT a.k,{value} v FROM {lhs}) SELECT CASE WHEN l.k>0 THEN 7 ELSE l.v END FROM x l ORDER BY l.k'),
    ]
    probes=[]
    for name,body in bodies:
        if subcase not in (None, name):
            continue
        sql=f'PREPARE comb_{name}(bigint,bigint) AS '+body;oracle(sql);_,prepare_errors,_,_=client.query(sql)
        if prepare_errors:
            probes.append({'name':name,'stage':'PREPARE','sql':sql,'errors':prepare_errors});oracle('DEALLOCATE comb_'+name);continue
        for arguments in ['1,0','0,1','-1,-1']:
            sql=f'EXECUTE comb_{name}({arguments})';expected,pg_errors,_,_=oracle_client.query(sql);rows,errors,_,_=client.query(sql)
            if not errors and not pg_errors:assert rows==expected,(sql,rows,expected)
            probes.append({'name':name,'sql':sql,'expected':expected,'pg_errors':pg_errors,'rows':rows,'errors':errors,'matched':not errors and not pg_errors and rows==expected})
        query('DEALLOCATE comb_'+name);oracle('DEALLOCATE comb_'+name)
    if subcase is not None and not probes:
        raise ValueError(f'unknown slice-combination-audit subcase: {subcase}')
    (root/'slice-combination-audit.json').write_text(json.dumps({'probes':probes},indent=2)+'\n')
    print('AUDIT slice combinations '+str(len(probes))+' probes recorded',flush=True)

def run_constant_slice(*, subcase, check, client, evidence, oracle_client, root):
    rhs='(VALUES (1,7,1),(1,8,2),(1,9,3),(2,NULL::integer,1)) b(k,v,s)'
    lhs='(VALUES (1),(2),(3)) a(k)'
    for bound_id, (limit, offset) in (
        ('add_subtract', ('1+0','3-2')),
        ('division_modulo', ('6/3','5%2')),
        ('multiply_and_negate', ('2*2-3','-(-1)')),
        ('max_bigint', ('9223372036854775806::bigint+1','1')),
        ('null_offset', ('1','NULL::bigint+1')),
        ('null_limit', ('NULL::bigint+1','1')),
        ('min_bigint_modulo', ("'-9223372036854775808'::bigint % -1",'0')),
        ('narrow_addition', ("'2'::smallint+'1'::smallint",'1')),
    ):
        if subcase in (None, 'membership_' + bound_id):
            check(f'SELECT a.k,8 IN(SELECT b.v FROM {rhs} WHERE b.k=a.k ORDER BY b.s LIMIT ({limit}) OFFSET ({offset})) FROM {lhs} ORDER BY a.k')
        if subcase in (None, 'scalar_count_' + bound_id):
            check(f'SELECT a.k,(SELECT COUNT(*) FROM {rhs} WHERE b.k=a.k LIMIT ({limit}) OFFSET ({offset})) FROM {lhs} ORDER BY a.k')
    errors_checked=[]
    for case_id, (bound, code) in (
        ('division_by_zero', ('1/0','22012')),
        ('int_overflow', ('2147483647+1','22003')),
        ('bigint_overflow', ("'9223372036854775807'::bigint+1",'22003')),
        ('bigint_division_overflow', ("'-9223372036854775808'::bigint / -1",'22003')),
        ('smallint_overflow', ("'32767'::smallint+'1'::smallint",'22003')),
    ):
        if subcase not in (None, case_id):
            continue
        sql=f'SELECT a.k,(SELECT b.v FROM {rhs} WHERE b.k=a.k ORDER BY b.s LIMIT ({bound})) FROM {lhs} ORDER BY a.k'
        check(sql)
        _,pg_errors,_,_=oracle_client.query(sql)
        assert pg_errors and pg_errors[0]['C']==code,(sql,pg_errors)
        errors_checked.append({'sql':sql,'oracle':'DuckDB 2.0.0','pg':code})
    if subcase is not None and not (evidence or errors_checked):
        raise ValueError(f'unknown constant-slice subcase: {subcase}')
    (root/'constant-slice-acceptance.json').write_text(json.dumps({'queries':evidence,'errors':errors_checked},indent=2)+'\n')
    print('PASS constant slice '+str(len(evidence))+' native results and retained PG checks and '+str(len(errors_checked))+' arithmetic error/gate boundaries',flush=True)

def run_parameter_slice(*, case, subcase, check, client, evidence, literal, oracle, oracle_client, query, root):
    rhs='(VALUES (1,7,1),(1,8,2),(2,9,1)) b(k,v,s)'
    lhs='(VALUES (1),(2),(3)) a(k)'
    errors_checked=[]
    for mode in ([] if case=='parameter-acl' else ['force_custom_plan','force_generic_plan']):
        query('SET plan_cache_mode='+mode);oracle('SET plan_cache_mode='+mode)
        for name,body in [
            ('scalar',f'SELECT a.k,(SELECT b.v FROM {rhs} WHERE b.k=a.k ORDER BY b.s LIMIT $1 OFFSET $2) FROM {lhs} ORDER BY a.k'),
            ('quantified',f'SELECT a.k,7 IN(SELECT b.v FROM {rhs} WHERE b.k=a.k ORDER BY b.s LIMIT $1 OFFSET $2) FROM {lhs} ORDER BY a.k'),
            ('aggregate',f'SELECT a.k,(SELECT COUNT(*) FROM {rhs} WHERE b.k=a.k LIMIT $1 OFFSET $2) FROM {lhs} ORDER BY a.k'),
            ('having',f'SELECT a.k,NULL::integer NOT IN(SELECT COUNT(*) FROM {rhs} WHERE b.k=a.k HAVING COUNT(*)=0 LIMIT $1 OFFSET $2) FROM {lhs} ORDER BY a.k'),
            ('exists',f'SELECT a.k,EXISTS(SELECT 1 FROM {rhs} WHERE b.k=a.k ORDER BY b.s LIMIT $1 OFFSET $2) FROM {lhs} ORDER BY a.k'),
        ]:
            if case=='parameter-prefix':break
            if subcase not in (None, f'{mode}_{name}'):
                continue
            sql=f'PREPARE slice_{name}(bigint,bigint) AS '+body;query(sql);oracle(sql)
            for arguments in ['1,0','0,1','1,1','1,NULL','NULL,1']:
                check(f'EXECUTE slice_{name}({arguments})')
            if name!='scalar':check(f'EXECUTE slice_{name}(NULL,NULL)')
            for arguments,part in [('-1,0','LIMIT'),('1,-1','OFFSET'),('-1,-1','OFFSET')]:
                sql=f'EXECUTE slice_{name}({arguments})';rows,errors,_,_=client.query(sql);_,pg_errors,_,_=oracle_client.query(sql)
                assert errors and errors[0]['C']=={'LIMIT':'2201W','OFFSET':'2201X'}[part] and part+' must not be negative' in errors[0]['M'] and pg_errors and part+' must not be negative' in pg_errors[0]['M'],(sql,rows,errors,pg_errors)
                errors_checked.append({'mode':mode,'sql':sql,'cpp':errors[0]['C'],'pg':pg_errors[0]['C'],'kind':part})
            query('DEALLOCATE slice_'+name);oracle('DEALLOCATE slice_'+name)
        if case!='parameter-prefix':
            if subcase in (None, mode + '_absent'):
                absent=f'SELECT a.k,(SELECT b.v FROM {rhs} WHERE b.k=a.k ORDER BY b.s LIMIT $1 OFFSET $2) FROM (VALUES (3),(4)) a(k) ORDER BY a.k'
                query('PREPARE slice_absent(bigint,bigint) AS '+absent);oracle('PREPARE slice_absent(bigint,bigint) AS '+absent);check('EXECUTE slice_absent(1,0)')
                rows,errors,_,_=client.query('EXECUTE slice_absent(-1,-1)');_,pg_errors,_,_=oracle_client.query('EXECUTE slice_absent(-1,-1)')
                assert errors and 'OFFSET must not be negative' in errors[0]['M'] and pg_errors and 'OFFSET must not be negative' in pg_errors[0]['M'],(errors,pg_errors)
                errors_checked.append({'mode':mode,'sql':'EXECUTE slice_absent(-1,-1)','cpp':errors[0]['C'],'pg':pg_errors[0]['C'],'kind':'empty RHS OFFSET'})
                query('DEALLOCATE slice_absent');oracle('DEALLOCATE slice_absent')
            if subcase in (None, mode + '_large'):
                large=f'SELECT a.k,8 IN(SELECT b.v FROM {rhs} WHERE b.k=a.k ORDER BY b.s LIMIT $1 OFFSET $2) FROM {lhs} ORDER BY a.k'
                query('PREPARE slice_large(bigint,bigint) AS '+large);oracle('PREPARE slice_large(bigint,bigint) AS '+large)
                check('EXECUTE slice_large(9223372036854775807,1)');check('EXECUTE slice_large(9223372036854775807,9223372036854775807)')
                query('DEALLOCATE slice_large');oracle('DEALLOCATE slice_large')
            if subcase in (None, mode + '_ordered'):
                ordered=f'SELECT a.k,(SELECT b.v FROM {rhs} WHERE b.k=a.k ORDER BY b.s LIMIT $1 OFFSET $2) AS v FROM {lhs} ORDER BY v LIMIT 1'
                query('PREPARE slice_ordered(bigint,bigint) AS '+ordered);oracle('PREPARE slice_ordered(bigint,bigint) AS '+ordered)
                rows,errors,_,_=client.query('EXECUTE slice_ordered(2,0)');_,pg_errors,_,_=oracle_client.query('EXECUTE slice_ordered(2,0)')
                assert errors and 'more than one row' in errors[0]['M'].casefold() and pg_errors and pg_errors[0]['C']=='21000',(errors,pg_errors)
                errors_checked.append({'mode':mode,'sql':'EXECUTE slice_ordered(2,0)','cpp':errors[0]['C'],'pg':pg_errors[0]['C'],'kind':'guarded sort'})
                query('DEALLOCATE slice_ordered');oracle('DEALLOCATE slice_ordered')
        if case!='parameter-prefix':
            grouped='(VALUES (1,1,7,1),(1,1,8,2),(1,2,9,1),(2,1,NULL::integer,1)) b(k,g,v,s)'
            duplicates='(VALUES (1,7),(1,8),(1,8),(1,9),(2,NULL::integer)) b(k,v)'
            # OFFSET may discard any peer. Equal peer values keep membership
            # deterministic while still returning more than LIMIT rows.
            peers='(VALUES (1,7,1),(1,7,1),(1,7,1),(2,NULL::integer,1)) b(k,v,s)'
            tie=f'SELECT b.v FROM {peers} WHERE b.k=a.k ORDER BY b.s OFFSET $2 ROWS FETCH FIRST $1 ROWS WITH TIES'
            variants=[
                ('distinct',f'SELECT a.k,9 IN(SELECT DISTINCT b.v FROM {duplicates} WHERE b.k=a.k ORDER BY b.v LIMIT $1 OFFSET $2) FROM {lhs} ORDER BY a.k','bigint,bigint'),
                ('distincton',f'SELECT a.k,9 IN(SELECT DISTINCT ON(b.g) b.v FROM {grouped} WHERE b.k=a.k ORDER BY b.g,b.s DESC LIMIT $1 OFFSET $2) FROM {lhs} ORDER BY a.k','bigint,bigint'),
                ('groups',f'SELECT a.k,9 IN(SELECT MAX(b.v) FROM {grouped} WHERE b.k=a.k GROUP BY b.g HAVING COUNT(*)>0 ORDER BY COUNT(*) DESC,b.g LIMIT $1 OFFSET $2) FROM {lhs} ORDER BY a.k','bigint,bigint'),
                ('ties',f'SELECT a.k,7 IN({tie}),8 IN({tie}) FROM {lhs} ORDER BY a.k','bigint,bigint'),
                ('rollup',f'SELECT a.k,GROUPING(a.k),8 IN(SELECT b.v FROM {rhs} WHERE b.k=COALESCE(a.k,1) ORDER BY b.s LIMIT $1 OFFSET $2) FROM {lhs} GROUP BY ROLLUP(a.k) ORDER BY GROUPING(a.k),a.k','bigint,bigint'),
                ('control',f'SELECT a.k,7 IN(SELECT b.v FROM {rhs} WHERE b.k=a.k ORDER BY b.s LIMIT COALESCE($1,1) OFFSET COALESCE($2,0)) FROM {lhs} ORDER BY a.k','integer,smallint'),
            ]
            for name,body,types in variants:
                if subcase not in (None, f'{mode}_{name}'):
                    continue
                sql=f'PREPARE slice_{name}({types}) AS '+body;query(sql);oracle(sql)
                for arguments in ['1,1','0,1','NULL,NULL']:check(f'EXECUTE slice_{name}({arguments})')
                query('DEALLOCATE slice_'+name);oracle('DEALLOCATE slice_'+name)
        for name,body,arguments in [
            ('empty',f'SELECT (SELECT b.v FROM {rhs} WHERE b.k=a.k ORDER BY b.s LIMIT $1 OFFSET $2) FROM {lhs} WHERE a.k<0','-1,-1'),
            ('case',f'SELECT CASE WHEN a.k>0 THEN 7 ELSE (SELECT b.v FROM {rhs} WHERE b.k=a.k ORDER BY b.s LIMIT $1 OFFSET $2) END FROM {lhs} ORDER BY a.k','-1,-1'),
            ('prefix',f'SELECT a.k,(SELECT b.v FROM {rhs} WHERE b.k=a.k ORDER BY b.s LIMIT $1 OFFSET $2) FROM {lhs} ORDER BY a.k DESC LIMIT 1','2,0'),
        ]:
            if case=='parameter-prefix' and name!='prefix':continue
            if subcase not in (None, f'{mode}_{name}'):
                continue
            if name=='prefix':(root/('parameter-prefix-'+mode+'.bound')).write_text(query('SELECT pg_catalog.lemo_compile('+literal(body.replace('$1','2').replace('$2','0'))+')')[0][0])
            sql=f'PREPARE slice_{name}(bigint,bigint) AS '+body;query(sql);oracle(sql)
            check(f'EXECUTE slice_{name}({arguments})',error_state='2201X' if name in ('empty','case') else 'XX000')
            query('DEALLOCATE slice_'+name);oracle('DEALLOCATE slice_'+name)
    query('SET plan_cache_mode=auto');oracle('SET plan_cache_mode=auto')
    if case in ('parameter-acl','parameter-slice'):
        if subcase in (None, 'exact_numeric38_slice'):
            precise='(VALUES (1,1234567890123456789012345678.1234567890::numeric(38,10),1),(1,1234567890123456789012345678.1234567891::numeric(38,10),2),(2,NULL::numeric(38,10),1)) b(k,v,s)'
            exact=f'SELECT a.k,(SELECT b.v FROM {precise} WHERE b.k=a.k ORDER BY b.s LIMIT $1 OFFSET $2)=1234567890123456789012345678.1234567890::numeric(38,10) FROM {lhs} ORDER BY a.k'
            query('SET plan_cache_mode=force_generic_plan');oracle('SET plan_cache_mode=force_generic_plan')
            query('PREPARE exact_slice(bigint,bigint) AS '+exact);oracle('PREPARE exact_slice(bigint,bigint) AS '+exact)
            for arguments in ['1,0','1,1','0,1']:check('EXECUTE exact_slice('+arguments+')')
            query('DEALLOCATE exact_slice');oracle('DEALLOCATE exact_slice')
        if subcase in (None, 'cached_column_revoke'):
            owned_role = owned_statement = owned_reference = False
            try:
                oracle('SET plan_cache_mode=force_generic_plan')
                body='SELECT a.id,(SELECT b.amount FROM business.items b WHERE b.id=a.id ORDER BY b.amount LIMIT $1 OFFSET $2) FROM business.items a WHERE a.id<2 ORDER BY a.id'
                oracle('PREPARE reader_slice(bigint,bigint) AS '+body.replace('business.items','items'))
                owned_reference = True
                query('CREATE ROLE lemo_reader')
                owned_role = True
                query('GRANT USAGE ON SCHEMA business TO lemo_reader; GRANT SELECT(id,amount) ON business.items TO lemo_reader; SET ROLE lemo_reader; SET plan_cache_mode=force_generic_plan')
                query('PREPARE reader_slice(bigint,bigint) AS '+body)
                owned_statement = True
                check('EXECUTE reader_slice(1,0)')
                query('RESET ROLE; REVOKE SELECT(amount) ON business.items FROM lemo_reader; SET ROLE lemo_reader')
                rows,errors,_,_=client.query('EXECUTE reader_slice(0,1)');assert errors and errors[0]['C']=='42501',(rows,errors)
                errors_checked.append({'sql':'EXECUTE reader_slice(0,1)','cpp':'42501','kind':'cached source column revoke'})
                query('RESET ROLE; GRANT SELECT(amount) ON business.items TO lemo_reader; SET ROLE lemo_reader')
                check('EXECUTE reader_slice(1,0)')
            finally:
                query('RESET ROLE; SET plan_cache_mode=auto')
                if owned_statement:
                    query('DEALLOCATE reader_slice')
                if owned_role:
                    query('DROP OWNED BY lemo_reader; DROP ROLE lemo_reader')
                if owned_reference:
                    oracle('DEALLOCATE reader_slice')
                oracle('SET plan_cache_mode=auto')
    if subcase is not None and not (evidence or errors_checked):
        raise ValueError(f'unknown {case} subcase: {subcase}')
    (root/'parameter-slice-acceptance.json').write_text(json.dumps({'queries':evidence,'errors':errors_checked},indent=2)+'\n')
    print('PASS parameter slice '+str(len(evidence))+' native results and retained PG checks and '+str(len(errors_checked))+' error checks',flush=True)

def run_global_aggregate_slice(*, subcase, check, client, evidence, root):
    rhs='(VALUES (1,7),(1,8),(2,NULL::integer)) b(k,v)'
    lhs='(VALUES (1,2),(2,NULL::integer),(3,0),(NULL::integer,0)) a(k,v)'
    for bound_id, clause in (
        ('limit_one', 'LIMIT 1'),
        ('limit_zero', 'LIMIT 0'),
        ('limit_with_offset', 'LIMIT 2 OFFSET 1'),
        ('limit_all_null_offset', 'LIMIT ALL OFFSET NULL'),
        ('offset_only', 'OFFSET 1'),
        ('fetch_with_ties', 'ORDER BY COUNT(*) FETCH FIRST 1 ROW WITH TIES'),
    ):
        if subcase in (None, bound_id + '_scalar_count_min'):
            check(f'SELECT a.k,(SELECT COUNT(*) FROM {rhs} WHERE b.k=a.k {clause}),(SELECT MIN(b.v) FROM {rhs} WHERE b.k=a.k {clause}) FROM {lhs} ORDER BY a.k NULLS FIRST')
        for operation_id, operation in (('having_in', 'IN'), ('having_not_in', 'NOT IN')):
            if subcase not in (None, bound_id + '_' + operation_id):
                continue
            check(f'SELECT a.k,a.v,a.v {operation}(SELECT COUNT(*) FROM {rhs} WHERE b.k=a.k HAVING COUNT(*)=0 {clause}) FROM {lhs} ORDER BY a.k NULLS FIRST')
        if subcase in (None, bound_id + '_rollup_exists'):
            check(f'SELECT a.k,EXISTS(SELECT COUNT(*) FROM {rhs} WHERE b.k=a.k {clause}) FROM {lhs} GROUP BY ROLLUP(a.k) ORDER BY GROUPING(a.k),a.k NULLS FIRST')
    gates=[]
    for case_id, value in (('sum_gate', 'SUM(b.v)'), ('throwing_min_gate', 'MIN(b.v/0)')):
        if subcase not in (None, case_id):
            continue
        sql=f'SELECT a.k,(SELECT {value} FROM {rhs} WHERE b.k=a.k LIMIT 0) FROM {lhs}'
        if case_id=='sum_gate':
            rows,errors,_,_=client.query(sql)
            assert not rows and errors and errors[0]['C']=='0A000' and 'native subquery result signature' in errors[0]['M'],(sql,rows,errors)
            gates.append({'sql':sql,'error':errors[0]['C'],'boundary':'public SUM subquery result signature'})
        else:
            check(sql)
            gates.append({'sql':sql,'oracle':'DuckDB 2.0.0'})
    if subcase is not None and not (evidence or gates):
        raise ValueError(f'unknown global-aggregate-slice subcase: {subcase}')
    (root/'global-aggregate-slice-acceptance.json').write_text(json.dumps({'queries':evidence,'gates':gates},indent=2)+'\n')
    print('PASS global aggregate slice '+str(len(evidence))+' native results and '+str(len(gates))+' reference boundaries',flush=True)
