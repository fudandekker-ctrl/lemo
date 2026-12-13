"""Native PG ordering scenarios, independent of other scenario sessions."""
from decimal import Decimal
import shlex
from pg_native_query_checks import assert_native_explain

def run_ordering(*, assert_composition, db, distributed_explain, execute_native, explain_native, failed, file, literal, native_ordered_expected, query, root, sql, cte_source_file, subcase=None):
    matched = False
    active_group = None

    def selected(case_id):
        nonlocal matched
        applies = subcase is None or subcase == case_id or subcase == active_group
        matched = matched or applies
        return applies

    def check_sort_distribution_safety():
        cli_wire=root/'native-explain.bound'
        scan = 'SELECT user_id,amount FROM business.native_values'
        sort_order = ' ORDER BY amount ASC NULLS LAST,user_id DESC NULLS FIRST'
        two_inputs = f'SELECT user_id,amount FROM ({scan} UNION ALL {scan}) AS source_rows' + sort_order
        one_input = scan + sort_order
        sort_options = ['--native-query', cli_wire, '--partitions']
        if selected('multi_source_sort_gather_rejected'):
            cli_wire.write_text(query('SELECT lemo_compile(' + literal(two_inputs) + ')')[0][0])
            explain_native(sort_options + ['1'],
                           expected_error='ORDER BY has no safe distributed plan: global sort would gather input rows')

        for name, body, buckets in [('range-sort', two_inputs, '2'), ('single-input-sort', one_input, '1')]:
            if not selected(name.replace('-', '_')):
                continue
            cli_wire.write_text(query('SELECT lemo_compile(' + literal(body) + ')')[0][0])
            options = sort_options + [buckets]
            physical = explain_native(options)
            assert_native_explain(physical)
            has_range = any(line.startswith('exchange ') and ' kind 3 buckets ' in line
                            for line in physical.splitlines())
            assert has_range == (name == 'range-sort'), physical
            output = execute_native(root / name, options)
            result = next(shlex.split(line.split('=', 1)[1])[0] for line in output.splitlines()
                          if line.startswith('result='))
            rows = db.execute('SELECT * FROM read_parquet(' + literal(result) + ')').fetchall()
            assert rows == native_ordered_expected(body), (name, rows)

    def check_distributed_topn_candidates():
        cli_wire=root/'native-explain.bound'
        sort_options = ['--native-query', cli_wire, '--partitions']
        amount_inputs = ('SELECT amount FROM (SELECT amount FROM business.native_values UNION ALL '
                         'SELECT amount FROM business.native_values) AS source_rows')
        topn_order = ' ORDER BY amount NULLS LAST LIMIT 4'
        two_input_topn = amount_inputs + topn_order
        single_input_topn = 'SELECT amount FROM business.native_values' + topn_order
        topn_options = sort_options + ['2', '--native-optimizer-rule']
        if selected('topn_gather_rejected_when_disabled'):
            cli_wire.write_text(query('SELECT lemo_compile(' + literal(two_input_topn) + ')')[0][0])
            explain_native(topn_options + ['distributed-topn=off'],
                           expected_error='global TopN would gather input rows into one task')
        for name, body, mode in [('topn-local-candidates', two_input_topn, 'on'),
                                 ('topn-single-source', single_input_topn, 'off')]:
            if not selected(name.replace('-', '_')):
                continue
            cli_wire.write_text(query('SELECT lemo_compile(' + literal(body) + ')')[0][0])
            options = topn_options + [f'distributed-topn={mode}']
            output = execute_native(root / name, options)
            result = next(shlex.split(line.split('=', 1)[1])[0] for line in output.splitlines()
                          if line.startswith('result='))
            rows = db.execute('SELECT * FROM read_parquet(' + literal(result) + ')').fetchall()
            assert rows == native_ordered_expected(body), (name, rows)

    def check_materialized_cte_sort_and_topn():
        cli_wire=root/'native-explain.bound'
        sort_options = ['--native-query', cli_wire, '--partitions']
        topn_options = sort_options + ['2', '--native-optimizer-rule']
        split_cte = ('WITH q AS MATERIALIZED (SELECT id,amount FROM business.window_cte_split) '
                     'SELECT id,amount FROM q ORDER BY amount DESC NULLS LAST,id')
        split_cte_topn = split_cte + ' LIMIT 4'
        # With one target bucket, each occurrence packs its files independently.
        # UNION ALL retains two actual producer partitions across the occurrences.
        two_producer_cte = split_cte.replace('FROM business.window_cte_split)',
                                             'FROM business.window_cte_split UNION ALL '
                                             'SELECT id,amount FROM business.window_cte_split)')
        single_cte_topn = split_cte_topn.replace('window_cte_split', 'items')
        reduced_cte_topn = split_cte_topn.replace('SELECT id,amount FROM business.',
                                                 'SELECT count(*) AS id,count(amount) AS amount FROM business.')
        if selected('materialized_cte_topn_gather_rejected'):
            cli_wire.write_text(query('SELECT lemo_compile(' + literal(split_cte_topn) + ')')[0][0])
            explain_native(topn_options + ['distributed-topn=off'],
                           expected_error='global TopN would gather input rows into one task')
        if selected('materialized_cte_sort_gather_rejected'):
            cli_wire.write_text(query('SELECT lemo_compile(' + literal(two_producer_cte) + ')')[0][0])
            explain_native(sort_options + ['1'],
                           expected_error='global sort would gather input rows into one task')
        cte_oracle = 'read_parquet(' + literal(cte_source_file) + ')'
        for name, body, options in [
            ('cte-topn-local-candidates', split_cte_topn, topn_options + ['distributed-topn=on']),
            ('cte-topn-single-source', single_cte_topn, topn_options + ['distributed-topn=off']),
            ('cte-topn-reduced-source', reduced_cte_topn, topn_options + ['distributed-topn=off']),
            ('cte-packed-sort', split_cte, sort_options + ['1']),
            ('cte-range-sort', two_producer_cte, sort_options + ['2']),
        ]:
            if not selected(name.replace('-', '_')):
                continue
            cli_wire.write_text(query('SELECT lemo_compile(' + literal(body) + ')')[0][0])
            output = execute_native(root / name, options)
            result = next(shlex.split(line.split('=', 1)[1])[0] for line in output.splitlines()
                          if line.startswith('result='))
            rows = db.execute('SELECT * FROM read_parquet(' + literal(result) + ')').fetchall()
            oracle = body.replace('business.window_cte_split', cte_oracle).replace('business.items', cte_oracle)
            assert rows == db.execute(oracle).fetchall(), (name, rows)

    def check_unordered_plan_and_row_contracts():
        cli_wire=root/'native-explain.bound'
        sort_options = ['--native-query', cli_wire, '--partitions']
        amount_inputs = ('SELECT amount FROM (SELECT amount FROM business.native_values UNION ALL '
                         'SELECT amount FROM business.native_values) AS source_rows')
        split_cte = ('WITH q AS MATERIALIZED (SELECT id,amount FROM business.window_cte_split) '
                     'SELECT id,amount FROM q ORDER BY amount DESC NULLS LAST,id')
        for case_id, body in (
            ('unordered_limit_offset_overflow', amount_inputs),
            ('materialized_cte_limit_offset_overflow', split_cte),
        ):
            if not selected(case_id):
                continue
            cli_wire.write_text(query('SELECT lemo_compile(' +
                                      literal(body + ' LIMIT 9223372036854775807 OFFSET 1') + ')')[0][0])
            explain_native(sort_options + ['2'], expected_error='LIMIT + OFFSET exceeds INT64_MAX')
        if selected('limit_offset_sum_equals_bigint_max'):
            # Both values are valid BIGINTs and their sum is exactly INT64_MAX.
            assert len(query(amount_inputs + ' LIMIT 9223372036854775806 OFFSET 1')) == 11
        if selected('offset_exceeds_rows'):
            assert query(amount_inputs + ' OFFSET 100') == []

    def check_sort_nulls_and_positional_keys():
        cli_wire=root/'native-explain.bound'
        order_cases = (
            ('nulls_first_and_last', 'SELECT o.user_id,o.amount FROM business.native_values o ORDER BY o.user_id ASC NULLS LAST,o.amount DESC NULLS FIRST'),
            ('hidden_order_keys', 'SELECT o.amount FROM business.native_values o ORDER BY o.user_id DESC NULLS FIRST,o.amount ASC NULLS LAST LIMIT 4 OFFSET 1'),
            ('descending_source_slice', 'SELECT o.user_id,o.amount FROM business.orders o ORDER BY o.user_id DESC LIMIT 7 OFFSET 3'),
            ('positional_order', sql+' ORDER BY 1 DESC LIMIT 5 OFFSET 2'),
            ('grouped_alias_order', 'SELECT o.user_id,count(*) AS n FROM business.native_values o GROUP BY o.user_id ORDER BY n DESC,o.user_id NULLS LAST LIMIT 3 OFFSET 1'),
            ('grouped_hidden_order', 'SELECT count(*) FROM business.native_values o GROUP BY o.user_id ORDER BY o.user_id NULLS FIRST LIMIT 4'),
            ('zero_limit', 'SELECT o.user_id FROM business.native_values o ORDER BY o.user_id NULLS LAST LIMIT 0'),
            ('large_offset', 'SELECT o.user_id FROM business.native_values o ORDER BY o.user_id NULLS LAST LIMIT 3 OFFSET 10000'),
            ('empty_source', 'SELECT o.user_id FROM business.native_empty o ORDER BY o.user_id LIMIT 3'),
            ('null_bounds', 'SELECT o.user_id FROM business.native_values o ORDER BY o.user_id NULLS LAST LIMIT NULL OFFSET NULL'),
        )
        for case_id, body in order_cases:
            if not selected(case_id):
                continue
            actual=query(body)
            assert [tuple(None if value is None else Decimal(value) for value in row) for row in actual]==native_ordered_expected(body),(body,actual)
        if selected('unordered_limit_with_offset'):
            assert len(query('SELECT user_id FROM business.native_values LIMIT 3 OFFSET 2'))==3
        if selected('unordered_offset_only'):
            assert len(query('SELECT user_id FROM business.native_values OFFSET 4'))==2
        if selected('descending_source_slice'):
            body = order_cases[2][1]
            order_wire=query('SELECT lemo_compile('+literal(body)+')')[0][0]
            order_shape=assert_composition(order_wire)
            assert any(line.startswith('orders ') and int(line.split()[1])>0 for line in order_shape) and any(line.startswith('slice 1 ') for line in order_shape),order_shape
            distributed_explain(body)
            cli_wire.write_text(order_wire)
            order_cli=explain_native(['--native-query',cli_wire,'--shared-table','orders='+str(file),'--partitions','5'])
            assert_native_explain(order_cli)
        if selected('positional_order'):
            distributed_explain(order_cases[3][1])
        if selected('grouped_alias_order'):
            distributed_explain(order_cases[4][1])

    def check_prepared_limit_and_offset():
        if selected('prepared_limits_and_recovery'):
            parameter_order='SELECT o.user_id FROM business.orders o ORDER BY o.user_id DESC LIMIT $1 OFFSET $2'
            query('SET plan_cache_mode=force_generic_plan; PREPARE native_order(bigint,bigint) AS '+parameter_order)
            for limit,offset in [(3,2),(0,0),(None,998),(2,None),(3,10000)]:
                args_text=','.join('NULL' if value is None else str(value) for value in [limit,offset])
                actual=query('EXECUTE native_order('+args_text+')')
                assert [tuple(Decimal(value) for value in row) for row in actual]==native_ordered_expected(parameter_order,[limit,offset]),(limit,offset,actual)
            failed('EXECUTE native_order(-1,0)','2201W')
            failed('EXECUTE native_order(1,-1)','2201X')
            assert query('EXECUTE native_order(2,1)')==[['998'],['997']]
            distributed_explain('EXECUTE native_order(2,1)')
            query('SET plan_cache_mode=auto')
        if selected('prepared_constant_sort_key'):
            query('SET plan_cache_mode=force_generic_plan')
            query('PREPARE native_order_constant(bigint) AS SELECT user_id FROM business.orders ORDER BY $1,user_id DESC LIMIT 2')
            for argument in ['0','1','NULL']:
                assert query('EXECUTE native_order_constant('+argument+')')==[['999'],['998']]
            query('SET plan_cache_mode=auto')
        if selected('fetch_first_with_ties'):
            assert query('SELECT user_id FROM business.orders ORDER BY user_id FETCH FIRST 1 ROW WITH TIES')==[['0']]

    checks = {
        'sort_distribution_safety': check_sort_distribution_safety,
        'distributed_topn_candidates': check_distributed_topn_candidates,
        'materialized_cte_sort_and_topn': check_materialized_cte_sort_and_topn,
        'unordered_plan_and_row_contracts': check_unordered_plan_and_row_contracts,
        'sort_nulls_and_positional_keys': check_sort_nulls_and_positional_keys,
        'prepared_limit_and_offset': check_prepared_limit_and_offset,
    }
    if subcase in checks:
        active_group = subcase
        checks[subcase]()
        return
    for check in checks.values():
        check()
    if subcase is not None and not matched:
        raise ValueError(f'unknown native-query-ordering subcase: {subcase}')
