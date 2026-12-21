"""Native PG window values scenarios, independent of other scenario sessions."""
import shlex
import struct
import json
import duckdb
from pg_native_query_checks import assert_complete_global_window, assert_global_ntile_phases
from test_pg_custom_scan import packet

def run_window_values(*, assert_composition, client, db, distributed_explain, execute_native, explain_native, literal, native_advanced_check, native_files, query, root, window_source_file, observed_native_plan, subcase=None):
    active_group = None
    matched = False

    def selected(case_id):
        nonlocal matched
        if subcase is None or subcase == case_id or subcase == active_group:
            matched = True
            return True
        return False

    def check_bounded_window_frame_exclusion():
        for unit in ('ROWS', 'GROUPS'):
            for function in ('LEAD', 'LAG'):
                for start, end in [('2', '9223372036854775807'), ('COALESCE(2::bigint,0)', '3::bigint')]:
                    body=('SELECT '+function+'(amount) OVER (ORDER BY user_id '+unit+
                          ' BETWEEN '+start+' PRECEDING AND '+end+' FOLLOWING) FROM business.native_values')
                    assert_composition(query('SELECT lemo_compile('+literal(body)+')')[0][0])

    def check_global_window_input_safety():
        single_source = 'SELECT user_id,amount,0 AS branch FROM business.native_values'
        two_sources = single_source + ' UNION ALL SELECT user_id,amount,1 AS branch FROM business.native_values'
        constant_branch = ' UNION ALL SELECT 42::BIGINT,0::BIGINT,2'
        empty_branch = ' UNION ALL SELECT user_id,amount,2 AS branch FROM business.native_empty'
        def global_window(argument, source, extra=''):
            return ('SELECT branch,user_id,amount,ntile(' + argument + ') OVER '
                    '(ORDER BY branch,user_id NULLS LAST,amount NULLS LAST) AS n' + extra +
                    ' FROM (' + source + ') s')

        dynamic = 'CAST(COALESCE(abs(user_id),1) AS INTEGER)'
        late_invalid = 'CASE WHEN branch=1 AND amount=9999 THEN 0 ELSE 2 END'
        large_input = two_sources.replace('native_values', 'native_hot')
        stacked_window = ',rank() OVER (ORDER BY amount,branch) AS r'
        for body in (global_window(dynamic, two_sources), global_window(late_invalid, large_input),
                     global_window(dynamic, two_sources + constant_branch)):
            _, errors, _, _ = client.query('EXPLAIN (FORMAT JSON) ' + body + ' LIMIT 1')
            assert any('finite consumption would gather input rows' in error['M'] for error in errors), (body, errors)
        assert query(global_window(late_invalid, large_input) + ' LIMIT 0') == []
        _, errors, _, _ = client.query(global_window(late_invalid, large_input))
        assert any('Argument for ntile must be greater than zero' in error['M'] for error in errors), errors

        # A window ORDER BY establishes window coordinates. The LIMIT without an
        # outer ORDER BY may select any result row, so compare it to the full bag.
        # The second window's blocking sort consumes all rows of the first.
        for body in (global_window(dynamic, single_source), global_window(dynamic, single_source + constant_branch),
                     global_window(dynamic, single_source + empty_branch), global_window('2', two_sources),
                     global_window(dynamic, two_sources, stacked_window)):
            actual = query(body + ' LIMIT 1')
            oracle = body
            for table in ('native_values', 'native_empty'):
                oracle = oracle.replace('business.' + table, 'read_parquet(' + literal(native_files[table]) + ')')
            expected = [[None if value is None else str(value) for value in row] for row in db.execute(oracle).fetchall()]
            assert len(actual) == 1 and actual[0] in expected, (actual, expected)
        constant = global_window('2', two_sources) + ' LIMIT 1'
        pending_plan = distributed_explain(constant, pending_range=True)
        (root / 'constant-ntile-sampled-explain.txt').write_text(pending_plan)
        constant_wire = root / 'constant-ntile.bound'
        constant_wire.write_text(query('SELECT lemo_compile(' + literal(constant) + ')')[0][0])
        constant_options = ['--native-query', constant_wire, '--query_partitions', '2', '--aqe', 'off']
        constant_output = execute_native(root / 'constant-ntile-execution', constant_options)
        constant_plan = observed_native_plan(constant_options, constant_output)
        (root / 'constant-ntile-observed-plan.txt').write_text(constant_plan)
        assert_global_ntile_phases(constant_plan, buckets=2)
        constant_result = next(shlex.split(line.split('=',1)[1])[0] for line in constant_output.splitlines()
                               if line.startswith('result='))
        constant_rows = db.execute('SELECT * FROM read_parquet(' + literal(constant_result) + ')').fetchall()
        constant_oracle = constant.removesuffix(' LIMIT 1').replace(
            'business.native_values', 'read_parquet(' + literal(native_files['native_values']) + ')')
        assert len(constant_rows) == 1 and constant_rows[0] in db.execute(constant_oracle).fetchall(), constant_rows
        repeated_source = single_source + ' UNION ALL ' + single_source
        repeated_tiles = global_window('3', repeated_source)
        repeated_oracle = repeated_tiles.replace(
            'business.native_values', 'read_parquet(' + literal(native_files['native_values']) + ')')
        expected_tiles = [[None if value is None else str(value) for value in row]
                          for row in db.execute(repeated_oracle).fetchall()]
        actual_tiles = query(repeated_tiles)
        assert sorted(actual_tiles, key=repr) == sorted(expected_tiles, key=repr), (actual_tiles, expected_tiles)

    def check_global_window_native_plan():
        single_source = 'SELECT user_id,amount,0 AS branch FROM business.native_values'
        two_sources = single_source + ' UNION ALL SELECT user_id,amount,1 AS branch FROM business.native_values'
        constant_branch = ' UNION ALL SELECT 42::BIGINT,0::BIGINT,2'
        empty_branch = ' UNION ALL SELECT user_id,amount,2 AS branch FROM business.native_empty'
        def global_window(argument, source, extra=''):
            return ('SELECT branch,user_id,amount,ntile(' + argument + ') OVER '
                    '(ORDER BY branch,user_id NULLS LAST,amount NULLS LAST) AS n' + extra +
                    ' FROM (' + source + ') s')

        dynamic = 'CAST(COALESCE(abs(user_id),1) AS INTEGER)'
        late_invalid = 'CASE WHEN branch=1 AND amount=9999 THEN 0 ELSE 2 END'
        large_input = two_sources.replace('native_values', 'native_hot')
        stacked_window = ',rank() OVER (ORDER BY amount,branch) AS r'
        full_window = global_window(dynamic, two_sources)
        wire = root / 'complete-global-window.bound'
        wire.write_text(query('SELECT lemo_compile(' + literal(full_window) + ')')[0][0])
        options = ['--native-query', wire, '--aqe', 'off', '--query_partitions']
        for label, body, buckets in [('global-window-two-inputs-one-bucket', full_window, '1'),
                                     ('global-window-two-inputs-two-buckets', full_window, '2'),
                                     ('global-window-single', global_window(dynamic, single_source), '1')]:
            wire.write_text(query('SELECT lemo_compile(' + literal(body) + ')')[0][0])
            plan = explain_native(options + [buckets])
            (root / (label + '-plan.txt')).write_text(plan)
            assert_complete_global_window(plan, require_gather=body == full_window)
            assert not any(line.startswith('exchange ') and ' kind 3 ' in line for line in plan.splitlines()), (label, plan)
            output = execute_native(root / label, options + [buckets])
            result = next(shlex.split(line.split('=', 1)[1])[0] for line in output.splitlines()
                          if line.startswith('result='))
            actual = db.execute('SELECT * FROM read_parquet(' + literal(result) + ')').fetchall()
            oracle = body.replace('business.native_values', 'read_parquet(' + literal(native_files['native_values']) + ')')
            expected = db.execute(oracle).fetchall()
            assert sorted(actual, key=repr) == sorted(expected, key=repr), (label, actual, expected)

    def check_materialized_cte_windows():
        wire = root / 'complete-global-window.bound'
        options = ['--native-query', wire, '--aqe', 'off', '--query_partitions']
        cte_window = ('SELECT user_id,amount,ntile(CAST(COALESCE(abs(user_id),1)+1 AS INTEGER)) '
                      'OVER (ORDER BY user_id,amount) AS n FROM ')
        split_rows = 'SELECT id::BIGINT AS user_id,amount FROM business.window_cte_split'
        single_rows = split_rows.replace('window_cte_split', 'items')
        counts = 'SELECT count(*) AS user_id,count(amount) AS amount FROM business.window_cte_split'
        from_cte = 'WITH r AS MATERIALIZED ({}) '
        window_cte = 'w AS MATERIALIZED (' + cte_window
        closed_split = 'WITH ' + window_cte + '(' + split_rows + ') s) SELECT * FROM w'
        shared_split = from_cte.format(split_rows) + cte_window + 'r'
        closed_single = 'WITH ' + window_cte + '(' + single_rows + ') s) SELECT * FROM w'
        shared_reduced = from_cte.format(counts).rstrip() + ', ' + window_cte + 'r) SELECT * FROM w'
        shared_twice = (from_cte.format(single_rows).rstrip() + ', ' + window_cte +
                        '(SELECT * FROM r UNION ALL SELECT * FROM r) s) SELECT * FROM w')
        cte_options = options + ['2']
        for body in (closed_split, shared_split):
            wire.write_text(query('SELECT lemo_compile(' + literal(body + ' LIMIT 1') + ')')[0][0])
            explain_native(cte_options, expected_error='finite consumption would gather input rows')
        for label, body in [('closed-window-cte-single', closed_single), ('closed-window-cte-reduced', shared_reduced),
                            ('closed-window-cte-shared-twice', shared_twice)]:
            wire.write_text(query('SELECT lemo_compile(' + literal(body + ' LIMIT 1') + ')')[0][0])
            plan = explain_native(cte_options)
            (root / (label + '-plan.txt')).write_text(plan)
            output = execute_native(root / label, cte_options)
            result = next(shlex.split(line.split('=', 1)[1])[0] for line in output.splitlines()
                          if line.startswith('result='))
            actual = db.execute('SELECT * FROM read_parquet(' + literal(result) + ')').fetchall()
            source = 'read_parquet(' + literal(window_source_file) + ')'
            oracle = body.replace('business.window_cte_split', source).replace('business.items', source)
            expected = db.execute(oracle).fetchall()
            assert len(actual) == 1 and actual[0] in expected, (label, actual, expected)

    def check_finite_shared_filter_demand():
        query('RESET lemo.query_partitions')
        scan = 'SELECT user_id,amount FROM business.native_values'
        union_probe = f'({scan} UNION ALL {scan})'
        single_probe = 'business.native_values'
        hash_input = 'business.native_values a FULL JOIN business.native_values b ON a.user_id = b.user_id'
        left_join = '{probe} a LEFT JOIN business.native_values b ON a.user_id {op} b.user_id'

        joined_amount = 'COALESCE(a.amount,0) + COALESCE(b.amount,0)'
        filter_query = 'SELECT a.user_id,b.amount FROM {} WHERE {}'
        filter_predicate = f'CAST(100.0 / ({joined_amount} - 7) AS INTEGER) > 0'
        def shared_filter(body, limit=1):
            return (f'WITH x AS MATERIALIZED ({body}) '
                    f'(SELECT 0 AS reader,user_id,amount FROM x LIMIT {limit}) UNION ALL '
                    f'(SELECT 1 AS reader,user_id,amount FROM x LIMIT {limit})')

        finite_shared = shared_filter(filter_query.format(hash_input, filter_predicate))
        def nested_filter(predicate, source=None):
            body = source or f'SELECT a.user_id,{joined_amount} AS amount FROM {hash_input}'
            branch = f'SELECT user_id,amount FROM y WHERE {predicate}'
            return shared_filter(f'WITH y AS MATERIALIZED ({body}) {branch} UNION ALL {branch}')

        nested_finite = nested_filter('CAST(100.0 / (amount - 7) AS INTEGER) > 0')
        union_body = (filter_query.format(hash_input, filter_predicate) + ' UNION ALL ' +
                      filter_query.format(hash_input, filter_predicate))
        finite_union = shared_filter(union_body)
        extra_join = f' UNION ALL SELECT 2 AS reader,a.user_id,b.amount FROM {hash_input}'
        finite_multi = finite_shared + extra_join
        finite_cases = [('nested', nested_finite), ('union', finite_union),
                        ('multiple-readers', finite_multi), ('shared', finite_shared)]
        finite_outcomes = []
        for label, body in finite_cases:
            plan_rows, errors, _, _ = client.query('EXPLAIN (FORMAT JSON) ' + body)
            if plan_rows:
                plan = json.loads(plan_rows[0][0])[0]['Distributed Plan']
                (root / f'{label}-finite-filter-plan.txt').write_text(plan)
            finite_outcomes.append((label, body, errors))
        (root / 'finite-filter-outcomes.json').write_text(json.dumps(finite_outcomes, indent=2))
        for label, body, errors in finite_outcomes:
            assert any('finite filter would gather input rows into one task' in error['M']
                       for error in errors), (label, body, errors)
        # A complete reader keeps the producer's complete demand.
        distributed_explain(finite_shared.replace(' LIMIT 1', '', 1))
        distributed_explain(finite_multi.replace(' LIMIT 1', '', 1))
        distributed_explain(finite_union.replace(' LIMIT 1', '', 1))
        reduced_body = (f'SELECT user_id,amount FROM (SELECT COUNT(a.amount) AS user_id,'
                        f'COUNT(b.amount) AS amount FROM {hash_input}) r '
                        'WHERE CAST(100.0 / (user_id + amount - 7) AS INTEGER) > 0')
        # The extra raw JOIN port belongs to the continuation, not this reduced filter input.
        reduced_multi = shared_filter(reduced_body) + extra_join
        distributed_explain(reduced_multi)
        native_advanced_check(reduced_multi)
        reduced_union = shared_filter(reduced_body + ' UNION ALL ' + reduced_body)
        distributed_explain(reduced_union)
        native_advanced_check(reduced_union)
        nested_reduced = nested_filter(
            'CAST(100.0 / (amount + 1) AS INTEGER) > 0',
            f'SELECT COUNT(a.amount) AS user_id,COUNT(b.amount) AS amount FROM {hash_input}')
        distributed_explain(nested_reduced)
        native_advanced_check(nested_reduced)
        # Either UNION ALL branch may carry the raw input.
        raw_body = filter_query.format(hash_input, filter_predicate)
        for body in (raw_body + ' UNION ALL ' + reduced_body,
                     reduced_body + ' UNION ALL ' + raw_body):
            _, errors, _, _ = client.query('EXPLAIN (FORMAT JSON) ' + shared_filter(body))
            assert any('finite filter would gather input rows into one task' in error['M']
                       for error in errors), (body, errors)

        for source in (hash_input, left_join.format(probe=union_probe, op='='),
                       left_join.format(probe=union_probe, op='<')):
            finite = filter_query.format(source, filter_predicate) + ' LIMIT 1'
            _, errors, _, _ = client.query('EXPLAIN (FORMAT JSON) ' + finite)
            assert any('finite filter would gather input rows into one task' in error['M']
                       for error in errors), (finite, errors)

    def check_fallible_window_offsets():
        query('RESET lemo.query_partitions')
        scan = 'SELECT user_id,amount FROM business.native_values'
        union_probe = f'({scan} UNION ALL {scan})'
        single_probe = 'business.native_values'
        hash_input = 'business.native_values a FULL JOIN business.native_values b ON a.user_id = b.user_id'
        left_join = '{probe} a LEFT JOIN business.native_values b ON a.user_id {op} b.user_id'

        joined_amount = 'COALESCE(a.amount,0) + COALESCE(b.amount,0)'
        def join_window(source, offset):
            return (f'SELECT a.user_id, LAG(a.amount, {offset}, -1) '
                    'OVER (ORDER BY a.user_id, b.user_id, a.amount, b.amount) AS prev FROM ' + source)

        # A potentially failing cast in the offset retains the complete window.
        # FULL JOIN uses Hash; the LEFT JOINs stream the actual Probe partitions.
        fallible_offset = 'CAST(100.0 / (b.amount - 7) AS INTEGER)'
        for source in (hash_input, left_join.format(probe=union_probe, op='='),
                       left_join.format(probe=union_probe, op='<')):
            body = join_window(source, fallible_offset)
            _, errors, _, _ = client.query('EXPLAIN (FORMAT JSON) ' + body)
            assert any('complete window would gather input rows into one task' in error['M']
                       for error in errors), (body, errors)
            _, errors, _, _ = client.query('EXPLAIN (FORMAT JSON) ' + body + ' LIMIT 1')
            assert any('finite consumption would gather input rows into one task' in error['M']
                       for error in errors), (body, errors)

        for op in ('=', '<'):
            body = join_window(left_join.format(probe=single_probe, op=op), fallible_offset)
            distributed_explain(body)
            native_advanced_check(body)
            finite = body + ' LIMIT 1'
            distributed_explain(finite)
            actual = query(finite)
            oracle = body.replace('business.native_values', 'read_parquet(' + literal(native_files['native_values']) + ')')
            expected = [[None if value is None else str(value) for value in row] for row in db.execute(oracle).fetchall()]
            assert len(actual) == 1 and actual[0] in expected, (finite, actual, expected)

    def check_global_window_join_plan():
        query('RESET lemo.query_partitions')
        hash_input = 'business.native_values a FULL JOIN business.native_values b ON a.user_id = b.user_id'
        decomposed = ('SELECT a.user_id, ROW_NUMBER() '
                      'OVER (ORDER BY a.user_id, b.user_id, a.amount, b.amount) FROM ' + hash_input)
        plan = distributed_explain(decomposed)
        assert_complete_global_window(plan, require_gather=True)
        (root / 'global-window-full-join-plan.txt').write_text(plan)
        native_advanced_check(decomposed)
        native_advanced_check('SELECT a.user_id, COUNT(*) OVER () FROM ' + hash_input)

    def check_navigation_over_join():
        query('RESET lemo.query_partitions')
        hash_input = 'business.native_values a FULL JOIN business.native_values b ON a.user_id = b.user_id'
        def join_window(source, offset):
            return (f'SELECT a.user_id, LAG(a.amount, {offset}, -1) '
                    'OVER (ORDER BY a.user_id, b.user_id, a.amount, b.amount) AS prev FROM ' + source)
        order_keys = 'a.user_id, b.user_id, a.amount, b.amount'
        order = f'OVER (ORDER BY {order_keys})'
        fields = 'a.user_id,b.user_id,a.amount,b.amount'
        native_advanced_check(join_window(hash_input, '1'))
        navigation = (f'SELECT {fields}, LAG(a.amount, 0, -1) {order}, '
                      f'LAG(a.amount, 1, -1) {order}, LEAD(a.amount, 1, -1) {order} '
                      'FROM ' + hash_input)
        navigation_plan = distributed_explain(navigation)
        assert_complete_global_window(navigation_plan, require_gather=True)
        (root / 'global-navigation-full-join-plan.txt').write_text(navigation_plan)
        native_advanced_check(navigation)

    def check_bounded_and_cumulative_join_frames():
        query('RESET lemo.query_partitions')
        hash_input = 'business.native_values a FULL JOIN business.native_values b ON a.user_id = b.user_id'
        order_keys = 'a.user_id, b.user_id, a.amount, b.amount'
        order = f'OVER (ORDER BY {order_keys})'
        fields = 'a.user_id,b.user_id,a.amount,b.amount'
        bounded_order = f'OVER (ORDER BY {order_keys} ROWS BETWEEN CURRENT ROW AND CURRENT ROW)'
        bounded = (f'SELECT {fields}, COUNT(a.amount) {bounded_order}, '
                   f'COUNT(b.amount) {bounded_order} FROM ' + hash_input)
        bounded_plan = distributed_explain(bounded)
        assert_complete_global_window(bounded_plan, require_gather=True)
        (root / 'global-bounded-full-join-plan.txt').write_text(bounded_plan)
        native_advanced_check(bounded)

        cumulative_order = f'OVER (ORDER BY {order_keys} ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)'
        cumulative = (f'SELECT {fields}, COUNT(a.amount) {cumulative_order}, '
                      f'COUNT(b.amount) {cumulative_order} FROM ' + hash_input)
        cumulative_plan = distributed_explain(cumulative)
        assert_complete_global_window(cumulative_plan, require_gather=True)
        (root / 'global-cumulative-full-join-plan.txt').write_text(cumulative_plan)
        native_advanced_check(cumulative)

    def check_range_overflow_uses_public_order_key():
        query('RESET lemo.query_partitions')
        hash_input = 'business.native_values a FULL JOIN business.native_values b ON a.user_id = b.user_id'
        fields = 'a.user_id,b.user_id,a.amount,b.amount'
        edge_join = hash_input.replace('business.native_values b', 'business.native_window_range_edge b')

        def range_frame(sort_key):
            return (f'SELECT {fields}, COUNT(*) OVER (ORDER BY {sort_key} '
                    'RANGE BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING) FROM ' + edge_join)

        safe_range = range_frame('a.amount')
        overflow_range = range_frame('b.amount')
        for label, body in [('safe', safe_range), ('overflow', overflow_range)]:
            plan = distributed_explain(body)
            assert_complete_global_window(plan, require_gather=True)
            (root / f'global-range-frame-{label}-plan.txt').write_text(plan)

        overflow_message = 'Overflow in subtraction of INT64 (-9223372036854775808 - 1)'
        oracle = overflow_range
        for table in ('native_values', 'native_window_range_edge'):
            oracle = oracle.replace('business.' + table, 'read_parquet(' + literal(native_files[table]) + ')')
        try:
            db.execute(oracle).fetchall()
        except duckdb.OutOfRangeException as error:
            assert overflow_message in str(error), error
        else:
            raise AssertionError('DuckDB accepted an overflowing RANGE boundary')
        rows, errors, _, _ = client.query(overflow_range)
        assert not rows and any(overflow_message in error['M'] for error in errors), (rows, errors)
        native_advanced_check(safe_range)

    def check_single_partition_shared_filter_execution():
        partitions = initial_partitions
        scan = 'SELECT user_id,amount FROM business.native_values'
        union_probe = f'({scan} UNION ALL {scan})'
        single_probe = 'business.native_values'
        hash_input = 'business.native_values a FULL JOIN business.native_values b ON a.user_id = b.user_id'
        left_join = '{probe} a LEFT JOIN business.native_values b ON a.user_id {op} b.user_id'

        joined_amount = 'COALESCE(a.amount,0) + COALESCE(b.amount,0)'
        filter_query = 'SELECT a.user_id,b.amount FROM {} WHERE {}'
        filter_predicate = f'CAST(100.0 / ({joined_amount} - 7) AS INTEGER) > 0'
        def shared_filter(body, limit=1):
            return (f'WITH x AS MATERIALIZED ({body}) '
                    f'(SELECT 0 AS reader,user_id,amount FROM x LIMIT {limit}) UNION ALL '
                    f'(SELECT 1 AS reader,user_id,amount FROM x LIMIT {limit})')

        finite_shared = shared_filter(filter_query.format(hash_input, filter_predicate))
        def nested_filter(predicate, source=None):
            body = source or f'SELECT a.user_id,{joined_amount} AS amount FROM {hash_input}'
            branch = f'SELECT user_id,amount FROM y WHERE {predicate}'
            return shared_filter(f'WITH y AS MATERIALIZED ({body}) {branch} UNION ALL {branch}')
        extra_join = f' UNION ALL SELECT 2 AS reader,a.user_id,b.amount FROM {hash_input}'
        def join_window(source, offset):
            return (f'SELECT a.user_id, LAG(a.amount, {offset}, -1) '
                    'OVER (ORDER BY a.user_id, b.user_id, a.amount, b.amount) AS prev FROM ' + source)

        # A potentially failing cast in the offset retains the complete window.
        # FULL JOIN uses Hash; the LEFT JOINs stream the actual Probe partitions.
        fallible_offset = 'CAST(100.0 / (b.amount - 7) AS INTEGER)'
        query('SET lemo.query_partitions=1')
        fallible_filter = filter_query.format(hash_input, filter_predicate)
        (root / 'finite-filter-single-hash-plan.txt').write_text(distributed_explain(fallible_filter + ' LIMIT 1'))
        actual = query(fallible_filter + ' LIMIT 1')
        parquet = 'read_parquet(' + literal(native_files['native_values']) + ')'
        oracle = fallible_filter.replace('business.native_values', parquet)
        expected = [[None if value is None else str(value) for value in row] for row in db.execute(oracle).fetchall()]
        # Without an outer ORDER BY, LIMIT can return any surviving row.
        assert len(actual) == 1 and actual[0] in expected, (fallible_filter, actual, expected)

        overflowing_filter = filter_query.format(
            hash_input, f'CAST(2147483648::BIGINT + ABS({joined_amount}) AS INTEGER) > 0')
        oracle = overflowing_filter.replace('business.native_values', parquet)
        assert query(overflowing_filter + ' LIMIT 0') == db.execute(oracle + ' LIMIT 0').fetchall() == []
        distributed_explain(overflowing_filter + ' LIMIT 1')
        try:
            db.execute(oracle + ' LIMIT 1').fetchall()
        except duckdb.ConversionException as error:
            assert 'out of range' in str(error) and 'INT32' in str(error), error
        else:
            raise AssertionError('DuckDB accepted an overflowing filter cast')
        rows, errors, _, _ = client.query(overflowing_filter + ' LIMIT 1')
        assert not rows and any('out of range' in error['M'] and 'INT32' in error['M']
                                for error in errors), (rows, errors)

        # Select a single matching row so both readers' LIMIT results are deterministic.
        shared_single = shared_filter(filter_query.format(
            hash_input, f'CAST(100.0 / ({joined_amount} - 7) AS INTEGER) = -14'))
        plan = distributed_explain(shared_single)
        (root / 'finite-filter-shared-single-hash-plan.txt').write_text(plan)
        native_advanced_check(shared_single)
        assert sorted(row[0] for row in query(shared_single)) == ['0', '1']
        multi_single = shared_single + extra_join
        (root / 'finite-filter-multi-single-plan.txt').write_text(distributed_explain(multi_single))
        native_advanced_check(multi_single)
        single_body = filter_query.format(
            hash_input, f'CAST(100.0 / ({joined_amount} - 7) AS INTEGER) = -14')
        union_single = shared_filter(single_body + ' UNION ALL ' + single_body)
        (root / 'finite-filter-producer-union-single-plan.txt').write_text(distributed_explain(union_single))
        native_advanced_check(union_single)
        nested_single = nested_filter('CAST(100.0 / (amount - 7) AS INTEGER) = -14')
        (root / 'finite-filter-nested-single-plan.txt').write_text(distributed_explain(nested_single))
        native_advanced_check(nested_single)
        nested_overflow = nested_filter('CAST(2147483648::BIGINT + ABS(amount) AS INTEGER) > 0')
        distributed_explain(nested_overflow)
        try:
            db.execute(nested_overflow.replace('business.native_values', parquet)).fetchall()
        except duckdb.ConversionException as error:
            assert 'out of range' in str(error) and 'INT32' in str(error), error
        else:
            raise AssertionError('DuckDB accepted an overflowing nested CTE filter cast')
        rows, errors, _, _ = client.query(nested_overflow)
        assert not rows and any('out of range' in error['M'] and 'INT32' in error['M']
                                for error in errors), (rows, errors)

        shared_overflow = shared_filter(overflowing_filter)
        oracle = shared_overflow.replace('business.native_values', parquet)
        distributed_explain(shared_overflow)
        try:
            db.execute(oracle).fetchall()
        except duckdb.ConversionException as error:
            assert 'out of range' in str(error) and 'INT32' in str(error), error
        else:
            raise AssertionError('DuckDB accepted an overflowing shared filter cast')
        rows, errors, _, _ = client.query(shared_overflow)
        assert not rows and any('out of range' in error['M'] and 'INT32' in error['M']
                                for error in errors), (rows, errors)
        multi_overflow = shared_overflow + extra_join
        distributed_explain(multi_overflow)
        try:
            db.execute(multi_overflow.replace('business.native_values', parquet)).fetchall()
        except duckdb.ConversionException as error:
            assert 'out of range' in str(error) and 'INT32' in str(error), error
        else:
            raise AssertionError('DuckDB accepted an overflowing multi-input filter cast')
        rows, errors, _, _ = client.query(multi_overflow)
        assert not rows and any('out of range' in error['M'] and 'INT32' in error['M']
                                for error in errors), (rows, errors)
        union_overflow = shared_filter(overflowing_filter + ' UNION ALL ' + overflowing_filter)
        distributed_explain(union_overflow)
        try:
            db.execute(union_overflow.replace('business.native_values', parquet)).fetchall()
        except duckdb.ConversionException as error:
            assert 'out of range' in str(error) and 'INT32' in str(error), error
        else:
            raise AssertionError('DuckDB accepted an overflowing UNION filter cast')
        rows, errors, _, _ = client.query(union_overflow)
        assert not rows and any('out of range' in error['M'] and 'INT32' in error['M']
                                for error in errors), (rows, errors)

        single_hash = join_window(hash_input, fallible_offset)
        (root / 'global-window-single-hash-plan.txt').write_text(distributed_explain(single_hash))
        native_advanced_check(single_hash)
        query('SET lemo.query_partitions=' + partitions)

    def check_window_value_function_results():
        native_values_over='(PARTITION BY user_id ORDER BY amount NULLS FIRST ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING)'
        native_values_frame='(PARTITION BY user_id ORDER BY amount NULLS FIRST ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING)'
        native_values_from=' FROM business.native_values'
        native_values_cases = [
            ('lag_lead_defaults', 'SELECT user_id,amount,lag(amount) OVER '+native_values_over+' AS a,lead(amount,2) OVER '+native_values_over+' AS b,lag(amount,9,99::BIGINT) OVER '+native_values_over+' AS c'+native_values_from),
            ('negative_lag_and_lead', 'SELECT user_id,amount,lag(amount,-1,99::BIGINT) OVER '+native_values_over+' AS a,lead(amount,-2,NULL::BIGINT) OVER '+native_values_over+' AS b'+native_values_from),
            ('bounded_first_last_nth', 'SELECT user_id,amount,first_value(amount) OVER '+native_values_frame+' AS a,last_value(amount) OVER '+native_values_frame+' AS b,nth_value(amount,2) OVER '+native_values_frame+' AS c'+native_values_from),
            ('dynamic_nth', 'SELECT user_id,amount,nth_value(amount,CASE WHEN amount IS NULL THEN NULL ELSE 2 END) OVER '+native_values_over+' AS n'+native_values_from),
            ('dynamic_ntile', 'SELECT user_id,amount,ntile(CASE WHEN amount IS NULL THEN NULL ELSE CAST(amount%3+1 AS INTEGER) END) OVER '+native_values_over+' AS n'+native_values_from),
            ('ntile_more_buckets', 'SELECT user_id,amount,ntile(99) OVER (ORDER BY user_id NULLS LAST,amount NULLS FIRST) AS n'+native_values_from),
            ('exclusion_range_and_groups', 'SELECT user_id,amount,first_value(amount) OVER (ORDER BY user_id NULLS FIRST RANGE BETWEEN CURRENT ROW AND CURRENT ROW EXCLUDE GROUP) AS a,last_value(amount) OVER (ORDER BY user_id NULLS FIRST GROUPS BETWEEN CURRENT ROW AND CURRENT ROW EXCLUDE TIES) AS b'+native_values_from),
            ('empty_lag', 'SELECT user_id,amount,lag(amount,1,99::BIGINT) OVER '+native_values_over+' AS n FROM business.native_empty'),
            ('filtered_count_and_sum', 'SELECT user_id,amount,count(*) FILTER (WHERE amount>10) OVER '+native_values_frame+' AS n,CAST(sum(amount) FILTER (WHERE amount>10) OVER '+native_values_frame+' AS BIGINT) AS total'+native_values_from),
            ('filtered_statistics', 'SELECT user_id,amount,stddev_pop(amount::DOUBLE PRECISION) FILTER (WHERE amount>10) OVER '+native_values_over+' AS spread,covar_pop(amount::DOUBLE PRECISION,user_id::DOUBLE PRECISION) OVER '+native_values_over+' AS paired'+native_values_from),
            ('window_variance_covariance_and_regression', 'SELECT user_id,amount,stddev_samp(amount::DOUBLE PRECISION) OVER '+native_values_over+' AS s,var_pop(amount::DOUBLE PRECISION) OVER '+native_values_over+' AS p,var_samp(amount::DOUBLE PRECISION) OVER '+native_values_over+' AS v,covar_samp(amount::DOUBLE PRECISION,user_id::DOUBLE PRECISION) OVER '+native_values_over+' AS c,corr(amount::DOUBLE PRECISION,user_id::DOUBLE PRECISION) OVER '+native_values_over+' AS r,regr_avgx(amount::DOUBLE PRECISION,user_id::DOUBLE PRECISION) OVER '+native_values_over+' AS mx,regr_avgy(amount::DOUBLE PRECISION,user_id::DOUBLE PRECISION) OVER '+native_values_over+' AS my'+native_values_from),
            ('window_boolean_aggregates', 'SELECT user_id,amount,bool_and(amount>10) FILTER (WHERE user_id>0) OVER '+native_values_over+' AS a,bool_or(amount>10) OVER '+native_values_over+' AS b'+native_values_from),
            ('window_over_materialized_cte', 'WITH q AS MATERIALIZED (SELECT user_id,amount'+native_values_from+') SELECT user_id,lag(amount,1,99::BIGINT) OVER '+native_values_over+' AS n FROM q'),
            ('window_set_difference', 'SELECT user_id,first_value(amount) OVER '+native_values_over+' AS n'+native_values_from+' EXCEPT ALL SELECT user_id,first_value(amount) OVER '+native_values_over+' AS n FROM business.native_empty'),
            ('window_over_join', 'SELECT l.user_id,r.amount,lead(r.amount,1,99::BIGINT) OVER (PARTITION BY l.user_id ORDER BY l.amount,r.amount NULLS FIRST) AS n FROM business.orders l JOIN business.native_values r ON l.user_id=r.user_id WHERE l.user_id<3'),
            ('window_after_rollup', 'SELECT user_id,n,last_value(n) OVER (ORDER BY user_id NULLS LAST,n ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) AS last_n FROM (SELECT user_id,count(*) AS n'+native_values_from+' GROUP BY ROLLUP(user_id)) q'),
        ]
        for case_id, native_values_body in native_values_cases:
            if not selected(case_id):
                continue
            native_advanced_check(native_values_body)
            native_values_wire=query('SELECT lemo_compile('+literal(native_values_body)+')')[0][0]
            assert_composition(native_values_wire)
            # Optimizer-eliminated empty windows need no Task 19 feature.
            distributed_explain(native_values_body)

    def check_prepared_window_value_parameters():
        native_values_over='(PARTITION BY user_id ORDER BY amount NULLS FIRST ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING)'
        native_values_frame='(PARTITION BY user_id ORDER BY amount NULLS FIRST ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING)'
        native_values_from=' FROM business.native_values'
        native_values_parameter='SELECT user_id,amount,lag(amount,$1,$2) OVER '+native_values_over+' AS previous,nth_value(amount,$3) OVER '+native_values_frame+' AS nth,ntile($4) OVER '+native_values_over+' AS bucket,count(*) FILTER (WHERE $5) OVER '+native_values_frame+' AS selected'+native_values_from
        for case_id, native_values_cache in (
            ('prepared_window_values_generic', 'force_generic_plan'),
            ('prepared_window_values_custom', 'force_custom_plan'),
        ):
            if not selected(case_id):
                continue
            native_values_name='native_values_'+native_values_cache
            query('SET plan_cache_mode='+native_values_cache+'; PREPARE '+native_values_name+'(integer,bigint,integer,integer,boolean) AS '+native_values_parameter)
            for native_values_args in [(1,99,1,2,True),(-1,None,2,99,False),(None,7,None,None,None),(0,-7,9,1,True)]:
                native_values_arguments=','.join('NULL' if value is None else 'TRUE' if value is True else 'FALSE' if value is False else str(value) for value in native_values_args)
                native_advanced_check(native_values_parameter,list(native_values_args),query('EXECUTE '+native_values_name+'('+native_values_arguments+')'))
            query('SET plan_cache_mode=auto')

    def check_window_values_portal_description():
        native_values_over='(PARTITION BY user_id ORDER BY amount NULLS FIRST ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING)'
        native_values_frame='(PARTITION BY user_id ORDER BY amount NULLS FIRST ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING)'
        native_values_from=' FROM business.native_values'
        native_values_statement=b'native_window_values_describe'
        native_values_sql='SELECT user_id,ntile(2) OVER '+native_values_over+' AS bucket,lag(amount) OVER '+native_values_over+' AS previous'+native_values_from
        client.socket.sendall(packet(b'P',native_values_statement+b'\0'+native_values_sql.encode()+b'\0'+struct.pack('!H',0))+packet(b'D',b'S'+native_values_statement+b'\0')+packet(b'S'))
        _,native_values_errors,native_values_desc,_=client.read_until(b'Z')
        assert not native_values_errors and native_values_desc,native_values_errors
        native_values_oids=[];native_values_at=2
        for _ in range(struct.unpack_from('!H',native_values_desc)[0]):
            native_values_at=native_values_desc.index(b'\0',native_values_at)+1
            native_values_oids.append(struct.unpack_from('!I',native_values_desc,native_values_at+6)[0]);native_values_at+=18
        assert native_values_oids==[20,23,20],native_values_oids
        for native_values_number in range(2):
            native_values_portal=('native_window_values_'+str(native_values_number)).encode()
            client.socket.sendall(packet(b'B',native_values_portal+b'\0'+native_values_statement+b'\0'+struct.pack('!HHH',0,0,0))+packet(b'D',b'P'+native_values_portal+b'\0')+packet(b'E',native_values_portal+b'\0'+struct.pack('!I',0))+packet(b'S'))
            native_values_rows,native_values_errors,native_values_portal_desc,_=client.read_until(b'Z')
            assert not native_values_errors and native_values_portal_desc==native_values_desc,(native_values_errors,native_values_portal_desc)
            native_advanced_check(native_values_sql,actual=native_values_rows)
            client.socket.sendall(packet(b'C',b'P'+native_values_portal+b'\0')+packet(b'S'));client.read_until(b'Z')

    def check_prepared_window_function_permissions():
        owned_role = owned_statement = function_revoked = False
        try:
            query('CREATE ROLE native_window_reader')
            owned_role = True
            acl_sql='SELECT lag(amount) OVER (PARTITION BY user_id ORDER BY amount NULLS FIRST) FROM business.native_values'
            query('GRANT USAGE ON SCHEMA business TO native_window_reader; GRANT SELECT ON business.native_values TO native_window_reader; SET ROLE native_window_reader; PREPARE native_window_values_acl AS '+acl_sql)
            owned_statement = True
            assert query('EXECUTE native_window_values_acl')
            query('RESET ROLE')
            query('REVOKE EXECUTE ON FUNCTION pg_catalog.lag(anyelement) FROM PUBLIC')
            function_revoked = True
            query('SET ROLE native_window_reader')
            _,native_values_permission,_,_=client.query('EXECUTE native_window_values_acl')
            assert native_values_permission and native_values_permission[0]['C']=='42501',native_values_permission
            query('RESET ROLE; GRANT EXECUTE ON FUNCTION pg_catalog.lag(anyelement) TO PUBLIC')
            function_revoked = False
            query('SET ROLE native_window_reader')
            native_advanced_check(acl_sql, actual=query('EXECUTE native_window_values_acl'))
        finally:
            query('RESET ROLE')
            if function_revoked:
                query('GRANT EXECUTE ON FUNCTION pg_catalog.lag(anyelement) TO PUBLIC')
            if owned_statement:
                query('DEALLOCATE native_window_values_acl')
            if owned_role:
                query('DROP OWNED BY native_window_reader; DROP ROLE native_window_reader')

    initial_partitions = query('SHOW lemo.query_partitions')[0][0]
    checks = {
        'bounded_window_frame_exclusion': check_bounded_window_frame_exclusion,
        'global_window_input_safety': check_global_window_input_safety,
        'global_window_native_plan': check_global_window_native_plan,
        'materialized_cte_windows': check_materialized_cte_windows,
        'finite_shared_filter_demand': check_finite_shared_filter_demand,
        'fallible_window_offsets': check_fallible_window_offsets,
        'global_window_join_plan': check_global_window_join_plan,
        'navigation_over_join': check_navigation_over_join,
        'bounded_and_cumulative_join_frames': check_bounded_and_cumulative_join_frames,
        'range_overflow_uses_public_order_key': check_range_overflow_uses_public_order_key,
        'single_partition_shared_filter_execution': check_single_partition_shared_filter_execution,
        'window_value_function_results': check_window_value_function_results,
        'prepared_window_value_parameters': check_prepared_window_value_parameters,
        'window_values_portal_description': check_window_values_portal_description,
        'prepared_window_function_permissions': check_prepared_window_function_permissions,
    }
    if subcase in checks:
        active_group = subcase
        checks[subcase]()
        return
    if subcase is None:
        for check in checks.values():
            check()
        return
    for check in (check_window_value_function_results, check_prepared_window_value_parameters):
        check()
        if matched:
            return
    raise ValueError(f'unknown native window values subcase: {subcase}')
