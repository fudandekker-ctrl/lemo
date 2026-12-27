"""Native PG join trees scenarios, independent of other scenario sessions."""
import re
import shlex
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
    lineage = r'(?m)^(?:format 99 scope |region_fragment node \d+ format 99$)'
    assert re.search(lineage, reused), reused
    assert not re.search(lineage, repartitioned), repartitioned
    assert hash_exchanges(repartitioned) > hash_exchanges(reused), (reused, repartitioned)
    print('PASS nonempty Inner SMJ chain reuses the same key and repartitions for a different key', flush=True)

    # Both AQE and Exchange reuse are on. Regroup the same joined scans,
    # then join the results on an aggregate instead of the grouping key.
    def branch(key):
        return (f'SELECT a.amount AS k,count({key}) AS n,max(b.amount) AS m FROM business.orders a '
                'JOIN business.native_values b ON a.user_id=b.user_id GROUP BY a.amount')

    for second in ('b.amount', 'a.amount'):
        body = (f'SELECT l.k,l.n,r.n,l.m,r.m FROM ({branch("b.amount")}) l '
                f'JOIN ({branch(second)}) r ON l.n=r.n ORDER BY l.k,r.k')
        expected = native_expected(body)
        actual = query(body)
        assert expected and numeric_bag(actual) == numeric_bag(expected.elements()), (body, actual, expected)
        print(f'PASS adaptive grouped join with count({second}), {len(actual)} rows match DuckDB', flush=True)

    from plan_description import source_stages
    grouped = (
        'WITH g AS (SELECT a.id AS k,b.amount AS part,sum(a.n) AS total '
        'FROM business.native_range_values a,business.native_values b WHERE a.g=b.user_id '
        'GROUP BY a.id,b.amount) '
        'SELECT l.k,l.total,r.total FROM g l,g r '
        'WHERE l.k=r.k AND l.part=10 AND r.part=11')
    # Both keys see amounts 0.125 and 1.500. Swapping readers or using
    # the same slice twice must change the result even at equal row counts.
    asymmetric = (
        'WITH g AS (SELECT b.amount AS k,a.id AS part,sum(a.n) AS total '
        'FROM business.native_range_values a,business.native_values b WHERE a.g=b.user_id '
        'GROUP BY b.amount,a.id) '
        'SELECT l.k,l.total,r.total FROM g l,g r '
        'WHERE l.k=r.k AND l.part=1 AND r.part=2')
    for name, sql, sources in (
            ('decimal_slices', grouped, 2),
            ('asymmetric_slices', asymmetric, 2),
            ('empty_slices', grouped.replace('business.native_values b', 'business.orders b'), 2),
            ('unfiltered_reader', grouped.replace(' AND r.part=11', ''), 3),
            ('order_sensitive', grouped.replace('sum(a.n)', 'sum(a.r)'), 3)):
        expected = native_expected(sql)
        actual = query(sql)
        assert bool(expected) == (name != 'empty_slices'), (name, expected)
        if name == 'asymmetric_slices':
            assert numeric_bag(actual) == numeric_bag([(10, '0.125', '1.500'), (11, '0.125', '1.500')]), actual
        assert numeric_bag(actual) == numeric_bag(expected.elements()), (name, actual, expected)
        plan = distributed_explain(sql)
        assert len(source_stages(plan)) == sources, (name, source_stages(plan), plan)
        print(f'PASS grouped self join {name}, {len(actual)} rows, {sources} source stages', flush=True)

    def check_branches(body):
        from plan_description import input_summaries, stage_sections
        expected = native_expected(body)
        actual = query(body)
        assert expected and numeric_bag(actual) == numeric_bag(expected.elements()), (body, actual, expected)
        plan = distributed_explain(body)
        ports = [row for stage in stage_sections(plan) for row in input_summaries(stage)
                 if row['kind'] == '2']
        left, right = [{(r['exchange'], r['producer_stage_id']) for r in ports if r['port'] == port}
                       for port in ('1', '2')]
        return actual, left, right

    # Keep AQE and exchange reuse enabled together. Each left filter is
    # distinct, while all six consumers require the same fixed right input.
    body = ' UNION ALL '.join(
        f'SELECT {i} AS branch,a.amount,b.user_id,b.amount FROM business.orders a '
        f'JOIN business.native_values b ON a.user_id=b.user_id WHERE a.amount < {i}'
        for i in range(3, 9))
    actual, left, right = check_branches(body)
    assert len(left) == 6 and len(right) == 1 and left.isdisjoint(right), (left, right)
    print(f'PASS six Inner SMJ branches share one fixed right input, {len(actual)} rows match DuckDB', flush=True)

    # The two branches read the same CTE on opposite sides of the join.
    # Only the differently filtered inputs must stay separate.
    body = ('WITH dim AS (SELECT user_id,amount FROM business.native_values) '
            'SELECT a.amount,b.user_id,b.amount FROM business.orders a '
            'JOIN dim b ON a.user_id=b.user_id WHERE a.amount < 2 UNION ALL '
            'SELECT a.amount,b.user_id,b.amount FROM dim b '
            'JOIN business.orders a ON a.user_id=b.user_id WHERE a.amount < 5')
    actual, left, right = check_branches(body)
    assert len(left) == len(right) == 2 and len(left & right) == 1, (left, right)
    print(f'PASS inlined CTE on opposite join sides shares one input, {len(actual)} rows match DuckDB', flush=True)


def run_fixed_probe(*, pruned, native_expected, numeric_bag, query, root, db, literal, execute_native, observed_native_plan):
    # Keep the two small builds under the broadcast threshold and the
    # fact branches above it so they meet at a shuffled join.
    from plan_description import input_summaries, stage_sections

    def probe_branch(price):
        return ('SELECT a.user_id,a.amount,d.amount AS price FROM business.orders a '
                'JOIN business.native_values d ON a.user_id=d.user_id '
                f'WHERE d.amount={price}')
    ids = 'l.user_id' if pruned else 'l.user_id,r.user_id'
    body = (f'SELECT {ids},l.price,r.price FROM ({probe_branch(10)}) l '
            f'JOIN ({probe_branch(11)}) r ON l.amount=r.amount')
    bound = root / 'fixed-probe.bound'
    bound.write_text(query('SELECT lemo_compile(' + literal(body) + ')')[0][0])
    options = ['--native-query', bound, '--query_partitions', '5',
               '--auto-broadcast-threshold-bytes', '1024', '--query-cbo-join-reorder-enabled', 'off']
    output = execute_native(root / 'fixed-probe', options)
    plan = observed_native_plan(options, output)
    (root / 'fixed-probe.plan').write_text(plan)
    result = next(shlex.split(line.split('=', 1)[1])[0] for line in output.splitlines()
                  if line.startswith('result='))
    rows = db.execute('SELECT * FROM read_parquet(' + literal(result) + ')').fetchall()
    expected = [(1, 10, 11)] if pruned else [(1, 1, 10, 11)]
    assert numeric_bag(rows) == numeric_bag(native_expected(body).elements()) == numeric_bag(expected), rows
    sections = {section.split()[0]: section for section in stage_sections(plan)}
    stages = {stage: list(input_summaries(section)) for stage, section in sections.items()}
    reads = [port for ports in stages.values() for port in ports if port['kind'] == '2']
    assert len(reads) == 2 and len({r['exchange'] for r in reads}) == 2, reads
    assert {r['output_port'] for r in reads} == {'0', '1'}, reads
    writer, = {r['producer_stage_id'] for r in reads}
    keys = re.findall(r'(?m)^exchange [0-9]+ output_port [0-9]+ kind 0 .* keys ([0-9]+)$', sections[writer])
    assert sorted(keys) == (['1', '2'] if pruned else ['2', '2']), sections[writer]
    builds = {r['producer_stage_id'] for r in stages[writer] if r['kind'] == '3'}
    assert len(builds) == 2 and all(list(stages).index(b) < list(stages).index(writer) for b in builds), stages
    assert sum(int(r['source_records']) for r in stages[writer]) == 1, stages
    print('PASS two Hash writers use one fixed probe and both distinct broadcast inputs', flush=True)


def run_join_trees(*, assert_composition, distributed_explain, failed, literal, native_expected, native_ordered_expected, numeric_bag, query, subcase=None):
    def check_distributed_join_tree_shapes():
        multi_inner=' FROM business.native_values a JOIN business.orders b ON a.user_id=b.user_id JOIN business.native_values c ON b.user_id=c.user_id'
        multi_right_deep=' FROM business.native_values a JOIN (business.orders b JOIN business.native_values c ON b.user_id=c.user_id) ON a.user_id=b.user_id'
        multi_outer=' FROM (business.native_values a FULL JOIN business.orders b ON a.user_id=b.user_id) LEFT JOIN business.native_values c ON b.user_id=c.user_id'
        multi_right=' FROM business.native_values a RIGHT JOIN (business.orders b LEFT JOIN business.native_values c ON b.user_id=c.user_id AND c.amount>10) ON a.user_id=b.user_id'
        multi_bushy=' FROM (business.native_values a JOIN business.orders b ON a.user_id=b.user_id) JOIN (business.native_values c JOIN business.orders d ON c.user_id=d.user_id) ON b.user_id=c.user_id'
        multi_projection='SELECT a.user_id,a.amount,b.user_id,b.amount,c.user_id,c.amount'
        multi_group='SELECT c.user_id,count(*) AS n,count(a.user_id),CAST(sum(b.amount) AS NUMERIC(38,0)),CAST(avg(c.amount) AS DOUBLE PRECISION)'
        multi_cases = (
            ('inner_left_deep', multi_projection+multi_inner),
            ('inner_right_deep', multi_projection+multi_right_deep),
            ('residual_and_filter', multi_projection+multi_inner+' AND a.amount<c.amount WHERE b.amount>0'),
            ('full_then_left', multi_projection+multi_outer),
            ('right_over_left', multi_projection+multi_right),
            ('right_unmatched', multi_projection+multi_outer+' WHERE c.user_id IS NULL'),
            ('left_unmatched', multi_projection+multi_outer+' WHERE a.user_id IS NULL'),
            ('inner_group_having', multi_group+multi_inner+' GROUP BY c.user_id HAVING count(*)>1'),
            ('outer_group_having', multi_group+multi_outer+' GROUP BY c.user_id HAVING count(*)>0'),
            ('right_group', multi_group+multi_right+' GROUP BY c.user_id'),
            ('empty_inner_input', multi_projection+multi_inner.replace('business.orders b','business.native_empty b')),
            ('empty_full_input', multi_projection+multi_outer.replace('business.orders b','business.native_empty b')),
            ('empty_right_input', multi_projection+multi_right.replace('business.native_values a','business.native_empty a')),
            ('empty_left_aggregate', 'SELECT count(*),count(a.user_id),CAST(sum(b.amount) AS NUMERIC(38,0))'+multi_outer.replace('business.native_values c','business.native_empty c')),
            ('bushy_inner', multi_projection+multi_bushy),
            ('false_outer_join_condition', multi_projection+multi_outer+' AND false'),
            ('grouped_false_outer_join_condition', multi_group+multi_outer+' AND false GROUP BY c.user_id'),
            ('empty_outer_where', multi_projection+multi_outer+' WHERE false'),
        )
        for case_id, body in multi_cases:
            if subcase not in (None, 'distributed_join_tree_shapes', case_id):
                continue
            actual=query(body);expected_multi=native_expected(body)
            assert numeric_bag(actual)==numeric_bag(expected_multi.elements()),(body,actual,expected_multi)
            if case_id in ('inner_left_deep', 'bushy_inner', 'full_then_left'):
                multi_wire=query('SELECT lemo_compile('+literal(body)+')')[0][0]
                assert_composition(multi_wire)
                distributed_explain(body)
        return tuple(case_id for case_id, _ in multi_cases)

    def check_ordered_join_trees():
        multi_inner=' FROM business.native_values a JOIN business.orders b ON a.user_id=b.user_id JOIN business.native_values c ON b.user_id=c.user_id'
        multi_outer=' FROM (business.native_values a FULL JOIN business.orders b ON a.user_id=b.user_id) LEFT JOIN business.native_values c ON b.user_id=c.user_id'
        multi_bushy=' FROM (business.native_values a JOIN business.orders b ON a.user_id=b.user_id) JOIN (business.native_values c JOIN business.orders d ON c.user_id=d.user_id) ON b.user_id=c.user_id'
        multi_projection='SELECT a.user_id,a.amount,b.user_id,b.amount,c.user_id,c.amount'
        multi_group='SELECT c.user_id,count(*) AS n,count(a.user_id),CAST(sum(b.amount) AS NUMERIC(38,0)),CAST(avg(c.amount) AS DOUBLE PRECISION)'
        multi_ordered = (
            ('left_deep_ordered_slice', multi_projection+multi_inner+' ORDER BY a.user_id NULLS LAST,a.amount,b.amount,c.amount LIMIT 5 OFFSET 2'),
            ('grouped_outer_ordered_slice', multi_group+multi_outer+' GROUP BY c.user_id ORDER BY n DESC,c.user_id NULLS LAST LIMIT 4 OFFSET 1'),
            ('bushy_ordered_limit', multi_projection+multi_bushy+' ORDER BY a.user_id,a.amount,b.amount,c.amount LIMIT 5'),
        )
        for case_id, body in multi_ordered:
            if subcase not in (None, 'ordered_join_trees', case_id):
                continue
            actual=query(body)
            assert [tuple(None if value is None else Decimal(value) for value in row) for row in actual]==native_ordered_expected(body),(body,actual)

        return tuple(case_id for case_id, _ in multi_ordered)

    def check_prepared_join_tree_and_permissions():
        selected = None if subcase == 'prepared_join_tree_and_permissions' else subcase
        multi_outer=' FROM (business.native_values a FULL JOIN business.orders b ON a.user_id=b.user_id) LEFT JOIN business.native_values c ON b.user_id=c.user_id'
        multi_projection='SELECT a.user_id,a.amount,b.user_id,b.amount,c.user_id,c.amount'
        multi_parameter=multi_projection+multi_outer+' AND $1 ORDER BY COALESCE(a.user_id,b.user_id,c.user_id) NULLS LAST,a.user_id NULLS FIRST,b.user_id NULLS FIRST,a.amount,b.amount,c.amount LIMIT $2 OFFSET $3'
        query('SET plan_cache_mode=force_generic_plan; PREPARE native_multi(boolean,bigint,bigint) AS '+multi_parameter)
        for case_id, values in (
            ('prepared_join_tree_true_slice', (True, 5, 2)),
            ('prepared_join_tree_false_condition', (False, 7, 0)),
            ('prepared_join_tree_null_condition', (None, 7, 1)),
            ('prepared_join_tree_unbounded_limit', (True, None, 999)),
            ('prepared_join_tree_zero_limit', (True, 0, 0)),
        ):
            if selected not in (None, case_id):
                continue
            args_text=','.join('NULL' if value is None else ('TRUE' if value else 'FALSE') if isinstance(value,bool) else str(value) for value in values)
            actual=query('EXECUTE native_multi('+args_text+')')
            assert [tuple(None if value is None else Decimal(value) for value in row) for row in actual]==native_ordered_expected(multi_parameter,list(values)),(values,actual)
        if selected in (None, 'prepared_join_tree_plan_reuse'):
            multi_cache=distributed_explain('EXECUTE native_multi(TRUE,5,2)')
            assert distributed_explain('EXECUTE native_multi(TRUE,5,2)')==multi_cache
            assert query('EXECUTE native_multi(TRUE,5,2)')
        permission_cases = ('prepared_join_tree_revoke_execute', 'prepared_join_tree_revoke_explain')
        if selected in permission_cases:
            assert query('EXECUTE native_multi(TRUE,5,2)')
        query('SET plan_cache_mode=auto')
        if selected in (None, *permission_cases):
            owned_role = False
            try:
                query('CREATE ROLE lemo_reader LOGIN')
                owned_role = True
                query('GRANT USAGE ON SCHEMA business TO lemo_reader; GRANT SELECT ON business.orders,business.native_values TO lemo_reader; SET ROLE lemo_reader')
                def reader_result():
                    actual=query('EXECUTE native_multi(TRUE,5,2)')
                    assert [tuple(None if value is None else Decimal(value) for value in row) for row in actual]==native_ordered_expected(multi_parameter,[True,5,2]),actual
                reader_result()
                query('RESET ROLE; REVOKE SELECT ON business.orders FROM lemo_reader; SET ROLE lemo_reader')
                if selected in (None, 'prepared_join_tree_revoke_execute'):
                    failed('EXECUTE native_multi(TRUE,5,2)','42501')
                if selected in (None, 'prepared_join_tree_revoke_explain'):
                    failed('EXPLAIN EXECUTE native_multi(TRUE,5,2)','42501')
                query('RESET ROLE; GRANT SELECT ON business.orders TO lemo_reader; SET ROLE lemo_reader')
                reader_result()
            finally:
                query('RESET ROLE; DEALLOCATE native_multi')
                if owned_role:
                    query('DROP OWNED BY lemo_reader; DROP ROLE lemo_reader')

    shape_ids = check_distributed_join_tree_shapes()
    ordered_ids = check_ordered_join_trees()
    if subcase in (
        None, 'prepared_join_tree_and_permissions',
        'prepared_join_tree_true_slice',
        'prepared_join_tree_false_condition',
        'prepared_join_tree_null_condition',
        'prepared_join_tree_unbounded_limit',
        'prepared_join_tree_zero_limit',
        'prepared_join_tree_plan_reuse',
        'prepared_join_tree_revoke_execute',
        'prepared_join_tree_revoke_explain',
    ):
        check_prepared_join_tree_and_permissions()
    elif subcase not in (*shape_ids, *ordered_ids, 'distributed_join_tree_shapes', 'ordered_join_trees'):
        raise ValueError(f'unknown native join tree subcase: {subcase}')
