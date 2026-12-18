"""Native PG grouping sets scenarios."""
import shlex
import struct
import json
import os
import re
from plan_description import input_summaries, stage_sections, task_count
from test_pg_custom_scan import packet

def run_grouping_sets(*, assert_composition, client, db, execute_native, explain_native, literal, native_advanced_check, query, root, observed_native_plan, subcase=None):
    def check_grouping_sets_rollup_cube():
        if os.environ.get('LEMO_AUDIT_ORACLE_MUTATIONS') == '1':
            mutations = [
                ('bigint_unit', 'SELECT 1000000000000::BIGINT', [['1000000000001']], False),
                ('bigint_rounding', 'SELECT 9007199254740993::BIGINT', [['9007199254740992']], False),
                ('decimal_unit', "SELECT '1.000000000000000001'::DECIMAL(38,18)", [['1.000000000000000002']], False),
                ('distinct_to_duplicate', 'SELECT v FROM (VALUES (9007199254740992::BIGINT),(9007199254740993::BIGINT)) t(v)', [['9007199254740992'],['9007199254740992']], False),
                ('unordered_nan_bag', "SELECT v FROM (VALUES (0::DOUBLE),(1::DOUBLE),('NaN'::DOUBLE)) t(v)", [['NaN'],['1'],['0']], True),
            ]
            evidence = []
            for name, body, actual, should_accept in mutations:
                accepted = True
                try:
                    native_advanced_check(body, actual=actual)
                except AssertionError:
                    accepted = False
                evidence.append({'case':name,'sql':body,'injected_actual':actual,
                                 'should_accept':should_accept,'accepted':accepted})
            print('NIGHT_AUDIT_ORACLE_MUTATIONS '+json.dumps(evidence), flush=True)
            assert all(item['accepted']==item['should_accept'] for item in evidence), 'native advanced oracle misclassified injected exact-value/bag mutations'
        native_grouping_from=' FROM business.native_values'
        native_grouping_projection='user_id,GROUPING(user_id) AS mask,count(*) AS n'
        native_grouping_cases = (
            ('rollup_values', 'SELECT '+native_grouping_projection+native_grouping_from+' GROUP BY ROLLUP(user_id)'),
            ('rollup_empty', 'SELECT '+native_grouping_projection+' FROM business.native_empty GROUP BY ROLLUP(user_id)'),
            ('duplicate_grouping_sets', 'SELECT '+native_grouping_projection+native_grouping_from+' GROUP BY GROUPING SETS ((user_id),(user_id),(),())'),
            ('fallible_filtered_sum', "SELECT user_id,GROUPING(user_id) AS mask,count(*) AS n,"
            "CAST(sum(CAST(COALESCE(CAST(amount AS TEXT),'seed') AS BIGINT)) "
            "FILTER (WHERE CAST(COALESCE(CAST(amount AS TEXT),'seed') AS BIGINT)>0) AS BIGINT) AS total "
            "FROM business.native_values WHERE amount IS NOT NULL GROUP BY GROUPING SETS ((user_id),(),())"),
            ('decimal_rollup', 'SELECT user_id,CAST(sum(amount) AS DECIMAL(38,0)) AS total'+native_grouping_from+' GROUP BY ROLLUP(user_id)'),
            ('nested_grouping_sets', 'SELECT user_id,total FROM (SELECT user_id,CAST(sum(amount) AS DECIMAL(38,0)) AS total'+native_grouping_from+' GROUP BY GROUPING SETS ((user_id),(),(user_id))) g'),
            ('rollup_distinct_filter_statistics', 'SELECT user_id,GROUPING(user_id) AS mask,count(DISTINCT amount) FILTER (WHERE amount>10) AS n,CAST(sum(DISTINCT amount) FILTER (WHERE amount>10) AS BIGINT) AS total,stddev_pop(amount::DOUBLE PRECISION) AS spread'+native_grouping_from+' GROUP BY ROLLUP(user_id) HAVING count(*)>0 ORDER BY mask,user_id NULLS LAST LIMIT 3'),
            ('window_over_grouping_sets', 'SELECT * FROM (SELECT user_id,total,rank() OVER (PARTITION BY user_id ORDER BY total DESC) AS rk FROM (SELECT user_id,CAST(sum(amount) AS DECIMAL(38,0)) AS total'+native_grouping_from+' GROUP BY GROUPING SETS ((user_id),(),(user_id))) g) ranked WHERE rk<=2'),
            ('duplicate_grand_totals', 'SELECT count(*) AS n,CAST(sum(amount) AS BIGINT) AS total'+native_grouping_from+' GROUP BY GROUPING SETS ((),())'),
            ('duplicate_empty_grand_totals', 'SELECT count(*) AS n,CAST(sum(amount) AS BIGINT) AS total FROM business.native_empty GROUP BY GROUPING SETS ((),())'),
            ('empty_sets_having', 'SELECT user_id,GROUPING(user_id) AS mask,COUNT(*) FILTER (WHERE user_id IS NULL) AS n '
            'FROM business.native_empty GROUP BY GROUPING SETS ((user_id),(),()) HAVING COUNT(*)=0'),
            ('empty_grouping_tuple', 'SELECT count(*) AS n FROM business.native_empty GROUP BY ()'),
            ('cube_grouping_mask', 'SELECT user_id,amount,GROUPING(user_id,amount) AS forward,GROUPING(amount,user_id) AS reverse,count(*) AS n'+native_grouping_from+' GROUP BY CUBE(user_id,amount)'),
            ('ordinary_grouping', 'SELECT '+native_grouping_projection+native_grouping_from+' GROUP BY user_id'),
            ('single_grouping_set', 'SELECT '+native_grouping_projection+native_grouping_from+' GROUP BY GROUPING SETS ((user_id))'),
            ('materialized_plain_grouping', 'WITH a AS MATERIALIZED (SELECT user_id,count(*) AS n'+native_grouping_from+' GROUP BY user_id) SELECT user_id,n FROM a'),
            ('inline_rollup', 'WITH a AS NOT MATERIALIZED (SELECT '+native_grouping_projection+native_grouping_from+' GROUP BY ROLLUP(user_id)) SELECT user_id,mask,n FROM a'),
            ('materialized_rollup', 'WITH a AS MATERIALIZED (SELECT '+native_grouping_projection+native_grouping_from+' GROUP BY ROLLUP(user_id)) SELECT user_id,mask,n FROM a'),
            ('rollup_except_empty', 'SELECT '+native_grouping_projection+native_grouping_from+' GROUP BY ROLLUP(user_id) EXCEPT ALL SELECT '+native_grouping_projection+' FROM business.native_empty GROUP BY ROLLUP(user_id)'),
            ('row_number_after_rollup', 'SELECT user_id,GROUPING(user_id) AS mask,count(*) AS n,row_number() OVER (ORDER BY GROUPING(user_id),user_id NULLS LAST) AS pos'+native_grouping_from+' GROUP BY ROLLUP(user_id)'),
        )
        for case_id, native_grouping_body in native_grouping_cases:
            if subcase not in (None, 'grouping_sets_rollup_cube', case_id):
                continue
            native_advanced_check(native_grouping_body)
            native_grouping_wire=query('SELECT lemo_compile('+literal(native_grouping_body)+')')[0][0]
            assert_composition(native_grouping_wire)
        return tuple(case_id for case_id, _ in native_grouping_cases)

    grouping_set_occurrences = 1025

    def check_shared_scalar_aggregate_boundaries():
        oversized_sets = ' GROUP BY GROUPING SETS (' + ','.join(['()'] * grouping_set_occurrences) + ')'

        def shared_scalar_aggregates(source, sets):
            # The independent scalar sublink keeps the CTE at its lexical owner
            # under the outer projection in the native PG plan.
            return ('SELECT q.s + 1 AS s, q.t FROM (WITH p AS MATERIALIZED (' + source + ') '
                    'SELECT l.s, r.t FROM (SELECT CAST(SUM(v) AS BIGINT) AS s FROM p) l '
                    'CROSS JOIN (SELECT CAST(SUM(n) AS BIGINT) AS t FROM '
                    '(SELECT COUNT(*) FILTER (WHERE v % 2 = 0) AS n FROM p' + sets +
                    ') counts) r) q UNION ALL SELECT (SELECT 1)::BIGINT, 2::BIGINT')

        scalar_source = 'SELECT amount AS v FROM business.native_values'
        scalar_union = scalar_source + ' UNION ALL ' + scalar_source
        partitions = query('SHOW lemo.query_partitions')[0][0]
        query('RESET lemo.query_partitions')
        body = shared_scalar_aggregates(scalar_union, oversized_sets)
        explanation = query('EXPLAIN (FORMAT JSON) ' + body)[0][0]
        (root / 'multi-shared-scalar-explain.json').write_text(explanation)
        assert json.loads(explanation)[0]['Planning Path'] == 'native', explanation

        def check_shared_result(label, source):
            statement = shared_scalar_aggregates(source, oversized_sets)
            bound = root / (label + '.bound')
            bound.write_text(query('SELECT lemo_compile(' + literal(statement) + ')')[0][0])
            options = ['--native-query', bound, '--partitions', '2']
            output = execute_native(root / label, options)
            plan = observed_native_plan(options, output)
            (root / (label + '-observed-plan.txt')).write_text(plan)
            sections = stage_sections(plan)
            producers = [match[1] for section in sections if task_count(section) > 1
                         and sum(int(row['source_records']) + int(row['empty_records']) for row in input_summaries(section)) >= 2
                         for match in re.finditer(r'(?m)^exchange (\d+) output_port \d+ kind 4 buckets 2\b', section)]
            assert len(producers) == 1, plan
            readers = [section for section in sections if any(row['exchange'] == producers[0] and int(row['shared_reads']) > 0
                                                             for row in input_summaries(section))]
            assert len(readers) == 2 and all(task_count(section) >= 2 for section in readers), plan
            result = next(shlex.split(line.split('=', 1)[1])[0] for line in output.splitlines() if line.startswith('result='))
            rows = db.execute('SELECT * FROM read_parquet(' + literal(result) + ')').fetchall()
            # All 1025 grouping set occurrences are empty, so each contributes the same count.
            reference = ('SELECT CAST(SUM(v) AS BIGINT) + 1, '
                         f'count(*) FILTER (WHERE v % 2 = 0) * {grouping_set_occurrences} '
                         'FROM (' + source + ') p UNION ALL SELECT 1::BIGINT, 2::BIGINT')
            native_advanced_check(reference, actual=[[None if value is None else str(value) for value in row] for row in rows])

        check_shared_result('multi-shared-scalar', scalar_union)
        empty_source = scalar_source.replace('native_values', 'native_empty')
        check_shared_result('empty-shared-scalar', empty_source + ' UNION ALL ' + empty_source)
        single_body = shared_scalar_aggregates(scalar_source, oversized_sets)
        single_explain = query('EXPLAIN (FORMAT JSON) ' + single_body)[0][0]
        (root / 'single-shared-scalar-explain.json').write_text(single_explain)
        # With splittable aggregates, both producers feed local state and the
        # finalizers can gather that state before joining the scalar results.
        state_body = shared_scalar_aggregates(scalar_union, '')
        state_explain = query('EXPLAIN (FORMAT JSON) ' + state_body)[0][0]
        state_rows = query(state_body)
        native_advanced_check(state_body, actual=state_rows)
        (root / 'state-shared-scalar-explain.json').write_text(state_explain)
        print('PASS shared CTE scalar aggregates: partitioned shared input, empty input, single input, DuckDB state result '
              + json.dumps(state_rows), flush=True)
        query('SET lemo.query_partitions=' + partitions)

    def assert_distributed_grouping(plan, key_count=2):
        sections = stage_sections(plan)
        source_stages = [section for section in sections if any(int(row['source_records']) for row in input_summaries(section))]
        assert sum(int(row['source_records']) for section in source_stages for row in input_summaries(section)) >= 2, plan
        source_shuffles = [match[1] for section in source_stages if task_count(section) >= 2
                           for match in re.finditer(r'(?m)^exchange (\d+) output_port \d+ kind 0 buckets (\d+) key_field \d+ keys ([\d,]+)$', section)
                           if int(match[2]) > 1 and len(match[3].split(',')) == key_count]
        assert len(source_shuffles) == 1, plan
        assert all(not re.search(r'(?m)^exchange \d+ output_port \d+ kind 2\b', section) for section in source_stages), plan
        assert any(task_count(section) >= 2 and any(row['exchange'] == source_shuffles[0] and row['kind'] == '2'
                                                  for row in input_summaries(section)) for section in sections), plan

    def check_oversized_grouping_safe_plan():
        oversized_sets = ' GROUP BY GROUPING SETS (' + ','.join(['()'] * grouping_set_occurrences) + ')'
        single_source = 'business.native_values'
        single_input = 'SELECT count(*) FROM ' + single_source
        # Spark Expand carries duplicate set positions even when every set is empty.
        # Use DuckDB to compute the base count and reproduce the SQL multiplicity explicitly.
        def repeated_count_reference(source):
            return (f'SELECT c.n FROM (SELECT count(*) AS n FROM {source}) c '
                    f'CROSS JOIN range({grouping_set_occurrences})')

        native_advanced_check(repeated_count_reference(single_source), actual=query(single_input + oversized_sets))
        multiple_source = ('(SELECT * FROM business.native_values '
                           'UNION ALL SELECT * FROM business.native_values) s')
        multiple_statement = 'SELECT count(*) FROM ' + multiple_source + oversized_sets

        multiple_explain = query('EXPLAIN (FORMAT JSON) ' + multiple_statement)[0][0]
        (root / 'oversized-multiple-inputs-explain.json').write_text(multiple_explain)
        assert_distributed_grouping(json.loads(multiple_explain)[0]['Distributed Plan'])
        native_advanced_check(repeated_count_reference(multiple_source), actual=query(multiple_statement))
        grouping_wire = root / 'oversized_grouping.wire'
        rule_off = ['--native-query', grouping_wire, '--partitions', '5',
                    '--native-optimizer-rule', 'distributed-grouping-sets=off']
        grouping_wire.write_text(query('SELECT lemo_compile('+literal(single_input + oversized_sets)+')')[0][0])
        explain_native(rule_off)
        grouping_wire.write_text(query('SELECT lemo_compile('+literal(multiple_statement)+')')[0][0])
        assert_distributed_grouping(explain_native(rule_off))

    def check_finite_window_upstream_demand():
        oversized_sets = ' GROUP BY GROUPING SETS (' + ','.join(['()'] * grouping_set_occurrences) + ')'
        union_source = ('(SELECT user_id,amount FROM business.native_values UNION ALL '
                        'SELECT user_id,amount FROM business.native_values) s')
        def finite_window(source):
            return ('SELECT count(n) FROM (SELECT ntile(CAST(COALESCE(abs(user_id),1) AS INTEGER)) '
                    'OVER (ORDER BY user_id NULLS LAST,amount NULLS LAST) AS n FROM ' + source +
                    ' LIMIT 11) w' + oversized_sets)

        _, errors, _, _ = client.query('EXPLAIN (FORMAT JSON) ' + finite_window(union_source))
        assert any(error['C'] == '0A000' and 'finite consumption would gather input rows for runtime NTILE' in error['M']
                   for error in errors), errors
        query('EXPLAIN (FORMAT JSON) ' + finite_window('business.native_values'))
        reduced_input = ('(SELECT count(*) AS user_id,count(amount) AS amount FROM ' +
                         union_source + ') a')
        query('EXPLAIN (FORMAT JSON) ' + finite_window(reduced_input))
        native_advanced_check(f'SELECT 1::BIGINT FROM range({grouping_set_occurrences})',
                              actual=query(finite_window(reduced_input)))

    def check_topn_and_grouping_upstream_rules():
        oversized_sets = ' GROUP BY GROUPING SETS (' + ','.join(['()'] * grouping_set_occurrences) + ')'
        grouping_wire = root / 'oversized_grouping.wire'
        union_source = ('(SELECT user_id,amount FROM business.native_values UNION ALL '
                        'SELECT user_id,amount FROM business.native_values) s')
        def grouped_counts(source, sets):
            return f'SELECT count(*) AS n FROM ({source}) g' + sets

        def top_n(source):
            return f'SELECT amount FROM {source} ORDER BY amount NULLS LAST LIMIT 4'

        def check_upstream_result(label, body, options, reference=None):
            output = execute_native(root / label, options)
            result = next(shlex.split(line.split('=', 1)[1])[0] for line in output.splitlines()
                          if line.startswith('result='))
            rows = db.execute('SELECT * FROM read_parquet(' + literal(result) + ')').fetchall()
            native_advanced_check(reference or body, actual=[[str(value) for value in row] for row in rows])

        def assert_topn_before_gather(plan):
            sections = stage_sections(plan)
            source_stages = [section for section in sections if any(int(row['source_records']) for row in input_summaries(section))]
            assert len(source_stages) == 1 and task_count(source_stages[0]) >= 2, plan
            source = source_stages[0]
            assert re.search(r'(?m)^(?:region_topn node \d+|topn) local limit 4 offset 0$', source), plan
            gathers = re.findall(r'(?m)^exchange (\d+) output_port \d+ kind 2 buckets 1\b', source)
            assert len(gathers) == 1 and any(
                re.search(r'(?m)^(?:region_topn node \d+|topn) global limit 4 offset 0$', section) and
                any(row['kind'] == '4' and row['exchange'] == gathers[0] for row in input_summaries(section))
                for section in sections), plan

        top_n_off = ['--native-optimizer-rule', 'distributed-topn=off']
        upstream_options = ['--native-query', grouping_wire, '--partitions', '2']
        for sets, policy in [(oversized_sets, []),
                             (' GROUP BY GROUPING SETS ((),(),())',
                              ['--native-optimizer-rule', 'distributed-grouping-sets=off',
                               '--native-optimizer-rule', 'grouping-sets=off'])]:
            options = upstream_options + policy
            body = grouped_counts(top_n(union_source), sets)
            grouping_wire.write_text(query('SELECT lemo_compile(' + literal(body) + ')')[0][0])
            # Spark chooses the bounded physical candidate independently of the
            # DuckDB optimizer flags. Every Gather here must read those candidates.
            assert_topn_before_gather(explain_native(options + top_n_off))
            assert_topn_before_gather(explain_native(options))
            one_bucket = ['--native-query', grouping_wire, '--partitions', '1'] + policy
            assert_topn_before_gather(explain_native(one_bucket + ['--native-optimizer-rule', 'top-n=off']))
            if policy:
                check_upstream_result('grouping-upstream-topn', body, options, reference='SELECT 4::BIGINT FROM range(3)')

            gathered_state = grouped_counts('SELECT count(amount) FROM ' + union_source, sets)
            grouping_wire.write_text(query('SELECT lemo_compile(' + literal(gathered_state) + ')')[0][0])
            explain_native(options + top_n_off)
            if policy:
                check_upstream_result('grouping-upstream-count', gathered_state, options + top_n_off)

            bounded_limit = grouped_counts('SELECT amount FROM ' + union_source + ' LIMIT 4', sets)
            grouping_wire.write_text(query('SELECT lemo_compile(' + literal(bounded_limit) + ')')[0][0])
            explain_native(options + top_n_off)

            single_partition = grouped_counts(top_n('business.native_values'), sets)
            grouping_wire.write_text(query('SELECT lemo_compile(' + literal(single_partition) + ')')[0][0])
            explain_native(options + top_n_off)

        for key in ('user_id', 'amount'):
            keyed_sets = ','.join(['(' + key + ')', '()'] * 512 + ['(' + key + ')'])
            projection = 'SELECT ' + key + ',count(*) FROM '
            grouping = ' GROUP BY GROUPING SETS (' + keyed_sets + ')'
            query('EXPLAIN (FORMAT JSON) ' + projection + 'business.native_values' + grouping)
            statement = projection + union_source + grouping
            explained = query('EXPLAIN (FORMAT JSON) ' + statement)[0][0]
            (root / ('oversized-keyed-' + key + '-explain.json')).write_text(explained)
            assert_distributed_grouping(json.loads(explained)[0]['Distributed Plan'], key_count=3)
            # There are 513 copies of the keyed set and 512 grand totals.
            reference = (f'SELECT g.k, g.n FROM (SELECT {key} AS k, count(*) AS n FROM {union_source} GROUP BY {key}) g '
                         f'CROSS JOIN range(513) UNION ALL SELECT NULL::BIGINT, g.n FROM '
                         f'(SELECT count(*) AS n FROM {union_source}) g CROSS JOIN range(512)')
            native_advanced_check(reference, actual=query(statement))

    def check_native_keyed_fallback():
        grouping_wire = root / 'oversized_grouping.wire'
        rule_off = ['--native-query', grouping_wire, '--partitions', '5',
                    '--native-optimizer-rule', 'distributed-grouping-sets=off']
        keyed_fallback = ('SELECT user_id,GROUPING(user_id) AS mask,count(*) FROM business.native_values '
                          'GROUP BY GROUPING SETS ((user_id),(),(user_id))')
        grouping_wire.write_text(query('SELECT lemo_compile('+literal(keyed_fallback)+')')[0][0])
        native_fallback = rule_off + ['--native-optimizer-rule', 'grouping-sets=off']
        output = execute_native(root / 'keyed-native-fallback', native_fallback)
        result = next(shlex.split(line.split('=',1)[1])[0] for line in output.splitlines() if line.startswith('result='))
        rows = db.execute('SELECT * FROM read_parquet(' + literal(result) + ')').fetchall()
        assert [str(field[1]) for field in db.description] == ['BIGINT', 'INTEGER', 'BIGINT'], db.description
        native_advanced_check(keyed_fallback, actual=[[None if value is None else str(value) for value in row] for row in rows])

    def check_prepared_grouping_and_filter():
        native_grouping_from=' FROM business.native_values'
        native_grouping_parameter='SELECT user_id,GROUPING(user_id) AS mask,count(*) FILTER (WHERE amount>$1 AND $2) AS n'+native_grouping_from+' GROUP BY ROLLUP(user_id)'
        for case_id, native_grouping_cache in (
            ('prepared_grouping_generic', 'force_generic_plan'), ('prepared_grouping_custom', 'force_custom_plan'),
        ):
            if subcase not in (None, 'prepared_grouping_and_filter', case_id):
                continue
            native_grouping_name='native_grouping_'+native_grouping_cache
            query('SET plan_cache_mode='+native_grouping_cache+'; PREPARE '+native_grouping_name+'(bigint,boolean) AS '+native_grouping_parameter)
            for native_grouping_limit,native_grouping_flag in [(0,True),(10,True),(None,True),(0,False),(0,None)]:
                native_grouping_arguments=('NULL' if native_grouping_limit is None else str(native_grouping_limit))+','+('NULL' if native_grouping_flag is None else 'TRUE' if native_grouping_flag else 'FALSE')
                native_advanced_check(native_grouping_parameter,[native_grouping_limit,native_grouping_flag],query('EXECUTE '+native_grouping_name+'('+native_grouping_arguments+')'))
            query('SET plan_cache_mode=auto')

    def check_grouping_protocol_description():
        native_grouping_from=' FROM business.native_values'
        native_grouping_projection='user_id,GROUPING(user_id) AS mask,count(*) AS n'
        native_grouping_statement=b'native_grouping_describe'
        native_grouping_sql='SELECT '+native_grouping_projection+native_grouping_from+' GROUP BY ROLLUP(user_id)'
        client.socket.sendall(packet(b'P',native_grouping_statement+b'\0'+native_grouping_sql.encode()+b'\0'+struct.pack('!H',0))+packet(b'D',b'S'+native_grouping_statement+b'\0')+packet(b'S'))
        _,native_grouping_errors,native_grouping_desc,_=client.read_until(b'Z')
        assert not native_grouping_errors and native_grouping_desc,native_grouping_errors
        native_grouping_oids=[];native_grouping_at=2
        for _ in range(struct.unpack_from('!H',native_grouping_desc)[0]):
            native_grouping_at=native_grouping_desc.index(b'\0',native_grouping_at)+1
            native_grouping_oids.append(struct.unpack_from('!I',native_grouping_desc,native_grouping_at+6)[0]);native_grouping_at+=18
        assert native_grouping_oids==[20,23,20],native_grouping_oids
        for native_grouping_number in range(2):
            native_grouping_portal=('native_grouping_portal_'+str(native_grouping_number)).encode()
            client.socket.sendall(packet(b'B',native_grouping_portal+b'\0'+native_grouping_statement+b'\0'+struct.pack('!HHH',0,0,0))+packet(b'D',b'P'+native_grouping_portal+b'\0')+packet(b'E',native_grouping_portal+b'\0'+struct.pack('!I',0))+packet(b'S'))
            native_grouping_rows,native_grouping_errors,native_grouping_portal_desc,_=client.read_until(b'Z')
            assert not native_grouping_errors and native_grouping_portal_desc==native_grouping_desc,(native_grouping_errors,native_grouping_portal_desc)
            native_advanced_check(native_grouping_sql,actual=native_grouping_rows)
            client.socket.sendall(packet(b'C',b'P'+native_grouping_portal+b'\0')+packet(b'S'));client.read_until(b'Z')

    def check_cached_grouping_permission_revocation():
        owned_role = owned_statement = False
        try:
            query('CREATE ROLE native_window_reader')
            owned_role = True
            # Keep real NULL keys distinct from subtotal NULLs via GROUPING.
            native_grouping_sql='SELECT user_id,GROUPING(user_id) AS mask,count(*) AS n FROM business.native_values GROUP BY ROLLUP(user_id)'
            query('GRANT USAGE ON SCHEMA business TO native_window_reader; GRANT SELECT ON business.native_values TO native_window_reader; SET ROLE native_window_reader; PREPARE native_grouping_acl AS '+native_grouping_sql)
            owned_statement = True
            assert query('EXECUTE native_grouping_acl')
            query('RESET ROLE; REVOKE SELECT ON business.native_values FROM native_window_reader; SET ROLE native_window_reader')
            _,native_grouping_permission,_,_=client.query('EXECUTE native_grouping_acl')
            assert native_grouping_permission and native_grouping_permission[0]['C']=='42501',native_grouping_permission
            query('RESET ROLE; GRANT SELECT ON business.native_values TO native_window_reader; SET ROLE native_window_reader')
            native_advanced_check(native_grouping_sql, actual=query('EXECUTE native_grouping_acl'))
        finally:
            query('RESET ROLE')
            if owned_statement:
                query('DEALLOCATE native_grouping_acl')
            if owned_role:
                query('DROP OWNED BY native_window_reader; DROP ROLE native_window_reader')

    checks = {
        'grouping_sets_rollup_cube': check_grouping_sets_rollup_cube,
        'shared_scalar_aggregate_boundaries': check_shared_scalar_aggregate_boundaries,
        'oversized_grouping_safe_plan': check_oversized_grouping_safe_plan,
        'finite_window_upstream_demand': check_finite_window_upstream_demand,
        'topn_and_grouping_upstream_rules': check_topn_and_grouping_upstream_rules,
        'native_keyed_fallback': check_native_keyed_fallback,
        'prepared_grouping_and_filter': check_prepared_grouping_and_filter,
        'grouping_protocol_description': check_grouping_protocol_description,
        'cached_grouping_permission_revocation': check_cached_grouping_permission_revocation,
    }
    if subcase is None:
        for check in checks.values():
            check()
        return
    if subcase in checks:
        checks[subcase]()
        return
    if subcase in ('prepared_grouping_generic', 'prepared_grouping_custom'):
        check_prepared_grouping_and_filter()
        return
    if subcase not in check_grouping_sets_rollup_cube():
        raise ValueError(f'unknown native grouping subcase: {subcase}')
