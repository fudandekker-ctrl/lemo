"""Native PG aggregates scenarios."""

import re
import shlex
import struct
from plan_description import input_summaries, task_count

def run_aggregates(*, assert_composition, client, db, distributed_explain, execute_native, explain_native, literal, native_advanced_check, query, root, observed_native_plan, subcase=None):
    def check_global_count_state_plans():
        def two_partition_values(value):
            scan = f'SELECT {value} AS v FROM business.native_values'
            return f' FROM ({scan} UNION ALL {scan}) AS values_by_partition'

        multi_count = 'SELECT count(*) AS n' + two_partition_values('amount')
        single_count = 'SELECT count(*) AS n FROM business.native_values'
        count_bound = root / 'complete-count.bound'
        count_bound.write_text(query('SELECT lemo_compile(' + literal(multi_count) + ')')[0][0])
        count_options = ['--native-query', count_bound, '--query_partitions', '2']
        no_state = ['--state-aggregates', 'off']
        explain_native(count_options + no_state,
                       expected_error='native global Complete aggregate would gather input rows into one task')
        for name, body, policy in [('count-states', multi_count, []),
                                   ('count-single-source', single_count, no_state),
                                   ('count-empty-source', 'SELECT count(*) AS n FROM business.native_empty', no_state)]:
            count_bound.write_text(query('SELECT lemo_compile(' + literal(body) + ')')[0][0])
            options = count_options + policy
            explain_native(options)
            output = execute_native(root / name, options)
            result = next(shlex.split(line.split('=', 1)[1])[0] for line in output.splitlines()
                          if line.startswith('result='))
            rows = db.execute('SELECT * FROM read_parquet(' + literal(result) + ')').fetchall()
            native_advanced_check(body, actual=[[str(value) for value in row] for row in rows])

    def check_joined_count_state_plans():
        count_bound = root / 'complete-count.bound'
        no_state = ['--state-aggregates', 'off']
        join_count = ('SELECT count(*) AS n FROM business.native_values a '
                      'JOIN business.native_values b ON a.user_id=b.user_id')
        count_bound.write_text(query('SELECT lemo_compile(' + literal(join_count) + ')')[0][0])
        join_options = ['--native-query', count_bound, '--join-strategy', 'shuffle', '--aqe', 'off']
        explain_native(join_options + ['--query_partitions', '2'] + no_state,
                       expected_error='native global Complete aggregate would gather input rows into one task')
        for name, policy in [('join-count-states', ['--query_partitions', '2']),
                             ('join-count-single', ['--query_partitions', '1'] + no_state)]:
            options = join_options + policy
            (root / (name + '-plan.txt')).write_text(explain_native(options))
            output = execute_native(root / name, options)
            result = next(shlex.split(line.split('=', 1)[1])[0] for line in output.splitlines()
                          if line.startswith('result='))
            rows = db.execute('SELECT * FROM read_parquet(' + literal(result) + ')').fetchall()
            native_advanced_check(join_count, actual=[[str(value) for value in row] for row in rows])

    joined_grouped_topk_body = ('SELECT l.user_id,count(*) AS n FROM business.native_values l '
            'JOIN business.native_values r ON l.user_id=r.user_id '
            'GROUP BY l.user_id '
            'ORDER BY n DESC,l.user_id ASC NULLS LAST LIMIT 3')

    def check_joined_grouped_topk():
        """PG -> Worker composition; fixed duplicate/NULL inputs and tied counts."""
        body = joined_grouped_topk_body
        # E2E requires the public native/no-fallback path. Join selection and
        # Sort+Limit fusion may vary; do not freeze optimizer Stage topology.
        plan = distributed_explain(body)
        (root / 'joined-grouped-topk-plan.txt').write_text(plan)
        rows = query(body)
        # The existing fixed fixture has four non-NULL keys. The self join
        # multiplies duplicate occurrences; the limit cuts a count tie.
        assert len(rows) == 3, (body, rows)
        native_advanced_check(body, actual=rows)
        ordering = [(-int(count), int(user_id)) for user_id, count in rows]
        assert ordering == sorted(ordering), (body, rows)

    def check_joined_grouped_topk_policy(case_id, policy):
        body = joined_grouped_topk_body
        bound = root / (case_id + '.bound')
        bound.write_text(query('SELECT lemo_compile(' + literal(body) + ')')[0][0])
        options = ['--native-query', bound, '--query_partitions', '2', *policy]
        output = execute_native(root / case_id, options)
        plan = observed_native_plan(options, output)
        (root / (case_id + '-plan.txt')).write_text(plan)
        assert plan.startswith('LEMO_PLAN 1\n') and ' native_fragment\n' in plan, plan
        assert ' local_plan' not in plan, plan
        result = next(shlex.split(line.split('=', 1)[1])[0] for line in output.splitlines()
                      if line.startswith('result='))
        rows = [[None if value is None else str(value) for value in row]
                for row in db.execute('SELECT * FROM read_parquet(' + literal(result) + ')').fetchall()]
        assert len(rows) == 3, (body, policy, rows)
        native_advanced_check(body, actual=rows)
        ordering = [(-int(count), int(user_id)) for user_id, count in rows]
        assert ordering == sorted(ordering), (body, policy, rows)

    def check_joined_grouped_topk_aqe_off():
        check_joined_grouped_topk_policy('joined_grouped_topk_aqe_off', ['--aqe', 'off'])

    def check_joined_grouped_topk_states_off():
        check_joined_grouped_topk_policy('joined_grouped_topk_states_off', ['--state-aggregates', 'off'])

    def check_joined_grouped_topk_aqe_and_states_off():
        check_joined_grouped_topk_policy('joined_grouped_topk_aqe_and_states_off',
                                        ['--aqe', 'off', '--state-aggregates', 'off'])

    def check_final_cast_overflow_demand():
        count_bound = root / 'complete-count.bound'
        count_options = ['--native-query', count_bound, '--query_partitions', '2']
        no_state = ['--state-aggregates', 'off']
        wide_input = ('SELECT sum(CASE WHEN amount IS NOT NULL THEN 9223372036854775807::BIGINT END) AS total'
                      ' FROM business.native_values')
        final_cast = 'SELECT CAST(total AS BIGINT) FROM ('
        for skip in (1, 0):
            body = final_cast + wide_input + f' LIMIT 100 OFFSET {skip}) AS totals'
            count_bound.write_text(query('SELECT lemo_compile(' + literal(body) + ')')[0][0])
            options = count_options + no_state
            explain_native(options)
            if skip:
                output = execute_native(root / 'closed-aggregate-skip-cast', options)
                result = next(shlex.split(line.split('=', 1)[1])[0] for line in output.splitlines()
                              if line.startswith('result='))
                rows = db.execute('SELECT * FROM read_parquet(' + literal(result) + ')').fetchall()
                native_advanced_check(body, actual=rows)
            else:
                try:
                    execute_native(root / 'closed-aggregate-cast-overflow', options)
                except RuntimeError as error:
                    message = str(error)
                    assert 'remote task error: Conversion Error: Type INT128' in message, error
                    assert 'out of range for the destination type INT64' in message, error
                else:
                    raise AssertionError('consumed final CAST did not report overflow')

    def check_grouped_gather(name, body, options, unreduced_rows):
        job = root / name
        output = execute_native(job, options)
        plan = observed_native_plan(options, output)
        (root / (name + '-plan.txt')).write_text(plan)
        gather_stages = [stage for stage in re.split(r'^stage ', plan, flags=re.MULTILINE)[1:]
                         if re.search(r'^exchange \d+ output_port \d+ kind 2 buckets 1 ', stage, re.MULTILINE)]
        assert len(gather_stages) == 1, plan
        stage = gather_stages[0]
        inputs = list(input_summaries(stage))
        assert len(inputs) == 1 and inputs[0]['kind'] == '2' and inputs[0]['source_records'] == '0', plan
        exchange_id = int(inputs[0]['exchange'])
        hash_output = re.search(rf'^exchange {exchange_id} output_port \d+ kind 0 buckets (\d+) ',
                                plan, re.MULTILINE)
        assert hash_output and int(hash_output[1]) > 1, plan
        statistics = (job / 'stage-statistics.txt').read_text()
        stage_id = stage.split()[0]
        blocks = re.split(r'^stage ', statistics, flags=re.MULTILINE)[1:]
        row_counts = [int(count) for block in blocks if block.split()[0] == stage_id
                      for count in re.findall(r'^partition \d+ rows (\d+) ', block, re.MULTILINE)]
        # The state-producing tasks run on the Hash output. The published
        # single Gather partition must carry their summaries, not input rows.
        count = task_count(stage)
        assert 1 < count < unreduced_rows and sum(row_counts) == count, (count, statistics)
        result = next(shlex.split(line.split('=', 1)[1])[0] for line in output.splitlines()
                      if line.startswith('result='))
        actual = db.execute('SELECT * FROM read_parquet(' + literal(result) + ')').fetchall()
        native_advanced_check(body, actual=[[str(value) for value in row] for row in actual])

    def check_closed_grouping_source_safety():
        def two_partition_values(value):
            scan = f'SELECT {value} AS v FROM business.native_values'
            return f' FROM ({scan} UNION ALL {scan}) AS values_by_partition'
        count_bound = root / 'complete-count.bound'
        count_options = ['--native-query', count_bound, '--query_partitions', '2']
        no_state = ['--state-aggregates', 'off']
        def count_grouping_sets(source, occurrences, filter_value='v'):
            sets = ', '.join(['()'] * occurrences)
            return ('SELECT CAST(SUM(n) AS BIGINT) FROM ('
                    f'SELECT COUNT(*) FILTER (WHERE {filter_value} % 2 = 0) AS n'
                    f'{source} GROUP BY GROUPING SETS ({sets})) AS counts')

        multi_source = two_partition_values('amount')
        single_source = ' FROM (SELECT amount AS v FROM business.native_values) AS values_by_partition'
        body = count_grouping_sets(multi_source, 1025)
        count_bound.write_text(query('SELECT lemo_compile(' + literal(body) + ')')[0][0])
        check_grouped_gather('expanded-1025-grouping-states', body, count_options, 1025)
        check_grouped_gather('expanded-1025-grouping-state-switch-off', body, count_options + no_state, 1025)
        # Preserve the single-source control alongside the multipartition cases.
        body = count_grouping_sets(single_source, 1025)
        count_bound.write_text(query('SELECT lemo_compile(' + literal(body) + ')')[0][0])
        (root / 'closed-grouping-single-plan.txt').write_text(explain_native(count_options))

    def check_closed_grouping_hash_join_safety():
        count_bound = root / 'complete-count.bound'
        count_options = ['--native-query', count_bound, '--query_partitions', '2']
        def count_grouping_sets(source, occurrences, filter_value='v'):
            sets = ', '.join(['()'] * occurrences)
            return ('SELECT CAST(SUM(n) AS BIGINT) FROM ('
                    f'SELECT COUNT(*) FILTER (WHERE {filter_value} % 2 = 0) AS n'
                    f'{source} GROUP BY GROUPING SETS ({sets})) AS counts')
        join_source = (' FROM business.native_values a FULL OUTER JOIN business.native_values b'
                       ' ON a.user_id=b.user_id')
        join_value = 'COALESCE(a.amount, b.amount)'
        body = count_grouping_sets(join_source, 1025, join_value)
        count_bound.write_text(query('SELECT lemo_compile(' + literal(body) + ')')[0][0])
        check_grouped_gather('expanded-1025-grouping-full-join', body, count_options, 1025)
        (root / 'closed-grouping-join-single-plan.txt').write_text(
            explain_native(['--native-query', count_bound, '--query_partitions', '1']))

    def check_closed_grouping_broadcast_and_nested_loop_safety():
        count_bound = root / 'complete-count.bound'
        count_options = ['--native-query', count_bound, '--query_partitions', '2']
        def count_grouping_sets(source, occurrences, filter_value='v'):
            sets = ', '.join(['()'] * occurrences)
            return ('SELECT CAST(SUM(n) AS BIGINT) FROM ('
                    f'SELECT COUNT(*) FILTER (WHERE {filter_value} % 2 = 0) AS n'
                    f'{source} GROUP BY GROUPING SETS ({sets})) AS counts')
        join_value = 'COALESCE(a.amount, b.amount)'
        probe_scan = 'SELECT user_id, amount FROM business.native_values'
        multi_probe = f' FROM ({probe_scan} UNION ALL {probe_scan}) a'
        single_probe = ' FROM business.native_values a'
        broadcast_build = ' LEFT JOIN business.native_values b ON a.user_id=b.user_id'
        broadcast_source = multi_probe + broadcast_build
        body = count_grouping_sets(broadcast_source, 1025, join_value)
        count_bound.write_text(query('SELECT lemo_compile(' + literal(body) + ')')[0][0])
        check_grouped_gather('expanded-1025-grouping-broadcast-join', body, count_options, 1025)
        body = count_grouping_sets(single_probe + broadcast_build, 1025, join_value)
        count_bound.write_text(query('SELECT lemo_compile(' + literal(body) + ')')[0][0])
        (root / 'closed-grouping-broadcast-single-plan.txt').write_text(explain_native(count_options))

        non_equi_build = ' LEFT JOIN business.native_values b ON a.user_id < b.user_id'
        non_equi_source = multi_probe + non_equi_build
        body = count_grouping_sets(non_equi_source, 1025, join_value)
        count_bound.write_text(query('SELECT lemo_compile(' + literal(body) + ')')[0][0])
        check_grouped_gather('expanded-1025-grouping-non-equi-join', body, count_options, 1025)
        body = count_grouping_sets(single_probe + non_equi_build, 1025, join_value)
        count_bound.write_text(query('SELECT lemo_compile(' + literal(body) + ')')[0][0])
        (root / 'closed-grouping-non-equi-single-plan.txt').write_text(explain_native(count_options))

    def check_expanded_grouping_state_execution():
        def two_partition_values(value):
            scan = f'SELECT {value} AS v FROM business.native_values'
            return f' FROM ({scan} UNION ALL {scan}) AS values_by_partition'
        count_bound = root / 'complete-count.bound'
        count_options = ['--native-query', count_bound, '--query_partitions', '2']
        def count_grouping_sets(source, occurrences, filter_value='v'):
            sets = ', '.join(['()'] * occurrences)
            return ('SELECT CAST(SUM(n) AS BIGINT) FROM ('
                    f'SELECT COUNT(*) FILTER (WHERE {filter_value} % 2 = 0) AS n'
                    f'{source} GROUP BY GROUPING SETS ({sets})) AS counts')

        multi_source = two_partition_values('amount')
        single_source = ' FROM (SELECT amount AS v FROM business.native_values) AS values_by_partition'
        join_source = (' FROM business.native_values a FULL OUTER JOIN business.native_values b'
                       ' ON a.user_id=b.user_id')
        join_value = 'COALESCE(a.amount, b.amount)'
        probe_scan = 'SELECT user_id, amount FROM business.native_values'
        multi_probe = f' FROM ({probe_scan} UNION ALL {probe_scan}) a'
        single_probe = ' FROM business.native_values a'
        broadcast_build = ' LEFT JOIN business.native_values b ON a.user_id=b.user_id'
        broadcast_source = multi_probe + broadcast_build
        non_equi_build = ' LEFT JOIN business.native_values b ON a.user_id < b.user_id'
        non_equi_source = multi_probe + non_equi_build
        for name, body in [('expanded-grouping-states', count_grouping_sets(multi_source, 2)),
                           ('expanded-grouping-join-states', count_grouping_sets(join_source, 2, join_value)),
                           ('expanded-grouping-broadcast-states', count_grouping_sets(broadcast_source, 2, join_value)),
                           ('expanded-grouping-non-equi-states', count_grouping_sets(non_equi_source, 2, join_value))]:
            count_bound.write_text(query('SELECT lemo_compile(' + literal(body) + ')')[0][0])
            (root / (name + '-plan.txt')).write_text(explain_native(count_options))
            output = execute_native(root / name, count_options)
            result = next(shlex.split(line.split('=', 1)[1])[0] for line in output.splitlines()
                          if line.startswith('result='))
            rows = db.execute('SELECT * FROM read_parquet(' + literal(result) + ')').fetchall()
            native_advanced_check(body, actual=[[str(value) for value in row] for row in rows])

    def check_mixed_global_sum_and_distinct():
        def two_partition_values(value):
            scan = f'SELECT {value} AS v FROM business.native_values'
            return f' FROM ({scan} UNION ALL {scan}) AS values_by_partition'
        mixed = 'SELECT count(*) AS n, count(DISTINCT v) AS d, CAST(sum(v) AS BIGINT) AS s'
        mixed_body = mixed + two_partition_values('amount')
        rows, errors, description, _ = client.query(mixed_body)
        assert not errors and rows == [['12', '5', '402']], (rows, errors)
        offset = 2
        for name in (b'n', b'd', b's'):
            end = description.index(b'\0', offset)
            assert description[offset:end] == name and struct.unpack_from('!I', description, end + 7)[0] == 20
            offset = end + 19
        native_advanced_check(mixed_body, actual=rows)

        plan = distributed_explain(mixed_body)
        stages = re.split(r'^stage \d+ ', plan, flags=re.MULTILINE)[1:]
        scans = [stage for stage in stages if 'source_records 2' in stage]
        assert len(scans) == 1 and 'task_count 2\n' in scans[0], plan
        hash_output = re.search(r'^exchange (\d+) output_port \d+ kind 0 buckets (\d+) .* keys \d',
                                scans[0], re.MULTILINE)
        assert hash_output and int(hash_output[2]) > 1, plan
        distinct_stages = [stage for stage in stages
                           if re.search(rf'^input_summary port \d+ kind 2 exchange {hash_output[1]} ',
                                        stage, re.MULTILINE)]
        assert len(distinct_stages) == 1, plan
        assert re.search(r'^exchange \d+ output_port \d+ kind 2 buckets 1 ', distinct_stages[0], re.MULTILINE), plan
        print('Mixed global SUM/DISTINCT stage topology:')
        for line in plan.splitlines():
            if line.startswith(('stage ', 'task_count ', 'input_summary ', 'exchange ')):
                print(line)
        bound = root / 'mixed-global-sum.bound'
        bound.write_text(query('SELECT lemo_compile(' + literal(mixed_body) + ')')[0][0])
        # The one-key DISTINCT preparation still uses its Hash/merge stages
        # when optional state aggregation for ordinary aggregates is disabled.
        check_grouped_gather('mixed-global-sum-state-switch-off', mixed_body,
                             ['--native-query', bound, '--query_partitions', '5', '--state-aggregates', 'off'],
                             int(rows[0][0]))
        native_advanced_check(mixed + two_partition_values('amount') + ' WHERE false')
        native_advanced_check(mixed + two_partition_values('NULL::BIGINT'))

        overflow = mixed + two_partition_values(
            'CASE WHEN amount IS NULL THEN NULL ELSE 9223372036854775807::BIGINT END')
        distributed_explain(overflow)
        _, errors, _, _ = client.query(overflow)
        assert errors and 'out of range' in errors[0]['M'], errors

    def check_shared_aggregate_output_slots():
        # native_values contains two matches for key 1, one NULL key and one NULL amount.
        branches = {
            'merge_overlapping_counts': ("""
                SELECT b.n AS second_count, a.n AS first_count, c.n AS missing
                FROM (SELECT count(*) n FROM business.native_values WHERE amount >= 10) a,
                     (SELECT count(*) n FROM business.native_values WHERE amount < 30) b,
                     (SELECT count(*) n FROM business.native_values WHERE amount > 100) c
            """, [2, 5, 0], (1, 0)),
            'merge_join_counts': ("""
                SELECT a.n, b.n FROM
                  (SELECT count(*) n FROM business.native_values f, business.native_values d
                   WHERE f.user_id=d.user_id AND f.amount >= 10) a,
                  (SELECT count(*) n FROM business.native_values f, business.native_values d
                   WHERE f.user_id=d.user_id AND f.amount < 11) b
            """, [6, 2], (2, 0)),
            'keep_distinct_count_sources': ("""
                SELECT a.n, b.n FROM
                  (SELECT count(*) n FROM business.native_values WHERE user_id = 1) a,
                  (SELECT count(*) n FROM business.native_empty WHERE user_id = 2) b
            """, [2, 0], (1, 1)),
            'keep_nullable_count_argument': ("""
                SELECT a.n, b.n FROM
                  (SELECT count(*) n FROM business.native_values WHERE user_id = 1) a,
                  (SELECT count(amount) n FROM business.native_values WHERE user_id = 2) b
            """, [2, 0], (2, 0)),
            'keep_different_join_keys': ("""
                SELECT a.n, b.n FROM
                  (SELECT count(*) n FROM business.native_values f, business.native_values d
                   WHERE f.user_id=d.user_id AND f.amount >= 10) a,
                  (SELECT count(*) n FROM business.native_values f, business.native_values d
                   WHERE f.amount=d.amount AND f.amount < 30) b
            """, [6, 2], (4, 0)),
            'keep_throwable_count_filter': ("""
                SELECT a.n, b.n FROM
                  (SELECT count(*) n FROM business.native_values WHERE amount + 1 > 10) a,
                  (SELECT count(*) n FROM business.native_values WHERE amount + 1 > 11) b
            """, [5, 4], (2, 0)),
            'merge_empty_counts': ("""
                SELECT a.n, b.n FROM
                  (SELECT count(*) n FROM business.native_values WHERE amount > 100) a,
                  (SELECT count(*) n FROM business.native_values WHERE amount < 0) b
            """, [0, 0], (1, 0)),
        }
        for case_id, (body, expected, sources) in branches.items():
            if subcase in (None, 'shared_aggregate_output_slots', case_id):
                rows = query(body)
                assert rows == [[str(value) for value in expected]], (case_id, rows)
                native_advanced_check(body, actual=rows)
                plan = distributed_explain(body)
                assert 'input_summary_records_omitted' not in plan, plan
                observed = tuple(sum(int(row[key]) for row in input_summaries(plan))
                                 for key in ('source_records', 'empty_records'))
                assert observed == sources, (case_id, observed, plan)
        cases = (
            ('duplicate_count_outputs', 'SELECT count(*) AS a,count(*) AS b FROM business.native_values'),
            # The first and third CASE expressions are complete arguments.
            # The second uses a different input slot and is nested under addition.
            ('conditional_argument_roots', """
                SELECT sum(CASE WHEN user_id = 1 THEN amount ELSE NULL END) AS total,
                       sum(1 + CASE WHEN amount > 10 THEN user_id ELSE NULL END) AS shifted,
                       sum(CASE WHEN user_id = 2 THEN amount ELSE NULL END) AS all_null
                FROM business.native_values
            """),
            ('count_in_having_and_order', 'SELECT user_id,count(*) AS n FROM business.native_values GROUP BY user_id HAVING count(*)>0 ORDER BY count(*) DESC,user_id'),
            ('window_sum_of_counts', 'SELECT user_id,count(*) AS n,CAST(sum(count(*)) OVER () AS NUMERIC(38,0)) AS total FROM business.native_values GROUP BY user_id'),
            ('cross_join_independent_counts', 'WITH a AS (SELECT count(*) AS n FROM business.native_values), b AS (SELECT count(*) AS n FROM business.native_empty) SELECT a.n,b.n FROM a CROSS JOIN b'),
            ('nullable_source_selection', 'SELECT user_id FROM business.native_values WHERE amount IS NULL'),
        )
        for case_id, body in cases:
            if subcase in (None, 'shared_aggregate_output_slots', case_id):
                native_advanced_check(body)
        return tuple(branches) + tuple(case_id for case_id, _ in cases)
    def check_advanced_distinct_filter_and_statistics():
        native_advanced_from=' FROM business.native_values'
        native_advanced_distinct='count(DISTINCT amount) AS n,CAST(sum(DISTINCT amount) AS BIGINT) AS total,CAST(avg(DISTINCT amount) AS DOUBLE PRECISION) AS mean'
        native_advanced_stats='stddev_pop(amount::DOUBLE PRECISION) AS sd_pop,stddev_samp(amount::DOUBLE PRECISION) AS sd_samp,var_pop(amount::DOUBLE PRECISION) AS v_pop,var_samp(amount::DOUBLE PRECISION) AS v_samp,covar_pop(amount::DOUBLE PRECISION,user_id::DOUBLE PRECISION) AS c_pop,covar_samp(amount::DOUBLE PRECISION,user_id::DOUBLE PRECISION) AS c_samp,corr(amount::DOUBLE PRECISION,user_id::DOUBLE PRECISION) AS correlation,regr_avgx(amount::DOUBLE PRECISION,user_id::DOUBLE PRECISION) AS mx,regr_avgy(amount::DOUBLE PRECISION,user_id::DOUBLE PRECISION) AS my'
        native_advanced_cases = (
            ('distinct_global', 'SELECT '+native_advanced_distinct+native_advanced_from),
            ('distinct_grouped', 'SELECT user_id,'+native_advanced_distinct+native_advanced_from+' GROUP BY user_id'),
            ('global_statistics', 'SELECT '+native_advanced_stats+native_advanced_from),
            ('distinct_statistics', 'SELECT var_samp(DISTINCT amount::DOUBLE PRECISION) AS v,covar_pop(DISTINCT amount::DOUBLE PRECISION,user_id::DOUBLE PRECISION) AS c,corr(DISTINCT amount::DOUBLE PRECISION,user_id::DOUBLE PRECISION) AS r,regr_avgx(DISTINCT amount::DOUBLE PRECISION,user_id::DOUBLE PRECISION) AS mx'+native_advanced_from),
            ('grouped_statistics', 'SELECT user_id,'+native_advanced_stats+native_advanced_from+' GROUP BY user_id'),
            ('empty_statistics', 'SELECT '+native_advanced_stats+' FROM business.native_empty'),
            ('grouped_filters', 'SELECT user_id,count(*) FILTER (WHERE amount>10) AS n,CAST(sum(amount) FILTER (WHERE amount>10) AS BIGINT) AS total'+native_advanced_from+' GROUP BY user_id'),
            ('grouped_distinct_filters', 'SELECT user_id,count(DISTINCT amount) FILTER (WHERE amount>10) AS n,CAST(sum(DISTINCT amount) FILTER (WHERE amount>10) AS BIGINT) AS total'+native_advanced_from+' GROUP BY user_id'),
            ('min_max_distinct', 'SELECT min(DISTINCT amount) AS lo,max(DISTINCT amount) AS hi'+native_advanced_from),
            ('filtered_statistics', 'SELECT stddev_pop(amount::DOUBLE PRECISION) FILTER (WHERE user_id>0) AS spread,covar_pop(amount::DOUBLE PRECISION,user_id::DOUBLE PRECISION) FILTER (WHERE amount>10) AS paired'+native_advanced_from),
            ('grouped_boolean', 'SELECT user_id,bool_and(amount>10) AS a,bool_or(amount>10) AS o'+native_advanced_from+' GROUP BY user_id'),
            ('grouped_filtered_boolean', 'SELECT user_id,bool_and(amount>10) FILTER (WHERE user_id>0) AS a,bool_or(amount>10) FILTER (WHERE user_id>0) AS o'+native_advanced_from+' GROUP BY user_id'),
            ('statistical_aliases', 'SELECT user_id,CAST(stddev(amount::DOUBLE PRECISION) AS DOUBLE PRECISION) AS spread,CAST(variance(amount::DOUBLE PRECISION) AS DOUBLE PRECISION) AS variance'+native_advanced_from+' GROUP BY user_id'),
            ('joined_distinct', 'SELECT l.user_id,count(DISTINCT r.amount) AS n,CAST(avg(DISTINCT r.amount) AS DOUBLE PRECISION) AS mean FROM business.native_values l JOIN business.native_values r ON l.user_id=r.user_id GROUP BY l.user_id'),
            ('materialized_grouped_distinct', 'WITH a AS MATERIALIZED (SELECT user_id,count(DISTINCT amount) AS n'+native_advanced_from+' GROUP BY user_id) SELECT user_id,n FROM a'),
            ('set_distinct_counts', 'SELECT count(DISTINCT amount) AS n'+native_advanced_from+' EXCEPT ALL SELECT count(DISTINCT amount) AS n FROM business.native_empty'),
            ('ordered_distinct_grouping', 'SELECT user_id,count(DISTINCT amount) AS n'+native_advanced_from+' GROUP BY user_id ORDER BY n DESC,user_id NULLS LAST LIMIT 3'),
        )
        for case_id, native_advanced_body in native_advanced_cases:
            if subcase not in (None, 'advanced_distinct_filter_and_statistics', case_id):
                continue
            native_advanced_check(native_advanced_body)
            native_advanced_wire=query('SELECT lemo_compile('+literal(native_advanced_body)+')')[0][0]
            assert_composition(native_advanced_wire)
            distributed_explain(native_advanced_body)
        return tuple(case_id for case_id, _ in native_advanced_cases)

    def check_prepared_aggregate_filters():
        native_advanced_from=' FROM business.native_values'
        native_advanced_parameter='SELECT user_id,count(DISTINCT amount) FILTER (WHERE amount>$1 AND $2) AS n,CAST(avg(amount) FILTER (WHERE amount>$1 AND $2) AS DOUBLE PRECISION) AS mean'+native_advanced_from+' GROUP BY user_id'
        for case_id, native_advanced_cache in (
            ('prepared_filters_generic', 'force_generic_plan'), ('prepared_filters_custom', 'force_custom_plan'),
        ):
            if subcase not in (None, 'prepared_aggregate_filters', case_id):
                continue
            native_advanced_name='native_advanced_'+native_advanced_cache
            query('SET plan_cache_mode='+native_advanced_cache+'; PREPARE '+native_advanced_name+'(bigint,boolean) AS '+native_advanced_parameter)
            for native_advanced_limit,native_advanced_flag in [(0,True),(10,True),(None,True),(0,False),(0,None)]:
                native_advanced_arguments=('NULL' if native_advanced_limit is None else str(native_advanced_limit))+','+('NULL' if native_advanced_flag is None else 'TRUE' if native_advanced_flag else 'FALSE')
                native_advanced_actual=query('EXECUTE '+native_advanced_name+'('+native_advanced_arguments+')')
                native_advanced_check(native_advanced_parameter,[native_advanced_limit,native_advanced_flag],native_advanced_actual)
            if native_advanced_cache=='force_generic_plan':
                native_advanced_check(native_advanced_parameter,[10,True],query('EXECUTE '+native_advanced_name+'(10,TRUE)'))
            query('SET plan_cache_mode=auto')

    def check_cached_statistical_function_permissions():
        owned_role = owned_statement = function_revoked = False
        try:
            query('CREATE ROLE native_window_reader')
            owned_role = True
            acl_sql='SELECT stddev_pop(amount::DOUBLE PRECISION) FROM business.native_values'
            query('GRANT USAGE ON SCHEMA business TO native_window_reader; GRANT SELECT ON business.native_values TO native_window_reader; SET ROLE native_window_reader; PREPARE native_advanced_acl AS '+acl_sql)
            owned_statement = True
            assert query('EXECUTE native_advanced_acl')
            query('RESET ROLE')
            query('REVOKE EXECUTE ON FUNCTION pg_catalog.stddev_pop(double precision) FROM PUBLIC')
            function_revoked = True
            query('SET ROLE native_window_reader')
            _,native_advanced_permission,_,_=client.query('EXECUTE native_advanced_acl')
            assert native_advanced_permission and native_advanced_permission[0]['C']=='42501',native_advanced_permission
            query('RESET ROLE; GRANT EXECUTE ON FUNCTION pg_catalog.stddev_pop(double precision) TO PUBLIC')
            function_revoked = False
            query('SET ROLE native_window_reader')
            native_advanced_check(acl_sql, actual=query('EXECUTE native_advanced_acl'))
        finally:
            query('RESET ROLE')
            if function_revoked:
                query('GRANT EXECUTE ON FUNCTION pg_catalog.stddev_pop(double precision) TO PUBLIC')
            if owned_statement:
                query('DEALLOCATE native_advanced_acl')
            if owned_role:
                query('DROP OWNED BY native_window_reader; DROP ROLE native_window_reader')

    checks = {
        'global_count_state_plans': check_global_count_state_plans,
        'joined_count_state_plans': check_joined_count_state_plans,
        'joined_grouped_topk': check_joined_grouped_topk,
        'joined_grouped_topk_aqe_off': check_joined_grouped_topk_aqe_off,
        'joined_grouped_topk_states_off': check_joined_grouped_topk_states_off,
        'joined_grouped_topk_aqe_and_states_off': check_joined_grouped_topk_aqe_and_states_off,
        'final_cast_overflow_demand': check_final_cast_overflow_demand,
        'closed_grouping_source_safety': check_closed_grouping_source_safety,
        'closed_grouping_hash_join_safety': check_closed_grouping_hash_join_safety,
        'closed_grouping_broadcast_and_nested_loop_safety': check_closed_grouping_broadcast_and_nested_loop_safety,
        'expanded_grouping_state_execution': check_expanded_grouping_state_execution,
        'mixed_global_sum_and_distinct': check_mixed_global_sum_and_distinct,
        'shared_aggregate_output_slots': check_shared_aggregate_output_slots,
        'advanced_distinct_filter_and_statistics': check_advanced_distinct_filter_and_statistics,
        'prepared_aggregate_filters': check_prepared_aggregate_filters,
        'cached_statistical_function_permissions': check_cached_statistical_function_permissions,
    }
    if subcase is None:
        for check in checks.values():
            check()
        return
    if subcase in checks:
        checks[subcase]()
        return
    if subcase in ('prepared_filters_generic', 'prepared_filters_custom'):
        check_prepared_aggregate_filters()
        return
    if subcase not in (*check_shared_aggregate_output_slots(), *check_advanced_distinct_filter_and_statistics()):
        raise ValueError(f'unknown native aggregate subcase: {subcase}')
