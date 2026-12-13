"""Native PG aggregates scenarios."""

import re
import shlex
import struct
from plan_description import input_summaries, task_count

def run_aggregates(*, assert_composition, client, db, distributed_explain, execute_native, explain_native, literal, native_advanced_check, observed_native_plan, query, root):
    def two_partition_values(value):
        scan = f'SELECT {value} AS v FROM business.native_values'
        return f' FROM ({scan} UNION ALL {scan}) AS values_by_partition'

    multi_count = 'SELECT count(*) AS n' + two_partition_values('amount')
    single_count = 'SELECT count(*) AS n FROM business.native_values'
    count_bound = root / 'complete-count.bound'
    count_bound.write_text(query('SELECT lemo_compile(' + literal(multi_count) + ')')[0][0])
    count_options = ['--native-query', count_bound, '--partitions', '2']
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

    join_count = ('SELECT count(*) AS n FROM business.native_values a '
                  'JOIN business.native_values b ON a.user_id=b.user_id')
    count_bound.write_text(query('SELECT lemo_compile(' + literal(join_count) + ')')[0][0])
    join_options = ['--native-query', count_bound, '--join-strategy', 'shuffle', '--aqe', 'off']
    explain_native(join_options + ['--partitions', '2'] + no_state,
                   expected_error='native global Complete aggregate would gather input rows into one task')
    for name, policy in [('join-count-states', ['--partitions', '2']),
                         ('join-count-single', ['--partitions', '1'] + no_state)]:
        options = join_options + policy
        (root / (name + '-plan.txt')).write_text(explain_native(options))
        output = execute_native(root / name, options)
        result = next(shlex.split(line.split('=', 1)[1])[0] for line in output.splitlines()
                      if line.startswith('result='))
        rows = db.execute('SELECT * FROM read_parquet(' + literal(result) + ')').fetchall()
        native_advanced_check(join_count, actual=[[str(value) for value in row] for row in rows])

    # A true single source can retain a wide SUM and its final CAST in
    # the native region. OFFSET may suppress that CAST on the same row.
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

    def count_grouping_sets(source, occurrences, filter_value='v'):
        sets = ', '.join(['()'] * occurrences)
        return ('SELECT CAST(SUM(n) AS BIGINT) FROM ('
                f'SELECT COUNT(*) FILTER (WHERE {filter_value} % 2 = 0) AS n'
                f'{source} GROUP BY GROUPING SETS ({sets})) AS counts')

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

    # FULL JOIN keeps the default Auto policy on Hash Join, even for this
    # small fixture. Each scan itself has one partition.
    join_source = (' FROM business.native_values a FULL OUTER JOIN business.native_values b'
                   ' ON a.user_id=b.user_id')
    join_value = 'COALESCE(a.amount, b.amount)'
    body = count_grouping_sets(join_source, 1025, join_value)
    count_bound.write_text(query('SELECT lemo_compile(' + literal(body) + ')')[0][0])
    check_grouped_gather('expanded-1025-grouping-full-join', body, count_options, 1025)
    (root / 'closed-grouping-join-single-plan.txt').write_text(
        explain_native(['--native-query', count_bound, '--partitions', '1']))

    # The default Auto policy broadcasts the small right input. The left
    # UNION ALL supplies two Probe partitions even with a single input file.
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
                         ['--native-query', bound, '--partitions', '5', '--state-aggregates', 'off'],
                         int(rows[0][0]))
    native_advanced_check(mixed + two_partition_values('amount') + ' WHERE false')
    native_advanced_check(mixed + two_partition_values('NULL::BIGINT'))

    overflow = mixed + two_partition_values(
        'CASE WHEN amount IS NULL THEN NULL ELSE 9223372036854775807::BIGINT END')
    distributed_explain(overflow)
    _, errors, _, _ = client.query(overflow)
    assert errors and 'out of range' in errors[0]['M'], errors

    # Occurrence reservation is an upper bound; export still deduplicates calls.
    for body in [
        'SELECT count(*) AS a,count(*) AS b FROM business.native_values',
        'SELECT user_id,count(*) AS n FROM business.native_values GROUP BY user_id HAVING count(*)>0 ORDER BY count(*) DESC,user_id',
        'SELECT user_id,count(*) AS n,CAST(sum(count(*)) OVER () AS NUMERIC(38,0)) AS total FROM business.native_values GROUP BY user_id',
        'WITH a AS (SELECT count(*) AS n FROM business.native_values), b AS (SELECT count(*) AS n FROM business.native_empty) SELECT a.n,b.n FROM a CROSS JOIN b',
        'SELECT user_id FROM business.native_values WHERE amount IS NULL']:
        native_advanced_check(body)
    query('CREATE ROLE native_window_reader; GRANT USAGE ON SCHEMA business TO native_window_reader')
    # Public aggregate descriptors retain DISTINCT/FILTER separately;
    # compare numerical kernels with tolerance, never rounded strings.
    native_advanced_from=' FROM business.native_values'
    native_advanced_distinct='count(DISTINCT amount) AS n,CAST(sum(DISTINCT amount) AS BIGINT) AS total,CAST(avg(DISTINCT amount) AS DOUBLE PRECISION) AS mean'
    native_advanced_stats='stddev_pop(amount::DOUBLE PRECISION) AS sd_pop,stddev_samp(amount::DOUBLE PRECISION) AS sd_samp,var_pop(amount::DOUBLE PRECISION) AS v_pop,var_samp(amount::DOUBLE PRECISION) AS v_samp,covar_pop(amount::DOUBLE PRECISION,user_id::DOUBLE PRECISION) AS c_pop,covar_samp(amount::DOUBLE PRECISION,user_id::DOUBLE PRECISION) AS c_samp,corr(amount::DOUBLE PRECISION,user_id::DOUBLE PRECISION) AS correlation,regr_avgx(amount::DOUBLE PRECISION,user_id::DOUBLE PRECISION) AS mx,regr_avgy(amount::DOUBLE PRECISION,user_id::DOUBLE PRECISION) AS my'
    native_advanced_cases=[
        ('SELECT '+native_advanced_distinct+native_advanced_from,True),
        ('SELECT user_id,'+native_advanced_distinct+native_advanced_from+' GROUP BY user_id',True),
        ('SELECT '+native_advanced_stats+native_advanced_from,True),
        ('SELECT var_samp(DISTINCT amount::DOUBLE PRECISION) AS v,covar_pop(DISTINCT amount::DOUBLE PRECISION,user_id::DOUBLE PRECISION) AS c,corr(DISTINCT amount::DOUBLE PRECISION,user_id::DOUBLE PRECISION) AS r,regr_avgx(DISTINCT amount::DOUBLE PRECISION,user_id::DOUBLE PRECISION) AS mx'+native_advanced_from,True),
        ('SELECT user_id,'+native_advanced_stats+native_advanced_from+' GROUP BY user_id',True),
        ('SELECT '+native_advanced_stats+' FROM business.native_empty',True),
        ('SELECT user_id,count(*) FILTER (WHERE amount>10) AS n,CAST(sum(amount) FILTER (WHERE amount>10) AS BIGINT) AS total'+native_advanced_from+' GROUP BY user_id',True),
        ('SELECT user_id,count(DISTINCT amount) FILTER (WHERE amount>10) AS n,CAST(sum(DISTINCT amount) FILTER (WHERE amount>10) AS BIGINT) AS total'+native_advanced_from+' GROUP BY user_id',True),
        ('SELECT min(DISTINCT amount) AS lo,max(DISTINCT amount) AS hi'+native_advanced_from,False),
        ('SELECT stddev_pop(amount::DOUBLE PRECISION) FILTER (WHERE user_id>0) AS spread,covar_pop(amount::DOUBLE PRECISION,user_id::DOUBLE PRECISION) FILTER (WHERE amount>10) AS paired'+native_advanced_from,True),
        ('SELECT user_id,bool_and(amount>10) AS a,bool_or(amount>10) AS o'+native_advanced_from+' GROUP BY user_id',False),
        ('SELECT user_id,bool_and(amount>10) FILTER (WHERE user_id>0) AS a,bool_or(amount>10) FILTER (WHERE user_id>0) AS o'+native_advanced_from+' GROUP BY user_id',False),
        ('SELECT user_id,CAST(stddev(amount::DOUBLE PRECISION) AS DOUBLE PRECISION) AS spread,CAST(variance(amount::DOUBLE PRECISION) AS DOUBLE PRECISION) AS variance'+native_advanced_from+' GROUP BY user_id',True),
        ('SELECT l.user_id,count(DISTINCT r.amount) AS n,CAST(avg(DISTINCT r.amount) AS DOUBLE PRECISION) AS mean FROM business.native_values l JOIN business.native_values r ON l.user_id=r.user_id GROUP BY l.user_id',True),
        ('WITH a AS MATERIALIZED (SELECT user_id,count(DISTINCT amount) AS n'+native_advanced_from+' GROUP BY user_id) SELECT user_id,n FROM a',True),
        ('SELECT count(DISTINCT amount) AS n'+native_advanced_from+' EXCEPT ALL SELECT count(DISTINCT amount) AS n FROM business.native_empty',True),
        ('SELECT user_id,count(DISTINCT amount) AS n'+native_advanced_from+' GROUP BY user_id ORDER BY n DESC,user_id NULLS LAST LIMIT 3',True)]
    for native_advanced_body,native_advanced_sensitive in native_advanced_cases:
        native_advanced_check(native_advanced_body)
        native_advanced_wire=query('SELECT lemo_compile('+literal(native_advanced_body)+')')[0][0]
        assert_composition(native_advanced_wire)
        distributed_explain(native_advanced_body)
        # A complete deduplication/filtered relational rewrite may feed
        # a legal plain partial aggregate; network tests restore and
        # audit each actual exported call rather than SQL spelling.
    native_advanced_parameter='SELECT user_id,count(DISTINCT amount) FILTER (WHERE amount>$1 AND $2) AS n,CAST(avg(amount) FILTER (WHERE amount>$1 AND $2) AS DOUBLE PRECISION) AS mean'+native_advanced_from+' GROUP BY user_id'
    for native_advanced_cache in ['force_generic_plan','force_custom_plan']:
        native_advanced_name='native_advanced_'+native_advanced_cache
        query('SET plan_cache_mode='+native_advanced_cache+'; PREPARE '+native_advanced_name+'(bigint,boolean) AS '+native_advanced_parameter)
        for native_advanced_limit,native_advanced_flag in [(0,True),(10,True),(None,True),(0,False),(0,None)]:
            native_advanced_arguments=('NULL' if native_advanced_limit is None else str(native_advanced_limit))+','+('NULL' if native_advanced_flag is None else 'TRUE' if native_advanced_flag else 'FALSE')
            native_advanced_actual=query('EXECUTE '+native_advanced_name+'('+native_advanced_arguments+')')
            native_advanced_check(native_advanced_parameter,[native_advanced_limit,native_advanced_flag],native_advanced_actual)
        if native_advanced_cache=='force_generic_plan':
            native_advanced_check(native_advanced_parameter,[10,True],query('EXECUTE '+native_advanced_name+'(10,TRUE)'))
        query('SET plan_cache_mode=auto')
    # Permission checks use the original aggregate OID, including its
    # cached plan dependency, rather than only the exported descriptor.
    query('GRANT SELECT ON business.native_values TO native_window_reader; SET ROLE native_window_reader; PREPARE native_advanced_acl AS SELECT stddev_pop(amount::DOUBLE PRECISION) FROM business.native_values')
    assert query('EXECUTE native_advanced_acl')
    query('RESET ROLE; REVOKE EXECUTE ON FUNCTION pg_catalog.stddev_pop(double precision) FROM PUBLIC; SET ROLE native_window_reader')
    _,native_advanced_permission,_,_=client.query('EXECUTE native_advanced_acl')
    assert native_advanced_permission and native_advanced_permission[0]['C']=='42501',native_advanced_permission
    query('RESET ROLE; GRANT EXECUTE ON FUNCTION pg_catalog.stddev_pop(double precision) TO PUBLIC; REVOKE SELECT ON business.native_values FROM native_window_reader')
    print('PASS native aggregate descriptors: DISTINCT/FILTER/statistics, paired NULLs, empty/global/group/Join/set consumers, parameter rebinding and original aggregate ACL',flush=True)
