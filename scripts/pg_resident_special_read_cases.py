"""Original Resident specialized assertions shared with their isolated callers."""
from urllib.parse import unquote, urlsplit
from collections import Counter
from pathlib import Path
from pg_native_query_checks import assert_complete_global_window, assert_global_ntile_phases
from resident_shared_cases import GLOBAL_WINDOW_PG_ONLY_CASES
import duckdb
from plan_description import input_summaries,stage_sections as explain_stage_sections,task_count as explain_task_count,task_counts as explain_task_counts,source_stages
import json
import math
import os
from test_pg_custom_scan import Client,packet
import re
import shlex
import struct
import subprocess
import time

def run_distributed_global_windows(*, args, db, execute_native, explain_native, literal, native_baseline, native_oracle, observed_native_plan, query, root, select_distributed_scenarios, typed):
    scenarios=[
        ('full_count','SELECT id,COUNT(*) OVER () AS n FROM business.items'),
        ('full_aggregates','SELECT id,SUM(amount) OVER () AS total,AVG(amount::double precision) OVER () AS average,MIN(amount) OVER () AS lo,MAX(amount) OVER () AS hi FROM business.items'),
        ('filtered','SELECT id,COUNT(amount) FILTER(WHERE active) OVER () AS n,SUM(amount) FILTER(WHERE active) OVER () AS total FROM business.items'),
        ('full_ordered_frame','SELECT id,SUM(amount) OVER (ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) AS total FROM business.items'),
        ('rank_peers','SELECT id,RANK() OVER (ORDER BY amount%30 DESC NULLS FIRST) AS r,DENSE_RANK() OVER (ORDER BY amount%30 DESC NULLS FIRST) AS d FROM business.items'),
        ('fractional','SELECT id,PERCENT_RANK() OVER (ORDER BY label NULLS FIRST) AS p,CUME_DIST() OVER (ORDER BY label NULLS FIRST) AS c FROM business.items'),
        ('row_number','SELECT id,ROW_NUMBER() OVER (ORDER BY amount DESC NULLS LAST,id) AS n FROM business.items'),
        ('ntile','SELECT id,NTILE(3) OVER (ORDER BY id) AS n,NTILE(1000) OVER (ORDER BY id) AS many FROM business.items'),
        ('ntile_constant_empty','SELECT id,NTILE(3) OVER (ORDER BY id) AS n FROM business.items WHERE id<0'),
        ('ntile_dynamic','SELECT id,NTILE(CASE WHEN id%2=0 THEN 2 ELSE 3 END) OVER (ORDER BY id) AS n FROM business.items'),
        ('ntile_null','SELECT id,NTILE(NULL::integer) OVER (ORDER BY id) AS n FROM business.items'),
        ('mixed_aggregate_rank','SELECT id,SUM(amount) OVER () AS total,RANK() OVER (ORDER BY label NULLS FIRST) AS r FROM business.items'),
        ('unordered','SELECT id,RANK() OVER () AS r,DENSE_RANK() OVER () AS d,PERCENT_RANK() OVER () AS p,CUME_DIST() OVER () AS c FROM business.items'),
        ('all_peers','SELECT id,RANK() OVER (ORDER BY active) AS r,DENSE_RANK() OVER (ORDER BY active) AS d,CUME_DIST() OVER (ORDER BY active) AS c FROM business.items'),
        ('consumer','SELECT id,n FROM (SELECT id,ROW_NUMBER() OVER (ORDER BY amount DESC NULLS LAST,id) AS n FROM business.items) q WHERE n<8'),
        ('aggregate_empty','SELECT id,COUNT(*) OVER () AS n FROM business.items WHERE id<0'),
        ('rank_empty','SELECT id,RANK() OVER (ORDER BY id) AS n FROM business.items WHERE id<0'),
        ('aggregate_singleton','SELECT id,SUM(amount) OVER () AS n FROM business.items WHERE id=1'),
        ('fraction_singleton','SELECT id,PERCENT_RANK() OVER (ORDER BY id) AS p,CUME_DIST() OVER (ORDER BY id) AS c FROM business.items WHERE id=1'),
        ('sliding','SELECT id,SUM(amount) OVER (ORDER BY id ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) AS n FROM business.items'),
        ('bounded_both','SELECT id,MIN(amount) OVER (ORDER BY amount DESC NULLS FIRST,id ROWS BETWEEN 2 PRECEDING AND 3 FOLLOWING) AS n FROM business.items'),
        ('bounded_empty','SELECT id,COUNT(*) OVER (ORDER BY id ROWS BETWEEN 4 FOLLOWING AND 2 FOLLOWING) AS n FROM business.items'),
        ('bounded_exclude','SELECT id,SUM(amount) OVER (ORDER BY id ROWS BETWEEN 2 PRECEDING AND 2 FOLLOWING EXCLUDE CURRENT ROW) AS n FROM business.items'),
        ('navigation','SELECT id,LAG(amount,4,-1) OVER (ORDER BY id) AS p,LEAD(amount,-2,-1) OVER (ORDER BY id) AS n FROM business.items'),
        ('navigation_dynamic','SELECT id,LAG(amount,CASE WHEN active THEN 1 ELSE 3 END,-1) OVER (ORDER BY id) AS p,LEAD(amount,CASE WHEN active THEN NULL::integer ELSE -2 END,-1) OVER (ORDER BY id) AS n FROM business.items'),
        ('navigation_null','SELECT id,LAG(amount,NULL::integer,-1) OVER (ORDER BY id) AS p,LEAD(amount,0,-1) OVER (ORDER BY id) AS n FROM business.items'),
        ('bounded_groups','SELECT id,COUNT(*) OVER (ORDER BY amount%30 DESC NULLS FIRST GROUPS BETWEEN 2 PRECEDING AND 1 FOLLOWING) AS n FROM business.items'),
        ('bounded_groups_ties','SELECT id,SUM(amount) OVER (ORDER BY amount%30 GROUPS BETWEEN 1 PRECEDING AND 1 FOLLOWING EXCLUDE TIES) AS n FROM business.items'),
        ('bounded_range_peers','SELECT id,COUNT(*) OVER (ORDER BY amount%30 RANGE BETWEEN CURRENT ROW AND CURRENT ROW) AS n FROM business.items'),
        ('cumulative_rows','SELECT id,SUM(amount) OVER (ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS s,COUNT(amount) FILTER(WHERE active) OVER (ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS n FROM business.items'),
        ('cumulative_suffix','SELECT id,MIN(amount) OVER (ORDER BY id ROWS BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING) AS s,MAX(amount) OVER (ORDER BY id ROWS BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING) AS m FROM business.items'),
        ('cumulative_range','SELECT id,SUM(amount) OVER (ORDER BY amount%30 DESC NULLS FIRST) AS s,COUNT(*) OVER (ORDER BY amount%30 DESC NULLS FIRST) AS n FROM business.items'),
        ('cumulative_groups','SELECT id,AVG(amount::double precision) OVER (ORDER BY amount%30 GROUPS BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING) AS s FROM business.items'),
        ('bounded_values','SELECT id,FIRST_VALUE(amount) OVER (ORDER BY id ROWS BETWEEN 2 PRECEDING AND 1 FOLLOWING) AS f,LAST_VALUE(amount) OVER (ORDER BY id ROWS BETWEEN 2 PRECEDING AND 1 FOLLOWING) AS l,NTH_VALUE(amount,2) OVER (ORDER BY id ROWS BETWEEN 2 PRECEDING AND 1 FOLLOWING) AS n FROM business.items'),
        ('cumulative_offset_rows','SELECT id,SUM(amount) OVER (ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND 2 PRECEDING) AS s,COUNT(amount) OVER (ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND 2 PRECEDING) AS n FROM business.items'),
        ('cumulative_offset_suffix','SELECT id,MIN(amount) OVER (ORDER BY id ROWS BETWEEN 2 FOLLOWING AND UNBOUNDED FOLLOWING) AS s,COUNT(*) OVER (ORDER BY id ROWS BETWEEN 2 FOLLOWING AND UNBOUNDED FOLLOWING) AS n FROM business.items'),
        ('cumulative_offset_groups','SELECT id,SUM(amount) OVER (ORDER BY amount%30 GROUPS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING) AS s FROM business.items'),
        ('cumulative_offset_empty','SELECT id,COUNT(*) OVER (ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND 99999 PRECEDING) AS n FROM business.items'),
        ('value_prefix','SELECT id,FIRST_VALUE(amount) OVER (ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND 2 PRECEDING) AS f,LAST_VALUE(amount) OVER (ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND 2 PRECEDING) AS l,NTH_VALUE(amount,2) OVER (ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND 2 PRECEDING) AS n FROM business.items'),
        ('value_suffix_exclude','SELECT id,FIRST_VALUE(amount) OVER (ORDER BY id ROWS BETWEEN 2 PRECEDING AND UNBOUNDED FOLLOWING EXCLUDE CURRENT ROW) AS f,NTH_VALUE(amount,CASE WHEN active THEN 1 ELSE 3 END) OVER (ORDER BY id ROWS BETWEEN 2 PRECEDING AND UNBOUNDED FOLLOWING EXCLUDE CURRENT ROW) AS n FROM business.items'),
        ('value_group_exclude','SELECT id,FIRST_VALUE(active) OVER (ORDER BY active GROUPS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW EXCLUDE GROUP) AS f,LAST_VALUE(active) OVER (ORDER BY active GROUPS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW EXCLUDE GROUP) AS l FROM business.items'),
        ('ntile_mixed_rank','SELECT id,NTILE(CASE WHEN active THEN 2 ELSE 3 END) OVER (ORDER BY id) AS n,ROW_NUMBER() OVER (ORDER BY id) AS r FROM business.items'),
        ('ntile_empty','SELECT id,NTILE(0) OVER (ORDER BY id) AS n FROM business.items WHERE id<0'),
        ('halo_range_both','SELECT id,SUM(amount) OVER (ORDER BY id RANGE BETWEEN 2 PRECEDING AND 3 FOLLOWING) AS s,COUNT(*) OVER (ORDER BY id RANGE BETWEEN 2 PRECEDING AND 3 FOLLOWING) AS n FROM business.items'),
        ('halo_range_desc','SELECT id,COUNT(*) OVER (ORDER BY amount DESC NULLS FIRST RANGE BETWEEN 15 PRECEDING AND 10 FOLLOWING EXCLUDE CURRENT ROW) AS n FROM business.items'),
        ('halo_range_null_peers','SELECT id,COUNT(*) OVER (ORDER BY CASE WHEN active THEN 1 WHEN active IS NULL THEN NULL::integer ELSE 0 END NULLS LAST RANGE BETWEEN 1 PRECEDING AND 1 FOLLOWING EXCLUDE TIES) AS n FROM business.items'),
        ('halo_range_values','SELECT id,FIRST_VALUE(active) OVER (ORDER BY CASE WHEN active THEN 1 WHEN active IS NULL THEN NULL::integer ELSE 0 END NULLS FIRST RANGE BETWEEN 1 PRECEDING AND CURRENT ROW) AS f,NTH_VALUE(active,2) OVER (ORDER BY CASE WHEN active THEN 1 WHEN active IS NULL THEN NULL::integer ELSE 0 END NULLS FIRST RANGE BETWEEN 1 PRECEDING AND CURRENT ROW) AS n FROM business.items'),
        ('halo_range_calendar','SELECT id,COUNT(*) OVER (ORDER BY day RANGE BETWEEN INTERVAL \'1 day\' PRECEDING AND INTERVAL \'2 days\' FOLLOWING) AS n FROM business.items'),
        ('halo_range_empty_frame','SELECT id,COUNT(*) OVER (ORDER BY id RANGE BETWEEN 4 FOLLOWING AND 2 FOLLOWING) AS n FROM business.items'),
        ('tail_range_prefix','SELECT id,COUNT(*) OVER (ORDER BY id RANGE BETWEEN UNBOUNDED PRECEDING AND 2 PRECEDING) AS n,NTH_VALUE(id,2) OVER (ORDER BY id RANGE BETWEEN UNBOUNDED PRECEDING AND 2 PRECEDING) AS v FROM business.items'),
        ('tail_range_suffix','SELECT id,SUM(amount) OVER (ORDER BY id DESC RANGE BETWEEN 2 FOLLOWING AND UNBOUNDED FOLLOWING) AS n,FIRST_VALUE(id) OVER (ORDER BY id DESC RANGE BETWEEN 2 FOLLOWING AND UNBOUNDED FOLLOWING) AS v FROM business.items'),
        ('tail_range_calendar',"SELECT id,COUNT(*) OVER (ORDER BY day RANGE BETWEEN UNBOUNDED PRECEDING AND INTERVAL '1 day' PRECEDING) AS n,LAST_VALUE(day) OVER (ORDER BY day RANGE BETWEEN UNBOUNDED PRECEDING AND INTERVAL '1 day' PRECEDING) AS v FROM business.items"),
        ('tail_range_null','SELECT id,COUNT(*) OVER (ORDER BY CASE WHEN active THEN 1 WHEN active IS NULL THEN NULL::integer ELSE 0 END NULLS FIRST RANGE BETWEEN 1 PRECEDING AND UNBOUNDED FOLLOWING) AS n FROM business.items'),
        ('mixed_frame_families','SELECT id,RANK() OVER (ORDER BY id ROWS BETWEEN 2 PRECEDING AND CURRENT ROW) AS r,COUNT(*) OVER (ORDER BY id ROWS BETWEEN 2 PRECEDING AND CURRENT ROW) AS n,LAG(id,2) OVER (ORDER BY id ROWS BETWEEN 2 PRECEDING AND CURRENT ROW) AS p FROM business.items'),
        ('mixed_prefix_families','SELECT id,COUNT(*) OVER (ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS n,FIRST_VALUE(id) OVER (ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS v,ROW_NUMBER() OVER (ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS r FROM business.items'),
        ('state_exclude_prefix','SELECT id,SUM(amount) OVER (ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW EXCLUDE CURRENT ROW) AS s,COUNT(amount) OVER (ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW EXCLUDE CURRENT ROW) AS n FROM business.items'),
        ('state_exclude_suffix','SELECT id,SUM(amount) FILTER (WHERE active) OVER (ORDER BY id ROWS BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING EXCLUDE CURRENT ROW) AS s FROM business.items'),
        ('state_exclude_group','SELECT id,COUNT(*) OVER (ORDER BY active GROUPS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW EXCLUDE GROUP) AS n FROM business.items'),
        ('state_exclude_ties','SELECT id,SUM(amount) OVER (ORDER BY id%3 GROUPS BETWEEN UNBOUNDED PRECEDING AND 2 FOLLOWING EXCLUDE TIES) AS n FROM business.items'),
        ('state_exclude_range','SELECT id,COUNT(*) OVER (ORDER BY id RANGE BETWEEN 2 PRECEDING AND UNBOUNDED FOLLOWING EXCLUDE CURRENT ROW) AS n FROM business.items'),
        ('state_exclude_whole','SELECT id,SUM(amount) OVER (ORDER BY id%3 ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING EXCLUDE TIES) AS n FROM business.items'),
        ('state_ordered_whole','SELECT id,SUM(amount::double precision) OVER (ORDER BY id DESC ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) AS s,AVG(amount::double precision) OVER (ORDER BY id DESC ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) AS a FROM business.items'),
        ('text_state_whole','SELECT id,MIN(label) OVER () AS lo,MAX(label) OVER () AS hi FROM business.items'),
    ]
    scenarios = select_distributed_scenarios(scenarios, args.subcase, GLOBAL_WINDOW_PG_ONLY_CASES)
    records=[]
    for name,sql in scenarios:
        print('RUN distributed-global-windows '+name,flush=True)
        explanation=json.loads(query('EXPLAIN (FORMAT JSON) '+sql)[0][0])[0]
        record=native_oracle(sql,ordered=False,integer_slots=(1,2) if name=="ntile" else (1,) if name.startswith("ntile_") else ())
        saved=root/(name+'.bound');saved.write_text(query('SELECT pg_catalog.lemo_compile('+literal(sql)+')')[0][0])
        options=['--native-query',saved,'--query_partitions','3','--aqe','off']
        described=explain_native(options)
        output=execute_native(root/(name+'-distributed'),options)
        if name in ('ntile','ntile_constant_empty'):
            assert ('range_boundaries pending execution-time sampling' in described and
                    'Exchange RangePartitioning' in described),(name,described)
            (root/(name+'-sampled-explain.txt')).write_text(described)
            described=observed_native_plan(options,output)
            assert_global_ntile_phases(described, buckets=1 if name=='ntile_constant_empty' else 3)
        else:
            assert_complete_global_window(described)
        (root/(name+'-plan.txt')).write_text(described)
        if name.startswith(('state_','cumulative_')):
            assert_complete_global_window(described, require_gather=True)
        result=next(shlex.split(line.split('=',1)[1])[0] for line in output.splitlines() if line.startswith('result='))
        observed=db.execute('SELECT * FROM read_parquet('+literal(result)+')').fetchall()
        expected=db.execute(sql.replace('business.items','read_parquet('+literal(typed)+')')).fetchall()
        assert sorted(observed,key=repr)==sorted(expected,key=repr),(name,observed,expected)
        record.update(name=name,explain=explanation,distributed_plan=described);records.append(record)
        (root/'distributed-global-windows.json').write_text(json.dumps({'scenarios':records},indent=2)+'\n')
        print('PASS distributed-global-windows '+name,flush=True)
    outcome_checks=[]
    invalid_windows = [
        'SELECT id,NTILE(CASE WHEN active THEN 0 ELSE 2 END) OVER (ORDER BY id) FROM business.items',
        'SELECT id,NTILE(-1) OVER (ORDER BY id) FROM business.items',
        'SELECT id,NTILE(0) OVER (ORDER BY id) FROM business.items LIMIT 0',
        'SELECT id,COUNT(*) OVER (ORDER BY id RANGE BETWEEN -1 PRECEDING AND 1 FOLLOWING) FROM business.items',
        'SELECT id,COUNT(*) OVER (ORDER BY id RANGE BETWEEN 1 PRECEDING AND -1 FOLLOWING) FROM business.items',
        'SELECT id,COUNT(*) OVER (ORDER BY id RANGE BETWEEN -1 PRECEDING AND 1 FOLLOWING) FROM business.items LIMIT 0',
    ]
    for case_id, sql in zip(GLOBAL_WINDOW_PG_ONLY_CASES, invalid_windows, strict=True):
        if args.subcase in (None, case_id):
            outcome_checks.append(native_baseline(sql,ordered=False,integer_slots=(1,) if 'NTILE(' in sql else ()))
            (root/'distributed-global-windows.json').write_text(
                json.dumps({'scenarios':records,'outcome_checks':outcome_checks},indent=2)+'\n')
    print('PASS distributed-global-windows native PG, two Workers, aggregate/rank consumers',flush=True)
    return

def run_partitioned_window(*, args, db, execute_native, explain_native, literal, native_oracle, observed_result_stage, query, root, typed):
    scenarios=[
        ('integer_rank','SELECT id,ROW_NUMBER() OVER (PARTITION BY id%4 ORDER BY amount DESC NULLS LAST,id) AS n FROM business.items',True),
        ('nullable_composite','SELECT id,RANK() OVER (PARTITION BY label,active ORDER BY amount%30 NULLS FIRST) AS n,COUNT(*) OVER (PARTITION BY label,active) AS c FROM business.items',True),
        ('rank_filter_keeps_peers',
         'SELECT id,n FROM (SELECT id,RANK() OVER (PARTITION BY active ORDER BY label NULLS FIRST) AS n '
         'FROM business.items) q WHERE n<=1',True),
        ('wide_sum','SELECT id,SUM(amount) OVER (PARTITION BY label ORDER BY id ROWS BETWEEN 2 PRECEDING AND CURRENT ROW) AS n FROM business.items',True),
        ('wide_sum_filtered',"SELECT id,SUM(amount) FILTER(WHERE active) OVER (PARTITION BY label ORDER BY id RANGE BETWEEN 3 PRECEDING AND CURRENT ROW) AS n FROM business.items",True),
        ('rows_frame','SELECT id,SUM(amount::double precision) OVER (PARTITION BY active ORDER BY id ROWS BETWEEN 2 PRECEDING AND 1 FOLLOWING) AS n FROM business.items',True),
        ('range_peers','SELECT id,COUNT(*) OVER (PARTITION BY label ORDER BY amount%30 RANGE BETWEEN CURRENT ROW AND CURRENT ROW EXCLUDE CURRENT ROW) AS n FROM business.items',True),
        ('range_desc_nullable_peers',
         'SELECT id,COUNT(*) OVER (PARTITION BY active '
         'ORDER BY CASE WHEN id%5=0 THEN NULL::bigint ELSE amount%30 END DESC NULLS FIRST '
         'RANGE BETWEEN 15 PRECEDING AND 5 FOLLOWING EXCLUDE CURRENT ROW) AS n '
         'FROM business.items',True),
        ('groups_frame','SELECT id,COUNT(*) OVER (PARTITION BY active ORDER BY amount%30 GROUPS BETWEEN 1 PRECEDING AND CURRENT ROW EXCLUDE TIES) AS n FROM business.items',True),
        ('groups_extreme_offset','SELECT id,COUNT(*) OVER (PARTITION BY active ORDER BY amount%30 GROUPS BETWEEN CURRENT ROW AND 9223372036854775807 FOLLOWING EXCLUDE TIES) AS n FROM business.items',True),
        ('float_partition',"SELECT id,COUNT(*) OVER (PARTITION BY CASE WHEN id%3=0 THEN '-0'::double precision WHEN id%3=1 THEN '0'::double precision ELSE 'NaN'::double precision END) AS n FROM business.items",True),
        ('different_windows','SELECT id,ROW_NUMBER() OVER (PARTITION BY label ORDER BY id) AS n,ROW_NUMBER() OVER (PARTITION BY id%3 ORDER BY id DESC) AS m FROM business.items',True),
        ('join_consumer','SELECT a.id,b.id AS other,ROW_NUMBER() OVER (PARTITION BY a.label ORDER BY a.id,b.id) AS n FROM business.items a JOIN business.items b ON a.active=b.active',True),
        ('global_window','SELECT id,COUNT(*) OVER () AS n FROM business.items',False),
        ('empty','SELECT id,COUNT(*) OVER (PARTITION BY label) AS n FROM business.items WHERE id<0',False),
        ('empty_ordered','SELECT id,ROW_NUMBER() OVER (PARTITION BY label,active ORDER BY id) AS n FROM business.items WHERE id<0 ORDER BY id',False),
    ]
    records=[];window_workers=set();window_executions=set()
    for name,sql,distributed in scenarios:
        # Only distributed scenarios contribute a (query, stage) to the Worker check.
        if args.subcase not in (None, name) and not (args.subcase == 'window_worker_coverage' and distributed):
            continue
        record=native_oracle(sql,ordered=False)
        expected=db.execute(sql.replace('business.items','read_parquet('+literal(typed)+')')).fetchall()
        saved=root/(name+'.bound');saved.write_text(query('SELECT pg_catalog.lemo_compile('+literal(sql)+')')[0][0])
        options=['--native-query',saved,'--query_partitions','3','--aqe','off']
        described=explain_native(options);(root/(name+'-plan.txt')).write_text(described)
        exchanges=[shlex.split(line) for line in described.splitlines() if line.startswith('exchange ')]
        if distributed:
            assert any(row[row.index('kind')+1]=='0' for row in exchanges),(name,described)
            assert not any(row[row.index('kind')+1]=='2' for row in exchanges),(name,described)
            stages=list(explain_task_counts(described).values())
            assert any(count==3 for count in stages),(name,described)
        elif name=='empty_ordered':
            assert 'range_boundaries pending execution-time sampling' in described,described
            assert all(operator in described for operator in ('Sort','Exchange','Window')),described
            assert not exchanges,described
        elif name=='global_window':
            assert not any(row[row.index('kind')+1]=='0' for row in exchanges),(name,described)
            assert any(row[row.index('kind')+1]=='2' for row in exchanges),(name,described)
        output=execute_native(root/(name+'-execution'),options)
        (root/(name+'-submission.txt')).write_text(output)
        result=next(shlex.split(line.split('=',1)[1])[0] for line in output.splitlines() if line.startswith('result='))
        observed=db.execute('SELECT * FROM read_parquet('+literal(result)+')').fetchall()
        assert sorted(observed,key=repr)==sorted(expected,key=repr),(name,observed,expected)
        if distributed:
            handle=next(line.split('query_id=',1)[1] for line in output.splitlines() if 'accepted query_id=' in line)
            window_executions.add((handle,observed_result_stage(options,output)))
        record.update(name=name,distributed=distributed);records.append(record)
        print('PASS partitioned-window '+name,flush=True)
    # Required preparation remains active when independent optimizations are disabled.
    if args.subcase in (None, 'partitioned_window_execution_modes'):
        sql = scenarios[0][1]
        saved = root/'integer_rank.bound'
        if args.subcase:
            saved.write_text(query('SELECT pg_catalog.lemo_compile('+literal(sql)+')')[0][0])
        expected=db.execute(sql.replace('business.items','read_parquet('+literal(typed)+')')).fetchall()
        for reuse in ['on','off']:
            options=['--native-query',saved,'--query_partitions','3','--aqe','off','--reuse-hash-partitioning',reuse,
                     '--native-optimizer-rule','unused-columns=off','--native-optimizer-rule','filter-pushdown=off']
            output=execute_native(root/('switches-'+reuse),options)
            result=next(shlex.split(line.split('=',1)[1])[0] for line in output.splitlines() if line.startswith('result='))
            assert sorted(db.execute('SELECT * FROM read_parquet('+literal(result)+')').fetchall(),key=repr)==sorted(expected,key=repr),reuse
        output=execute_native(root/'adaptive-window',['--native-query',saved,'--query_partitions','3','--aqe','on'])
        result=next(shlex.split(line.split('=',1)[1])[0] for line in output.splitlines() if line.startswith('result='))
        assert sorted(db.execute('SELECT * FROM read_parquet('+literal(result)+')').fetchall(),key=repr)==sorted(expected,key=repr)
        ranked = ('SELECT id,n FROM (SELECT id,ROW_NUMBER() OVER '
                  '(PARTITION BY active ORDER BY id) AS n FROM business.items) q WHERE n=2')
        bound = root/'row-number-filter.bound'
        bound.write_text(query('SELECT pg_catalog.lemo_compile('+literal(ranked)+')')[0][0])
        expected = db.execute(ranked.replace('business.items','read_parquet('+literal(typed)+')')).fetchall()
        assert expected and all(n == 2 for _, n in expected)
        for mode in ('on','off'):
            options = ['--native-query',bound,'--query_partitions','3','--aqe','off',
                       '--native-optimizer-rule','window-group-limit='+mode]
            plan = explain_native(options)
            (root/('row-number-filter-'+mode+'-plan.txt')).write_text(plan)
            formats = [tokens[tokens.index('format')+1] for tokens in map(str.split, plan.splitlines())
                       if tokens and tokens[0] in ('region_fragment', 'format')]
            assert bool({'89','97'}.intersection(formats)) == (mode == 'on'), (mode, plan)
            output = execute_native(root/('row-number-filter-'+mode), options)
            result = next(shlex.split(line.split('=',1)[1])[0] for line in output.splitlines() if line.startswith('result='))
            rows = db.execute('SELECT * FROM read_parquet('+literal(result)+')').fetchall()
            assert sorted(rows,key=repr) == sorted(expected,key=repr), (mode, rows, expected)
    if args.subcase in (None, 'window_worker_coverage'):
        deadline=time.monotonic()+5
        while len(window_workers)<2:
            for log in root.glob('worker-policy-*.log'):
                for line in log.read_text().splitlines():
                    if not line.startswith('{'):continue
                    try:event=json.loads(line)
                    except json.JSONDecodeError:continue # A concurrent logger may still be writing the final line.
                    if event.get('event')=='candidate_output_published' and (event.get('request_id'),event.get('stage_id')) in window_executions:
                        window_workers.add(event['worker_id'])
            assert len(window_workers)==2 or time.monotonic()<deadline,(window_workers,sorted(window_executions))
            if len(window_workers)<2:time.sleep(.05)
    if args.subcase is not None and args.subcase not in ('partitioned_window_execution_modes', 'window_worker_coverage'):
        if not any(row[0] == args.subcase for row in scenarios):
            raise ValueError(f'Unknown distributed PG case: {args.subcase}')
    (root/'partitioned-window-acceptance.json').write_text(json.dumps({'scenarios':records,'workers':2,'partitions':3,'reuse_switches':['on','off'],'aqe':['off','on'],'executed_window_workers':sorted(window_workers)},indent=2)+'\n')
    print('PASS partitioned-window complete groups, native order/frames, NULL/NaN/zero, empty/global and switches',flush=True)
    return

def planning_events(root, output, event):
    request = next(line.split('=', 1)[1] for line in output.splitlines()
                   if line.startswith('accepted query_id='))
    deadline = time.monotonic() + 5
    while True:
        for log in root.glob('coordinator-policy-*.log'):
            # Asynchronous sinks can leave a partial UTF-8 line while writing.
            records = [json.loads(line) for line in log.read_bytes().split(b'\n')[:-1]
                       if line.startswith(b'{') and (b'"query_state"' in line or event.encode() in line)]
            traces = {e['trace_parent'] for e in records if e.get('event') == 'query_state'
                      and e.get('request_id') == request and e.get('state') == 'succeeded'}
            if traces:
                assert len(traces) == 1, (request, traces)
                events = [e for e in records if e.get('event') == event and e.get('trace_parent') in traces]
                if events:
                    return events
        assert time.monotonic() < deadline, (request, event, root)
        time.sleep(.02)


def run_distributed_subqueries(*, args, db, execute_native, explain_native, literal, native_oracle, observed_native_plan, observed_result_stage, query, root, typed):
    if args.subcase in (None, 'grouped_runtime_filter'):
        from unittest.mock import patch
        for name,probe,eligible in [
                ('distinct','SELECT DISTINCT amount FROM business.items',True),
                ('group','SELECT amount FROM business.items GROUP BY amount',True),
                ('computed','SELECT DISTINCT amount%20 AS amount FROM business.items',False),
                ('multiple','SELECT DISTINCT amount,id FROM business.items',False),
                ('aggregate','SELECT amount,COUNT(*) AS n FROM business.items GROUP BY amount',False)]:
            sql=f'SELECT l.*,r.id AS build_id FROM ({probe}) l JOIN business.items r ON l.amount=r.amount WHERE r.id<9'
            saved=root/(name+'.bound')
            saved.write_text(query('SELECT pg_catalog.lemo_compile('+literal(sql)+')')[0][0])
            expected=db.execute(sql.replace('business.items','read_parquet('+literal(typed)+')')).fetchall()
            assert expected
            for mode in ('on','off'):
                options=['--native-query',saved,'--query_partitions','3','--join-strategy','broadcast-right',
                         '--aqe','off','--native-optimizer-rule','runtime-filter='+mode]
                with patch.dict(os.environ,LEMO_QUERY_TRACE_ENABLED='1'):
                    output=execute_native(root/(name+'-'+mode),options)
                result=next(shlex.split(line.split('=',1)[1])[0] for line in output.splitlines() if line.startswith('result='))
                observed=db.execute('SELECT * FROM read_parquet('+literal(result)+')').fetchall()
                assert Counter(observed)==Counter(expected),(name,mode,observed,expected)
                events = planning_events(root, output, 'broadcast_scan_preparation')
                assert events and all(e['runtime_filter']==mode and e['row_candidates']==int(eligible) and
                                      e['row_bindings']==int(eligible and mode=='on') for e in events),(name,mode,events)
                print('PASS grouped_runtime_filter',name,mode,flush=True)
        if args.subcase:return
    any_probe='CASE WHEN o.active IS NULL THEN NULL::bigint ELSE o.amount END'
    quantified_input=(
        'SELECT CASE WHEN i.id<2 THEN NULL::bigint ELSE i.amount END '
        'FROM business.items i WHERE i.id%5=o.id%5 AND (i.id<4 OR i.id=5)'
    )
    scenarios=[
        ('correlated_any_domains',f'SELECT o.id,{any_probe} = ANY ({quantified_input}) AS m FROM business.items o'),
        ('correlated_not_in_domains',f'SELECT o.id,{any_probe} NOT IN ({quantified_input}) AS m FROM business.items o'),
        ('mark_null',"SELECT o.id,o.active IN (SELECT i.active FROM business.items i WHERE i.id<9) AS m FROM business.items o"),
        ('mark_empty',"SELECT o.id,o.active IN (SELECT i.active FROM business.items i WHERE i.id<0) AS m FROM business.items o"),
        ('correlated_mark',"SELECT o.id,o.active IN (SELECT i.active FROM business.items i WHERE i.id%4=o.id%4) AS m FROM business.items o"),
        ('correlated_not_in',"SELECT o.id FROM business.items o WHERE o.active NOT IN (SELECT i.active FROM business.items i WHERE i.id%4=o.id%4)"),
        ('single',"SELECT o.id,(SELECT i.amount FROM business.items i WHERE i.id=o.id) AS n FROM business.items o"),
        ('count_empty',"SELECT o.id,(SELECT count(*) FROM business.items i WHERE i.id<o.id) AS n FROM business.items o"),
        ('nullable_domain',"SELECT o.id,(SELECT count(*) FROM business.items i WHERE i.active IS NOT DISTINCT FROM o.active) AS n FROM business.items o"),
        ('multiple_keys',"SELECT o.id,(SELECT count(*) FROM business.items i WHERE i.active IS NOT DISTINCT FROM o.active AND i.id%3=o.id%3) AS n FROM business.items o"),
        ('wide_state',"SELECT o.id,(SELECT sum(i.amount) FROM business.items i WHERE i.id%3=o.id%3) AS n FROM business.items o"),
        ('scalar_global',"SELECT o.id,(SELECT max(i.amount) FROM business.items i) AS n FROM business.items o"),
        ('nested',"SELECT o.id,(SELECT count(*) FROM business.items i WHERE i.id%3=o.id%3 AND i.active IN (SELECT j.active FROM business.items j WHERE j.id%2=i.id%2)) AS n FROM business.items o"),
    ]
    # A complete GROUP BY gives the outer relation three real Hash
    # partitions even though the small fixture is one Parquet row group.
    outer='(SELECT id,amount,active FROM business.items GROUP BY id,amount,active) o'
    scenarios=[(name,sql.replace('FROM business.items o','FROM '+outer)) for name,sql in scenarios]
    scenarios.append(('duplicate_outer', 'SELECT o.id,o.active IN (SELECT i.active FROM business.items i) AS m FROM (SELECT id,active FROM business.items UNION ALL SELECT id,active FROM business.items) o'))
    marked='SELECT o.id,o.active IN (SELECT i.active FROM business.items i WHERE i.id<9) AS m FROM '+outer
    scenarios.extend([
        ('consumer_group','SELECT m,count(*) AS n FROM ('+marked+') q GROUP BY m'),
        ('consumer_distinct','SELECT DISTINCT m FROM ('+marked+') q'),
        ('consumer_window','SELECT id,row_number() OVER (ORDER BY id) AS n FROM ('+marked+') q WHERE m IS NOT FALSE'),
        ('consumer_union','('+marked+') UNION ALL ('+marked+')'),
        ('consumer_intersect','('+marked+') INTERSECT ('+marked+')'),
    ])
    records=[];executions=set();executed_workers=set()
    mixed_cardinality_sql=(
        'SELECT o.id,(SELECT i.amount FROM business.items i '
        'WHERE i.id%5=o.id%5 AND (i.id<4 OR i.id=5)) AS n FROM '+outer)
    if args.subcase in (None, 'scalar_zero_or_one'):
        bounded_cardinality_sql=mixed_cardinality_sql.replace('(i.id<4 OR i.id=5)','i.id<4')
        record=native_oracle(bounded_cardinality_sql,ordered=False)
        scalar_bound=root/'scalar-zero-or-one.bound'
        scalar_bound.write_text(query('SELECT pg_catalog.lemo_compile('+literal(bounded_cardinality_sql)+')')[0][0])
        scalar_plan=explain_native(['--native-query',scalar_bound,'--query_partitions','3','--aqe','off'])
        scalar_result=int(next(line.split()[1] for line in scalar_plan.splitlines() if line.startswith('result_stage ')))
        assert explain_task_counts(scalar_plan)[scalar_result]==3,scalar_plan
        # The root can be fused into a Region, so inspect its actual
        # outer Shuffle and complete broadcast inputs in the public plan.
        result_section=scalar_plan.split(f'\nstage {scalar_result} native_fragment\n',1)[1].split('\nstage ',1)[0]
        assert re.search(r'(?m)^input_summary port \d+ kind 2 exchange [1-9]\d* ',result_section),scalar_plan
        assert re.search(r'(?m)^input_summary port \d+ kind 3 exchange [1-9]\d* ',result_section),scalar_plan
        record.update(name='scalar_zero_or_one');records.append(record)
        print('PASS distributed-subqueries scalar_zero_or_one',flush=True)
    if args.subcase in (None, 'mixed_scalar_cardinality'):
        record=native_oracle(mixed_cardinality_sql,error=('XX000','more than one row'))
        record.update(name='mixed_scalar_cardinality');records.append(record)
        print('PASS distributed-subqueries mixed_scalar_cardinality',flush=True)
    mark_controls=[
        ('outer_grouping_without_mark','SELECT o.id,o.amount,o.active FROM '+outer),
        ('mark_without_outer_grouping',
         'SELECT o.id,o.active IN (SELECT i.active FROM business.items i WHERE i.id<9) AS m FROM business.items o'),
        ('mark_integer',
         'SELECT o.id,o.amount IN (SELECT i.amount FROM business.items i WHERE i.id<9) AS m FROM '+outer),
    ]
    for name,sql in mark_controls:
        if args.subcase not in (None, name):
            continue
        record=native_oracle(sql,ordered=False)
        record.update(name=name);records.append(record)
        print('PASS distributed-subqueries '+name,flush=True)
    for name,sql in scenarios:
        if args.subcase not in (None, name, 'subquery_worker_coverage'):
            continue
        record=native_oracle(sql,ordered=False)
        oracle=sql.replace('business.items','read_parquet('+literal(typed)+')')
        saved=root/(name+'.bound');saved.write_text(query('SELECT pg_catalog.lemo_compile('+literal(sql)+')')[0][0])
        options=['--native-query',saved,'--query_partitions','3','--aqe','off']
        job=root/(name+'-execution')
        if name=='scalar_global':
            pending=explain_native(options)
            assert 'subquery_result pending execution-time preparation' in pending,pending
            assert 'Subquery scalar-subquery#' in pending and 'HashAggregate' in pending,pending
            assert 'result_stage ' not in pending and 'LEMO_PLAN 1' not in pending,pending
            output=execute_native(job, options)
            described=observed_native_plan(options, output)
        else:
            described=explain_native(options)
            output=execute_native(job, options)
            if name=='consumer_window':
                described=observed_native_plan(options, output)
        (root/(name+'-plan.txt')).write_text(described)
        result_stage=int(next(line.split()[1] for line in described.splitlines() if line.startswith('result_stage ')))
        task_counts=explain_task_counts(described)
        expected_parts=2 if name=='duplicate_outer' else 6 if name=='consumer_union' else 3
        distributed_stage=result_stage
        if name=='consumer_window':
            # The unpartitioned Window consumes the parallel subquery
            # output through its required Single Gather.
            sections={int(stage.split()[0]):stage for stage in explain_stage_sections(described)}
            gather=list(input_summaries(sections[result_stage]))
            assert task_counts[result_stage]==1 and len(gather)==1 and gather[0]['kind']=='4',described
            distributed_stage=int(gather[0]['producer_stage_id'])
            exchange_id=gather[0]['exchange']
            assert any(line.startswith(f'exchange {exchange_id} ') and ' kind 2 buckets 1 ' in line
                       for line in sections[distributed_stage].splitlines()),described
        assert task_counts[distributed_stage]==expected_parts,(name,described)
        result=next(shlex.split(line.split('=',1)[1])[0] for line in output.splitlines() if line.startswith('result='))
        actual='SELECT * FROM read_parquet('+literal(result)+')'
        difference='(('+actual+') EXCEPT ALL ('+oracle+')) UNION ALL (('+oracle+') EXCEPT ALL ('+actual+'))'
        assert db.execute(difference).fetchall()==[],(name,result)
        handle=next(line.split('query_id=',1)[1] for line in output.splitlines() if 'accepted query_id=' in line)
        if name!='consumer_window':
            distributed_stage=observed_result_stage(options,output)
        executions.add((handle,distributed_stage))
        record.update(name=name,partitions=task_counts[result_stage],distributed_partitions=expected_parts);records.append(record)
        print('PASS distributed-subqueries '+name,flush=True)
    if args.subcase in (None, 'cardinality_error'):
        error_sql=('SELECT o.id,(SELECT i.amount FROM business.items i WHERE i.id%2=o.id%2) FROM '+outer)
        native_oracle(error_sql,error=('XX000','more than one row'))
        saved=root/'cardinality-error.bound';saved.write_text(query('SELECT pg_catalog.lemo_compile('+literal(error_sql)+')')[0][0])
        options=['--native-query',saved,'--query_partitions','3','--aqe','off']
        described=explain_native(options)
        result_stage=int(next(line.split()[1] for line in described.splitlines() if line.startswith('result_stage ')))
        count=explain_task_counts(described)[result_stage]
        assert count==3,described
        try:execute_native(root/'cardinality-error-execution',options)
        except RuntimeError as failure:assert 'more than one row' in str(failure).lower(),str(failure)
        else:raise AssertionError('partitioned scalar subquery lost its multiple-row error')
    # Scalar-domain separation must agree with the pinned engine even
    # when an outer filter/CASE/Limit does not consume its scalar value.
    scalar_boundary_cases = [
        ('scalar_filter_group', 'SELECT o.id,sum(o.amount::double precision) FROM business.items o WHERE o.id=(SELECT i.id FROM business.items i WHERE i.id=1) GROUP BY o.id'),
        ('scalar_checked_projection', 'SELECT o.id,o.amount::numeric(1,0) FROM business.items o WHERE o.id=(SELECT i.id FROM business.items i WHERE i.id=1)'),
        ('scalar_unreached_projection', 'SELECT o.id,o.amount::numeric(1,0) FROM business.items o WHERE o.id%31=30 AND o.id=(SELECT i.id FROM business.items i WHERE i.id=1)'),
        ('scalar_checked_join', 'SELECT o.id FROM business.items o JOIN business.items j ON o.id=j.id AND o.amount::numeric(38,2)*1.1>j.amount WHERE o.id=(SELECT i.id FROM business.items i WHERE i.id=1)'),
        ('scalar_matched_overflow', 'SELECT o.id FROM business.items o JOIN business.items j ON o.id=j.id AND o.amount::numeric(38,2)*999999999999999999999999999999999999.99>j.amount WHERE o.id=(SELECT i.id FROM business.items i WHERE i.id=1)'),
        ('scalar_zero', 'SELECT o.id FROM business.items o WHERE o.id=(SELECT i.id FROM business.items i WHERE i.id<0)'),
        ('scalar_null', 'SELECT o.id FROM business.items o WHERE o.id=(SELECT NULL::integer FROM business.items i WHERE i.id=1)'),
        ('scalar_duplicate_error', 'SELECT o.id FROM business.items o WHERE o.id=(SELECT 1 FROM business.items i WHERE i.id<3)'),
        ('scalar_filtered_error', 'SELECT o.id FROM business.items o WHERE o.id%31=30 AND o.id=(SELECT i.id FROM business.items i WHERE i.id<3)'),
        ('scalar_case_demand', 'SELECT CASE WHEN o.id%31=30 THEN (SELECT i.id FROM business.items i WHERE i.id<3) ELSE 0 END FROM business.items o'),
        ('scalar_zero_demand', 'SELECT o.id,(SELECT i.id FROM business.items i WHERE i.id<3) FROM business.items o LIMIT 0'),
        ('scalar_finite_input', 'SELECT o.id FROM business.items o WHERE o.id=(SELECT i.id FROM business.items i WHERE i.id<3 LIMIT 1)'),
        ('scalar_unmatched_checked_join', 'SELECT o.id FROM business.items o JOIN business.items j ON o.id=j.id+1000 AND o.amount::numeric(38,2)*999999999999999999999999999999999999.99>j.amount WHERE o.id=(SELECT i.id FROM business.items i WHERE i.id=1)'),
    ]
    for name,sql in scalar_boundary_cases:
        if args.subcase not in (None, name):
            continue
        reference=sql.replace('business.items','read_parquet('+literal(typed)+')')
        expected_error=None
        reference_error=None
        try:db.execute(reference).fetchall()
        except duckdb.Error as failure:
            message=str(failure).lower()
            expected=next((text for text in ('more than one row','could not cast','overflow') if text in message),None)
            assert expected is not None,(name,str(failure))
            if expected=='more than one row':
                expected_error=('21000','SCALAR_SUBQUERY_TOO_MANY_ROWS')
                reference_error=expected
            else:
                expected_error=('XX000',expected)
        if name=='scalar_unmatched_checked_join':
            saved=root/'scalar-unmatched.bound'
            saved.write_text(query('SELECT pg_catalog.lemo_compile('+literal(sql)+')')[0][0])
            options=['--native-query',saved,'--query_partitions','3','--aqe','off']
            output=execute_native(root/'scalar-unmatched',options)
            (root/'scalar-unmatched-plan.txt').write_text(observed_native_plan(options,output))
        record=native_oracle(sql,ordered=False,error=expected_error,reference_error=reference_error)
        record.update(name=name);records.append(record)
        print('PASS distributed-subqueries '+name,flush=True)
    if args.subcase in (None, 'subquery_worker_coverage'):
        deadline=time.monotonic()+5
        while len(executed_workers)<2:
            for log in root.glob('worker-policy-*.log'):
                for line in log.read_text().splitlines():
                    if not line.startswith('{'):continue
                    try:event=json.loads(line)
                    except json.JSONDecodeError:continue
                    if event.get('event')=='candidate_output_published' and (event.get('request_id'),event.get('stage_id')) in executions:
                        executed_workers.add(event['worker_id'])
            assert len(executed_workers)==2 or time.monotonic()<deadline,(executed_workers,sorted(executions))
            if len(executed_workers)<2:time.sleep(.05)
    if args.subcase is not None and args.subcase not in ('scalar_zero_or_one', 'mixed_scalar_cardinality', 'cardinality_error', 'subquery_worker_coverage'):
        if not any(row[0] == args.subcase for row in scenarios + mark_controls + scalar_boundary_cases):
            raise ValueError(f'Unknown distributed PG case: {args.subcase}')
    (root/'distributed-subquery-acceptance.json').write_text(json.dumps({'scenarios':records,'executed_workers':sorted(executed_workers)},indent=2)+'\n')
    return

def run_distributed_set_ops(*, args, client, db, execute_native, explain_native, literal, native_baseline, native_files, native_oracle, observed_result_stage, query, root, typed):
    base='SELECT id%5 AS k,label AS s,active AS b FROM business.items'
    left=base+' UNION ALL '+base+' WHERE id<7'
    right=base+' WHERE id<17'
    empty=base+' WHERE id<0'
    floating="SELECT CASE WHEN id%3=0 THEN '-0'::double precision WHEN id%3=1 THEN '0'::double precision ELSE 'NaN'::double precision END AS k,active AS b FROM business.items"
    joined=(
        'SELECT l.id%5 AS k,l.label AS s FROM business.items l '
        'JOIN business.items r ON l.id%5=r.id%5 WHERE l.id<7 AND r.id<12'
    )
    grouped='SELECT label,active,COUNT(*) AS n FROM business.items'
    scenarios=[
        ('distinct_nullable','SELECT DISTINCT label,active FROM business.items',True),
        ('distinct_computed',"SELECT DISTINCT id%5 AS k,COALESCE(label,'') AS s FROM business.items",True),
        ('distinct_collision','SELECT DISTINCT 0 AS k,id%5 AS v FROM business.items',True),
        ('distinct_float','SELECT DISTINCT * FROM ('+floating+') f',True),
        ('wide_window_distinct','SELECT DISTINCT label,SUM(amount) OVER (PARTITION BY label ORDER BY id) AS n FROM business.items',True),
    ]
    for operation in ['EXCEPT','EXCEPT ALL','INTERSECT','INTERSECT ALL']:
        scenarios.append((operation.lower().replace(' ','_'),'('+left+') '+operation+' ('+right+')',True))
    scenarios.extend([
        ('empty_right','('+left+') EXCEPT ALL ('+empty+')',False),
        ('empty_left','('+empty+') INTERSECT ALL ('+left+')',False),
        ('except_all_nullable_right',
         '(SELECT id%3 AS k,active AS b FROM business.items) EXCEPT ALL '
         '(SELECT CASE WHEN id%5=0 THEN NULL::integer ELSE id%3 END AS k,active AS b '
         'FROM business.items WHERE id<17)',True),
        ('same_input','('+left+') INTERSECT ALL ('+left+')',True),
        ('float_all','('+floating+' UNION ALL '+floating+') EXCEPT ALL ('+floating+' WHERE id<11)',True),
        ('nested','(('+left+') EXCEPT ALL ('+right+')) INTERSECT ALL ('+base+')',True),
        ('window_consumer','SELECT k,s,b,COUNT(*) OVER (PARTITION BY b) AS n FROM (('+left+') EXCEPT ALL ('+right+')) q',True),
    ])
    # Repeated active values (including NULL) create peers within each label.
    scenarios.append(('wide_window_distinct_peers',
        'SELECT DISTINCT label,SUM(amount) OVER (PARTITION BY label ORDER BY active) AS n FROM business.items',True))
    input_scenarios=[
        ('join_input_except_all','('+joined+') EXCEPT ALL ('+joined+' AND r.id<5)',True),
        ('grouped_inputs_intersect_all',
         '('+grouped+' GROUP BY label,active) INTERSECT ALL '
         '('+grouped+' WHERE id<>22 GROUP BY label,active)',True),
    ]
    ntile_input = (
        '(SELECT id,0 AS branch FROM business.items '
        'UNION ALL SELECT id,1 AS branch FROM business.items) q'
    )
    scenarios.append(('runtime_ntile_union',
        'SELECT branch,id,NTILE(CASE WHEN id%7=0 THEN NULL::integer '
        'ELSE 2+branch+id%2 END) OVER (ORDER BY branch,id) AS n FROM '+ntile_input,False))
    scenarios.append(('runtime_ntile_original',
        'SELECT branch,user_id,amount,ntile(CAST(COALESCE(abs(user_id),1) AS INTEGER)) '
        'OVER (ORDER BY branch,user_id NULLS LAST,amount NULLS LAST) AS n FROM '
        '(SELECT user_id,amount,0 AS branch FROM business.native_values UNION ALL '
        'SELECT user_id,amount,1 AS branch FROM business.native_values) s',False))
    # Exercise global ordering through PG, including its preparation jobs.
    records=[];executions=set();executed_workers=set()
    if args.subcase in (None, 'wide_window_distinct_ordered'):
        wide_ordered = (
            'SELECT DISTINCT active,SUM(CASE WHEN active THEN '
            '9223372036854775807::bigint END) OVER (PARTITION BY active) AS n '
            'FROM business.items ORDER BY n NULLS FIRST,active NULLS FIRST'
        )
        ordered_record = native_oracle(wide_ordered, ordered=True)
        ordered_record.update(name='wide_window_distinct_ordered')
        records.append(ordered_record)
        print('PASS distributed-set-ops wide_window_distinct_ordered', flush=True)
    for name,sql,distributed in input_scenarios+scenarios:
        # Only distributed scenarios contribute a (query, stage) to the Worker check.
        if args.subcase not in (None, name) and not (args.subcase == 'set_worker_coverage' and distributed):
            continue
        oracle=sql.replace('business.items','read_parquet('+literal(typed)+')').replace(
            'business.native_values','read_parquet('+literal(native_files['native_values'])+')')
        ntile_columns={'runtime_ntile_union':(2,), 'runtime_ntile_original':(3,)}
        record=native_oracle(sql,reference=oracle,ordered=False,integer_slots=ntile_columns.get(name,()))
        saved=root/(name+'.bound');saved.write_text(query('SELECT pg_catalog.lemo_compile('+literal(sql)+')')[0][0])
        options=['--native-query',saved,'--query_partitions','3','--aqe','off']
        described=explain_native(options);(root/(name+'-plan.txt')).write_text(described)
        exchanges=[shlex.split(line) for line in described.splitlines() if line.startswith('exchange ')]
        if distributed:
            hash_exchanges={row[1] for row in exchanges if row[row.index('kind')+1]=='0'}
            assert hash_exchanges,(name,described)
            stages=explain_task_counts(described)
            if name=='join_input_except_all':
                result_stage=int(next(line.split()[1] for line in described.splitlines() if line.startswith('result_stage ')))
                result_plan=next(stage for stage in explain_stage_sections(described) if stage.startswith(f'{result_stage} '))
                assert stages[result_stage]==3 and any(
                    row['exchange'] in hash_exchanges for row in input_summaries(result_plan)
                ),(name,described)
            else:
                assert not any(row[row.index('kind')+1]=='2' for row in exchanges),(name,described)
                assert any(count==3 for count in stages.values()),(name,described)
        output=execute_native(root/(name+'-execution'),options)
        result=next(shlex.split(line.split('=',1)[1])[0] for line in output.splitlines() if line.startswith('result='))
        actual='SELECT * FROM read_parquet('+literal(result)+')'
        difference='(('+actual+') EXCEPT ALL ('+oracle+')) UNION ALL (('+oracle+') EXCEPT ALL ('+actual+'))'
        assert db.execute(difference).fetchall()==[],(name,result)
        if distributed:
            handle=next(line.split('query_id=',1)[1] for line in output.splitlines() if 'accepted query_id=' in line)
            executions.add((handle,observed_result_stage(options,output)))
        record.update(name=name,distributed=distributed);records.append(record)
        print('PASS distributed-set-ops '+name,flush=True)
    if args.subcase in (None, 'invalid_runtime_ntile'):
        native_baseline(
            'SELECT NTILE(CASE WHEN id=0 THEN 0 ELSE 2 END) OVER (ORDER BY branch,id) FROM '+ntile_input,
            ordered=False,integer_slots=(0,))
    if args.subcase in (None, 'runtime_ntile_finite_demand'):
        original_ntile = next(sql for name,sql,_ in scenarios if name=='runtime_ntile_original')
        _, errors, _, _ = client.query('EXPLAIN (FORMAT JSON) '+original_ntile+' LIMIT 1')
        assert any('finite consumption would gather input rows for runtime NTILE' in error['M']
                   for error in errors),errors
        assert query(original_ntile+' LIMIT 0')==[]
        one_source_ntile=original_ntile.replace(
            'SELECT user_id,amount,1 AS branch FROM business.native_values',
            'SELECT 42::BIGINT,0::BIGINT,1')
        one_source_result=query(one_source_ntile+' LIMIT 1')
        one_source_oracle=one_source_ntile.replace(
            'business.native_values','read_parquet('+literal(native_files['native_values'])+')')
        expected_rows=[[None if value is None else str(value) for value in row]
                       for row in db.execute(one_source_oracle).fetchall()]
        assert len(one_source_result)==1 and one_source_result[0] in expected_rows,one_source_result
        blocking_ntile='SELECT max(n) AS n FROM ('+original_ntile+') s LIMIT 1'
        native_oracle(blocking_ntile,reference=blocking_ntile.replace(
            'business.native_values','read_parquet('+literal(native_files['native_values'])+')'),integer_slots=(0,))
        skippable_ntile=('SELECT id AS n FROM business.items WHERE id=0 UNION ALL '
                         'SELECT max(n) FROM ('+original_ntile+') s LIMIT 1')
        _, errors, _, _ = client.query('EXPLAIN (FORMAT JSON) '+skippable_ntile)
        assert any('finite consumption would gather input rows for runtime NTILE' in error['M']
                   for error in errors),errors
    if args.subcase in (None, 'except_all_exchange_reuse'):
        saved = root/'except_all.bound'
        except_all = next(sql for name, sql, _ in scenarios if name == 'except_all')
        if args.subcase:
            saved.write_text(query('SELECT pg_catalog.lemo_compile('+literal(except_all)+')')[0][0])
        oracle = except_all.replace('business.items','read_parquet('+literal(typed)+')')
        for reuse in ['on','off']:
            options=['--native-query',saved,'--query_partitions','3','--aqe','on','--reuse-hash-partitioning',reuse,
                     '--native-optimizer-rule','unused-columns=off','--native-optimizer-rule','filter-pushdown=off']
            output=execute_native(root/('switches-'+reuse),options)
            result=next(shlex.split(line.split('=',1)[1])[0] for line in output.splitlines() if line.startswith('result='))
            actual='SELECT * FROM read_parquet('+literal(result)+')'
            assert db.execute('(('+actual+') EXCEPT ALL ('+oracle+')) UNION ALL (('+oracle+') EXCEPT ALL ('+actual+'))').fetchall()==[],reuse
    if args.subcase in (None, 'set_worker_coverage'):
        deadline=time.monotonic()+5
        while len(executed_workers)<2:
            for log in root.glob('worker-policy-*.log'):
                for line in log.read_text().splitlines():
                    if not line.startswith('{'):continue
                    try:event=json.loads(line)
                    except json.JSONDecodeError:continue
                    if event.get('event')=='candidate_output_published' and (event.get('request_id'),event.get('stage_id')) in executions:
                        executed_workers.add(event['worker_id'])
            assert len(executed_workers)==2 or time.monotonic()<deadline,(executed_workers,sorted(executions))
            if len(executed_workers)<2:time.sleep(.05)
    if args.subcase is not None and args.subcase not in ('wide_window_distinct_ordered', 'invalid_runtime_ntile', 'runtime_ntile_finite_demand', 'except_all_exchange_reuse', 'set_worker_coverage'):
        if not any(row[0] == args.subcase for row in input_scenarios + scenarios):
            raise ValueError(f'Unknown distributed PG case: {args.subcase}')
    (root/'distributed-set-acceptance.json').write_text(json.dumps({'scenarios':records,'partitions':3,'executed_workers':sorted(executed_workers),'reuse_switches':['on','off']},indent=2)+'\n')
    print('PASS distributed-set-ops complete tuple bags, NULL/NaN/zero, typed values, consumers and switches',flush=True)
    return

def run_distributed_order(*, args, db, execute_native, explain_native, literal, native_oracle, native_request, policy_master, query, root, select_distributed_scenarios, typed):
    from rpc_fixture import observe_queries
    scenarios=[
        ('multi','SELECT id,amount FROM business.items ORDER BY amount DESC,id',None),
        ('hidden','SELECT label FROM business.items ORDER BY amount DESC,id',None),
        ('text','SELECT id,label FROM business.items ORDER BY label DESC NULLS LAST,id',None),
        ('nullable_peers','SELECT label,active FROM business.items '
         'ORDER BY label DESC NULLS LAST,active ASC NULLS FIRST',None),
        ('computed','SELECT id+17 AS v FROM business.items ORDER BY id%5 DESC,id',None),
        ('all_null','SELECT id,label FROM business.items WHERE id%5=0 ORDER BY label NULLS LAST,id DESC',None),
        ('empty','SELECT id FROM business.items WHERE id<0 ORDER BY id',None),
        ('wide','SELECT id%5 AS k,SUM(amount) AS n FROM business.items GROUP BY id%5 ORDER BY n DESC,k',None),
        ('hidden_decimal','SELECT id%5 AS k FROM business.items GROUP BY id%5 ORDER BY CAST(SUM(amount) AS numeric(38,0)) DESC,id%5',None),
        ('hidden_wide','SELECT id%5 AS k FROM business.items GROUP BY id%5 ORDER BY SUM(amount) DESC,id%5',None),
        ('boolean','SELECT id,active FROM business.items ORDER BY active NULLS FIRST,id DESC',None),
        ('date','SELECT id,day FROM business.items ORDER BY day DESC,id',None),
        ('floating',"SELECT id,CASE WHEN id%5=0 THEN NULL::double precision WHEN id%5=1 THEN 'NaN'::double precision WHEN id%5=2 THEN '-Infinity'::double precision WHEN id%5=3 THEN 'Infinity'::double precision ELSE '-0'::double precision END AS x FROM business.items ORDER BY x NULLS FIRST,id",None),
        ('duplicates','SELECT id FROM (SELECT id FROM business.items UNION ALL SELECT id FROM business.items) q ORDER BY id DESC',None),
    ]
    scenarios = select_distributed_scenarios(scenarios, args.subcase, ())
    records=[]
    for name,sql,reference in scenarios:
        record=native_oracle(sql,ordered=True,reference=reference)
        saved=root/(name+'.bound');saved.write_text(query('SELECT pg_catalog.lemo_compile('+literal(sql)+')')[0][0])
        options=['--native-query',saved,'--query_partitions','3','--aqe','off']
        described=explain_native(options);(root/(name+'-plan.txt')).write_text(described)
        output=execute_native(root/name,options)
        sampled='range_boundaries pending execution-time sampling' in described
        if sampled:
            _,_,policy=native_request(options)
            address,_=policy_master(policy)
            handle=next(line.split('query_id=',1)[1] for line in output.splitlines() if 'accepted query_id=' in line)
            observations=observe_queries(address)
            assert handle in observations,(name,handle,list(observations))
            described=observations[handle].execution_plan
            (root/(name+'-executed-plan.txt')).write_text(described)
        if name!='empty':
            scopes=[tuple(map(int,line.split()[1::2])) for line in described.splitlines() if line.startswith('format ')]
            # Partial Bounds may be fused with the shared source into a multi-output region.
            # Final Bounds still consumes the complete gathered summaries in Single.
            # Local Sort may be fused with its retained projection in the
            # result execution region. Native contract tests inspect the
            # leaf; this entry point checks Range wiring and actual order.
            result_stage=int(next(line.split()[1] for line in described.splitlines() if line.startswith('result_stage ')))
            fused_result=f'stage {result_stage} native_fragment\nformat 26 scope 0\n' in described
            # Sampling runs as a preparation Job; the final graph has its
            # sealed Range exchange but does not contain the bounds stages.
            if sampled:
                ranges=[shlex.split(line) for line in described.splitlines()
                        if line.startswith('exchange ') and ' kind 3 ' in line]
                assert ranges and all(f'exchange {edge[1]} ' in described.split(f'stage {result_stage} native_fragment\n',1)[1]
                                      for edge in ranges),(name,described)
            else:
                assert any(fmt in (19,33,52) and scope==0 for fmt,scope in scopes),(name,described)
            assert any(scope==10 for _,scope in scopes) and (any(scope==11 for _,scope in scopes) or fused_result),(name,described)
        result=next(shlex.split(line.split('=',1)[1])[0] for line in output.splitlines() if line.startswith('result='))
        actual=db.execute('SELECT * FROM read_parquet('+literal(result)+')').fetchall()
        expected=db.execute((reference or sql).replace('business.items','read_parquet('+literal(typed)+')')).fetchall()
        assert len(actual)==len(expected) and all(len(row)==len(other) and all(
            a==b or (isinstance(a,float) and isinstance(b,float) and math.isnan(a) and math.isnan(b))
            for a,b in zip(row,other)) for row,other in zip(actual,expected)),(name,actual,expected)
        records.append(record);print('PASS distributed-order '+name,flush=True)
    (root/'distributed-order-acceptance.json').write_text(json.dumps({'scenarios':records,'partitions':3,'workers':2},indent=2)+'\n')
    return

def distributed_topn_policy(mode, *, default_aqe):
    # The policy pool uses the ordered argument tuple as its reuse key.
    policy = [] if default_aqe else ['--aqe', 'off']
    return policy + ['--native-optimizer-rule', 'distributed-topn='+mode]


def run_distributed_topn(*, args, client, db, execute_native, explain_native, literal, native_oracle, observed_native_plan, query, root, select_distributed_scenarios, typed, policy_log_roots=()):
    scenarios=[
        ('basic','SELECT id,amount FROM business.items ORDER BY amount DESC,id LIMIT 4 OFFSET 3',None),
        ('hidden_key','SELECT label FROM business.items ORDER BY amount DESC,id LIMIT 5 OFFSET 2',None),
        ('computed_key','SELECT id,label FROM business.items ORDER BY id%5 DESC,id LIMIT 4 OFFSET 3',None),
        ('nulls_first','SELECT id,label FROM business.items ORDER BY label NULLS FIRST,id DESC LIMIT 7 OFFSET 2',None),
        ('nulls_last','SELECT id,label FROM business.items ORDER BY label DESC NULLS LAST,id LIMIT 6 OFFSET 4',None),
        ('floating',"SELECT id,CASE WHEN id%4=0 THEN NULL::double precision WHEN id%4=1 THEN 'NaN'::double precision WHEN id%4=2 THEN '-0'::double precision ELSE '0'::double precision END AS x FROM business.items ORDER BY x NULLS FIRST,id LIMIT 18 OFFSET 3",None),
        ('offset_past','SELECT id FROM business.items ORDER BY id LIMIT 4 OFFSET 100',None),
        ('large_limit','SELECT id FROM business.items ORDER BY id LIMIT 100 OFFSET 2',None),
        ('empty','SELECT id FROM business.items WHERE id<0 ORDER BY id LIMIT 3',None),
        ('zero','SELECT id FROM business.items ORDER BY id LIMIT 0',None),
        ('duplicate_bag','SELECT id,amount FROM (SELECT id,amount FROM business.items UNION ALL SELECT id,amount FROM business.items) q ORDER BY amount DESC,id LIMIT 9 OFFSET 3',None),
        ('join','SELECT l.id,r.amount FROM business.items l JOIN business.items r ON l.id=r.id ORDER BY r.amount DESC,l.id LIMIT 4 OFFSET 2',None),
        ('distinct','SELECT DISTINCT id%7 AS k FROM business.items ORDER BY k DESC LIMIT 3 OFFSET 2',None),
        ('set','(SELECT id FROM business.items EXCEPT ALL SELECT id FROM business.items WHERE id%3=0) ORDER BY id DESC LIMIT 5 OFFSET 2',None),
        ('ties_cross_peer_boundary',
         'SELECT label FROM business.items ORDER BY label NULLS FIRST OFFSET 4 ROWS FETCH FIRST 2 ROWS WITH TIES',
         'SELECT label FROM (SELECT label,row_number() OVER (ORDER BY label NULLS FIRST) AS rn,'
         'rank() OVER (ORDER BY label NULLS FIRST) AS r FROM business.items) q '
         'WHERE rn>4 AND r<=6 ORDER BY label NULLS FIRST'),
        ('wide_aggregate','SELECT id%5 AS k,SUM(amount) AS n FROM business.items GROUP BY id%5 ORDER BY n DESC,k LIMIT 3 OFFSET 1',None),
        ('hidden_wide_sort','SELECT id%5 AS k FROM business.items GROUP BY id%5 ORDER BY SUM(amount) DESC,id%5',None),
        ('hidden_wide_aggregate','SELECT id%5 AS k FROM business.items GROUP BY id%5 ORDER BY SUM(amount) DESC,id%5 LIMIT 3 OFFSET 1',None),
        ('deferred_case','SELECT CASE WHEN id<2 THEN id ELSE CAST(label AS INTEGER) END AS v FROM business.items ORDER BY id LIMIT 2',None),
        ('deferred_nested','SELECT v FROM (SELECT id,CASE WHEN id<2 THEN id ELSE CAST(label AS INTEGER) END AS v FROM business.items) q ORDER BY id LIMIT 2',None),
        ('deferred_computed_key','SELECT CASE WHEN id<2 THEN id ELSE CAST(label AS INTEGER) END AS v FROM business.items ORDER BY id+1 LIMIT 2',None),
        ('deferred_reordered','SELECT CASE WHEN id<2 THEN id ELSE CAST(label AS INTEGER) END AS v,id+10 AS n FROM business.items ORDER BY id LIMIT 2',None),
        ('deferred_desc','SELECT CASE WHEN id>=21 THEN id ELSE CAST(label AS INTEGER) END AS v FROM business.items ORDER BY id DESC LIMIT 2',None),
        ('deferred_empty','SELECT CASE WHEN id<0 THEN id ELSE CAST(label AS INTEGER) END AS v FROM business.items WHERE id<0 ORDER BY id LIMIT 2',None),
        ('deferred_case_zero','SELECT CASE WHEN id<0 THEN id ELSE CAST(label AS INTEGER) END AS v FROM business.items ORDER BY id LIMIT 0',None),
        ('deferred_case_offset','SELECT CASE WHEN id<3 THEN id ELSE CAST(label AS INTEGER) END AS v FROM business.items ORDER BY id LIMIT 2 OFFSET 1',None),
        ('hidden_decimal_aggregate','SELECT id%5 AS k FROM business.items GROUP BY id%5 ORDER BY CAST(SUM(amount) AS numeric(38,0)) DESC,id%5 LIMIT 3 OFFSET 1',None),
        ('wide_window','SELECT id,SUM(amount) OVER (PARTITION BY label ORDER BY id) AS n FROM business.items ORDER BY id DESC LIMIT 4 OFFSET 2',None),
        ('nested','SELECT * FROM (SELECT id,amount FROM business.items ORDER BY amount DESC,id LIMIT 8 OFFSET 2) q ORDER BY id LIMIT 3 OFFSET 1',None),
        ('window_consumer','SELECT id,COUNT(*) OVER (PARTITION BY id%2) AS n FROM (SELECT id FROM business.items ORDER BY id DESC LIMIT 7 OFFSET 2) q ORDER BY id',None),
        ('ties_aliases','SELECT label AS a,label AS b FROM business.items ORDER BY b NULLS FIRST OFFSET 2 ROWS FETCH FIRST 2 ROWS WITH TIES',
         'SELECT label AS a,label AS b FROM (SELECT label,row_number() OVER (ORDER BY label NULLS FIRST) AS rn,rank() OVER (ORDER BY label NULLS FIRST) AS r FROM business.items) q WHERE rn>2 AND r<=4 ORDER BY b NULLS FIRST'),
        ('ties_multikey','SELECT label,id%3 AS g FROM business.items ORDER BY label NULLS FIRST,g DESC OFFSET 2 ROWS FETCH FIRST 3 ROWS WITH TIES',
         'SELECT label,g FROM (SELECT label,id%3 AS g,row_number() OVER (ORDER BY label NULLS FIRST,id%3 DESC) AS rn,rank() OVER (ORDER BY label NULLS FIRST,id%3 DESC) AS r FROM business.items) q WHERE rn>2 AND r<=5 ORDER BY label NULLS FIRST,g DESC'),
        ('ties_desc','SELECT label FROM business.items ORDER BY label DESC NULLS LAST FETCH FIRST 2 ROWS WITH TIES',
         'SELECT label FROM (SELECT label,rank() OVER (ORDER BY label DESC NULLS LAST) AS r FROM business.items) q WHERE r<=2 ORDER BY label DESC NULLS LAST'),
        ('ties_empty','SELECT label FROM business.items WHERE id<0 ORDER BY label FETCH FIRST 2 ROWS WITH TIES',
         'SELECT label FROM business.items WHERE id<0 ORDER BY label'),
        ('ties','SELECT label FROM business.items ORDER BY label NULLS FIRST OFFSET 2 ROWS FETCH FIRST 2 ROWS WITH TIES',
         'SELECT label FROM (SELECT label,row_number() OVER (ORDER BY label NULLS FIRST) AS rn,rank() OVER (ORDER BY label NULLS FIRST) AS r FROM business.items) q WHERE rn>2 AND r<=4 ORDER BY label NULLS FIRST'),
    ]
    # Reuse the two-row control alongside the three-row error with default AQE.
    control = next(sql for name, sql, _ in scenarios if name == 'deferred_case')
    scenarios = select_distributed_scenarios(scenarios, args.subcase, ('selected_case_error', 'order_case_error'))
    if args.subcase in (None, 'selected_case_error'):
        scenarios.append(('aqe_deferred_case', control, None))
    # Payload deferral must not hide errors in selected rows or keys.
    for name,sql in [
        ('selected_case_error','SELECT CASE WHEN id<2 THEN id ELSE CAST(label AS INTEGER) END AS v FROM business.items ORDER BY id LIMIT 3'),
        ('order_case_error','SELECT id FROM business.items ORDER BY CASE WHEN id<2 THEN id ELSE CAST(label AS INTEGER) END LIMIT 2'),
    ]:
        if args.subcase not in (None, name):
            continue
        _,errors,_,_=client.query(sql)
        assert errors and 'Could not convert string' in errors[0]['M'],(name,errors)
        saved=root/(name+'.bound');saved.write_text(query('SELECT pg_catalog.lemo_compile('+literal(sql)+')')[0][0])
        for mode in ('on','off'):
            options=['--native-query',saved,'--query_partitions','3',*distributed_topn_policy(mode, default_aqe=True)]
            try:execute_native(root/(name+'-'+mode),options)
            except RuntimeError as error:assert 'Could not convert string' in str(error),(name,mode,error)
            else:raise AssertionError((name,mode,'required evaluation error was hidden'))
            print('PASS distributed-topn '+name+' '+mode,flush=True)
    records=[];executions=set();workers=set()
    for name,sql,reference in scenarios:
        record=native_oracle(sql,ordered=True,reference=reference)
        saved=root/(name+'.bound');saved.write_text(query('SELECT pg_catalog.lemo_compile('+literal(sql)+')')[0][0])
        oracle=(reference or sql).replace('business.items','read_parquet('+literal(typed)+')')
        for mode in ('on','off'):
            policy = distributed_topn_policy(mode, default_aqe=name=='aqe_deferred_case')
            options=['--native-query',saved,'--query_partitions','3',*policy]
            described=explain_native(options);(root/(name+'-'+mode+'-plan.txt')).write_text(described)
            output=execute_native(root/(name+'-'+mode),options)
            result=next(shlex.split(line.split('=',1)[1])[0] for line in output.splitlines() if line.startswith('result='))
            actual=db.execute('SELECT * FROM read_parquet('+literal(result)+')').fetchall()
            expected=db.execute(oracle).fetchall()
            assert len(actual)==len(expected) and all(len(row)==len(other) and all(
                a==b or (isinstance(a,float) and isinstance(b,float) and math.isnan(a) and math.isnan(b))
                for a,b in zip(row,other)) for row,other in zip(actual,expected)),(name,mode,actual,expected)
            if name=='basic':
                if mode=='on':
                    assert 'local limit 7 offset 0' in described and 'global limit 4 offset 3' in described, described
                else:
                    assert 'CollectLimit 7, 3' in described and 'RangePartitioning' in described, described
            if name=='basic' and mode=='on':
                handle=next(line.split('query_id=',1)[1] for line in output.splitlines() if 'accepted query_id=' in line)
                actual_plan=observed_native_plan(options,output)
                counts=explain_task_counts(actual_plan)
                candidates={stage for stage in source_stages(actual_plan) if counts[stage]>=3}
                assert len(candidates)==1,actual_plan
                source_stage=next(iter(candidates))
                executions.add((handle,source_stage))
        records.append(record);print('PASS distributed-topn '+name,flush=True)
    if args.subcase in (None, 'basic'):
        deadline=time.monotonic()+5
        seen_stage_ids=set()
        while len(workers)<2:
            for log in (path for directory in {root, *policy_log_roots} for path in directory.glob('worker-policy-*.log')):
                for line in log.read_text().splitlines():
                    if not line.startswith('{'):continue
                    try:event=json.loads(line)
                    except json.JSONDecodeError:continue
                    if event.get('event')=='candidate_output_published' and (event.get('request_id'),event.get('stage_id')) in executions:
                        workers.add(event['worker_id'])
            assert len(workers)==2 or time.monotonic()<deadline,workers
            if len(workers)<2:time.sleep(.05)
    (root/'distributed-topn-acceptance.json').write_text(json.dumps({'scenarios':records,'partitions':3,'map_workers':sorted(workers),'distributed_topn':['on','off'],'sort_fallback_scenarios':[name for name,_,_ in scenarios if name.startswith(('deferred_','hidden_wide_'))],'required_errors':['selected_case_error','order_case_error']},indent=2)+'\n')
    return

def run_distributed_limit(*, args, db, execute_native, explain_native, literal, observed_native_plan, query, root, select_distributed_scenarios, typed):
    scenarios=[
        ('unordered','SELECT id,label FROM business.items LIMIT 4 OFFSET 3',False,True),
        ('unordered_past','SELECT id,label FROM business.items LIMIT 4 OFFSET 100',False,True),
        ('unordered_large','SELECT id,label FROM business.items LIMIT 100 OFFSET 2',False,True),
        ('sorted','SELECT id,amount FROM business.items ORDER BY amount DESC,id LIMIT 4 OFFSET 3',True,True),
        ('nulls','SELECT id,label FROM business.items ORDER BY label NULLS FIRST,id DESC LIMIT 7 OFFSET 2',True,True),
        ('duplicates','SELECT id FROM (SELECT id FROM business.items UNION ALL SELECT id FROM business.items) q ORDER BY id LIMIT 9 OFFSET 3',True,True),
        ('middle_project','SELECT id+1 AS n,label FROM (SELECT * FROM business.items ORDER BY amount DESC,id) q WHERE id>3 ORDER BY n',True,False),
        ('offset_unordered','SELECT id,label FROM business.items OFFSET 3',False,False),
        ('offset_hidden','SELECT id FROM business.items ORDER BY label NULLS FIRST,id DESC OFFSET 7',True,False),
        ('offset_duplicates','SELECT id FROM (SELECT id FROM business.items UNION ALL SELECT id FROM business.items) q ORDER BY id OFFSET 9',True,False),
        ('offset_grouped','SELECT id%5 AS k,SUM(amount) AS n FROM business.items GROUP BY id%5 ORDER BY n DESC,k OFFSET 2',True,False),
        ('offset_join','SELECT a.id,b.id FROM business.items a JOIN business.items b ON a.id=b.id ORDER BY a.id DESC,b.id OFFSET 4',True,False),
        ('offset_non_equi','SELECT a.id,b.id FROM business.items a JOIN business.items b ON a.id<b.id WHERE a.id<3 AND b.id<6 ORDER BY b.id DESC,a.id OFFSET 4',True,False),
        ('offset_middle_project','SELECT id,amount FROM (SELECT id,amount FROM business.items ORDER BY amount DESC,id) q WHERE id>3 OFFSET 4',True,False),
        ('join_after_offset','SELECT COUNT(*) FROM (SELECT a.id AS k FROM business.items a JOIN business.items c ON a.id=c.id WHERE a.id<21 OFFSET 1) q JOIN business.items b ON q.k=b.id WHERE b.id<21',True,False),
        ('zero_offset','SELECT id FROM business.items ORDER BY id OFFSET 0',True,False),
        ('null_offset','SELECT id FROM business.items ORDER BY id OFFSET NULL',True,False),
        ('empty_offset','SELECT id FROM business.items WHERE id<0 OFFSET 3',False,False),
        ('offset_nested','SELECT id FROM (SELECT id FROM business.items ORDER BY id DESC OFFSET 3) q ORDER BY id LIMIT 5 OFFSET 2',True,False),
        ('offset_only','SELECT id FROM business.items ORDER BY id OFFSET 3',True,False),
        ('offset_past','SELECT id FROM business.items ORDER BY id OFFSET 100',True,False),
        ('wide','SELECT id%5 AS k,SUM(amount) AS n FROM business.items GROUP BY id%5 ORDER BY n DESC,k LIMIT 3 OFFSET 1',True,True),
        ('empty','SELECT id FROM business.items WHERE id<0 LIMIT 3',False,False),
        ('zero','SELECT id FROM business.items LIMIT 0',False,False),
    ]
    # Only offset_unordered contributes the producer stage to offset_inputs.
    selected = 'offset_unordered' if args.subcase == 'offset_worker_coverage' else args.subcase
    scenarios = select_distributed_scenarios(scenarios, selected)
    records=[]; executions=set(); workers=set(); offset_inputs=set(); offset_workers=set()
    for name,sql,ordered,candidate in scenarios:
        saved=root/(name+'.bound');saved.write_text(query('SELECT pg_catalog.lemo_compile('+literal(sql)+')')[0][0])
        options=['--native-query',saved,'--query_partitions','3','--aqe','off']
        described=explain_native(options);(root/(name+'-plan.txt')).write_text(described)
        if name=='offset_nested':
            assert 'range_boundaries pending execution-time sampling' in described and 'GlobalLimit -1, 3' in described,(name,described)
        elif candidate and ordered:
            limit, offset = re.findall(r'\bLIMIT (\d+) OFFSET (\d+)\b', sql)[-1]
            upper = int(limit) + int(offset)
            local = re.compile(rf'(?m)^(?:region_topn node \d+|topn) local limit {upper} offset 0$')
            assert any(explain_task_count(stage)>=3 and local.search(stage)
                       for stage in explain_stage_sections(described)),(name,described)
        elif candidate:
            assert any(re.search(r'(?m)^required_task_protocol 3$', stage) and explain_task_count(stage)>=3 for stage in explain_stage_sections(described)),(name,described)
        output=execute_native(root/name,options)
        result=next(shlex.split(line.split('=',1)[1])[0] for line in output.splitlines() if line.startswith('result='))
        if candidate or name in ('offset_unordered','offset_nested'):
            actual_plan=observed_native_plan(options,output)
            actual_stages=explain_stage_sections(actual_plan)
            statistics=(root/name/'stage-statistics.txt').read_text()
            stage_query={int(stage):identity for stage,identity in
                         re.findall(r'(?m)^stage (\d+) query "([^"]+)" ',statistics)}
            if name=='offset_unordered':
                final=int(re.search(r'(?m)^result_stage (\d+)$',actual_plan)[1])
                final_section=next(stage for stage in actual_stages if int(stage.split()[0])==final)
                assert explain_task_count(final_section)==1,actual_plan
                gather=[row for row in input_summaries(final_section) if row['kind']=='4' and int(row['shared_reads'])>0]
                assert len(gather)==1,actual_plan
                producer=int(gather[0]['producer_stage_id'])
                producer_section=next(stage for stage in actual_stages if int(stage.split()[0])==producer)
                assert explain_task_count(producer_section)>=3 and sum(int(row['source_records'])
                    for row in input_summaries(producer_section))>=3,actual_plan
                offset_inputs.add((stage_query[producer],producer))
            elif name=='offset_nested':
                final_topn=re.compile(r'(?m)^(?:region_topn node \d+|topn) global limit 5 offset 2$')
                final=int(re.search(r'(?m)^result_stage (\d+)$',actual_plan)[1])
                by_id={int(stage.split()[0]):stage for stage in actual_stages}
                assert explain_task_count(by_id[final])==1 and final_topn.search(by_id[final]),(name,actual_plan)
                visited=set(); reachable_reads=set(); pending=[final]
                while pending:
                    stage=pending.pop()
                    if stage in visited:continue
                    visited.add(stage)
                    for row in input_summaries(by_id[stage]):
                        if int(row['exchange'])==0:continue
                        producer=int(row['producer_stage_id'])
                        reachable_reads.add((producer,int(row['exchange'])))
                        pending.append(producer)
                assert any(re.search(rf'(?m)^exchange {exchange} output_port \d+ kind 3 buckets 3\b',by_id[producer])
                           for producer,exchange in reachable_reads),(name,actual_plan)
            elif candidate:
                matches=[stage for stage in actual_stages if explain_task_count(stage)>=3 and
                         (local.search(stage) if ordered else re.search(r'(?m)^required_task_protocol 3$', stage))]
                assert matches,(name,actual_plan)
                candidate_stages=[int(stage.split()[0]) for stage in matches]
                executions.update((stage_query[stage],stage) for stage in candidate_stages)
        actual=db.execute('SELECT * FROM read_parquet('+literal(result)+')').fetchall()
        oracle=sql.replace('business.items','read_parquet('+literal(typed)+')')
        expected=db.execute(oracle).fetchall()
        if ordered:
            assert actual==expected,(name,actual,expected)
        else:
            assert len(actual)==len(expected),(name,actual,expected)
            available=db.execute('SELECT id,label FROM read_parquet('+literal(typed)+')').fetchall() if len(actual) and len(actual[0])==2 else db.execute('SELECT id FROM read_parquet('+literal(typed)+')').fetchall()
            for row in actual:
                assert row in available,(name,row)
                available.remove(row)
        records.append({'name':name,'rows':len(actual),'candidate':candidate});print('PASS distributed-limit '+name,flush=True)
    check_candidate = args.subcase in (None, 'unordered')
    check_offset = args.subcase in (None, 'offset_worker_coverage')
    deadline=time.monotonic()+5
    while (check_candidate and len(workers)<2) or (check_offset and len(offset_workers)<2):
        for log in root.glob('worker-policy-*.log'):
            for line in log.read_text().splitlines():
                if not line.startswith('{'):continue
                try:event=json.loads(line)
                except json.JSONDecodeError:continue
                if event.get('event')=='candidate_output_published' and (event.get('query_id'),event.get('stage_id')) in executions:
                    workers.add(event['worker_id'])
                if event.get('event')=='candidate_output_published' and (event.get('query_id'),event.get('stage_id')) in offset_inputs:
                    offset_workers.add(event['worker_id'])
        ready = (not check_candidate or len(workers)==2) and (not check_offset or len(offset_workers)==2)
        assert ready or time.monotonic()<deadline,(workers,offset_workers)
        if not ready:time.sleep(.05)
    (root/'distributed-limit-acceptance.json').write_text(json.dumps({'scenarios':records,'partitions':3,'candidate_workers':sorted(workers),'offset_input_workers':sorted(offset_workers)},indent=2)+'\n')
    return

def run_distributed_generators(*, args, db, execute_native, explain_native, literal, observed_result_stage, query, root, select_distributed_scenarios, typed):
    scenarios=[
        ('seed_rows','SELECT id,generate_series(1,3) AS v FROM business.items',True),
        ('seed_negative','SELECT id,generate_series(5,-2,-3) AS v FROM business.items',True),
        ('seed_expression','SELECT id,generate_series(CASE WHEN 1=1 THEN 2 ELSE 4 END,20,2) AS v FROM business.items',True),
        ('seed_expression_reverse','SELECT id,generate_series(20,COALESCE(NULL::integer,2),-3) AS v FROM business.items',True),
        ('wide_seeds','SELECT k,n,generate_series(1,2) AS v FROM (SELECT id%5 AS k,SUM(amount) AS n FROM business.items GROUP BY id%5) q',True),
        ('seed_empty','SELECT id,generate_series(5,1,1) AS v FROM business.items',True),
        ('seed_null','SELECT id,generate_series(NULL::bigint,3) AS v FROM business.items',True),
        ('constant','SELECT * FROM generate_series(1,29,2) AS t(v)',True),
        ('negative','SELECT * FROM generate_series(20,-5,-3) AS t(v)',True),
        ('ordinal','SELECT * FROM generate_series(3,29,2) WITH ORDINALITY AS t(v,n)',True),
        ('max_endpoint',"SELECT * FROM generate_series('9223372036854775803'::bigint,'9223372036854775807'::bigint) AS t(v)",True),
        ('min_endpoint',"SELECT * FROM generate_series('-9223372036854775808'::bigint,'-9223372036854775804'::bigint,1) AS t(v)",True),
        ('min_step',"SELECT * FROM generate_series('9223372036854775807'::bigint,'-9223372036854775808'::bigint,'-9223372036854775808'::bigint) AS t(v)",False),
        ('duplicate_seeds','SELECT id,generate_series(1,2) AS v FROM (SELECT id FROM business.items UNION ALL SELECT id FROM business.items) q',True),
        ('count','SELECT COUNT(*) AS n,SUM(v) AS total FROM generate_series(1,29,2) AS t(v)',False),
        ('grouped','SELECT v%3 AS k,COUNT(*) AS n FROM generate_series(1,29,2) AS t(v) GROUP BY v%3',False),
    ]
    scenarios = select_distributed_scenarios(scenarios, args.subcase, ('addition_overflow',))
    records=[];executions=set();workers=set();seen_stage_ids=set()
    for name,sql,parallel in scenarios:
        saved=root/(name+'.bound');saved.write_text(query('SELECT pg_catalog.lemo_compile('+literal(sql)+')')[0][0])
        options=['--native-query',saved,'--query_partitions','3','--aqe','off']
        described=explain_native(options);(root/(name+'-plan.txt')).write_text(described)
        if parallel:
            result_stage=next(int(line.split()[1]) for line in described.splitlines() if line.startswith('result_stage '))
            section=next(stage for stage in explain_stage_sections(described) if stage.startswith(str(result_stage)+' '))
            assert explain_task_count(section)>=3,(name,described)
        output=execute_native(root/name,options)
        if name=='seed_rows':
            handle=next(line.split('query_id=',1)[1] for line in output.splitlines() if 'accepted query_id=' in line)
            executions.add((handle,observed_result_stage(options,output)))
        result=next(shlex.split(line.split('=',1)[1])[0] for line in output.splitlines() if line.startswith('result='))
        actual=db.execute('SELECT * FROM read_parquet('+literal(result)+')').fetchall()
        oracle=sql.replace('business.items','read_parquet('+literal(typed)+')')
        if name.startswith('seed_') or name in ('duplicate_seeds','wide_seeds'):
            oracle=oracle.replace('generate_series(', 'unnest(generate_series(').replace(' AS v FROM', ') AS v FROM')
        expected=db.execute(oracle).fetchall()
        assert Counter(actual)==Counter(expected),(name,actual,expected)
        records.append({'name':name,'rows':len(actual),'parallel_result':parallel});print('PASS distributed-generators '+name,flush=True)
    if args.subcase in (None, 'addition_overflow'):
        overflow_sql = (
            "SELECT v + 1::bigint FROM generate_series("
            "'9223372036854775803'::bigint, '9223372036854775807'::bigint) AS t(v)"
        )
        saved = root / 'addition-overflow.bound'
        saved.write_text(query('SELECT pg_catalog.lemo_compile('+literal(overflow_sql)+')')[0][0])
        options = ['--native-query', saved, '--query_partitions', '3', '--aqe', 'off']
        explain_native(options)
        try:
            execute_native(root/'addition-overflow', options)
        except RuntimeError as failure:
            _, _, diagnostic = str(failure).partition('\n')
            expected_error = 'Overflow in addition of INT64 (9223372036854775807 + 1)'
            assert expected_error in diagnostic, str(failure)
        else:
            raise AssertionError('BIGINT addition lost its overflow error')
        records.append({'name': 'addition_overflow', 'error': expected_error})
        print('PASS distributed-generators addition_overflow', flush=True)
    if args.subcase in (None, 'seed_rows'):
        deadline=time.monotonic()+5
        while len(workers)<2:
            for log in root.glob('worker-policy-*.log'):
                for line in log.read_text().splitlines():
                    if not line.startswith('{'):continue
                    try:event=json.loads(line)
                    except json.JSONDecodeError:continue
                    if event.get('event')=='candidate_output_published':
                        pair=(event.get('request_id'),event.get('stage_id'))
                        seen_stage_ids.add(pair)
                        if pair in executions:workers.add(event['worker_id'])
            assert len(workers)==2 or time.monotonic()<deadline,(workers,executions,seen_stage_ids)
            if len(workers)<2:time.sleep(.05)
    (root/'distributed-generator-acceptance.json').write_text(json.dumps({'scenarios':records,'partitions':3,'workers':sorted(workers)},indent=2)+'\n')
    return

def run_distributed_aggregates(*, args, db, execute_native, explain_native, literal, native_oracle, observed_native_plan, query, root, select_distributed_scenarios, typed):
    aggregate="count(*) AS n,count(amount) AS nn,sum(amount) AS total,avg(amount) AS mean,min(label) AS lo,max(label) AS hi,bool_and(active) AS a,bool_or(active) AS o"
    statistics="stddev_pop(amount::double precision) AS sd,var_samp(amount::double precision) AS va,corr(amount::double precision,id::double precision) AS co,covar_pop(amount::double precision,id::double precision) AS cv"
    scenarios=[
        ('global','SELECT '+aggregate+' FROM business.items'),
        ('grouped','SELECT label,'+aggregate+' FROM business.items GROUP BY label'),
        ('computed_groups','SELECT id%4 AS k,active,'+aggregate+' FROM business.items GROUP BY id%4,active'),
        ('decimal', 'SELECT active,sum(amount::numeric(20,2)) AS n,avg(amount::numeric(20,2)) AS a FROM business.items GROUP BY active'),
        ('statistics','SELECT label,'+statistics+' FROM business.items GROUP BY label'),
        ('filtered',"SELECT label,count(*) FILTER (WHERE id%2=0) AS n,sum(amount) FILTER (WHERE active) AS total,avg(amount) FILTER (WHERE false) AS mean FROM business.items GROUP BY label"),
        ('empty','SELECT '+aggregate+' FROM business.items WHERE id<0'),
        ('empty_grouped','SELECT label,'+aggregate+' FROM business.items WHERE id<0 GROUP BY label'),
        ('nulls','SELECT active,sum(NULL::bigint) AS n,avg(NULL::double precision) AS mean,bool_or(NULL::boolean) AS b FROM business.items GROUP BY active'),
        ('single_distinct','SELECT label,count(DISTINCT amount) AS n,sum(DISTINCT amount) AS total FROM business.items GROUP BY label'),
        ('multi_distinct','SELECT label,count(DISTINCT amount) AS n,count(DISTINCT id%4) AS m,sum(amount) AS total FROM business.items GROUP BY label'),
        ('distinct_filter','SELECT active,count(DISTINCT amount) FILTER (WHERE id%2=0) AS n,avg(amount) AS mean FROM business.items GROUP BY active'),
        ('rollup','SELECT label,active,CAST(GROUPING(label,active) AS BIGINT) AS g,sum(amount) AS total,count(*) AS n FROM business.items GROUP BY ROLLUP(label,active)'),
        ('cube','SELECT label,active,CAST(GROUPING(label,active) AS BIGINT) AS g,sum(amount) AS total FROM business.items GROUP BY CUBE(label,active)'),
        ('repeated_sets','SELECT label,CAST(GROUPING(label) AS BIGINT) AS g,sum(amount) AS total,count(*) AS n FROM business.items GROUP BY GROUPING SETS ((label),(),(label),())'),
        ('empty_sets','SELECT label,CAST(GROUPING(label) AS BIGINT) AS g,sum(amount) AS total,count(*) AS n FROM business.items WHERE id<0 GROUP BY GROUPING SETS ((label),(),())'),
        ('group_only','SELECT label,active FROM business.items GROUP BY label,active'),
        ('having','SELECT label,sum(amount) AS n FROM business.items GROUP BY label HAVING count(*)>2'),
        ('nested','SELECT active,sum(n) AS n FROM (SELECT label,active,count(*) AS n FROM business.items GROUP BY label,active) q GROUP BY active'),
        ('wide_result_reordered',
         'SELECT total AS first_total,active,total AS second_total FROM '
         '(SELECT active,SUM(9223372036854775807::bigint-amount) AS total '
         'FROM business.items GROUP BY active) q'),
        ('window_consumer','SELECT label,count(*) OVER (PARTITION BY active) AS groups,sum(amount) AS total FROM business.items GROUP BY label,active'),
    ]
    scenarios = select_distributed_scenarios(scenarios, args.subcase, ())
    records=[];map_executions=set();map_workers=set()
    for name,sql in scenarios:
        record=native_oracle(sql,ordered=False,floating_tolerance=1e-10)
        if name=='wide_result_reordered':
            assert record['field_names']==['first_total','active','second_total'],record
        saved=root/(name+'.bound');saved.write_text(query('SELECT pg_catalog.lemo_compile('+literal(sql)+')')[0][0])
        oracle=sql.replace('business.items','read_parquet('+literal(typed)+')')
        for mode in ['on','off']:
            options=['--native-query',saved,'--query_partitions','3','--aqe','off','--state-aggregates',mode]
            # An ungrouped Complete aggregate still cannot gather raw
            # multi-partition input. Expanded grouping sets have actual
            # grouping keys, including the synthetic grouping identity.
            rejected_off = {
                'global': 'native global Complete aggregate would gather input rows into one task',
                'empty': 'native global Complete aggregate would gather input rows into one task',
            }
            if mode == 'off' and name in rejected_off:
                explain_native(options, expected_error=rejected_off[name])
                if name == 'global':
                    single_sql = sql.replace('business.items', 'business.aggregate_single')
                    single_saved = root / 'global-single.bound'
                    single_saved.write_text(query('SELECT pg_catalog.lemo_compile('+literal(single_sql)+')')[0][0])
                    single = ['--native-query', single_saved, '--query_partitions', '1', '--aqe', 'off', '--state-aggregates', 'off']
                    single_plan = explain_native(single)
                    single_counts = explain_task_counts(single_plan)
                    assert source_stages(single_plan) and all(single_counts[stage] == 1 for stage in source_stages(single_plan)), single_plan
                    output = execute_native(root/'global-off-single',single)
                    result = next(shlex.split(line.split('=',1)[1])[0] for line in output.splitlines() if line.startswith('result='))
                    assert db.execute('SELECT * FROM read_parquet('+literal(result)+')').fetchall() == db.execute(oracle).fetchall()
                    print('PASS distributed aggregate Complete on existing single-partition input',flush=True)
                continue
            described=explain_native(options);(root/(name+'-'+mode+'-plan.txt')).write_text(described)
            output=execute_native(root/(name+'-'+mode),options)
            if mode == 'off' and name in ('rollup', 'cube', 'repeated_sets', 'empty_sets'):
                actual_plan = observed_native_plan(options, output)
                (root/(name+'-off-observed-plan.txt')).write_text(actual_plan)
                exchanges = [line for line in actual_plan.splitlines() if line.startswith('exchange ')]
                assert any(' kind 0 buckets 3 ' in line for line in exchanges), actual_plan
                assert all(' kind 2 ' not in line for line in exchanges), actual_plan
                counts = explain_task_counts(actual_plan)
                assert any(counts[stage] >= 3 for stage in source_stages(actual_plan)), actual_plan
            if name=='global' and mode=='on':
                handle=next(line.split('query_id=',1)[1] for line in output.splitlines() if 'accepted query_id=' in line)
                actual_plan=observed_native_plan(options,output)
                counts=explain_task_counts(actual_plan)
                candidates={stage for stage in source_stages(actual_plan) if counts[stage]>=3}
                assert len(candidates)==1,actual_plan
                source_stage=next(iter(candidates))
                map_executions.add((handle,source_stage))

            result=next(shlex.split(line.split('=',1)[1])[0] for line in output.splitlines() if line.startswith('result='))
            actual='SELECT * FROM read_parquet('+literal(result)+')'
            actual_rows=db.execute(actual).fetchall();reference=db.execute(oracle)
            kinds=[str(field[1]) for field in reference.description];expected_rows=reference.fetchall()
            # Floating state merging may change rounding; compare using
            # the same tolerant row matching as the public PG oracle.
            assert len(actual_rows)==len(expected_rows),(name,mode,actual_rows,expected_rows)
            remaining=list(expected_rows)
            for row in actual_rows:
                match=next((i for i,expected in enumerate(remaining) if len(row)==len(expected) and all(
                    a==b or (kind in ('FLOAT','DOUBLE') and isinstance(a,float) and isinstance(b,float) and
                             math.isclose(float(a),float(b),rel_tol=1e-10,abs_tol=1e-10))
                    for a,b,kind in zip(row,expected,kinds))),None)
                assert match is not None,(name,mode,row,remaining)
                remaining.pop(match)
        records.append(record);print('PASS distributed-aggregates '+name,flush=True)
    if args.subcase in (None, 'global'):
        deadline=time.monotonic()+5
        while len(map_workers)<2:
            for log in root.glob('worker-policy-*.log'):
                for line in log.read_text().splitlines():
                    if not line.startswith('{'):continue
                    try:event=json.loads(line)
                    except json.JSONDecodeError:continue
                    if event.get('event')=='candidate_output_published' and (event.get('request_id'),event.get('stage_id')) in map_executions:
                        map_workers.add(event['worker_id'])
            assert len(map_workers)==2 or time.monotonic()<deadline,map_workers
            if len(map_workers)<2:time.sleep(.05)
    (root/'distributed-aggregate-acceptance.json').write_text(json.dumps({'scenarios':records,'partitions':3,'map_workers':sorted(map_workers),'state_switch':['on','off']},indent=2)+'\n')
    return

def run_window_initialization(*, args, check, dates_file, db, error_evidence, evidence, literal, native_oracle, oracle, query, root, typed):
    if args.subcase is not None and args.subcase not in (
        'ntile_positive_frame', 'ntile_null_frame', 'ntile_negative_frame', 'prepared_ntile_canonical_frame',
        'count_rows_offset', 'count_groups_offset', 'ignored_rows_offset', 'ignored_groups_offset',
        'ignored_range_offset', 'ignored_calendar_offset', 'calendar_empty_input', 'calendar_zero_limit',
        'rows_zero_limit',
    ):
        raise ValueError(f'unknown window-initialization subcase: {args.subcase}')
    query('SET plan_cache_mode=force_generic_plan');oracle('SET plan_cache_mode=force_generic_plan')
    oracle('CREATE TEMP TABLE date_values(id integer,day date)')
    values=db.execute('SELECT id,CAST(day AS VARCHAR) FROM read_parquet('+literal(dates_file)+') ORDER BY id').fetchall()
    oracle('INSERT INTO date_values VALUES '+','.join('('+str(i)+','+('NULL' if day is None else literal(day))+')' for i,day in values))
    def prepared(name,types,body,cases,*,postgres_frame=False):
        statement='PREPARE '+name+'('+types+') AS '+body
        query(statement);oracle(statement.replace('business.items','items').replace('business.date_values','date_values'))
        for arguments,state in cases:
            sql='EXECUTE '+name+'('+arguments+')'
            if postgres_frame:
                check(sql)
                continue
            reference=body
            parameters=arguments.split(',');declarations=types.split(',')
            for index in range(len(parameters),0,-1):
                reference=reference.replace('$'+str(index),'CAST('+parameters[index-1]+' AS '+declarations[index-1]+')')
            reference=reference.replace('business.items','read_parquet('+literal(typed)+')').replace('business.date_values','read_parquet('+literal(dates_file)+')')
            try:db.execute(reference).fetchall()
            except duckdb.Error as failure:
                message=next((text for text in ['division by zero','out of range','negative','NULL'] if text.casefold() in str(failure).casefold()),None)
                assert message is not None,(sql,str(failure))
                error_evidence.append(native_oracle(sql,reference=reference,error=('XX000',message)))
            else:evidence.append(native_oracle(sql,reference=reference))
        query('DEALLOCATE '+name);oracle('DEALLOCATE '+name)
    # PG's NTILE support function can clear active frame offsets
    # while leaving their expression pointers in WindowAgg.
    for case_id, frame in (
        ('ntile_positive_frame', '1 PRECEDING'),
        ('ntile_null_frame', 'NULL PRECEDING'),
        ('ntile_negative_frame', '-1 PRECEDING'),
    ):
        if args.subcase not in (None, case_id):
            continue
        check('SELECT id,NTILE(2) OVER(ORDER BY id ROWS BETWEEN '+frame+' AND CURRENT ROW) FROM business.items ORDER BY id')
    if args.subcase in (None, 'prepared_ntile_canonical_frame'):
        body='SELECT id,NTILE(2) OVER(ORDER BY id ROWS BETWEEN ($1/$2) PRECEDING AND CURRENT ROW) FROM business.items ORDER BY id'
        prepared('ntile_canonical_frame','bigint,bigint',body,
                 [('1,1',None),('NULL,1',None),('-1,1',None),('1,0',None)],postgres_frame=True)
    for case_id, mode in (
        ('count_rows_offset', 'ROWS'),
        ('count_groups_offset', 'GROUPS'),
    ):
        if args.subcase not in (None, case_id):
            continue
        body='SELECT id,COUNT(*) OVER(ORDER BY id '+mode+' BETWEEN ($1+$2) PRECEDING AND CURRENT ROW) FROM business.items ORDER BY id'
        prepared('count_offsets','bigint,bigint',body,[('1,1',None)])
    for case_id, mode in (
        ('ignored_rows_offset', 'ROWS'),
        ('ignored_groups_offset', 'GROUPS'),
        ('ignored_range_offset', 'RANGE'),
    ):
        if args.subcase not in (None, case_id):
            continue
        body='SELECT id,LAG(id,1,-1) OVER w,LEAD(id,1,-1) OVER w,RANK() OVER w FROM business.items WINDOW w AS (ORDER BY id '+mode+' BETWEEN ($1+$2) PRECEDING AND CURRENT ROW) ORDER BY id'
        prepared('ignored_numeric','bigint,bigint',body,[('1,1',None),('NULL,1','22004'),('-2,1','22013')])
    if args.subcase in (None, 'ignored_calendar_offset'):
        body='SELECT id,LAG(id,1,-1) OVER w,NTILE(3) OVER w FROM business.date_values WHERE id<>14 WINDOW w AS (ORDER BY day RANGE BETWEEN ($1/$2) PRECEDING AND CURRENT ROW) ORDER BY id'
        prepared('ignored_calendar','interval,double precision',body,[("INTERVAL '1 month',2",None),("INTERVAL '-1 day',1",'22013'),("INTERVAL '1 day',0",'22012')])
    for case_id, suffix in (
        ('calendar_empty_input', ' WHERE id<0'),
        ('calendar_zero_limit', ' LIMIT 0'),
    ):
        if args.subcase not in (None, case_id):
            continue
        body='SELECT LAG(id) OVER(ORDER BY day RANGE BETWEEN ($1/$2) PRECEDING AND CURRENT ROW) FROM business.items'+suffix
        prepared('calendar_zero','interval,double precision',body,[("INTERVAL '1 day',0",None if suffix==' LIMIT 0' else '22012')])
    if args.subcase in (None, 'rows_zero_limit'):
        body='SELECT COUNT(*) OVER(ORDER BY id ROWS BETWEEN CAST($1/$2 AS BIGINT) PRECEDING AND CURRENT ROW) FROM business.items LIMIT 0'
        prepared('rows_zero','double precision,double precision',body,[('1,0',None)])
    (root/'window-initialization-acceptance.json').write_text(json.dumps({'queries':evidence,'errors':error_evidence,'generic_plan':True,'scope':'ROWS/GROUPS expressions and ignored-frame initialization; no execution or full regression'},indent=2)+'\n')
    print('PASS window offset initialization and ignored frames',flush=True);return

def run_calendar_expression(*, args, client, dates_file, db, endpoint, error_evidence, evidence, fixture_root, literal, native_baseline, oracle, query, root):
    if args.subcase is not None and args.subcase not in (
        'interval_division', 'interval_times_scalar', 'scalar_times_interval', 'interval_double_negation_and_addition',
        'interval_subtraction', 'interval_zero_divisor', 'empty_input_zero_divisor', 'limit_zero_suppresses_divisor',
        'bound_portal_exposes_live_plan',
    ):
        raise ValueError(f'unknown calendar-expression subcase: {args.subcase}')
    query('SET plan_cache_mode=force_generic_plan');oracle('SET plan_cache_mode=force_generic_plan')
    oracle('CREATE TEMP TABLE date_values(id integer,day date)')
    values=db.execute('SELECT id,CAST(day AS VARCHAR) FROM read_parquet('+literal(dates_file)+') ORDER BY id').fetchall()
    oracle('INSERT INTO date_values VALUES '+','.join('('+str(i)+','+('NULL' if day is None else literal(day))+')' for i,day in values))
    for case_id, (expression, value, factor) in (
        ('interval_division', ('$1/$2','1 month',12)),
        ('interval_times_scalar', ('$1*$2','1 day',2.5)),
        ('scalar_times_interval', ('$2*$1','1 day',2.5)),
        ('interval_double_negation_and_addition', ('-(-$1)+INTERVAL \'1 day\'','1 day',1)),
        ('interval_subtraction', ('$1-INTERVAL \'1 day\'','3 days',1)),
    ):
        if args.subcase not in (None, case_id):
            continue
        body='SELECT id,COUNT(*) OVER w,FIRST_VALUE(id) OVER w,LAST_VALUE(id) OVER w FROM business.date_values WINDOW w AS (ORDER BY day RANGE BETWEEN ('+expression+') PRECEDING AND CURRENT ROW) ORDER BY id'
        statement='PREPARE calendar_expression(interval,double precision) AS '+body
        query(statement);oracle(statement.replace('business.date_values','date_values'))
        evidence.append(native_baseline(
            'EXECUTE calendar_expression(INTERVAL '+literal(value)+','+str(factor)+')'))
        query('DEALLOCATE calendar_expression');oracle('DEALLOCATE calendar_expression')
    for case_id, suffix in (
        ('interval_zero_divisor', ''),
        ('empty_input_zero_divisor', ' WHERE id<0'),
        ('limit_zero_suppresses_divisor', ' LIMIT 0'),
    ):
        if args.subcase not in (None, case_id):
            continue
        body='SELECT COUNT(*) OVER(ORDER BY day RANGE BETWEEN ($1/$2) PRECEDING AND CURRENT ROW) FROM business.items'+suffix
        statement='PREPARE calendar_demand(interval,double precision) AS '+body
        query(statement);oracle(statement.replace('business.items','items'))
        sql="EXECUTE calendar_demand(INTERVAL '1 day',0)"
        error_evidence.append(native_baseline(sql))
        query('DEALLOCATE calendar_demand');oracle('DEALLOCATE calendar_demand')
    saved = []
    if args.subcase in (None, 'bound_portal_exposes_live_plan'):
        # Completed portals release their jobs. Hold one real bound
        # portal after its first row while observing the live plan.
        query('BEGIN READ ONLY');statement=b'calendar_wire';portal=b'calendar_live'
        body=b'SELECT COUNT(*) OVER(ORDER BY day RANGE BETWEEN ($1/$2) PRECEDING AND CURRENT ROW) FROM business.date_values'
        client.socket.sendall(packet(b'P',statement+b'\0'+body+b'\0'+struct.pack('!HII',2,1186,701)))
        parameters=[b'1 month',b'12'];bind=portal+b'\0'+statement+b'\0'+struct.pack('!HH',0,2)
        for value in parameters:bind+=struct.pack('!I',len(value))+value
        bind+=struct.pack('!H',0)
        from rpc_fixture import observe_queries
        before_queries=set(observe_queries(endpoint))
        client.socket.sendall(packet(b'B',bind)+packet(b'E',portal+b'\0'+struct.pack('!I',1))+packet(b'S'))
        rows,errors,_,_=client.read_until(b'Z');assert len(rows)==1 and not errors,(rows,errors)
        observed=observe_queries(endpoint)
        for query_id in set(observed)-before_queries:
            plan=observed[query_id].execution_plan
            if 'native_fragment' in plan:
                target=root/('calendar-runtime-'+str(len(saved))+'.plan.txt');target.write_text(plan);saved.append(target)
        assert saved,'live observation lost native calendar execution'
        assert not list((fixture_root/'master').rglob('execution.plan'))
        assert not list((fixture_root/'master').rglob('plan.txt'))
        query('ROLLBACK')
    (root/'calendar-expression-acceptance.json').write_text(json.dumps({'queries':evidence,'errors':error_evidence,'generic_plan':True,'observed_native_execution_plans':list(map(str,saved)),'scope':'Worker initialization; basic interval arithmetic and LIMIT0; no execution or complete combinations'},indent=2)+'\n')
    print('PASS deferred calendar arithmetic and window initialization demand',flush=True)
    return

def run_statistics_contract(*, args, binary, db, execute_native, observed_native_plan, explain_native, literal, query, root, statistics_tables, table_ids):
    if args.subcase is not None and args.subcase not in (
        'footer_complete_null_filter', 'footer_complete_empty_range', 'footer_missing_null_filter', 'footer_missing_empty_range',
        'removed_option_on', 'removed_option_off', 'scan_policy_metadata',
    ):
        raise ValueError(f'unknown statistics-contract subcase: {args.subcase}')
    if args.subcase in (None, 'scan_policy_metadata'):
        # The metadata service returns paths, without row-group ranges.
        sql = 'SELECT k,s FROM business.footer_complete'
        bound = root/'scan-policy.bound'
        bound.write_text(query('SELECT pg_catalog.lemo_compile('+literal(sql)+')')[0][0])
        options = ['--native-query', bound, '--query-source-partition-bytes', '1', '--aqe', 'off']
        output = execute_native(root/'metadata', options)
        plan = observed_native_plan(options, output)
        counts = explain_task_counts(plan)
        assert [counts[stage] for stage in source_stages(plan)] == [1], plan
        result = next(shlex.split(line.split('=',1)[1])[0] for line in output.splitlines() if line.startswith('result='))
        actual = db.execute('SELECT * FROM read_parquet('+literal(result)+')').fetchall()
        assert Counter(actual) == Counter([(1,'a'), (2,None), (None,'bbbb'), (4,'c')]), actual
    for name, path in statistics_tables:
        if args.subcase in (None, name + '_null_filter'):
            sql='SELECT k FROM business.'+name+' WHERE k IS NULL'
            bound=root/(name+'.bound');bound.write_text(query('SELECT pg_catalog.lemo_compile('+literal(sql)+')')[0][0])
            command=['--native-query',bound,'--shared-table',name+'='+str(path)]
            text=explain_native(command);(root/(name+'-explain.txt')).write_text(text)
            assert 'native_fragment' in text and ' local_plan' not in text and ('source_snapshot '+json.dumps(table_ids[name])) in text,text
            # Native Explain exposes execution stages. Collection provenance
            # is not established by this footer assertion.
            import pyarrow.parquet as pq
            footer=pq.read_metadata(path);assert footer.num_rows==4 and footer.num_row_groups==2,footer
            if name=='footer_complete':
                columns=[footer.row_group(i).column(0).statistics for i in range(2)]
                assert all(columns) and sum(column.null_count for column in columns)==1 and min(column.min for column in columns)==1 and max(column.max for column in columns)==4,columns
            else:
                assert all(footer.row_group(i).column(0).statistics is None for i in range(2)),footer
            assert query(sql)==[[None]]
        if args.subcase in (None, name + '_empty_range'):
            sql = 'SELECT k FROM business.' + name + ' WHERE k>CAST(100 AS BIGINT)'
            bound = root / (name + '-empty-range.bound')
            bound.write_text(query('SELECT pg_catalog.lemo_compile('+literal(sql)+')')[0][0])
            command = ['--native-query', bound, '--shared-table', name+'='+str(path)]
            text=explain_native(command)
            assert 'native_fragment' in text and ' local_plan' not in text,text
            assert query(sql)==[]
    # Removed options are rejected even when set to off.
    for mode in ('on', 'off'):
        if args.subcase not in (None, 'removed_option_' + mode):
            continue
        arguments = [binary, 'master', '127.0.0.1:0', root/('removed-coordinator-'+mode)]
        result = subprocess.run(list(map(str, arguments)) + ['--analyze-statistics', mode],
                                capture_output=True, text=True, timeout=30)
        assert result.returncode and 'unknown' in result.stderr, result
    print('PASS statistics contract: footer-only complete/missing, missing stays unknown, removed flags rejected and native rows',root)
    return

def run_optimizer(*, args, binary, db, execute_native, explain_native, file, literal, money, query, root, typed):
    if args.subcase is not None and args.subcase not in (
        'money_left_input', 'money_right_input', 'variable_width_payload', 'nested_ordered_results',
        'unknown_rule_rejection', 'rule_off', 'master_off', 'coalesce_rule',
        'tracing_off',
    ):
        raise ValueError(f'unknown optimizer subcase: {args.subcase}')
    cases = [
        ('money_left_input', 'SELECT m.id,i.amount FROM business.money m JOIN business.items i ON m.id=i.id'),
        ('money_right_input', 'SELECT m.id,i.amount FROM business.items i JOIN business.money m ON m.id=i.id'),
    ]
    for index, (case_id, sql) in enumerate(cases):
        if args.subcase not in (None, case_id):
            continue
        saved=root/('cbo-'+str(index)+'.bound');saved.write_text(query('SELECT pg_catalog.lemo_compile('+literal(sql)+')')[0][0])
        command=['--native-query',saved,'--shared-table','items='+str(typed),'--shared-table','money='+str(money),'--query_partitions','3']
        normal=explain_native(command)
        assert 'native_fragment' in normal and ' local_plan' not in normal,normal
        (root/('cbo-'+str(index)+'.txt')).write_text(normal)
        forced=explain_native(command+['--join-strategy','shuffle'])
        assert 'auto MapJoin build=' not in forced and 'native_fragment' in forced,forced
        assert Counter(map(tuple,query(sql)))==Counter((str(i),str(i*10)) for i in (1,2,3))
        if case_id == 'money_left_input' and os.environ.get('LEMO_ARCHITECTURE_TIMING') == '1':
            from architecture_query_timing import measure
            sources = {'items': typed, 'money': money}
            if os.environ.get('LEMO_ARCHITECTURE_TIMING_DUCKDB') == '1':
                import _duckdb
                import hashlib
                with duckdb.connect(config={'threads': 4, 'memory_limit': '512000000B'}) as reference:
                    reference.execute('CREATE SCHEMA business')
                    for name, path in sources.items():
                        reference.execute('CREATE VIEW business.' + name + ' AS SELECT * FROM read_parquet(' + literal(path) + ')')
                    metadata = {'version': duckdb.__version__, 'interface': 'Python execute + fetchall; persistent in-process connection',
                                'module': _duckdb.__file__, 'module_sha256': hashlib.sha256(Path(_duckdb.__file__).read_bytes()).hexdigest(),
                                'threads': reference.execute("SELECT current_setting('threads')").fetchone()[0],
                                'memory_limit': reference.execute("SELECT current_setting('memory_limit')").fetchone()[0],
                                'scope': 'Same immutable Parquet files through views; connection and view setup outside timing'}
                    def reference_query(sql):
                        return reference.execute(sql).fetchall()
                    measure(query, root / 'architecture-timing.json', binary, sources,
                            reference_query=reference_query, reference_metadata=metadata)
                    plans = {case['name']: reference.execute('EXPLAIN ANALYZE ' + case['sql']).fetchall()
                             for case in json.loads((root / 'architecture-timing.json').read_text())['cases']}
                    (root / 'architecture-duckdb-plans.json').write_text(json.dumps(plans, indent=2) + '\n')
            else:
                measure(query, root / 'architecture-timing.json', binary, sources)
    if args.subcase in (None, 'variable_width_payload'):
        # Native selection uses fixed Parquet stored bytes even for variable-width payloads.
        missing_sql='SELECT m.id,i.label FROM business.money m JOIN business.items i ON m.id=i.id'
        missing_plan=root/'cbo-missing-width.bound'
        missing_plan.write_text(query('SELECT pg_catalog.lemo_compile('+literal(missing_sql)+')')[0][0])
        missing_command=['--native-query',missing_plan,'--shared-table','items='+str(typed),'--shared-table','money='+str(money),'--query_partitions','3']
        missing=explain_native(missing_command)
        (root/'cbo-missing-width.txt').write_text(missing)
        assert 'native_fragment' in missing and ' local_plan' not in missing,missing
        assert Counter(map(tuple,query(missing_sql)))==Counter((str(i),'你好') for i in (1,2,3))
    if args.subcase in (None, 'unknown_rule_rejection'):
        bad=subprocess.run(list(map(str,[binary,'master','127.0.0.1:0',root/'unknown-aqe','--query-aqe-rule','unknown=on'])),capture_output=True,text=True,timeout=30)
        assert bad.returncode and 'unknown AQE rule' in bad.stderr,bad
        for name in ('distributed-grouping-sets', 'closed-input-pushdown', 'grouping-sets'):
            bad = subprocess.run([binary, 'master', '127.0.0.1:0', root / name,
                                  '--query-optimizer-rule', name + '=off'],
                                 capture_output=True, text=True, timeout=30)
            assert bad.returncode and 'unknown native optimizer rule: ' + name in bad.stderr, bad
    if args.subcase in (None, 'nested_ordered_results'):
        assert query('SELECT id FROM (SELECT id FROM business.money ORDER BY id) s ORDER BY id')==[['1'],['2'],['3']]
    replay_sql='SELECT o.user_id,m.id FROM business.orders o JOIN business.money m ON o.user_id=m.id'
    replay_plan=root/'aqe-rules.bound';replay_plan.write_text(query('SELECT pg_catalog.lemo_compile('+literal(replay_sql)+')')[0][0])
    for case_id, mode in (
        ('rule_off', 'off'), ('master_off', 'master-off'),
        ('coalesce_rule', 'coalesce'), ('tracing_off', 'observer-off'),
    ):
        if args.subcase not in (None, case_id):
            continue
        job=root/('aqe-'+mode)
        arguments=['--native-query',replay_plan,'--shared-table','orders='+str(file),'--shared-table','money='+str(money),'--query_partitions','3','--join-strategy','shuffle','--aqe-rule','coalesce='+('on' if mode in ('coalesce', 'observer-off') else 'off')]
        if mode=='master-off':arguments.extend(['--aqe','off','--aqe-rule','coalesce=on'])
        previous_trace=os.environ.get('LEMO_QUERY_TRACE_ENABLED')
        os.environ['LEMO_QUERY_TRACE_ENABLED']='0' if mode == 'observer-off' else '1'
        try:output=execute_native(job,arguments)
        finally:
            if previous_trace is None:os.environ.pop('LEMO_QUERY_TRACE_ENABLED',None)
            else:os.environ['LEMO_QUERY_TRACE_ENABLED']=previous_trace
        (root/('aqe-'+mode+'.txt')).write_text(output)
        result=next(shlex.split(line.split('=',1)[1])[0] for line in output.splitlines() if line.startswith('result='))
        assert Counter(db.execute('SELECT * FROM read_parquet('+literal(result)+')').fetchall())==Counter((i,i) for i in (1,2,3))
        revision=job/'result-coalescing.plan'
        assert not revision.exists(),(mode,output)
        if mode == 'observer-off':
            assert not (job/'aqe-diagnostics.json').exists(),output


    print('PASS native plans, explicit Shuffle policy, AQE lifecycle and SQL row bags',root)
    return

def run_optimizer_next(*, args, binary, db, endpoint, execute_native, explain_native, literal, money, observed_native_plan, optimizer_tables, query, root, typed):
    if args.subcase is not None and args.subcase not in (
        'four_way_join_explain_and_pg_rows', 'four_way_shuffle', 'four_way_auto_and_retired_resume', 'four_way_cbo', 'non-equi-join-cost',
        'non-equi-join-equality-candidate', 'exported-group-state', 'range', 'empty',
        'date', 'outer', 'full', 'null-safe',
    ):
        raise ValueError(f'unknown optimizer-next subcase: {args.subcase}')
    query('SET join_collapse_limit=1');query('SET from_collapse_limit=1')
    if args.subcase in (None, 'four_way_join_explain_and_pg_rows', 'four_way_shuffle', 'four_way_auto_and_retired_resume', 'four_way_cbo'):
        sql='SELECT COUNT(*),SUM(a.v+b.v+c.v+d.v) FROM business.join_order_1 a JOIN business.join_order_3 c ON a.k=c.k JOIN business.join_order_4 d ON c.k=d.k JOIN business.join_order_2 b ON d.k=b.k'
        bound=root/'join-order.bound';bound.write_text(query('SELECT pg_catalog.lemo_compile('+literal(sql)+')')[0][0])
        command=['--native-query',bound,'--query_partitions','3']
        for name,path in optimizer_tables:command.extend(['--shared-table',name+'='+str(path)])
        oracle=sql
        for name,path in optimizer_tables:oracle=oracle.replace('business.'+name,'read_parquet('+literal(path)+')')
        expected=db.execute(oracle).fetchall()
        if args.subcase in (None, 'four_way_join_explain_and_pg_rows'):
            described=explain_native(command+['--native-optimizer-rule','join-order=on'])
            (root/'join-order-explain.txt').write_text(described)
            assert 'native_fragment' in described,described
            assert ' local_plan' not in described,described
            forced=explain_native(command+['--join-strategy','shuffle'])
            assert 'CBO left-deep DP' not in forced,forced
            assert query(sql)==[[None if value is None else str(value) for value in row] for row in expected]
        if args.subcase in (None, 'four_way_cbo'):
            from unittest.mock import patch
            with patch.dict(os.environ, LEMO_QUERY_TRACE_ENABLED='1'):
                output = execute_native(root / 'join-order-cbo', command)
            result = next(shlex.split(line.split('=', 1)[1])[0] for line in output.splitlines()
                          if line.startswith('result='))
            assert db.execute('SELECT * FROM read_parquet(' + literal(result) + ')').fetchall() == expected, output
            policy = planning_events(root, output, 'cbo_policy')
            assert all(event['cbo_enabled'] == event['cbo_join_reorder_enabled'] == event['join_order'] == 'on'
                       and event['dp_threshold'] == 12 for event in policy), policy
            regions = planning_events(root, output, 'cbo_join_reorder')
            assert any(event['dp_search'] == 'performed' and event['input_relations'] == 4
                       and event['checked_row_counts'] == event['known_row_counts'] == 4
                       and event['join_keys'] == 3 and event['join_keys_with_stats'] == 0
                       and event['join_order_changed'] in (0, 1) and event['search_ns'] >= 0
                       for event in regions), regions
        for case_id, strategy in (('four_way_shuffle', 'shuffle'), ('four_way_auto_and_retired_resume', 'auto')):
            if args.subcase not in (None, case_id):
                continue
            if strategy == 'auto':
                # Compare logical rule exclusion with identical physical strategy and inputs.
                for mode in ('on', 'off'):
                    replay_root = root / ('join-order-' + mode)
                    replay_output = execute_native(replay_root, command+['--native-optimizer-rule','join-order='+mode])
                    replay_result = next(shlex.split(line.split('=',1)[1])[0]
                                         for line in replay_output.splitlines() if line.startswith('result='))
                    assert db.execute('SELECT * FROM read_parquet('+literal(replay_result)+')').fetchall() == expected, (mode,replay_output)
                    assert not (replay_root/'execution.context').exists()
                    assert not any(path.suffix in ('.reservation','.remote','.selected') for path in (replay_root/'tasks').glob('*'))
            job=root/('join-order-'+strategy)
            from unittest.mock import patch
            options=command+['--join-strategy',strategy]
            if strategy=='auto':
                options.extend(['--query-cbo-join-reorder-enabled', 'off'])
            if strategy=='shuffle':
                options.extend(['--query-cbo-enabled','off','--auto-broadcast','off','--auto-broadcast-threshold-bytes','4096',
                                '--non-equi-broadcast-max-rows','18446744073709551615'])
            with patch.dict(os.environ,LEMO_QUERY_TRACE_ENABLED='1'):
                output=execute_native(job,options)
            cbo = planning_events(root, output, 'cbo_policy')
            expected_cbo = 'off' if strategy == 'shuffle' else 'on'
            expected_reorder = 'on' if strategy == 'shuffle' else 'off'
            assert all(event['cbo_enabled'] == expected_cbo and event['cbo_join_reorder_enabled'] == expected_reorder
                       for event in cbo), cbo
            policies = planning_events(root, output, 'physical_policy')
            expected_policy=('off','4096','-1',2**64-1) if strategy=='shuffle' else ('on','10485760','10485760',10000)
            assert policies and all(event['query_join_strategy']==strategy and
                all(event[key]=='on' for key in ('query_exchange_reuse_enabled','query_hash_partition_reuse_enabled',
                                                'query_state_aggregates_enabled')) and
                (event['query_auto_broadcast_enabled'],event['query_broadcast_threshold_bytes'],
                 event['initial_threshold_bytes'],event['query_non_equi_broadcast_max_rows'])==expected_policy
                for event in policies),(strategy,policies)
            (root/('join-order-'+strategy+'.txt')).write_text(output)
            result=next(shlex.split(line.split('=',1)[1])[0] for line in output.splitlines() if line.startswith('result='))
            assert db.execute('SELECT * FROM read_parquet('+literal(result)+')').fetchall()==expected,(strategy,output)
            assert not (job/'execution.context').exists()
            assert not any(p.suffix in ('.reservation','.remote','.selected') for p in (job/'tasks').glob('*'))
            if strategy=='auto':
                assert not (job/'execution.plan').exists() and not (job/'plan.txt').exists()
                query_id='unsupported-retired-resume'
                replay=subprocess.run(list(map(str,[binary,'resume-query',job,query_id,endpoint])),capture_output=True,text=True,timeout=30)
                (root/'join-order-resume.txt').write_text(replay.stdout+replay.stderr)
                assert replay.returncode==2 and 'Usage:' in replay.stderr and 'resume-query' not in replay.stderr,replay
                assert not (job/'execution.plan').exists() and not (job/'plan.txt').exists(),'unsupported resume created a plan file'


    # Compare the same logical SQL through the normal PG and master paths.
    # DuckDB independently evaluates the source Parquet bags.
    for name, small_sql in (
        ('non-equi-join-cost',
         'SELECT f.a,count(*) FROM business.cost_fact f JOIN business.cost_dim a ON f.a=a.k '
         'JOIN business.cost_dim b ON f.b=b.k AND a.s<>b.s GROUP BY f.a'),
        ('non-equi-join-equality-candidate',
         'SELECT f.a,count(*) FROM business.cost_wide_dim a, business.cost_wide_dim b, business.cost_fact f '
         'WHERE f.a=a.k AND f.b=b.k AND a.s<>b.s GROUP BY f.a'),
        ('exported-group-state',
         'SELECT d.g1,d.g2,d.g3,d.g4,sum(f.v),count(*) FROM business.state_fact f '
         'JOIN business.state_dim d ON f.k=d.k GROUP BY d.g1,d.g2,d.g3,d.g4'),
    ):
        if args.subcase not in (None, name):
            continue
        oracle_sql = small_sql
        for table, path in optimizer_tables:
            oracle_sql = oracle_sql.replace('business.' + table, 'read_parquet(' + literal(path) + ')')
        expected = Counter(tuple(None if value is None else str(value) for value in row)
                           for row in db.execute(oracle_sql).fetchall())
        plan = '\n'.join(row[0] for row in query('EXPLAIN (ANALYZE FALSE) ' + small_sql))
        (root / (name + '-explain.txt')).write_text(plan)
        if name.startswith('non-equi-join-'):
            topology, marker, details = plan.partition('\ntask_details ')
            assert marker and ' omitted 0' in details.splitlines()[-1], plan
            sources = {}
            for task in details.split('\ntask_detail stage_id ')[1:]:
                stage = int(task.split()[0])
                for line in task.splitlines():
                    if line.startswith('source '):
                        uri = shlex.split(line)[1]
                        if '[field_truncated]' in line:
                            candidates = [path.resolve() for _, path in optimizer_tables if path.resolve().as_uri().startswith(uri)]
                            assert len(candidates) == 1, (uri, candidates)
                            path = candidates[0]
                        else:
                            path = Path(unquote(urlsplit(uri).path)).resolve()
                        sources.setdefault(stage, set()).add(str(path))
            stages = explain_stage_sections(topology)
            if name == 'non-equi-join-cost':
                assert 'scope=12' not in plan and ' scope 12' not in plan, plan
                hash_exchanges = {
                    int(line.split()[1]) for line in topology.splitlines()
                    if line.startswith('exchange ') and ' kind 0 ' in line
                }
                leaf_pairs = []
                for stage in stages:
                    ports = list(input_summaries(stage))
                    if len(ports) == 2 and all(
                            port['kind'] == '2' and int(port['exchange']) in hash_exchanges
                            for port in ports):
                        producers = {int(port['producer_stage_id']) for port in ports}
                        if len(producers) == 2 and producers <= sources.keys():
                            leaf_pairs.append(set.union(*(sources[producer] for producer in producers)))
                fact = str(dict(optimizer_tables)['cost_fact'].resolve())
                dimension = str(dict(optimizer_tables)['cost_dim'].resolve())
                if leaf_pairs:
                    assert leaf_pairs == [{fact, dimension}], plan
                else:
                    # A fused region may read the fact directly and reuse the
                    # same complete dimension build for both equality joins.
                    fused = [stage for stage in stages if
                             re.findall(r'(?m)^region_fragment node \d+ format (17)$', stage) == ['17', '17']]
                    assert len(fused) == 1, plan
                    assert 'region_fragments_omitted' not in fused[0], plan
                    ports = list(input_summaries(fused[0]))
                    broadcast_ports = [port for port in ports if port['kind'] == '3']
                    assert len(ports) == 3 and len(broadcast_ports) == 2, plan
                    assert sources.get(int(fused[0].split()[0])) == {fact}, plan
                    assert all(sources.get(int(port['producer_stage_id'])) == {dimension}
                               for port in broadcast_ports), plan
            else:
                # With CBO disabled, the first connected pair in SQL order
                # is the non-equi dimension pair. Both later equi keys survive.
                nested = [stage for stage in stages if 'scope=12' in stage or ' scope 12' in stage]
                assert len(nested) == 1, plan
                nested_stage = int(nested[0].split()[0])
                nested_inputs = list(input_summaries(nested[0]))
                dim_inputs = [port for port in nested_inputs if port['kind'] == '9']
                assert len(dim_inputs) == 2, plan
                dim_producers = {int(port['producer_stage_id']) for port in dim_inputs}
                assert len(dim_producers) == 2 and all(
                    sources.get(producer) == {str(dict(optimizer_tables)['cost_wide_dim'].resolve())} for producer in dim_producers), plan
                fact_stages = {stage for stage, paths in sources.items() if paths == {str(dict(optimizer_tables)['cost_fact'].resolve())}}
                assert len(fact_stages) == 1, plan
                if len(nested_inputs) == 2:
                    expected_producers = {nested_stage, *fact_stages}
                    keyed_outputs = {(int(section.split()[0]), int(exchange))
                                     for section in stages for exchange in re.findall(
                                         r'(?m)^exchange (\d+) output_port \d+ kind 0 buckets \d+ key_field \d+ keys \d+,\d+$',section)}
                    assert any(
                        len(ports) == 2 and {int(port['producer_stage_id']) for port in ports} == expected_producers and
                        all(port['kind'] == '2' and (int(port['producer_stage_id']),int(port['exchange'])) in keyed_outputs
                            for port in ports)
                        for ports in (list(input_summaries(stage)) for stage in stages)), plan
                else:
                    # Format 51 requires a composite equality key tuple even
                    # when the fact-side build is read inside the same region.
                    fact_inputs = [port for port in nested_inputs if port['kind'] == '3']
                    assert len(nested_inputs) == 3 and len(fact_inputs) == 1, plan
                    assert int(fact_inputs[0]['producer_stage_id']) in fact_stages, plan
                    assert 'region_fragments_omitted' not in nested[0], plan
                    formats = re.findall(r'(?m)^region_fragment node \d+ format (\d+)$', nested[0])
                    assert formats.count('53') == 1 and formats.count('51') == 1, plan
                    assert formats.index('53') < formats.index('51'), plan
        else:
            bound = root / (name + '.bound')
            bound.write_text(query('SELECT pg_catalog.lemo_compile(' + literal(small_sql) + ')')[0][0])
            shuffle_rows = {}
            for state in ('on', 'off'):
                options = ['--native-query', bound, '--query_partitions', '2', '--aqe', 'off', '--state-aggregates', state]
                job = root / (name + '-' + state)
                output = execute_native(job, options)
                observed = observed_native_plan(options, output)
                (job / 'observed-plan.txt').write_text(observed)
                final = int(re.search(r'(?m)^result_stage (\d+)$', observed)[1])
                sections = {int(stage.split()[0]):stage for stage in explain_stage_sections(observed)}
                reads = list(input_summaries(sections[final]))
                assert len(reads) == 1 and reads[0]['kind'] == '2', observed
                producer = int(reads[0]['producer_stage_id'])
                exchange = int(reads[0]['exchange'])
                assert re.search(rf'(?m)^exchange {exchange} output_port 0 kind 0 buckets 2 key_field \d+ keys \d+,\d+,\d+,\d+$',
                                 sections[producer]), observed
                stats = (job / 'stage-statistics.txt').read_text().splitlines()
                stage_start = next(i for i,line in enumerate(stats) if line.startswith(f'stage {producer} '))
                stage_end = stats.index('end_stage', stage_start)
                shuffle_rows[state] = sum(int(line.split()[3]) for line in stats[stage_start:stage_end]
                                          if line.startswith('partition '))
                result = next(shlex.split(line.split('=',1)[1])[0] for line in output.splitlines() if line.startswith('result='))
                replayed = db.execute('SELECT * FROM read_parquet(' + literal(result) + ')').fetchall()
                assert Counter(tuple(None if value is None else str(value) for value in row) for row in replayed) == expected, state
            assert 0 < shuffle_rows['on'] < shuffle_rows['off'], shuffle_rows
            (root / (name + '-shuffle-rows.json')).write_text(json.dumps(shuffle_rows) + '\n')
        assert expected and Counter(map(tuple, query(small_sql))) == expected, name

    comparisons=[
        ("SELECT id FROM business.items WHERE id>=3 AND id<=7",'range'),
        ("SELECT id FROM business.items WHERE id>100",'empty'),
        ("SELECT id FROM business.items WHERE day>=DATE '2026-10-23' AND day<DATE '2026-10-24'",'date'),
        ("SELECT a.id,b.id FROM business.money a LEFT JOIN business.money b ON a.id=b.id+100",'outer'),
        ("SELECT a.id,b.id FROM business.money a FULL JOIN business.money b ON a.id=b.id+100",'full'),
        ("SELECT a.id,b.id FROM business.items a JOIN business.items b ON a.label IS NOT DISTINCT FROM b.label WHERE a.id<3",'null-safe')]
    for sql,name in comparisons:
        if args.subcase not in (None, name):
            continue
        expected_sql=sql.replace('business.items','read_parquet('+literal(typed)+')').replace('business.money','read_parquet('+literal(money)+')')
        expected_rows=[[None if v is None else str(v) for v in row] for row in db.execute(expected_sql).fetchall()]
        assert Counter(map(tuple,query(sql)))==Counter(map(tuple,expected_rows)),(name,sql)
    query('RESET join_collapse_limit');query('RESET from_collapse_limit')
    print('PASS optimizer-next NULL/range/outer and CBO DP on/off/override with native bags',root)
    return

def run_sql_udf(*, args, check_extension_assessment, client, db, failed, literal, query, root, typed):
    selected = args.subcase
    common_udf_cases = (
        'strict_input', 'strict_null', 'nullable_input', 'nullable_null', 'explicit_nullable_null', 'explicit_strict_null', 'explicit_null_policy_nonnull', 'local_strict_call',
        'default_argument', 'explicit_argument', 'named_arrow_arguments', 'named_assignment_arguments', 'mixed_argument_notation', 'default_nested_call',
        'dropped_function_and_if_exists', 'overload_resolution_and_drop', 'cached_nested_definition_replacement',
        'cached_nested_permission_revocation',
        'volatile_function_rejected_without_side_effect',
    )
    known_udf_cases = common_udf_cases
    if args.case == 'native-sql-udf':
        known_udf_cases += ('extended_describe_generic_and_custom',)
    if selected is not None and selected not in known_udf_cases:
        raise ValueError(f'unknown SQL UDF subcase: {selected}')
    query('CREATE SEQUENCE public.udf_calls')
    definitions=[
        "CREATE FUNCTION public.udf_strict(integer) RETURNS integer LANGUAGE SQL IMMUTABLE STRICT AS 'SELECT $1+1'",
        "CREATE FUNCTION public.udf_null(integer) RETURNS integer LANGUAGE SQL IMMUTABLE AS 'SELECT COALESCE($1,7)'",
        "CREATE FUNCTION public.udf_explicit_nullable(integer) RETURNS integer LANGUAGE SQL IMMUTABLE "
        "CALLED ON NULL INPUT AS 'SELECT COALESCE($1,7)'",
        "CREATE FUNCTION public.udf_explicit_strict(integer) RETURNS integer LANGUAGE SQL IMMUTABLE "
        "RETURNS NULL ON NULL INPUT AS 'SELECT $1+1'",
        "CREATE FUNCTION public.udf_volatile(bigint) RETURNS bigint LANGUAGE SQL VOLATILE AS $$SELECT nextval('public.udf_calls')+$1$$",
    ]
    for sql in definitions:query(sql)
    supported=[]
    for case_id, (sql, expected) in (
        ('strict_input', ('SELECT public.udf_strict(id) FROM business.items ORDER BY id', None)),
        ('strict_null', ('SELECT public.udf_strict(NULL::INTEGER) FROM business.items',[[None]]*23)),
        ('nullable_input', ('SELECT public.udf_null(id) FROM business.items ORDER BY id', None)),
        ('nullable_null', ('SELECT public.udf_null(NULL::INTEGER) FROM business.items',[['7']]*23)),
        ('explicit_nullable_null', ('SELECT public.udf_explicit_nullable(NULL::INTEGER) FROM business.items WHERE id=0',[['7']])),
        ('explicit_strict_null', ('SELECT public.udf_explicit_strict(NULL::INTEGER) FROM business.items WHERE id=0',[[None]])),
        ('explicit_null_policy_nonnull', ('SELECT public.udf_explicit_nullable(id),public.udf_explicit_strict(id) '
          'FROM business.items WHERE id=1',[['1','2']])),
        ('local_strict_call', ('SELECT public.udf_strict(1)',[['2']])),
    ):
        if selected not in (None, case_id):
            continue
        if expected is None:
            increment = 1 if case_id == 'strict_input' else 0
            reference = 'SELECT id FROM read_parquet(' + literal(typed) + ') ORDER BY id'
            expected = [[str(row[0] + increment)] for row in db.execute(reference).fetchall()]
        actual = query(sql)
        assert actual == expected, (sql, actual, expected)
        supported.append({'sql': sql, 'rows': len(actual)})
    if selected in (None, 'dropped_function_and_if_exists'):
        query('DROP FUNCTION public.udf_null(integer)')
        removed_sql = 'SELECT public.udf_null(id) FROM business.items WHERE id=0'
        rows, errors, _, _ = client.query(removed_sql)
        assert not rows and errors and errors[0]['C'] == '42883', (removed_sql, rows, errors)
        failed('DROP FUNCTION public.udf_null(integer)', '42883')
        query('DROP FUNCTION IF EXISTS public.udf_null(integer)')
    query("CREATE FUNCTION public.udf_args(a integer,b integer DEFAULT 2) RETURNS integer LANGUAGE SQL IMMUTABLE AS 'SELECT a+b'")
    query("CREATE FUNCTION public.udf_default_call(a integer,b integer DEFAULT public.udf_strict(1)) RETURNS integer LANGUAGE SQL IMMUTABLE AS 'SELECT a+b'")
    argument_results=[]
    for case_id, (sql, wanted) in (
        ('default_argument', ('SELECT public.udf_args(id) FROM business.items WHERE id=0',[['2']])),
        ('explicit_argument', ('SELECT public.udf_args(id,4) FROM business.items WHERE id=1',[['5']])),
        ('named_arrow_arguments', ('SELECT public.udf_args(b=>5,a=>id) FROM business.items WHERE id=0',[['5']])),
        ('named_assignment_arguments', ('SELECT public.udf_args(b:=5,a:=id) FROM business.items WHERE id=0',[['5']])),
        ('mixed_argument_notation', ('SELECT public.udf_args(id,b=>3) FROM business.items WHERE id=0',[['3']])),
        ('default_nested_call', ('SELECT public.udf_default_call(id) FROM business.items WHERE id=0',[['2']])),
    ):
        if selected not in (None, case_id):
            continue
        actual=query(sql);assert actual==wanted,(sql,actual,wanted);argument_results.append({'sql':sql,'rows':actual})
    if selected in (None, 'overload_resolution_and_drop'):
        query("CREATE FUNCTION public.udf_strict(bigint) RETURNS bigint "
              "LANGUAGE SQL IMMUTABLE STRICT AS 'SELECT $1+100::bigint'")
        try:
            assert query('SELECT public.udf_strict(id),public.udf_strict(id::bigint) '
                         'FROM business.items WHERE id=1') == [['2', '101']]
        finally:
            query('DROP FUNCTION public.udf_strict(bigint)')
        assert query('SELECT public.udf_strict(id) FROM business.items WHERE id=1') == [['2']]
    query("CREATE FUNCTION public.udf_nested(integer) RETURNS integer LANGUAGE SQL IMMUTABLE AS 'SELECT public.udf_strict($1)+2'")
    replacement_definition = "CREATE OR REPLACE FUNCTION public.udf_strict(integer) RETURNS integer LANGUAGE SQL IMMUTABLE STRICT AS 'SELECT $1+5'"
    if selected in (None, 'cached_nested_definition_replacement'):
        assert query('SELECT public.udf_nested(id) FROM business.items WHERE id=0')==[['3']]
        query('PREPARE udf_cached AS SELECT public.udf_nested(id) FROM business.items WHERE id=0')
        assert query('EXECUTE udf_cached')==[['3']]
        query(replacement_definition)
        assert query('EXECUTE udf_cached')==[['7']]
        query('DEALLOCATE udf_cached')
    if selected in ('extended_describe_generic_and_custom', 'cached_nested_permission_revocation'):
        query(replacement_definition)
    if args.case == 'native-sql-udf' and selected in (None, 'extended_describe_generic_and_custom'):
        for mode in ['force_generic_plan','force_custom_plan']:
            query('SET plan_cache_mode='+mode)
            statement=('native_udf_'+mode).encode()
            client.socket.sendall(packet(b'P',statement+b'\0SELECT public.udf_nested($1::integer),public.udf_args(b=>5,a=>$1::integer) FROM business.items WHERE id=0\0'+struct.pack('!H',1)+struct.pack('!I',23))+packet(b'D',b'S'+statement+b'\0')+packet(b'S'))
            _,errors,description,_=client.read_until(b'Z');assert not errors and description,(mode,errors,description)
            offset=2;oids=[]
            for _ in range(struct.unpack('!H',description[:2])[0]):
                offset=description.index(b'\0',offset)+1;oids.append(struct.unpack_from('!I',description,offset+6)[0]);offset+=18
            assert oids==[23,23],(mode,oids,description)
            for value,wanted in [(b'1',[['8','6']]),(None,[[None,None]])]:
                portal=(mode+('_null' if value is None else '_one')).encode()
                encoded=struct.pack('!i',-1) if value is None else struct.pack('!I',len(value))+value
                client.socket.sendall(packet(b'B',portal+b'\0'+statement+b'\0'+struct.pack('!HH',0,1)+encoded+struct.pack('!H',0))+packet(b'D',b'P'+portal+b'\0')+packet(b'E',portal+b'\0'+struct.pack('!I',0))+packet(b'S'))
                rows,errors,actual_description,_=client.read_until(b'Z');assert not errors and rows==wanted and actual_description==description,(mode,value,rows,errors,actual_description,description)
                client.socket.sendall(packet(b'C',b'P'+portal+b'\0')+packet(b'S'));client.read_until(b'Z')
            query('DEALLOCATE '+statement.decode())
        query('SET plan_cache_mode=auto')

    if selected in (None, 'cached_nested_permission_revocation'):
        query('CREATE ROLE lemo_reader; GRANT USAGE ON SCHEMA business TO lemo_reader; GRANT SELECT ON business.items TO lemo_reader; SET ROLE lemo_reader')
        query('PREPARE udf_acl AS SELECT public.udf_nested(id) FROM business.items WHERE id=0');assert query('EXECUTE udf_acl')==[['7']]
        query('RESET ROLE; REVOKE EXECUTE ON FUNCTION public.udf_strict(integer) FROM PUBLIC; SET ROLE lemo_reader')
        rows,errors,_,_=client.query('EXECUTE udf_acl');assert not rows and errors and errors[0]['C']=='42501',(rows,errors)
        query('RESET ROLE; GRANT EXECUTE ON FUNCTION public.udf_strict(integer) TO PUBLIC; DEALLOCATE udf_acl; DROP OWNED BY lemo_reader; DROP ROLE lemo_reader')
    rejected=['SELECT public.udf_volatile(amount) FROM business.items']
    if selected in (None, 'volatile_function_rejected_without_side_effect'):
        for sql in rejected:
            rows,errors,_,_=client.query(sql)
            assert not rows and errors and errors[0]['C']=='0A000',(sql,rows,errors)
        assert query("SELECT last_value FROM pg_catalog.pg_sequences WHERE schemaname='public' AND sequencename='udf_calls'")==[[None]]
    (root/'sql-udf-contract.json').write_text(json.dumps({
        'definitions': definitions,
        'supported': supported,
        'argument_results': argument_results,
        'nested_result_checked': selected in (None, 'cached_nested_definition_replacement'),
        'cached_nested_definition_replacement_checked': selected in (None, 'cached_nested_definition_replacement'),
        'cached_nested_acl_checked': selected in (None, 'cached_nested_permission_revocation'),
        'rejected': rejected if selected in (None, 'volatile_function_rejected_without_side_effect') else [],
        'volatile_sequence_untouched': selected in (None, 'volatile_function_rejected_without_side_effect'),
        'status': 'immutable inlineable SQL scalar expressions including default/named arguments; extended argument demand not checked',
    }, indent=2)+'\n')
    if args.case=='native-sql-udf':
        print('PASS native immutable SQL UDF strict/default/named/nested/cache/ACL/Describe',root)
        return
    udf_supported=supported
    if args.case == 'extension-assessment':
        check_extension_assessment(None, udf_supported, rejected)
    print('PASS immutable inlineable SQL UDF execution, cached replacement/ACL, no volatile side effect',flush=True)
    return

def check_session_gucs(*, args, client, query):
    if args.case is not None or args.subcase != 'two_worker_query_acceptance':
        initial=query('SHOW lemo.query_partitions')
    if args.subcase in (None, 'guc_savepoint_rollback') or args.case is not None:
        query('BEGIN; SET LOCAL lemo.query_partitions=7; SAVEPOINT parameters; SET LOCAL lemo.query_partitions=9')
        assert query('SHOW lemo.query_partitions')==[['9']]
        query('ROLLBACK TO SAVEPOINT parameters')
        assert query('SHOW lemo.query_partitions')==[['7']]
        query('ROLLBACK')
        assert query('SHOW lemo.query_partitions')==initial
    if args.subcase in (None, 'guc_session_and_local_commit') or args.case is not None:
        query('SET SESSION lemo.query_partitions=6')
        assert query('SHOW lemo.query_partitions')==[['6']]
        query('BEGIN; SET LOCAL lemo.query_partitions=8')
        assert query('SHOW lemo.query_partitions')==[['8']]
        query('COMMIT')
        assert query('SHOW lemo.query_partitions')==[['6']]
        query('RESET lemo.query_partitions')
        assert query('SHOW lemo.query_partitions')==initial
    if args.subcase in (None, 'guc_set_default') or args.case is not None:
        query('SET lemo.query_partitions TO 6')
        assert query('SHOW lemo.query_partitions') == [['6']]
        query('SET lemo.query_partitions TO DEFAULT')
        assert query('SHOW lemo.query_partitions') == initial
    if args.subcase in (None, 'guc_savepoint_release') or args.case is not None:
        query('BEGIN')
        query('SAVEPOINT released_parameters')
        query('SET LOCAL lemo.query_partitions TO 9')
        query('RELEASE SAVEPOINT released_parameters')
        assert query('SHOW lemo.query_partitions') == [['9']]
        query('ROLLBACK')
        assert query('SHOW lemo.query_partitions') == initial
    if args.subcase in (None, 'guc_obsolete_names') or args.case is not None:
        _,obsolete,_,_=client.query('SET lemo.partitions=4')
        assert obsolete and obsolete[0]['C']=='42602',obsolete
        _,obsolete,_,_=client.query('SET lemo.partitions=4')
        assert obsolete and obsolete[0]['C']=='42602',obsolete

from pg_native_query_checks import assert_composition as assert_native_wire_composition

def run_aggregate_demand(*, args, check, client, db, error_evidence, evidence, execute_native, finish_environment, literal, native_baseline, native_oracle, oracle, peer_endpoint, query, root, worker_endpoint):
    if args.subcase is not None and args.subcase not in (
        'filter_rows_no_others', 'filter_rows_current_row', 'filter_rows_group', 'filter_rows_ties',
        'filter_groups_no_others', 'filter_groups_current_row', 'filter_groups_group', 'filter_groups_ties',
        'filter_range_no_others', 'filter_range_current_row', 'filter_range_group', 'filter_range_ties',
        'filter_empty_rows', 'filter_empty_groups', 'filter_empty_range', 'null_and_false_filter',
        'filter_over_grouped_input', 'filter_over_duplicate_union', 'empty_input_filter', 'limit_zero_filter',
        'filter_prefix_skips_late_error', 'multi_argument_count_null_short_circuit', 'null_count_filter_error', 'count_filter_error',
        'sum_filter_error', 'sum_argument_error', 'regr_count_argument_error', 'sum_throws',
        'count_throws', 'text_min_throws', 'correlation_throws', 'regr_count_null_left_throws',
        'regr_count_null_right_throws', 'case_skips_window_consumer', 'case_demands_window_consumer', 'finite_throwing_partition_rejected',
        'prepared_window_filter_thresholds', 'prepared_aggregate_argument', 'union_with_constant', 'preceding_prefix_skips_last_row',
        'following_group_skips_text_error', 'mixed_windows_skip_null_group', 'empty_input_skips_sum', 'min_null_branch',
        'partitioned_following_frame', 'aggregated_input_before_window', 'joined_input_before_window', 'shared_materialized_window_results_and_plan',
        'reversed_empty_rows_no_others', 'reversed_empty_rows_current_row', 'reversed_empty_rows_group', 'reversed_empty_rows_ties',
        'reversed_empty_groups_no_others', 'reversed_empty_groups_current_row', 'reversed_empty_groups_group', 'reversed_empty_groups_ties',
        'reversed_empty_range_no_others', 'reversed_empty_range_current_row', 'reversed_empty_range_group', 'reversed_empty_range_ties',
        'exclude_current_only_rows_current_row', 'exclude_current_only_rows_group', 'exclude_current_only_groups_current_row', 'exclude_current_only_groups_group',
        'exclude_current_only_range_current_row', 'exclude_current_only_range_group', 'following_asc_rows_no_others', 'following_asc_rows_current_row',
        'following_asc_rows_group', 'following_asc_rows_ties', 'following_asc_groups_no_others', 'following_asc_groups_current_row',
        'following_asc_groups_group', 'following_asc_groups_ties', 'following_asc_range_no_others', 'following_asc_range_current_row',
        'following_asc_range_group', 'following_asc_range_ties', 'following_desc_rows_no_others', 'following_desc_rows_current_row',
        'following_desc_rows_group', 'following_desc_rows_ties', 'following_desc_groups_no_others', 'following_desc_groups_current_row',
        'following_desc_groups_group', 'following_desc_groups_ties', 'following_desc_range_no_others', 'following_desc_range_current_row',
        'following_desc_range_group', 'following_desc_range_ties', 'conditional_min_max_date', 'conditional_min_max_time',
        'conditional_min_max_timestamp', 'conditional_min_max_timestamptz', 'double_range_offset', 'calendar_range_empty_exclusion_date',
        'calendar_range_empty_exclusion_time', 'calendar_range_empty_exclusion_timestamp', 'statistical_rows_exclude_current', 'statistical_groups_exclude_ties',
        'decimal_sum_following_frame', 'limit_one', 'limit_one_offset_one', 'sorted_limit_two',
        'sorted_limit_zero', 'derived_filter_skips_unneeded_window_rows',
    ):
        raise ValueError(f'unknown aggregate-demand subcase: {args.subcase}')
    filter_queries=[];filter_errors=[]
    for unit in ['ROWS','GROUPS','RANGE']:
        key='id' if unit=='ROWS' else 'MOD(id,4)'
        for exclusion in ['NO OTHERS','CURRENT ROW','GROUP','TIES']:
            case_id = f"filter_{unit.lower()}_{exclusion.lower().replace(' ', '_')}"
            if args.subcase not in (None, case_id):
                continue
            frame='ORDER BY '+key+' '+unit+' BETWEEN 1 PRECEDING AND 1 FOLLOWING EXCLUDE '+exclusion
            calls=['COUNT(*) FILTER(WHERE active)','COUNT(label) FILTER(WHERE NOT active)',
                'SUM(amount::NUMERIC(18,2)) FILTER(WHERE id%3=0)','AVG(id) FILTER(WHERE active)',
                'MIN(label) FILTER(WHERE id<7)','MAX(day) FILTER(WHERE NULL)',
                'BOOL_AND(active) FILTER(WHERE id>0)','CORR(id,amount) FILTER(WHERE id<10)',
                'REGR_COUNT(NULL::double precision,MOD(id,0)) FILTER(WHERE id<0)']
            sql='SELECT id,'+','.join(call+' OVER w' for call in calls)+',RANK() OVER w,FIRST_VALUE('+key+') OVER w FROM business.items WINDOW w AS ('+frame+') ORDER BY id'
            check(sql);filter_queries.append(sql)
        if args.subcase not in (None, f'filter_empty_{unit.lower()}'):
            continue
        sql='SELECT id,COUNT(NULL::integer) FILTER(WHERE MOD(id,0)=0) OVER w,SUM(id) FILTER(WHERE MOD(id,0)=0) OVER w FROM business.items WINDOW w AS (ORDER BY id '+unit+' BETWEEN 1 PRECEDING AND 2 PRECEDING) ORDER BY id'
        check(sql);filter_queries.append(sql)
    for case_id, sql in (
        ('null_and_false_filter', 'SELECT id,COUNT(*) FILTER(WHERE NULL) OVER(),SUM(MOD(id,0)) FILTER(WHERE id<0) OVER() FROM business.items ORDER BY id'),
        ('filter_over_grouped_input', 'SELECT id,AVG(n) FILTER(WHERE id>0) OVER(),SUM(n) FILTER(WHERE id>0) OVER() FROM (SELECT id,SUM(amount) n FROM business.items GROUP BY id) x ORDER BY id'),
        ('filter_over_duplicate_union', 'SELECT id,COUNT(*) FILTER(WHERE active) OVER w,SUM(amount) FILTER(WHERE id%2=0) OVER w FROM (SELECT * FROM business.items UNION ALL SELECT * FROM business.items) x WINDOW w AS (ORDER BY id GROUPS BETWEEN CURRENT ROW AND CURRENT ROW) ORDER BY id'),
        ('empty_input_filter', 'SELECT id,COUNT(NULL::integer) FILTER(WHERE MOD(id,0)=0) OVER() FROM business.items WHERE false'),
        ('limit_zero_filter', 'SELECT id,COUNT(NULL::integer) FILTER(WHERE MOD(id,0)=0) OVER() FROM business.items LIMIT 0'),
        ('filter_prefix_skips_late_error', 'SELECT id,COUNT(*) FILTER(WHERE MOD(100,id-2)>0) OVER(ORDER BY id ROWS BETWEEN CURRENT ROW AND CURRENT ROW) FROM business.items ORDER BY id LIMIT 2'),
    ):
        if args.subcase not in (None, case_id):
            continue
        check(sql)
        filter_queries.append(sql)
    # FILTER is evaluated before even a constant-NULL argument, but
    # only for visited frame rows; these must not fold to plain zero.
    for case_id, expression in (
        ('null_count_filter_error', 'COUNT(NULL::integer) FILTER(WHERE MOD(id,0)=0)'),
        ('count_filter_error', 'COUNT(*) FILTER(WHERE MOD(id,0)=0)'),
        ('sum_filter_error', 'SUM(id) FILTER(WHERE MOD(id,0)=0)'),
        ('sum_argument_error', 'SUM(MOD(id,0)) FILTER(WHERE id>=0)'),
        ('regr_count_argument_error', 'REGR_COUNT(NULL::double precision,MOD(id,0)) FILTER(WHERE id>=0)'),
    ):
        if args.subcase not in (None, case_id):
            continue
        sql='SELECT '+expression+' OVER(ORDER BY id ROWS BETWEEN CURRENT ROW AND CURRENT ROW) FROM business.items'
        filter_errors.append(native_baseline(sql))
    if args.subcase in (None, 'multi_argument_count_null_short_circuit'):
        # The existing multi-argument COUNT extension retains its own NULL
        # short circuit; FILTER must protect every argument before that.
        assert query('SELECT COUNT(NULL::integer,MOD(id,0)) FILTER(WHERE id<0) OVER(),COUNT(NULL::integer,MOD(id,0)) FILTER(WHERE id>=0) OVER() FROM business.items')==[['0','0']]*23
    if args.subcase in (None, 'prepared_window_filter_thresholds'):
        query('PREPARE window_filter_parameter(integer) AS SELECT id,SUM(MOD(id,$1)) FILTER(WHERE id<0) OVER(),COUNT(*) FILTER(WHERE id<$1) OVER() FROM business.items ORDER BY id')
        oracle('PREPARE window_filter_parameter(integer) AS SELECT id,SUM(MOD(id,$1)) FILTER(WHERE id<0) OVER(),COUNT(*) FILTER(WHERE id<$1) OVER() FROM items ORDER BY id')
        for value in ['0','NULL','3']:check('EXECUTE window_filter_parameter('+value+')')
        query('DEALLOCATE window_filter_parameter')
    if args.subcase in (None, 'union_with_constant'):
        sql='SELECT user_id FROM orders UNION ALL SELECT 1'
        assert Counter(map(tuple,query(sql)))==Counter([(str(i),) for i in range(1000)]+[('1',)]),sql
    for unit in ['ROWS','GROUPS','RANGE']:
        for exclusion in ['NO OTHERS','CURRENT ROW','GROUP','TIES']:
            case_id = f"reversed_empty_{unit.lower()}_{exclusion.lower().replace(' ', '_')}"
            if args.subcase not in (None, case_id):
                continue
            frame=unit+' BETWEEN 1 PRECEDING AND 2 PRECEDING EXCLUDE '+exclusion
            expressions=','.join(expression+' OVER w' for expression in ['COUNT(*)','COUNT(MOD(id,0))','SUM(MOD(id,0))','AVG(MOD(id,0))','MIN(MOD(id,0))','MAX(MOD(id,0))','VAR_POP(MOD(id,0))','STDDEV_SAMP(MOD(id,0))','REGR_COUNT(MOD(id,0),amount)','CORR(MOD(id,0),amount)'])
            check('SELECT id,'+expressions+' FROM business.items WINDOW w AS (ORDER BY id '+frame+') ORDER BY id')
        for exclusion in ['CURRENT ROW','GROUP']:
            case_id = f"exclude_current_only_{unit.lower()}_{exclusion.lower().replace(' ', '_')}"
            if args.subcase not in (None, case_id):
                continue
            check('SELECT id,COUNT(MOD(id,0)) OVER w,SUM(MOD(id,0)) OVER w FROM business.items WINDOW w AS (ORDER BY id '+unit+' BETWEEN CURRENT ROW AND CURRENT ROW EXCLUDE '+exclusion+') ORDER BY id')
    for direction in ['ASC','DESC']:
        for unit in ['ROWS','GROUPS','RANGE']:
            first=0 if direction=='ASC' else 22
            argument='MOD(id,id-'+str(first)+')'
            for exclusion in ['NO OTHERS','CURRENT ROW','GROUP','TIES']:
                case_id = f"following_{direction.lower()}_{unit.lower()}_{exclusion.lower().replace(' ', '_')}"
                if args.subcase not in (None, case_id):
                    continue
                check('SELECT id,COUNT('+argument+') OVER w,SUM('+argument+') OVER w,AVG('+argument+') OVER w,MIN('+argument+') OVER w,MAX('+argument+') OVER w FROM business.items WINDOW w AS (ORDER BY id '+direction+' '+unit+' BETWEEN 1 FOLLOWING AND 2 FOLLOWING EXCLUDE '+exclusion+') ORDER BY id')
    if args.subcase in (None, 'preceding_prefix_skips_last_row'):
        check('SELECT id,SUM(MOD(id,22-id)) OVER(ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING) FROM business.items ORDER BY id')
    if args.subcase in (None, 'following_group_skips_text_error'):
        check('SELECT id,MIN(SUBSTRING(label,1,CASE WHEN active IS NULL THEN -1 ELSE 1 END)) OVER w,MAX(SUBSTRING(label,1,CASE WHEN active IS NULL THEN -1 ELSE 1 END)) OVER w FROM business.items WINDOW w AS (ORDER BY active NULLS FIRST GROUPS BETWEEN 1 FOLLOWING AND 1 FOLLOWING) ORDER BY id')
    if args.subcase in (None, 'mixed_windows_skip_null_group'):
        check('SELECT id,SUM(CASE WHEN active IS NULL THEN MOD(id,0) ELSE amount END) OVER w,COUNT(*) OVER w,FIRST_VALUE(active) OVER w,DENSE_RANK() OVER w,RANK() OVER w FROM business.items WINDOW w AS (ORDER BY active NULLS FIRST GROUPS BETWEEN 1 FOLLOWING AND 1 FOLLOWING) ORDER BY id')
    if args.subcase in (None, 'empty_input_skips_sum'):
        check('SELECT id,SUM(MOD(id,id)) OVER(ORDER BY id RANGE BETWEEN 1 FOLLOWING AND 2 FOLLOWING) FROM business.items WHERE false')
    if args.subcase in (None, 'min_null_branch'):
        check('SELECT id,MIN(CASE WHEN active IS NULL THEN MOD(id,0) ELSE NULL::integer END) OVER(ORDER BY active NULLS FIRST GROUPS BETWEEN 1 FOLLOWING AND 1 FOLLOWING) FROM business.items ORDER BY id')
    if args.subcase in (None, 'partitioned_following_frame'):
        check('SELECT id,SUM(MOD(id,id)) OVER( PARTITION BY active ORDER BY id ROWS BETWEEN 1 FOLLOWING AND 2 FOLLOWING) FROM business.items ORDER BY id')
    if args.subcase in (None, 'aggregated_input_before_window'):
        check('SELECT id,MIN(CASE WHEN id=0 THEN MOD(id,0)::bigint ELSE n END) OVER(ORDER BY id ROWS BETWEEN 1 FOLLOWING AND 2 FOLLOWING) FROM (SELECT id,COUNT(*) n FROM business.items GROUP BY id HAVING COUNT(*)>0) x ORDER BY id')
    if args.subcase in (None, 'joined_input_before_window'):
        check('SELECT a.id,b.id,SUM(MOD(b.id,b.id)) OVER(PARTITION BY a.id ORDER BY b.id ROWS BETWEEN 1 FOLLOWING AND 2 FOLLOWING) FROM business.items a JOIN business.items b ON b.id<4 WHERE a.id<2 ORDER BY a.id,b.id')
    for datatype,constant in [('DATE',"DATE '2024-02-29'"),('TIME',"TIME '24:00:00'"),('TIMESTAMP',"TIMESTAMP '2024-02-29 12:00:00.123456'"),('TIMESTAMPTZ',"TIMESTAMPTZ '2024-02-29 12:00:00.123456+00'")]:
        if args.subcase not in (None, 'conditional_min_max_' + datatype.lower()):
            continue
        check('SELECT id,MIN(CASE WHEN MOD(id,id)=0 THEN '+constant+' ELSE NULL::'+datatype+' END) OVER w,MAX(CASE WHEN MOD(id,id)=0 THEN '+constant+' ELSE NULL::'+datatype+' END) OVER w FROM business.items WINDOW w AS (ORDER BY id ROWS BETWEEN 1 FOLLOWING AND 2 FOLLOWING) ORDER BY id')
    if args.subcase in (None, 'double_range_offset'):
        check('SELECT id,SUM(MOD(id,id)) OVER(ORDER BY id::DOUBLE PRECISION RANGE BETWEEN 0.5 FOLLOWING AND 1.5 FOLLOWING) FROM business.items ORDER BY id')
    for datatype,key in [('DATE',"DATE '2024-02-29'"),('TIME',"TIME '24:00:00'"),('TIMESTAMP',"TIMESTAMP '2024-02-29 12:00:00.123456'")]:
        if args.subcase not in (None, 'calendar_range_empty_exclusion_' + datatype.lower()):
            continue
        check('SELECT id,SUM(MOD(id,0)) OVER(ORDER BY '+key+" RANGE BETWEEN INTERVAL '0 days' PRECEDING AND CURRENT ROW EXCLUDE GROUP) FROM business.items ORDER BY id")
    for case_id, frame in (
        ('statistical_rows_exclude_current', 'ORDER BY id ROWS BETWEEN 2 PRECEDING AND 3 FOLLOWING EXCLUDE CURRENT ROW'),
        ('statistical_groups_exclude_ties', 'ORDER BY active NULLS FIRST GROUPS BETWEEN 1 PRECEDING AND CURRENT ROW EXCLUDE TIES'),
    ):
        if args.subcase not in (None, case_id):
            continue
        y='CASE WHEN active IS NULL THEN NULL::bigint ELSE amount END'
        calls=['VAR_SAMP(MOD(id,5))','VAR_POP(MOD(id,5))','STDDEV_SAMP(MOD(id,5))','STDDEV_POP(MOD(id,5))']+[name+'(MOD(id,5),'+y+')' for name in ['CORR','COVAR_SAMP','COVAR_POP','REGR_AVGX','REGR_AVGY','REGR_COUNT']]
        check('SELECT id,'+','.join(call+' OVER w' for call in calls)+' FROM business.items WINDOW w AS ('+frame+') ORDER BY id')
    if args.subcase in (None, 'decimal_sum_following_frame'):
        check('SELECT id,SUM(CAST(MOD(id,id) AS NUMERIC(18,2))) OVER(ORDER BY id ROWS BETWEEN 1 FOLLOWING AND 2 FOLLOWING) FROM business.items ORDER BY id')
    for case_id, expression in (
        ('sum_throws', 'SUM(MOD(id,0))'),
        ('count_throws', 'COUNT(MOD(id,0))'),
        ('text_min_throws', 'MIN(SUBSTRING(label,1,-id))'),
        ('correlation_throws', 'CORR(amount,MOD(id,0))'),
        ('regr_count_null_left_throws', 'REGR_COUNT(NULL::double precision,MOD(id,0))'),
        ('regr_count_null_right_throws', 'REGR_COUNT(MOD(id,0),NULL::double precision)'),
    ):
        if args.subcase not in (None, case_id):
            continue
        sql='SELECT '+expression+' OVER(ORDER BY id ROWS BETWEEN CURRENT ROW AND CURRENT ROW) FROM business.items'
        if expression.startswith('REGR_COUNT('):
            error_evidence.append(native_oracle(sql, error=('XX000', 'division by zero'),
                                                rewrite_count=False))
        else:
            error_evidence.append(native_baseline(sql))
    for case_id, expression in (
        ('case_skips_window_consumer', 'CASE WHEN id<0 THEN SUM(MOD(id,0)) OVER w ELSE 0 END'),
        ('case_demands_window_consumer', 'CASE WHEN active IS NULL THEN COUNT(MOD(id,0)) OVER w ELSE 0 END'),
    ):
        if args.subcase not in (None, case_id):
            continue
        sql='SELECT id,'+expression+' FROM business.items WINDOW w AS (ORDER BY id ROWS BETWEEN CURRENT ROW AND CURRENT ROW) ORDER BY id'
        error_evidence.append(native_baseline(sql))
    for case_id, suffix in (
        ('limit_one', 'LIMIT 1'),
        ('limit_one_offset_one', 'LIMIT 1 OFFSET 1'),
        ('sorted_limit_two', 'ORDER BY id LIMIT 2'),
        ('sorted_limit_zero', 'ORDER BY id LIMIT 0'),
    ):
        if args.subcase not in (None, case_id):
            continue
        check('SELECT id,SUM(MOD(100,id-2)) OVER(ORDER BY id ROWS BETWEEN CURRENT ROW AND CURRENT ROW) FROM business.items '+suffix)
    if args.subcase in (None, 'derived_filter_skips_unneeded_window_rows'):
        check('SELECT id,v FROM (SELECT id,SUM(MOD(100,id-2)) OVER(ORDER BY id ROWS BETWEEN CURRENT ROW AND CURRENT ROW) v FROM business.items) x WHERE id=0 LIMIT 1')
    distributed_error = None
    if args.subcase in (None, 'finite_throwing_partition_rejected'):
        partitioned_window='SELECT id,SUM(MOD(100,id-2)) OVER(PARTITION BY active ORDER BY id ROWS BETWEEN CURRENT ROW AND CURRENT ROW) FROM business.items LIMIT 1'
        explanation=json.loads(query('EXPLAIN (FORMAT JSON) '+partitioned_window)[0][0])[0]
        assert explanation['Planning Path']=='native' and explanation['Fallback'].startswith('disabled'),explanation
        physical=explanation['Distributed Plan']
        hash_exchanges={exchange for exchange,buckets in re.findall(
            r'(?m)^exchange (\d+) output_port \d+ kind 0 buckets (\d+) ',physical) if int(buckets)>1}
        # The HashWindow scope belongs to the same Stage that reads the
        # Hash Exchange. A parallel scan elsewhere does not prove this.
        hash_window = (
            r'(?m)^format \d+ scope 7$|'
            r'^shuffle_read_skipped "unsupported-computation-domain node=\d+ scope=7"$'
        )
        readers=[section for section in explain_stage_sections(physical)
                 if re.search(hash_window,section)
                 and explain_task_count(section)>1
                 and any(item['kind']=='2' and item['exchange'] in hash_exchanges for item in input_summaries(section))]
        assert readers,physical
        tags=[]
        rows,errors,_,_=client.query(partitioned_window,command_tags=tags)
        assert not rows and not tags and len(errors)==1 and errors[0]['C']=='XX000' and (
            'remote task error' in errors[0]['M'] and 'division by zero' in errors[0]['M'].casefold()),(rows,errors,tags)
        distributed_error={'sql':partitioned_window,'plan':physical,'sqlstate':errors[0]['C'],'message':errors[0]['M']}
    if args.subcase in (None, 'prepared_aggregate_argument'):
        query('PREPARE aggregate_argument_parameter(integer) AS SELECT id,SUM(MOD(id,$1-id)) OVER(ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING) FROM business.items ORDER BY id')
        oracle('PREPARE aggregate_argument_parameter(integer) AS SELECT id,SUM(MOD(id,$1-id)) OVER(ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING) FROM items ORDER BY id')
        check('EXECUTE aggregate_argument_parameter(22)');check('EXECUTE aggregate_argument_parameter(NULL)');query('DEALLOCATE aggregate_argument_parameter')
    if args.subcase in (None, 'shared_materialized_window_results_and_plan'):
        check('WITH x AS MATERIALIZED (SELECT id,SUM(id) OVER (ORDER BY id) AS v '
              'FROM business.items WHERE id<3) SELECT a.id,a.v,b.v FROM x a JOIN x b ON a.id=b.id ORDER BY a.id')
        shared_sql='WITH x AS MATERIALIZED (SELECT id,SUM(MOD(id,id)) FILTER(WHERE id>0) OVER w v,COUNT(*) FILTER(WHERE active) OVER w n,REGR_COUNT(NULL::double precision,MOD(id,0)) FILTER(WHERE id<0) OVER w r FROM business.items WINDOW w AS (ORDER BY id ROWS BETWEEN 1 FOLLOWING AND 2 FOLLOWING)) SELECT a.id,a.v,b.v,a.n,b.n,a.r,b.r FROM x a JOIN x b ON a.id=b.id ORDER BY a.id'
        check(shared_sql)
        replay_sql=shared_sql.replace('MOD(id,id)','MOD(id,CASE WHEN id=0 THEN 1 ELSE id END)').replace('MOD(id,0)','MOD(id,1)')
        expected=check(replay_sql);shared=query('SELECT pg_catalog.lemo_compile('+literal(replay_sql)+')')[0][0]
        shared_bound=root/'shared-aggregate-demand.bound';shared_bound.write_text(shared);assert_native_wire_composition(shared)
        replay_output = execute_native(root/'shared-aggregate-demand-replay',
                                       ['--native-query', shared_bound, '--query_partitions', '3'])
        result_path = next(shlex.split(line.split('=', 1)[1])[0] for line in replay_output.splitlines()
                           if line.startswith('result='))
        replay_rows = db.execute('SELECT * FROM read_parquet('+literal(result_path)+')').fetchall()
        replay_text=[[None if value is None else str(value) for value in row] for row in replay_rows]
        assert replay_text == expected, (shared_bound, replay_rows, expected)
    if finish_environment is not None:
        finish_environment()
    (root/'aggregate-demand-acceptance.json').write_text(json.dumps({'queries':evidence,'errors':error_evidence,'window_filter_queries':filter_queries,'window_filter_errors':filter_errors,'constant_union_1001_rows_checked':args.subcase in (None, 'union_with_constant'),'distributed_window_error':distributed_error,'native_query_saved':args.subcase in (None, 'shared_materialized_window_results_and_plan'),'workers':[worker_endpoint,peer_endpoint]},indent=2)+'\n')
    print('PASS lazy aggregate arguments '+str(len(evidence))+' queries and '+str(len(error_evidence))+' selected-row errors',flush=True)
    return
