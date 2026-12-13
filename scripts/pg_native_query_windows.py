"""Native PG windows scenarios, independent of other scenario sessions."""
from decimal import Decimal
import json

def run_windows(*, assert_composition, client, distributed_explain, file, literal, native_baseline, native_expected, native_files, native_ordered_expected, numeric_bag, query, root):
    # Ranking peers use an exact peer key. ROW_NUMBER and ROWS frames
    # add a unique tie-breaker so distribution cannot change row identity.
    window_order=' ORDER BY user_id NULLS LAST,amount NULLS FIRST'
    window_rows='(PARTITION BY user_id ORDER BY amount NULLS FIRST ROWS BETWEEN 1 PRECEDING AND 2 FOLLOWING)'
    # Description-only coverage: no claim that every LP/PP consumer is eligible.
    for unit in ('ROWS', 'RANGE', 'GROUPS'):
        for exclusion in ('NO OTHERS', 'CURRENT ROW', 'GROUP', 'TIES'):
            body=('SELECT user_id,count(*) OVER w,FIRST_VALUE(amount) OVER w,LAST_VALUE(amount) OVER w,NTH_VALUE(amount,2) OVER w '
                  'FROM business.native_values WINDOW w AS (ORDER BY user_id DESC NULLS FIRST '+unit+
                  ' BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW EXCLUDE '+exclusion+')')
            wire=query('SELECT lemo_compile('+literal(body)+')')[0][0]
            assert_composition(wire)
    # Additive calendar controls retain months/days/microseconds. Description
    # admission does not certify the downstream frame consumer.
    for offset in ("INTERVAL '1 month' + INTERVAL '2 days 3 microseconds'",
                   "INTERVAL '2 months 3 days' - INTERVAL '1 month 1 day'",
                   "-INTERVAL '-1 month -2 days'",
                   "(NULL::interval + INTERVAL '1 month')"):
        body=("SELECT count(*) OVER (ORDER BY DATE '2024-03-31' RANGE BETWEEN ("+offset+
              ") PRECEDING AND CURRENT ROW) FROM business.native_values")
        assert_composition(query('SELECT lemo_compile('+literal(body)+')')[0][0])
    window_cases=[
        ('SELECT user_id,amount,row_number() OVER (PARTITION BY user_id ORDER BY amount NULLS FIRST) AS n FROM business.native_values',True),
        ('SELECT user_id,amount,rank() OVER (ORDER BY user_id NULLS FIRST) AS n FROM business.native_values',False),
        ('SELECT user_id,amount,dense_rank() OVER (ORDER BY user_id DESC NULLS LAST) AS n FROM business.native_values',False),
        ('SELECT user_id,amount,rank() OVER (PARTITION BY user_id ORDER BY amount ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) AS n FROM business.native_values',True),
        ('SELECT user_id,amount,count(*) OVER (PARTITION BY user_id) AS n FROM business.native_values',True),
        ('SELECT user_id,amount,count(amount) OVER '+window_rows+' AS n,min(amount) OVER '+window_rows+' AS lo,max(amount) OVER '+window_rows+' AS hi,CAST(sum(amount) OVER '+window_rows+' AS NUMERIC(38,0)) AS total,CAST(avg(amount) OVER '+window_rows+' AS DOUBLE PRECISION) AS mean FROM business.native_values',True),
        ('SELECT user_id,amount,CAST(sum(amount) OVER (PARTITION BY user_id ORDER BY amount NULLS FIRST ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS NUMERIC(38,0)) AS total FROM business.native_values',True),
        ('SELECT user_id,amount,CAST(sum(amount) OVER (PARTITION BY user_id ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) AS NUMERIC(38,0)) AS total FROM business.native_values',True),
        ('SELECT user_id,amount,count(amount) OVER (PARTITION BY user_id ORDER BY amount NULLS FIRST ROWS BETWEEN CURRENT ROW AND CURRENT ROW) AS n FROM business.native_values',True),
        ('SELECT user_id,amount,min(amount) OVER (PARTITION BY user_id ORDER BY amount NULLS FIRST ROWS BETWEEN 1 FOLLOWING AND 2 FOLLOWING) AS n FROM business.native_values',True),
        ('SELECT user_id,amount,max(amount) OVER (PARTITION BY user_id ORDER BY amount NULLS FIRST ROWS BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING) AS n FROM business.native_values',True),
        ('SELECT user_id,amount,row_number() OVER (ORDER BY user_id NULLS LAST,amount NULLS FIRST) AS n FROM business.native_values',False),
        ('SELECT user_id,amount,row_number() OVER (PARTITION BY user_id ORDER BY amount NULLS FIRST) AS n,dense_rank() OVER (PARTITION BY amount ORDER BY user_id NULLS FIRST) AS r FROM business.native_values',True),
        ('SELECT l.user_id,r.amount,row_number() OVER (PARTITION BY r.user_id ORDER BY l.user_id,r.amount NULLS FIRST) AS n FROM business.orders l JOIN business.native_values r ON l.user_id=r.user_id WHERE l.user_id<3',True),
        ('SELECT d.user_id,d.n,row_number() OVER (ORDER BY d.n DESC,d.user_id NULLS LAST) AS r FROM (SELECT user_id,count(*) AS n FROM business.native_values GROUP BY user_id) d',False),
        ('WITH x AS MATERIALIZED (SELECT user_id,amount FROM business.native_values) SELECT user_id,amount,row_number() OVER (PARTITION BY user_id ORDER BY amount NULLS FIRST) AS n FROM x UNION ALL SELECT user_id,amount,row_number() OVER (PARTITION BY user_id ORDER BY amount NULLS FIRST) AS n FROM x',True),
        ('WITH x AS MATERIALIZED (SELECT user_id,amount,row_number() OVER (PARTITION BY user_id ORDER BY amount NULLS FIRST) AS n FROM business.native_values) SELECT user_id,amount,n FROM x UNION ALL SELECT user_id,amount,n FROM x',False),
        ('SELECT user_id,amount,row_number() OVER w AS n FROM business.native_values WINDOW w AS (PARTITION BY user_id ORDER BY amount NULLS FIRST)',True),
        ('SELECT user_id,row_number() OVER (PARTITION BY user_id ORDER BY amount) AS n FROM business.native_empty',True),
        ('SELECT min(n),max(n),count(*) FROM (SELECT row_number() OVER (PARTITION BY user_id ORDER BY amount) AS n FROM business.native_hot WHERE amount<3000) d',False)]
    for body,partitioned in window_cases:
        actual=query(body);expected_window=native_expected(body)
        assert numeric_bag(actual)==numeric_bag(expected_window.elements()),(body,actual,expected_window)
        wire=query('SELECT lemo_compile('+literal(body)+')')[0][0]
        assert_composition(wire)
        distributed_explain(body)
    frame_cases=[
        'SELECT user_id,amount,count(*) OVER (ORDER BY user_id NULLS FIRST) AS n FROM business.native_values',
        'SELECT user_id,amount,min(amount) OVER (ORDER BY user_id DESC NULLS LAST RANGE BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING) AS n FROM business.native_values',
        'SELECT user_id,amount,count(*) OVER (PARTITION BY user_id ORDER BY amount NULLS FIRST GROUPS BETWEEN 1 PRECEDING AND 1 FOLLOWING) AS n FROM business.native_values',
        'SELECT user_id,amount,count(*) OVER (ORDER BY user_id GROUPS BETWEEN 2 FOLLOWING AND 1 FOLLOWING) AS n,min(amount) OVER (ORDER BY user_id GROUPS BETWEEN 2 FOLLOWING AND 1 FOLLOWING) AS lo FROM business.native_values',
        'SELECT user_id,amount,percent_rank() OVER (ORDER BY user_id NULLS FIRST) AS p,cume_dist() OVER (ORDER BY user_id NULLS FIRST) AS c FROM business.native_values',
        'SELECT user_id,amount,percent_rank() OVER (PARTITION BY user_id ORDER BY amount NULLS FIRST) AS p,cume_dist() OVER (PARTITION BY user_id ORDER BY amount NULLS FIRST) AS c FROM business.native_values',
        'SELECT user_id,amount,percent_rank() OVER () AS p,cume_dist() OVER () AS c FROM business.native_values',
        'SELECT user_id,amount,percent_rank() OVER (ORDER BY user_id GROUPS BETWEEN 1 PRECEDING AND CURRENT ROW EXCLUDE GROUP) AS p,cume_dist() OVER (ORDER BY user_id ROWS BETWEEN CURRENT ROW AND CURRENT ROW EXCLUDE CURRENT ROW) AS c FROM business.native_values',
        'SELECT user_id,n FROM (SELECT user_id,count(*) OVER (ORDER BY user_id RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW EXCLUDE TIES) AS n FROM business.native_values) d WHERE n>1 ORDER BY n,user_id NULLS LAST LIMIT 4']
    for unit in ['ROWS','RANGE','GROUPS']:
        for exclusion in ['CURRENT ROW','GROUP','TIES','NO OTHERS']:
            frame='(ORDER BY user_id NULLS FIRST '+unit+' BETWEEN CURRENT ROW AND CURRENT ROW EXCLUDE '+exclusion+')'
            frame_cases.append('SELECT user_id,amount,count(*) OVER '+frame+' AS n,min(amount) OVER '+frame+' AS lo FROM business.native_values')
    for body in frame_cases:
        actual=query(body);expected_frame=native_expected(body)
        assert numeric_bag(actual)==numeric_bag(expected_frame.elements()),(body,actual,expected_frame)
        wire=query('SELECT lemo_compile('+literal(body)+')')[0][0]
        distributed_explain(body)
        assert_composition(wire)
    def native_frame_boundaries(statement,body):
        records=[]
        for arguments in ['NULL,1,5','1,NULL,5','-1,1,5','1,-1,5']:
            reference=body
            for index,value in enumerate(arguments.split(','),1):reference=reference.replace('$'+str(index),'CAST('+value+' AS BIGINT)')
            reference=reference.replace('business.orders','read_parquet('+literal(file)+')')
            for name,path in native_files.items():reference=reference.replace('business.'+name,'read_parquet('+literal(path)+')')
            records.append(native_baseline('EXECUTE '+statement+'('+arguments+')',reference=reference))
        for arguments in ('NULL,1,0', '1,NULL,0'):
            result = query('EXECUTE '+statement+'('+arguments+')')
            assert result == [], (statement, arguments, result)
        (root/(statement+'-boundaries.json')).write_text(json.dumps(records,indent=2)+'\n')
    groups_parameter='SELECT user_id,amount,count(*) OVER (PARTITION BY user_id ORDER BY amount NULLS FIRST GROUPS BETWEEN $1 PRECEDING AND $2 FOLLOWING EXCLUDE TIES) AS n FROM business.native_values ORDER BY user_id NULLS LAST,amount NULLS FIRST LIMIT $3'
    query('SET plan_cache_mode=force_generic_plan; PREPARE native_groups(bigint,bigint,bigint) AS '+groups_parameter)
    for values in [(0,0,5),(1,2,99),(2,1,3)]:
        arguments=','.join(str(value) for value in values)
        actual=query('EXECUTE native_groups('+arguments+')')
        assert [tuple(None if value is None else Decimal(value) for value in row) for row in actual]==native_ordered_expected(groups_parameter,list(values)),(values,actual)
    groups_cached=distributed_explain('EXECUTE native_groups(1,2,5)')
    assert distributed_explain('EXECUTE native_groups(1,2,5)')==groups_cached
    assert numeric_bag(query('EXECUTE native_groups(1,2,5)'))==numeric_bag(native_expected(groups_parameter,[1,2,5]).elements())
    query('SET plan_cache_mode=auto')
    native_frame_boundaries('native_groups',groups_parameter)
    window_filter='SELECT user_id,amount,n FROM (SELECT user_id,amount,row_number() OVER (PARTITION BY user_id ORDER BY amount NULLS FIRST) AS n FROM business.native_values) d WHERE n<=1 ORDER BY user_id NULLS LAST,amount NULLS FIRST LIMIT 4'
    window_rank_order='SELECT user_id,amount,rank() OVER (ORDER BY user_id NULLS FIRST) AS n FROM business.native_values ORDER BY n,amount NULLS FIRST LIMIT 4 OFFSET 1'
    for body in [window_filter,window_rank_order]:
        actual=query(body)
        assert [tuple(None if value is None else Decimal(value) for value in row) for row in actual]==native_ordered_expected(body),(body,actual)
    window_parameter='SELECT user_id,amount,CAST(sum(amount) OVER (PARTITION BY user_id ORDER BY amount NULLS FIRST ROWS BETWEEN $1 PRECEDING AND $2 FOLLOWING) AS NUMERIC(38,0)) AS total FROM business.native_values ORDER BY user_id NULLS LAST,amount NULLS FIRST LIMIT $3'
    query('SET plan_cache_mode=force_generic_plan; PREPARE native_window(bigint,bigint,bigint) AS '+window_parameter)
    for values in [(1,2,5),(0,0,None),(999,999,3),(1,0,0)]:
        arguments=','.join('NULL' if value is None else str(value) for value in values)
        actual=query('EXECUTE native_window('+arguments+')')
        assert [tuple(None if value is None else Decimal(value) for value in row) for row in actual]==native_ordered_expected(window_parameter,list(values)),(values,actual)
    window_cached=distributed_explain('EXECUTE native_window(1,2,5)')
    assert distributed_explain('EXECUTE native_window(1,2,5)')==window_cached
    assert numeric_bag(query('EXECUTE native_window(1,2,5)'))==numeric_bag(native_expected(window_parameter,[1,2,5]).elements())
    query('SET plan_cache_mode=auto')
    native_frame_boundaries('native_window',window_parameter)
    for body in [
        'SELECT count(DISTINCT user_id,amount) OVER (PARTITION BY user_id) FROM business.native_values']:
        _,errors,_,_=client.query('EXPLAIN '+body)
        assert errors and errors[0]['C']=='0A000',(body,errors)
    window_acl='SELECT user_id,row_number() OVER (PARTITION BY user_id ORDER BY amount) AS n FROM business.native_values'
    query('CREATE ROLE native_window_reader; GRANT USAGE ON SCHEMA business TO native_window_reader; GRANT SELECT ON business.native_values TO native_window_reader; SET ROLE native_window_reader; PREPARE native_window_acl AS '+window_acl)
    assert query('EXECUTE native_window_acl')
    query('RESET ROLE; REVOKE SELECT ON business.native_values FROM native_window_reader; SET ROLE native_window_reader')
    _,window_permission,_,_=client.query('EXECUTE native_window_acl')
    assert window_permission and window_permission[0]['C']=='42501',window_permission
    query('RESET ROLE')
