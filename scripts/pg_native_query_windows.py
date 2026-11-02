"""Native PG windows scenarios, independent of other scenario sessions."""
from decimal import Decimal
import json
import struct
from test_pg_custom_scan import packet

def run_windows(*, assert_composition, client, distributed_explain, file, literal, native_advanced_check, native_baseline, native_expected, native_files, native_ordered_expected, numeric_bag, query, root):
    # Ranking peers use an exact peer key. ROW_NUMBER and ROWS frames
    # add a unique tie-breaker so distribution cannot change row identity.
    window_order=' ORDER BY user_id NULLS LAST,amount NULLS FIRST'
    window_rows='(PARTITION BY user_id ORDER BY amount NULLS FIRST ROWS BETWEEN 1 PRECEDING AND 2 FOLLOWING)'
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
        wire=query('SELECT cspark_compile('+literal(body)+')')[0][0]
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
        wire=query('SELECT cspark_compile('+literal(body)+')')[0][0]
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
    # Native window values follow pinned DuckDB evaluation, including
    # per-row NTILE arguments; historical PG demand guards are separate.
    native_values_over='(PARTITION BY user_id ORDER BY amount NULLS FIRST ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING)'
    native_values_frame='(PARTITION BY user_id ORDER BY amount NULLS FIRST ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING)'
    native_values_from=' FROM business.native_values'
    native_values_cases=[
        'SELECT user_id,amount,lag(amount) OVER '+native_values_over+' AS a,lead(amount,2) OVER '+native_values_over+' AS b,lag(amount,9,99::BIGINT) OVER '+native_values_over+' AS c'+native_values_from,
        'SELECT user_id,amount,lag(amount,-1,99::BIGINT) OVER '+native_values_over+' AS a,lead(amount,-2,NULL::BIGINT) OVER '+native_values_over+' AS b'+native_values_from,
        'SELECT user_id,amount,first_value(amount) OVER '+native_values_frame+' AS a,last_value(amount) OVER '+native_values_frame+' AS b,nth_value(amount,2) OVER '+native_values_frame+' AS c'+native_values_from,
        'SELECT user_id,amount,nth_value(amount,CASE WHEN amount IS NULL THEN NULL ELSE 2 END) OVER '+native_values_over+' AS n'+native_values_from,
        'SELECT user_id,amount,ntile(CASE WHEN amount IS NULL THEN NULL ELSE CAST(amount%3+1 AS INTEGER) END) OVER '+native_values_over+' AS n'+native_values_from,
        'SELECT user_id,amount,ntile(99) OVER (ORDER BY user_id NULLS LAST,amount NULLS FIRST) AS n'+native_values_from,
        'SELECT user_id,amount,first_value(amount) OVER (ORDER BY user_id NULLS FIRST RANGE BETWEEN CURRENT ROW AND CURRENT ROW EXCLUDE GROUP) AS a,last_value(amount) OVER (ORDER BY user_id NULLS FIRST GROUPS BETWEEN CURRENT ROW AND CURRENT ROW EXCLUDE TIES) AS b'+native_values_from,
        'SELECT user_id,amount,lag(amount,1,99::BIGINT) OVER '+native_values_over+' AS n FROM business.native_empty',
        'SELECT user_id,amount,count(*) FILTER (WHERE amount>10) OVER '+native_values_frame+' AS n,CAST(sum(amount) FILTER (WHERE amount>10) OVER '+native_values_frame+' AS BIGINT) AS total'+native_values_from,
        'SELECT user_id,amount,stddev_pop(amount::DOUBLE PRECISION) FILTER (WHERE amount>10) OVER '+native_values_over+' AS spread,covar_pop(amount::DOUBLE PRECISION,user_id::DOUBLE PRECISION) OVER '+native_values_over+' AS paired'+native_values_from,
        'SELECT user_id,amount,stddev_samp(amount::DOUBLE PRECISION) OVER '+native_values_over+' AS s,var_pop(amount::DOUBLE PRECISION) OVER '+native_values_over+' AS p,var_samp(amount::DOUBLE PRECISION) OVER '+native_values_over+' AS v,covar_samp(amount::DOUBLE PRECISION,user_id::DOUBLE PRECISION) OVER '+native_values_over+' AS c,corr(amount::DOUBLE PRECISION,user_id::DOUBLE PRECISION) OVER '+native_values_over+' AS r,regr_avgx(amount::DOUBLE PRECISION,user_id::DOUBLE PRECISION) OVER '+native_values_over+' AS mx,regr_avgy(amount::DOUBLE PRECISION,user_id::DOUBLE PRECISION) OVER '+native_values_over+' AS my'+native_values_from,
        'SELECT user_id,amount,bool_and(amount>10) FILTER (WHERE user_id>0) OVER '+native_values_over+' AS a,bool_or(amount>10) OVER '+native_values_over+' AS b'+native_values_from,
        'WITH q AS MATERIALIZED (SELECT user_id,amount'+native_values_from+') SELECT user_id,lag(amount,1,99::BIGINT) OVER '+native_values_over+' AS n FROM q',
        'SELECT user_id,first_value(amount) OVER '+native_values_over+' AS n'+native_values_from+' EXCEPT ALL SELECT user_id,first_value(amount) OVER '+native_values_over+' AS n FROM business.native_empty',
        'SELECT l.user_id,r.amount,lead(r.amount,1,99::BIGINT) OVER (PARTITION BY l.user_id ORDER BY l.amount,r.amount NULLS FIRST) AS n FROM business.orders l JOIN business.native_values r ON l.user_id=r.user_id WHERE l.user_id<3',
        'SELECT user_id,n,last_value(n) OVER (ORDER BY user_id NULLS LAST,n ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) AS last_n FROM (SELECT user_id,count(*) AS n'+native_values_from+' GROUP BY ROLLUP(user_id)) q']
    for native_values_body in native_values_cases:
        native_advanced_check(native_values_body)
        native_values_wire=query('SELECT cspark_compile('+literal(native_values_body)+')')[0][0]
        assert_composition(native_values_wire)
        # Optimizer-eliminated empty windows need no Task 19 feature.
        distributed_explain(native_values_body)
    native_values_parameter='SELECT user_id,amount,lag(amount,$1,$2) OVER '+native_values_over+' AS previous,nth_value(amount,$3) OVER '+native_values_frame+' AS nth,ntile($4) OVER '+native_values_over+' AS bucket,count(*) FILTER (WHERE $5) OVER '+native_values_frame+' AS selected'+native_values_from
    for native_values_cache in ['force_generic_plan','force_custom_plan']:
        native_values_name='native_values_'+native_values_cache
        query('SET plan_cache_mode='+native_values_cache+'; PREPARE '+native_values_name+'(integer,bigint,integer,integer,boolean) AS '+native_values_parameter)
        for native_values_args in [(1,99,1,2,True),(-1,None,2,99,False),(None,7,None,None,None),(0,-7,9,1,True)]:
            native_values_arguments=','.join('NULL' if value is None else 'TRUE' if value is True else 'FALSE' if value is False else str(value) for value in native_values_args)
            native_advanced_check(native_values_parameter,list(native_values_args),query('EXECUTE '+native_values_name+'('+native_values_arguments+')'))
        query('SET plan_cache_mode=auto')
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
    native_values_acl='SELECT lag(amount) OVER (PARTITION BY user_id ORDER BY amount NULLS FIRST) FROM business.native_values'
    query('GRANT SELECT ON business.native_values TO native_window_reader; SET ROLE native_window_reader; PREPARE native_window_values_acl AS '+native_values_acl)
    assert query('EXECUTE native_window_values_acl')
    query('RESET ROLE; REVOKE EXECUTE ON FUNCTION pg_catalog.lag(anyelement) FROM PUBLIC; SET ROLE native_window_reader')
    _,native_values_permission,_,_=client.query('EXECUTE native_window_values_acl')
    assert native_values_permission and native_values_permission[0]['C']=='42501',native_values_permission
    query('RESET ROLE; GRANT EXECUTE ON FUNCTION pg_catalog.lag(anyelement) TO PUBLIC; REVOKE SELECT ON business.native_values FROM native_window_reader')
    print('PASS native window values/FILTER/statistics: DuckDB defaults and dynamic controls, peer/empty frames, consumers, cached parameters, NTILE INTEGER Describe and function ACL',flush=True)
