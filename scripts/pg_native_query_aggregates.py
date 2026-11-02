"""Native PG aggregates scenarios, independent of other scenario sessions."""
from collections import Counter
import struct
from test_pg_custom_scan import packet

def run_aggregates(*, assert_composition, client, db, distributed_explain, file, literal, native_advanced_check, native_expected, native_files, native_stats, query):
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
        native_advanced_wire=query('SELECT cspark_compile('+literal(native_advanced_body)+')')[0][0]
        assert_composition(native_advanced_wire)
        native_advanced_physical=distributed_explain(native_advanced_body)
        # A complete deduplication/filtered relational rewrite may feed
        # a legal plain partial aggregate; network tests restore and
        # audit each actual exported call rather than SQL spelling.
        assert ' native_fragment\n' in native_advanced_physical,(native_advanced_body,native_advanced_physical)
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
    # Preserve grouping-set multiplicity and distinguish actual NULL
    # keys from synthetic subtotal NULLs by the public int4 bitmap.
    native_grouping_from=' FROM business.native_values'
    native_grouping_projection='user_id,GROUPING(user_id) AS mask,count(*) AS n'
    native_grouping_cases=[
        'SELECT '+native_grouping_projection+native_grouping_from+' GROUP BY ROLLUP(user_id)',
        'SELECT '+native_grouping_projection+native_grouping_from+' GROUP BY GROUPING SETS ((user_id),(user_id),(),())',
        'SELECT '+native_grouping_projection+' FROM business.native_empty GROUP BY ROLLUP(user_id)',
        'SELECT count(*) AS n,CAST(sum(amount) AS BIGINT) AS total'+native_grouping_from+' GROUP BY GROUPING SETS ((),())',
        'SELECT count(*) AS n,CAST(sum(amount) AS BIGINT) AS total FROM business.native_empty GROUP BY GROUPING SETS ((),())',
        'SELECT count(*) AS n FROM business.native_empty GROUP BY ()',
        'SELECT user_id,amount,GROUPING(user_id,amount) AS forward,GROUPING(amount,user_id) AS reverse,count(*) AS n'+native_grouping_from+' GROUP BY CUBE(user_id,amount)',
        'SELECT user_id,GROUPING(user_id) AS mask,count(DISTINCT amount) FILTER (WHERE amount>10) AS n,CAST(sum(DISTINCT amount) FILTER (WHERE amount>10) AS BIGINT) AS total,stddev_pop(amount::DOUBLE PRECISION) AS spread'+native_grouping_from+' GROUP BY ROLLUP(user_id) HAVING count(*)>0 ORDER BY mask,user_id NULLS LAST LIMIT 3',
        'SELECT '+native_grouping_projection+native_grouping_from+' GROUP BY user_id',
        'SELECT '+native_grouping_projection+native_grouping_from+' GROUP BY GROUPING SETS ((user_id))',
        'WITH a AS MATERIALIZED (SELECT '+native_grouping_projection+native_grouping_from+' GROUP BY ROLLUP(user_id)) SELECT user_id,mask,n FROM a',
        'SELECT '+native_grouping_projection+native_grouping_from+' GROUP BY ROLLUP(user_id) EXCEPT ALL SELECT '+native_grouping_projection+' FROM business.native_empty GROUP BY ROLLUP(user_id)',
        'SELECT user_id,GROUPING(user_id) AS mask,count(*) AS n,row_number() OVER (ORDER BY GROUPING(user_id),user_id NULLS LAST) AS pos'+native_grouping_from+' GROUP BY ROLLUP(user_id)']
    for native_grouping_body in native_grouping_cases:
        native_advanced_check(native_grouping_body)
        native_grouping_wire=query('SELECT cspark_compile('+literal(native_grouping_body)+')')[0][0]
        assert_composition(native_grouping_wire)
        assert ' native_fragment\n' in distributed_explain(native_grouping_body),native_grouping_body
    native_grouping_parameter='SELECT user_id,GROUPING(user_id) AS mask,count(*) FILTER (WHERE amount>$1 AND $2) AS n'+native_grouping_from+' GROUP BY ROLLUP(user_id)'
    for native_grouping_cache in ['force_generic_plan','force_custom_plan']:
        native_grouping_name='native_grouping_'+native_grouping_cache
        query('SET plan_cache_mode='+native_grouping_cache+'; PREPARE '+native_grouping_name+'(bigint,boolean) AS '+native_grouping_parameter)
        for native_grouping_limit,native_grouping_flag in [(0,True),(10,True),(None,True),(0,False),(0,None)]:
            native_grouping_arguments=('NULL' if native_grouping_limit is None else str(native_grouping_limit))+','+('NULL' if native_grouping_flag is None else 'TRUE' if native_grouping_flag else 'FALSE')
            native_advanced_check(native_grouping_parameter,[native_grouping_limit,native_grouping_flag],query('EXECUTE '+native_grouping_name+'('+native_grouping_arguments+')'))
        query('SET plan_cache_mode=auto')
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
    query('GRANT SELECT ON business.native_values TO native_window_reader; SET ROLE native_window_reader; PREPARE native_grouping_acl AS '+native_grouping_sql)
    assert query('EXECUTE native_grouping_acl')
    query('RESET ROLE; REVOKE SELECT ON business.native_values FROM native_window_reader; SET ROLE native_window_reader')
    _,native_grouping_permission,_,_=client.query('EXECUTE native_grouping_acl')
    assert native_grouping_permission and native_grouping_permission[0]['C']=='42501',native_grouping_permission
    query('RESET ROLE')
    print('PASS native GROUPING SETS/ROLLUP/CUBE: NULL provenance, duplicate/empty sets, bitmap order, aggregate consumers, parameters, INTEGER Describe and cached ACL',flush=True)
    # Multi-COUNT is a PG compatibility signature. Its DuckDB oracle
    # uses explicit NULL exclusion plus an internal tuple for DISTINCT.
    native_count_from=' FROM business.native_values'
    native_count_valid='user_id IS NOT NULL AND amount IS NOT NULL'
    native_count_public='count(user_id,amount) AS n,count(DISTINCT user_id,amount) AS d,count(DISTINCT amount,user_id) AS reverse'
    native_count_oracle='count(*) FILTER (WHERE '+native_count_valid+') AS n,count(DISTINCT struct_pack(a:=user_id,b:=amount)) FILTER (WHERE '+native_count_valid+') AS d,count(DISTINCT struct_pack(a:=amount,b:=user_id)) FILTER (WHERE '+native_count_valid+') AS reverse'
    native_count_third='CASE WHEN amount=11 THEN NULL::BOOLEAN ELSE amount>10 END'
    native_count_triple='count(user_id,amount,'+native_count_third+') AS n,count(DISTINCT user_id,amount,'+native_count_third+') FILTER (WHERE amount>10) AS d'
    native_count_triple_oracle='count(*) FILTER (WHERE '+native_count_valid+' AND ('+native_count_third+') IS NOT NULL) AS n,count(DISTINCT struct_pack(a:=user_id,b:=amount,c:='+native_count_third+')) FILTER (WHERE amount>10 AND '+native_count_valid+' AND ('+native_count_third+') IS NOT NULL) AS d'
    native_count_regr='regr_count(amount::DOUBLE PRECISION,user_id::DOUBLE PRECISION) AS n,regr_count(DISTINCT amount::DOUBLE PRECISION,user_id::DOUBLE PRECISION) AS d,regr_count(amount::DOUBLE PRECISION,user_id::DOUBLE PRECISION) FILTER (WHERE amount>10) AS selected'
    native_count_regr_oracle='count(*) FILTER (WHERE '+native_count_valid+') AS n,count(DISTINCT struct_pack(a:=amount::DOUBLE PRECISION,b:=user_id::DOUBLE PRECISION)) FILTER (WHERE '+native_count_valid+') AS d,count(*) FILTER (WHERE amount>10 AND '+native_count_valid+') AS selected'
    native_count_cases=[]
    for native_count_fields,native_count_expected in [(native_count_public,native_count_oracle),(native_count_triple,native_count_triple_oracle),(native_count_regr,native_count_regr_oracle)]:
        for native_count_suffix in ['', ' GROUP BY user_id',' GROUP BY ROLLUP(user_id)']:
            native_count_prefix='SELECT '+('user_id,' if native_count_suffix else '')
            native_count_cases.append((native_count_prefix+native_count_fields+native_count_from+native_count_suffix,native_count_prefix+native_count_expected+native_count_from+native_count_suffix))
        native_count_cases.append(('SELECT '+native_count_fields+' FROM business.native_empty','SELECT '+native_count_expected+' FROM business.native_empty'))
    native_count_cases.extend([
        ('SELECT user_id,count(user_id,amount) FILTER (WHERE false) AS n,count(user_id,amount) FILTER (WHERE NULL::BOOLEAN) AS z'+native_count_from+' GROUP BY user_id','SELECT user_id,count(*) FILTER (WHERE false) AS n,count(*) FILTER (WHERE NULL::BOOLEAN) AS z'+native_count_from+' GROUP BY user_id'),
        ('WITH q AS MATERIALIZED (SELECT user_id,'+native_count_public+native_count_from+' GROUP BY user_id) SELECT * FROM q','WITH q AS MATERIALIZED (SELECT user_id,'+native_count_oracle+native_count_from+' GROUP BY user_id) SELECT * FROM q'),
        ('SELECT user_id,'+native_count_public+native_count_from+' GROUP BY user_id ORDER BY d DESC,user_id NULLS LAST LIMIT 3','SELECT user_id,'+native_count_oracle+native_count_from+' GROUP BY user_id ORDER BY d DESC,user_id NULLS LAST LIMIT 3'),
        ('SELECT '+native_count_public+native_count_from+' EXCEPT ALL SELECT '+native_count_public+' FROM business.native_empty','SELECT '+native_count_oracle+native_count_from+' EXCEPT ALL SELECT '+native_count_oracle+' FROM business.native_empty'),
        ('SELECT l.user_id,count(l.amount,r.amount) AS n,count(DISTINCT l.amount,r.amount) AS d FROM business.native_values l JOIN business.native_values r ON l.user_id=r.user_id GROUP BY l.user_id','SELECT l.user_id,count(*) FILTER (WHERE l.amount IS NOT NULL AND r.amount IS NOT NULL) AS n,count(DISTINCT struct_pack(a:=l.amount,b:=r.amount)) FILTER (WHERE l.amount IS NOT NULL AND r.amount IS NOT NULL) AS d FROM business.native_values l JOIN business.native_values r ON l.user_id=r.user_id GROUP BY l.user_id')])
    for native_count_frame in ['(PARTITION BY user_id ORDER BY amount NULLS FIRST ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING)','(ORDER BY user_id NULLS FIRST GROUPS BETWEEN CURRENT ROW AND CURRENT ROW EXCLUDE GROUP)']:
        native_count_cases.append(('SELECT user_id,amount,count(user_id,amount) FILTER (WHERE amount>10) OVER '+native_count_frame+' AS n,regr_count(amount::DOUBLE PRECISION,user_id::DOUBLE PRECISION) OVER '+native_count_frame+' AS r'+native_count_from,'SELECT user_id,amount,count(*) FILTER (WHERE amount>10 AND '+native_count_valid+') OVER '+native_count_frame+' AS n,count(*) FILTER (WHERE '+native_count_valid+') OVER '+native_count_frame+' AS r'+native_count_from))
    native_count_many=','.join(['user_id','amount']*50)
    native_count_cases.append(('SELECT count('+native_count_many+') AS n,count(DISTINCT '+native_count_many+') AS d'+native_count_from,'SELECT count(*) FILTER (WHERE '+native_count_valid+') AS n,count(DISTINCT struct_pack(a:=user_id,b:=amount)) FILTER (WHERE '+native_count_valid+') AS d'+native_count_from))
    for native_count_body,native_count_expected in native_count_cases:
        native_advanced_check(native_count_expected,actual=query(native_count_body))
        native_count_wire=query('SELECT cspark_compile('+literal(native_count_body)+')')[0][0]
        assert_composition(native_count_wire)
        # Query version identifies the owned compatibility signature;
        # actual graph features decide existing Task capabilities.
        assert ' native_fragment\n' in distributed_explain(native_count_body),native_count_body
    _,native_count_arity_error,_,_=client.query('SELECT count('+native_count_many+',user_id)'+native_count_from)
    assert native_count_arity_error and native_count_arity_error[0]['C']=='54023',native_count_arity_error
    native_count_parameter='SELECT user_id,count(user_id,amount,$1::BOOLEAN) FILTER (WHERE amount>$2) AS n,regr_count(amount::DOUBLE PRECISION,user_id::DOUBLE PRECISION) FILTER (WHERE $1) AS r'+native_count_from+' GROUP BY user_id'
    native_count_parameter_oracle='SELECT user_id,count(*) FILTER (WHERE '+native_count_valid+' AND $1::BOOLEAN IS NOT NULL AND amount>$2) AS n,count(*) FILTER (WHERE $1 AND '+native_count_valid+') AS r'+native_count_from+' GROUP BY user_id'
    for native_count_cache in ['force_generic_plan','force_custom_plan']:
        native_count_name='native_count_'+native_count_cache
        query('SET plan_cache_mode='+native_count_cache+'; PREPARE '+native_count_name+'(boolean,bigint) AS '+native_count_parameter)
        for native_count_flag,native_count_limit in [(True,0),(False,10),(None,0),(True,None)]:
            native_count_args=('NULL' if native_count_flag is None else 'TRUE' if native_count_flag else 'FALSE')+','+('NULL' if native_count_limit is None else str(native_count_limit))
            native_advanced_check(native_count_parameter_oracle,[native_count_flag,native_count_limit],query('EXECUTE '+native_count_name+'('+native_count_args+')'))
        query('SET plan_cache_mode=auto')
    native_count_statement=b'native_count_describe'
    native_count_sql='SELECT count(user_id,amount) AS n,regr_count(amount::DOUBLE PRECISION,user_id::DOUBLE PRECISION) AS r'+native_count_from
    client.socket.sendall(packet(b'P',native_count_statement+b'\0'+native_count_sql.encode()+b'\0'+struct.pack('!H',0))+packet(b'D',b'S'+native_count_statement+b'\0')+packet(b'S'))
    _,native_count_errors,native_count_desc,_=client.read_until(b'Z')
    assert not native_count_errors and native_count_desc,native_count_errors
    native_count_oids=[];native_count_at=2
    for _ in range(struct.unpack_from('!H',native_count_desc)[0]):
        native_count_at=native_count_desc.index(b'\0',native_count_at)+1
        native_count_oids.append(struct.unpack_from('!I',native_count_desc,native_count_at+6)[0]);native_count_at+=18
    assert native_count_oids==[20,20],native_count_oids
    native_count_portal=b'native_count_portal'
    client.socket.sendall(packet(b'B',native_count_portal+b'\0'+native_count_statement+b'\0'+struct.pack('!HHH',0,0,0))+packet(b'D',b'P'+native_count_portal+b'\0')+packet(b'E',native_count_portal+b'\0'+struct.pack('!I',0))+packet(b'S'))
    native_count_rows,native_count_errors,native_count_portal_desc,_=client.read_until(b'Z')
    assert not native_count_errors and native_count_portal_desc==native_count_desc,(native_count_errors,native_count_portal_desc)
    native_advanced_check('SELECT count(*) FILTER (WHERE '+native_count_valid+') AS n,count(*) FILTER (WHERE '+native_count_valid+') AS r'+native_count_from,actual=native_count_rows)
    client.socket.sendall(packet(b'C',b'P'+native_count_portal+b'\0')+packet(b'S'));client.read_until(b'Z')
    for native_count_kind,native_count_signature,native_count_acl in [('multi','count("any",VARIADIC "any")','SELECT count(user_id,amount)'+native_count_from),('regr','regr_count(double precision,double precision)','SELECT regr_count(amount::DOUBLE PRECISION,user_id::DOUBLE PRECISION)'+native_count_from)]:
        native_count_acl_name='native_count_acl_'+native_count_kind
        query('GRANT SELECT ON business.native_values TO native_window_reader; SET ROLE native_window_reader; PREPARE '+native_count_acl_name+' AS '+native_count_acl)
        assert query('EXECUTE '+native_count_acl_name)
        query('RESET ROLE; REVOKE EXECUTE ON FUNCTION pg_catalog.'+native_count_signature+' FROM PUBLIC; SET ROLE native_window_reader')
        _,native_count_permission,_,_=client.query('EXECUTE '+native_count_acl_name)
        assert native_count_permission and native_count_permission[0]['C']=='42501',native_count_permission
        query('RESET ROLE; GRANT EXECUTE ON FUNCTION pg_catalog.'+native_count_signature+' TO PUBLIC; REVOKE SELECT ON business.native_values FROM native_window_reader')
    print('PASS native multi-COUNT 2..100 and REGR_COUNT BIGINT mapping: NULL tuples, DISTINCT/FILTER, window frames, consumers, parameters, Describe and original ACL; no billion-row capacity claim',flush=True)
    single_overflow='SELECT CAST(sum(o.amount) AS SMALLINT) FROM business.orders o'
    single_before=native_stats()
    _,errors,_,_=client.query(single_overflow)
    assert errors and native_stats()['portal_starts']==single_before['portal_starts']+1,errors
    assert query('SELECT count(*) FROM business.orders')==[['1000']]

    aggregate_from=' FROM business.orders l JOIN business.orders r ON l.user_id=r.user_id'
    aggregate_cases=[
        'SELECT count(*),count(l.amount),min(l.amount),max(r.amount),CAST(sum(l.amount) AS NUMERIC(38,0)),CAST(avg(l.amount) AS DOUBLE PRECISION)'+aggregate_from,
        'SELECT l.amount,count(*),count(r.amount),CAST(sum(r.amount) AS NUMERIC(38,0)),CAST(avg(r.amount) AS NUMERIC(18,2))'+aggregate_from+' GROUP BY l.amount HAVING count(*)>0',
        'SELECT l.amount,r.amount,count(*)'+aggregate_from+' GROUP BY l.amount,r.amount HAVING count(*)>=1',
        'SELECT count(*)'+aggregate_from+' GROUP BY l.amount',
        'SELECT CASE WHEN l.user_id<500 THEN NULL::BIGINT ELSE 1::BIGINT END AS g,count(*),CAST(sum(r.amount) AS NUMERIC(38,0))'+aggregate_from+' GROUP BY CASE WHEN l.user_id<500 THEN NULL::BIGINT ELSE 1::BIGINT END HAVING count(*)>1',
        'SELECT CASE WHEN l.user_id<500 THEN 0::BIGINT ELSE 1::BIGINT END AS g,l.amount IS NULL AS missing,count(*)'+aggregate_from+' GROUP BY CASE WHEN l.user_id<500 THEN 0::BIGINT ELSE 1::BIGINT END,l.amount IS NULL HAVING count(*)>10',
        'SELECT l.amount,count(*)'+aggregate_from+' GROUP BY l.amount HAVING count(*)>10000',

        'SELECT count(*),count(l.amount),CAST(sum(l.amount) AS NUMERIC(38,0)),min(l.amount),max(l.amount),CAST(avg(l.amount) AS DOUBLE PRECISION)'+aggregate_from+' WHERE false',
        'SELECT l.amount,count(*)'+aggregate_from+' WHERE false GROUP BY l.amount',
        'SELECT count(*)'+aggregate_from+' HAVING count(*)>10000',
        'SELECT count(*),count(l.amount),min(l.amount),max(l.amount),CAST(sum(l.amount) AS NUMERIC(38,0)),CAST(avg(l.amount) AS DOUBLE PRECISION)'+aggregate_from+' WHERE l.amount IS NULL',
        'SELECT count(*)'+aggregate_from,
        'SELECT l.amount,count(*)'+aggregate_from+' GROUP BY l.amount HAVING min(l.user_id)<20',
    ]
    for aggregate_sql in aggregate_cases:
        assert Counter(map(tuple,query(aggregate_sql)))==native_expected(aggregate_sql),aggregate_sql
    reuse_sql='SELECT l.user_id,count(*)'+aggregate_from+' GROUP BY l.user_id HAVING count(*)>0'
    reused=distributed_explain(reuse_sql,join_strategy='shuffle')
    assert reused.count(' native_fragment\n')==3 and 'no second Exchange' in reused and 'required_task_protocol 10' in reused,reused
    for body,strategy in [(aggregate_cases[1],'Hash Exchange / final state merge'),(aggregate_cases[0],'Gather / final state merge')]:
        physical=distributed_explain(body,join_strategy='shuffle')
        assert physical.count(' native_fragment\n')==4 and strategy in physical and 'required_task_protocol 9' in physical,physical
    source_free=distributed_explain(aggregate_cases[7])
    assert source_free.count(' native_fragment\n')==1 and 'native source-free plan / complete result' in source_free,source_free
    aggregate_wire=query('SELECT cspark_compile('+literal(aggregate_cases[0])+')')[0][0]
    aggregate_shape=assert_composition(aggregate_wire)
    assert any(line.startswith('block ') and line.split()[5]=='1' for line in aggregate_shape) and any(line.startswith('aggregates ') and int(line.split()[1])>0 for line in aggregate_shape),aggregate_shape
    for extended_join_aggregate in ['SELECT count(DISTINCT l.amount)'+aggregate_from,
                                     'SELECT count(*) FILTER (WHERE l.amount>0)'+aggregate_from]:
        assert Counter(map(tuple,query(extended_join_aggregate)))==native_expected(extended_join_aggregate),extended_join_aggregate
    native_grouping_join='SELECT l.amount,count(*)'+aggregate_from+' GROUP BY ROLLUP(l.amount)'
    assert Counter(map(tuple,query(native_grouping_join)))==native_expected(native_grouping_join),native_grouping_join
    native_plain_sum='SELECT sum(l.amount)'+aggregate_from
    sum_rows,sum_errors,sum_desc,_=client.query(native_plain_sum)
    assert not sum_errors and Counter(map(tuple,sum_rows))==native_expected(native_plain_sum),(sum_rows,sum_errors)
    at=sum_desc.index(b'\0',2)+1
    assert struct.unpack_from('!I',sum_desc,at+6)[0]==1700 and struct.unpack_from('!i',sum_desc,at+12)[0]==(38<<16)+4,sum_desc
    query('PREPARE native_aggregate_parameter(bigint) AS SELECT count(*),CAST(sum(l.amount) AS NUMERIC(38,0))'+aggregate_from+' WHERE l.amount>$1 HAVING count(*)>$1')
    for value in [0,998,None,2]:
        sql_value='NULL' if value is None else str(value)
        expected_aggregate=native_expected('SELECT count(*),CAST(sum(l.amount) AS NUMERIC(38,0))'+aggregate_from+' WHERE l.amount>$1 HAVING count(*)>$1',[value])
        assert Counter(map(tuple,query('EXECUTE native_aggregate_parameter('+sql_value+')')))==expected_aggregate
    grouped_parameter='SELECT CASE WHEN l.user_id<$1 THEN NULL::BIGINT ELSE 1::BIGINT END AS g,count(*)'+aggregate_from+' GROUP BY CASE WHEN l.user_id<$1 THEN NULL::BIGINT ELSE 1::BIGINT END'
    query('SET plan_cache_mode=force_generic_plan; PREPARE native_group_parameter(bigint) AS '+grouped_parameter)
    for value in [None,500,0,1000]:
        argument='NULL' if value is None else str(value)
        assert Counter(map(tuple,query('EXECUTE native_group_parameter('+argument+')')))==native_expected(grouped_parameter,[value])
    assert Counter(map(tuple,query('EXECUTE native_group_parameter(500)')))==native_expected(grouped_parameter,[500])
    query('SET plan_cache_mode=auto')
    overflow_sql='SELECT CAST(sum(l.amount) AS SMALLINT)'+aggregate_from
    overflow_before=native_stats()
    _,overflow_errors,_,_=client.query(overflow_sql);assert overflow_errors,overflow_sql
    assert native_stats()['portal_starts']==overflow_before['portal_starts']+1
    assert query('SELECT count(*)'+aggregate_from)==[['1000']]
    for relation in ['native_values','native_empty']:
        extra='SELECT r.amount,count(*),count(l.amount),CAST(sum(l.amount) AS NUMERIC(38,0)),CAST(avg(l.amount) AS NUMERIC(18,2)) FROM business.orders l JOIN business.'+relation+' r ON l.user_id=r.user_id GROUP BY r.amount'
        expected_rows=db.execute(extra.replace('business.orders',"read_parquet("+literal(file)+")").replace('business.'+relation,"read_parquet("+literal(native_files[relation])+")")).fetchall()
        assert Counter(map(tuple,query(extra)))==Counter(tuple(None if value is None else str(value) for value in row) for row in expected_rows),extra
    print('PASS native grouped Hash Exchange and global Gather: groups, HAVING, NULL, empty and parameter rebinding',flush=True)
