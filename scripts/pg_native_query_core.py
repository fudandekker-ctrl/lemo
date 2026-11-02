"""Native PG core scenarios, independent of other scenario sessions."""
from collections import Counter
from decimal import Decimal
import struct
import time
from test_pg_custom_scan import packet

def run_core(*, assert_composition, client, db, distributed_explain, expected, explain_native, failed, file, literal, native_expected, native_files, native_ordered_expected, numeric_bag, query, root, sql):
    rows,errors,desc,_=client.query(sql)
    assert not errors and Counter(map(tuple,rows))==Counter(map(tuple,expected)),(errors,rows[:4])
    assert desc and struct.unpack('!H',desc[:2])[0]==2 and b'Key\0' in desc and b'value\0' in desc,desc
    wire=query("SELECT cspark_compile("+literal(sql)+")")[0][0]
    join_shape=assert_composition(wire)
    assert 'blocks 1 1' in join_shape and 'inputs 2' in join_shape and 'joins 3 3' in join_shape and 'projections 2' in join_shape,join_shape
    join_explain=distributed_explain(sql)
    assert join_explain.count(' native_fragment\n')==3 and 'native two-sided Hash Exchange' in join_explain,join_explain
    assert 'required_task_protocol 7' in join_explain,join_explain
    assert distributed_explain(sql,True)==join_explain
    textual='\n'.join(row[0] for row in query('EXPLAIN '+sql))
    assert 'Planning Path: native' in textual and 'Distributed Plan:' in textual and 'stage 3 native_fragment' in textual,textual
    cli_wire=root/'native-explain.bound';cli_wire.write_text(wire)
    cli_plan=explain_native(['--native-query',cli_wire,'--table','orders='+str(file),'--partitions','5'])
    assert 'stage 3 native_fragment' in cli_plan and 'native two-sided Hash Exchange' in cli_plan,cli_plan
    for relation in ['native_values','native_empty']:
        extra='SELECT l.user_id,r.amount FROM business.orders l JOIN business.'+relation+' r ON l.user_id=r.user_id WHERE l.amount>=0 OR l.amount IS NULL'
        native_rows=query(extra)
        expected_rows=db.execute(extra.replace('business.orders',"read_parquet("+literal(file)+")").replace('business.'+relation,"read_parquet("+literal(native_files[relation])+")")).fetchall()
        assert Counter(map(tuple,native_rows))==Counter(tuple(None if value is None else str(value) for value in row) for row in expected_rows),(extra,native_rows)
    duplicate='SELECT l.user_id AS same,r.user_id AS same FROM business.orders l JOIN business.orders r ON l.user_id=r.user_id WHERE l.user_id=1'
    duplicate_rows,errors,description,_=client.query(duplicate)
    assert not errors and duplicate_rows==[['1','1']] and description.count(b'same\0')==2,(errors,description)
    query('PREPARE native_cached AS '+sql)
    assert Counter(map(tuple,query('EXECUTE native_cached')))==Counter(map(tuple,expected))
    assert Counter(map(tuple,query('EXECUTE native_cached')))==Counter(map(tuple,expected))
    assert distributed_explain('EXECUTE native_cached')==join_explain
    # CROSS is now admitted. Exercise this former negative through
    # read-only planning; execution/bag semantics belong to native-relations.
    cross_plan=distributed_explain('SELECT l.user_id FROM business.orders l CROSS JOIN business.orders r')
    assert 'complete Gather' in cross_plan,cross_plan
    range_join='SELECT l.user_id FROM business.orders l JOIN business.orders r ON l.user_id<r.user_id'
    range_join_plan=distributed_explain(range_join)
    assert 'scope 0' in range_join_plan and 'complete Gather' in range_join_plan,range_join_plan
    query('PREPARE native_parameter(bigint) AS SELECT l.user_id FROM business.orders l JOIN business.orders r ON l.user_id=r.user_id WHERE l.amount>$1')
    assert query('EXECUTE native_parameter(998)')==[['999']]
    assert query('EXECUTE native_parameter(NULL)')==[]
    assert Counter(map(tuple,query('EXECUTE native_parameter(997)')))==Counter([('998',),('999',)])
    single_scan='SELECT o.user_id AS "Key",COALESCE(o.amount,99::BIGINT) AS amount FROM business.orders o WHERE o.user_id<20'
    single_group='SELECT o.user_id,count(*),count(o.amount),CAST(sum(o.amount) AS NUMERIC(38,0)),CAST(avg(o.amount) AS DOUBLE PRECISION) FROM business.native_values o GROUP BY o.user_id HAVING count(*)>0'
    single_global='SELECT count(*),count(o.amount),CAST(sum(o.amount) AS NUMERIC(38,0)),min(o.amount),max(o.amount),CAST(avg(o.amount) AS DOUBLE PRECISION) FROM business.native_values o'
    single_cases=[single_scan,single_group,single_global,
        'SELECT o.user_id FROM business.native_values o GROUP BY o.user_id',
        'SELECT count(*) FROM business.native_values o GROUP BY o.user_id',
        'SELECT CASE WHEN o.user_id>0 THEN 1::BIGINT ELSE 0::BIGINT END AS g,count(*) FROM business.native_values o GROUP BY CASE WHEN o.user_id>0 THEN 1::BIGINT ELSE 0::BIGINT END HAVING count(*)>1',
        'SELECT count(*),count(o.amount),CAST(sum(o.amount) AS NUMERIC(38,0)),CAST(avg(o.amount) AS DOUBLE PRECISION) FROM business.native_empty o',
        'SELECT o.user_id,count(*) FROM business.native_empty o GROUP BY o.user_id',
        'SELECT o.user_id,o.amount FROM business.native_empty o',
        'SELECT count(*) FROM business.orders o WHERE false',
        'SELECT o.user_id,count(*) FROM business.orders o WHERE false GROUP BY o.user_id',
        'SELECT 7::BIGINT FROM business.native_values',
        'SELECT count(*) FROM business.orders o HAVING count(*)>10000']
    # PG float output may render 30.0 as 30. Compare numeric values for
    # these all-numeric cases while retaining NULL and bag multiplicity.
    for body in single_cases:
        actual_rows=query(body);expected_rows=native_expected(body)
        assert numeric_bag(actual_rows)==numeric_bag(expected_rows.elements()),(body,actual_rows,expected_rows)
    single_wire=query('SELECT cspark_compile('+literal(single_scan)+')')[0][0]
    single_shape=assert_composition(single_wire)
    assert 'blocks 1 1' in single_shape and 'inputs 1' in single_shape and 'joins 1 1' in single_shape,single_shape
    for body,stages,strategy in [(single_scan,1,'single-source'),(single_group,2,'Hash Exchange / final state merge'),(single_global,2,'Gather / final state merge')]:
        physical=distributed_explain(body)
        assert physical.count(' native_fragment\n')==stages and strategy in physical,(body,physical)
    cli_wire.write_text(single_wire)
    single_cli=explain_native(['--native-query',cli_wire,'--table','orders='+str(file),'--partitions','5'])
    assert single_cli.count(' native_fragment\n')==1 and 'single-source' in single_cli,single_cli
    query('SET plan_cache_mode=force_generic_plan; PREPARE native_single(bigint) AS SELECT o.user_id FROM business.orders o WHERE o.amount>$1')
    assert query('EXECUTE native_single(998)')==[['999']]
    assert query('EXECUTE native_single(NULL)')==[]
    single_cached_explain=distributed_explain('EXECUTE native_single(998)')
    assert query('EXECUTE native_single(998)')==[['999']]
    assert distributed_explain('EXECUTE native_single(998)')==single_cached_explain
    query('SET plan_cache_mode=auto')
    native_distinct_count='SELECT count(DISTINCT user_id) FROM business.orders'
    assert Counter(map(tuple,query(native_distinct_count)))==native_expected(native_distinct_count)
    assert_composition(query('SELECT cspark_compile('+literal(native_distinct_count)+')')[0][0])
    native_distinct_physical=distributed_explain(native_distinct_count)
    assert 'scope 3' in native_distinct_physical and 'kind 2 exchange' in native_distinct_physical,(native_distinct_count,native_distinct_physical)
    order_cases=[
        'SELECT o.user_id,o.amount FROM business.native_values o ORDER BY o.user_id ASC NULLS LAST,o.amount DESC NULLS FIRST',
        'SELECT o.amount FROM business.native_values o ORDER BY o.user_id DESC NULLS FIRST,o.amount ASC NULLS LAST LIMIT 4 OFFSET 1',
        'SELECT o.user_id,o.amount FROM business.orders o ORDER BY o.user_id DESC LIMIT 7 OFFSET 3',
        sql+' ORDER BY 1 DESC LIMIT 5 OFFSET 2',
        'SELECT o.user_id,count(*) AS n FROM business.native_values o GROUP BY o.user_id ORDER BY n DESC,o.user_id NULLS LAST LIMIT 3 OFFSET 1',
        'SELECT count(*) FROM business.native_values o GROUP BY o.user_id ORDER BY o.user_id NULLS FIRST LIMIT 4',
        'SELECT o.user_id FROM business.native_values o ORDER BY o.user_id NULLS LAST LIMIT 0',
        'SELECT o.user_id FROM business.native_values o ORDER BY o.user_id NULLS LAST LIMIT 3 OFFSET 10000',
        'SELECT o.user_id FROM business.native_empty o ORDER BY o.user_id LIMIT 3',
        'SELECT o.user_id FROM business.native_values o ORDER BY o.user_id NULLS LAST LIMIT NULL OFFSET NULL']
    for body in order_cases:
        actual=query(body)
        assert [tuple(None if value is None else Decimal(value) for value in row) for row in actual]==native_ordered_expected(body),(body,actual)
    assert len(query('SELECT user_id FROM business.native_values LIMIT 3 OFFSET 2'))==3
    assert len(query('SELECT user_id FROM business.native_values OFFSET 4'))==2
    order_wire=query('SELECT cspark_compile('+literal(order_cases[2])+')')[0][0]
    order_shape=assert_composition(order_wire)
    assert any(line.startswith('orders ') and int(line.split()[1])>0 for line in order_shape) and any(line.startswith('slice 1 ') for line in order_shape),order_shape
    order_explain=distributed_explain(order_cases[2])
    assert 'Gather' in order_explain and order_explain.count(' native_fragment\n')==2,order_explain
    local_topn_explain=distributed_explain(sql+' ORDER BY 1 DESC LIMIT 5 OFFSET 2')
    assert 'partition-local Top-N candidates 7' in local_topn_explain and 'required_task_protocol 11' in local_topn_explain,local_topn_explain
    grouped_topn_explain=distributed_explain(order_cases[4])
    assert 'partition-local Top-N candidates 4' in grouped_topn_explain and 'required_task_protocol 11' in grouped_topn_explain,grouped_topn_explain

    cli_wire.write_text(order_wire)
    order_cli=explain_native(['--native-query',cli_wire,'--table','orders='+str(file),'--partitions','5'])
    assert order_cli.count(' native_fragment\n')==2 and 'Gather' in order_cli,order_cli
    parameter_order='SELECT o.user_id FROM business.orders o ORDER BY o.user_id DESC LIMIT $1 OFFSET $2'
    query('SET plan_cache_mode=force_generic_plan; PREPARE native_order(bigint,bigint) AS '+parameter_order)
    for limit,offset in [(3,2),(0,0),(None,998),(2,None),(3,10000)]:
        args_text=','.join('NULL' if value is None else str(value) for value in [limit,offset])
        actual=query('EXECUTE native_order('+args_text+')')
        assert [tuple(Decimal(value) for value in row) for row in actual]==native_ordered_expected(parameter_order,[limit,offset]),(limit,offset,actual)
    query('PREPARE native_order_constant(bigint) AS SELECT user_id FROM business.orders ORDER BY $1,user_id DESC LIMIT 2')
    for argument in ['0','1','NULL']:
        assert query('EXECUTE native_order_constant('+argument+')')==[['999'],['998']]
    failed('EXECUTE native_order(-1,0)','2201W')
    failed('EXECUTE native_order(1,-1)','2201X')
    assert query('EXECUTE native_order(2,1)')==[['998'],['997']]
    assert 'Gather' in distributed_explain('EXECUTE native_order(2,1)')
    query('SET plan_cache_mode=auto')
    assert query('SELECT user_id FROM business.orders ORDER BY user_id FETCH FIRST 1 ROW WITH TIES')==[['0']]
    query('CREATE ROLE cspark_reader LOGIN; GRANT USAGE ON SCHEMA business TO cspark_reader; GRANT SELECT ON business.orders TO cspark_reader')
    query('SET ROLE cspark_reader; PREPARE native_acl AS '+sql)
    assert query('EXECUTE native_acl')
    query('RESET ROLE; REVOKE SELECT ON business.orders FROM cspark_reader; SET ROLE cspark_reader')
    failed('EXECUTE native_acl','42501')
    failed('EXPLAIN EXECUTE native_acl','42501')
    failed('EXECUTE native_single(998)','42501')
    failed('EXPLAIN EXECUTE native_single(998)','42501')
    query('RESET ROLE; GRANT SELECT ON business.orders TO cspark_reader; SET ROLE cspark_reader')
    assert query('EXECUTE native_acl')
    query('RESET ROLE; REVOKE EXECUTE ON FUNCTION pg_catalog.int8eq(bigint,bigint) FROM PUBLIC; SET ROLE cspark_reader')
    failed('EXECUTE native_acl','42501')
    query('RESET ROLE; GRANT EXECUTE ON FUNCTION pg_catalog.int8eq(bigint,bigint) TO PUBLIC')
    query('BEGIN READ ONLY')
    parse=b'native_stmt\0'+sql.encode()+b'\0'+struct.pack('!H',0)
    bind=b'native_portal\0native_stmt\0'+struct.pack('!HHH',0,0,0)
    execute=lambda n:packet(b'E',b'native_portal\0'+struct.pack('!I',n))
    client.socket.sendall(packet(b'P',parse)+packet(b'B',bind)+packet(b'D',b'Pnative_portal\0')+execute(2)+packet(b'H'))
    first,errors,_,terminal=client.read_until(b's');assert not errors and terminal==b's' and len(first)==2,(errors,terminal)
    client.socket.sendall(execute(0)+packet(b'H'));rest,errors,_,terminal=client.read_until(b's');assert not errors and terminal==b'C',(errors,terminal)
    client.socket.sendall(packet(b'S'));client.read_until(b'Z');query('ROLLBACK')
    assert Counter(map(tuple,first+rest))==Counter(map(tuple,expected))
    hot='SELECT l.amount,r.amount FROM business.native_hot l JOIN business.native_hot r ON l.user_id=r.user_id'
    hot_physical=distributed_explain(hot)
    assert hot_physical.count(' native_fragment')==3 and 'format 17 scope 8' in hot_physical and 'required_task_protocol 26' in hot_physical,hot_physical
    native_hot_stage=int(hot_physical.split('\nresult_stage ',1)[1].splitlines()[0])
    # The fixed small build selects Broadcast. Its one complete probe
    # partition is task zero, independent of the old hash(1) bucket.
    native_hot_bucket=0
    native_dispatch_offsets={path:path.stat().st_size for path in (root/'master').rglob('scheduling.log')}
    client.socket.sendall(packet(b'Q',hot.encode()+b'\0'))
    deadline=time.monotonic()+10
    while time.monotonic()<deadline:
        fresh=''.join(path.read_text()[native_dispatch_offsets.get(path,0):] for path in (root/'master').rglob('scheduling.log'))
        if '-stage-'+str(native_hot_stage)+'-task-'+str(native_hot_bucket)+'-' in fresh:break
        time.sleep(.005)
    else:raise AssertionError('native Join consumer was not dispatched before cancellation')
    client.cancel();_,errors,_,_=client.read_until(b'Z')
    assert errors and errors[0]['C']=='57014',errors
    assert query('SELECT 42')==[['42']]
    assert Counter(map(tuple,query(sql)))==Counter(map(tuple,expected))
    stats=dict(item.split('=') for item in query('SELECT cspark_execution_stats()')[0][0].split())
    assert stats['executor_entries']=='0' and stats['custom_scan_plans']=='0',stats
    assert query('SELECT 1')==[['1']]
    assert query('SELECT COUNT(*) FROM business.orders')==[['1000']]
    print('PASS native PG core query/Explain, single-source/order, ACL/cache/Portal and cancellation',flush=True)
