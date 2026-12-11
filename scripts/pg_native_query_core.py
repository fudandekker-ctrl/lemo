"""Native PG core scenarios, independent of other scenario sessions."""
from collections import Counter
import struct
from pg_native_query_checks import assert_native_explain
from test_pg_custom_scan import Client, packet

def check_bind_function_revocation(admin, root):
    """Compare PG-local and business Portals across a committed ACL change."""
    import json
    evidence = []
    for mode in ('force_generic_plan', 'force_custom_plan'):
        for business in (False, True):
            reader = Client(admin.path)
            def execute(sql):
                rows, errors, _, _ = reader.query(sql)
                assert not errors, (sql, errors)
                return rows
            def administer(sql):
                rows, errors, _, _ = admin.query(sql)
                assert not errors, (sql, errors)
                return rows
            def last_query():
                return execute("SELECT current_setting('lemo.session_last_query_id')")[0][0]
            try:
                execute('SET ROLE lemo_reader; SET plan_cache_mode='+mode+'; BEGIN READ ONLY')
                body = ('SELECT user_id FROM business.orders WHERE user_id=$1::BIGINT'
                        if business else
                        'SELECT (oid::BIGINT+$1::BIGINT)=(oid::BIGINT+$1::BIGINT) FROM pg_catalog.pg_class LIMIT 1')
                before = last_query()
                statement, portal = b'acl_statement', b'acl_bound'
                bind_values=struct.pack('!HHI',0,1,1)+b'1'+struct.pack('!H',0)
                reader.socket.sendall(packet(b'P',statement+b'\0'+body.encode()+b'\0'+struct.pack('!HI',1,20))+
                    packet(b'B',portal+b'\0'+statement+b'\0'+bind_values)+
                    packet(b'D',b'P'+portal+b'\0')+packet(b'S'))
                rows, errors, description, _ = reader.read_until(b'Z')
                assert not errors and not rows and description, (mode,business,errors,rows,description)
                assert last_query() == before, 'Bind submitted business execution'
                cache=execute("SELECT generic_plans,custom_plans FROM pg_prepared_statements WHERE name='acl_statement'")[0]
                assert cache==(['1','0'] if mode=='force_generic_plan' else ['0','1']), (mode,cache)
                # A separate connection commits REVOKE after Bind/Describe has
                # returned, before the first Execute of this named Portal.
                administer('REVOKE EXECUTE ON FUNCTION pg_catalog.int8eq(bigint,bigint) FROM PUBLIC')
                reader.socket.sendall(packet(b'E',portal+b'\0'+struct.pack('!I',0))+packet(b'S'))
                rows, errors, _, _ = reader.read_until(b'Z')
                assert not errors and rows == ([['1']] if business else [['t']]), (mode,business,rows,errors)
                after = last_query()
                if business:
                    assert after and after != before, (mode,business,before,after)
                else:
                    assert after == before, (mode,business,before,after)
                # End the already-started Portal transaction before checking
                # a fresh Bind against the committed ACL in a new transaction.
                execute('COMMIT; BEGIN READ ONLY')
                reader.socket.sendall(packet(b'B',b'acl_new\0'+statement+b'\0'+bind_values)+packet(b'S'))
                denied_rows, denied, _, _ = reader.read_until(b'Z')
                assert not denied_rows and len(denied)==1 and denied[0]['C']=='42501', (mode,business,denied_rows,denied)
                execute('ROLLBACK')
                assert last_query() == after, 'denied Bind submitted a new business query'
                evidence.append({'cache_mode':mode,'business':business,'bound_rows':rows,
                                 'new_bind_error':denied[0]['C'],'submitted':after!=before,
                                 'cache_counters':cache})
            finally:
                # Failed protocol assertions can leave the reader transaction
                # open/aborted; release its Portal before restoring global ACL.
                try:
                    reader.query('ROLLBACK')
                finally:
                    try:
                        reader.close()
                    finally:
                        administer('GRANT EXECUTE ON FUNCTION pg_catalog.int8eq(bigint,bigint) TO PUBLIC')
    (root/'bind-function-revocation.json').write_text(json.dumps(evidence,indent=2)+'\n')
    print('PASS Bind function revocation: PG-local/native and generic/custom Portal boundaries',flush=True)


def run_core(*, assert_composition, client, db, distributed_explain, expected, explain_native, failed, file, literal, native_expected, native_files, numeric_bag, query, root, sql):
    rows,errors,desc,_=client.query(sql)
    assert not errors and Counter(map(tuple,rows))==Counter(map(tuple,expected)),(errors,rows[:4])
    assert desc and struct.unpack('!H',desc[:2])[0]==2 and b'Key\0' in desc and b'value\0' in desc,desc
    wire=query("SELECT lemo_compile("+literal(sql)+")")[0][0]
    join_shape=assert_composition(wire)
    assert 'blocks 1 1' in join_shape and 'inputs 2' in join_shape and 'joins 3 3' in join_shape and 'projections 2' in join_shape,join_shape
    join_explain=distributed_explain(sql)
    assert distributed_explain(sql,True)==join_explain
    textual='\n'.join(row[0] for row in query('EXPLAIN '+sql))
    assert 'Planning Path: native' in textual and 'Distributed Plan:' in textual,textual
    cli_wire=root/'native-explain.bound';cli_wire.write_text(wire)
    cli_plan=explain_native(['--native-query',cli_wire,'--shared-table','orders='+str(file),'--partitions','5'])
    assert_native_explain(cli_plan)
    for relation in ['native_values','native_empty']:
        extra='SELECT l.user_id,r.amount FROM business.orders l JOIN business.'+relation+' r ON l.user_id=r.user_id WHERE l.amount>=0 OR l.amount IS NULL'
        native_rows=query(extra)
        expected_rows=db.execute(extra.replace('business.orders',"read_parquet("+literal(file)+")").replace('business.'+relation,"read_parquet("+literal(native_files[relation])+")")).fetchall()
        assert Counter(map(tuple,native_rows))==Counter(tuple(None if value is None else str(value) for value in row) for row in expected_rows),(extra,native_rows)
    for projection, expected_names, expected_row in (
        ('l.user_id AS same,r.user_id AS same', ['same', 'same'], ['1', '1']),
        ('l.user_id AS "Key",r.amount AS "a""b"', ['Key', 'a"b'], ['1', '1']),
        ('l.user_id AS "编号",r.amount AS "值"', ['编号', '值'], ['1', '1']),
        ('l.user_id AS same,r.amount+1 AS same', ['same', 'same'], ['1', '2']),
    ):
        label_sql = (f'SELECT {projection} FROM business.orders l JOIN business.orders r '
                     'ON l.user_id=r.user_id WHERE l.user_id=1')
        label_rows, errors, description, _ = client.query(label_sql)
        assert not errors and label_rows == [expected_row] and description, (label_sql, label_rows, errors)
        label_count = struct.unpack_from('!H', description)[0]
        names = []
        offset = 2
        for _ in range(label_count):
            end = description.index(b'\0', offset)
            names.append(description[offset:end].decode())
            offset = end + 19
        assert names == expected_names, (label_sql, names, expected_names)
    query('PREPARE native_cached AS '+sql)
    assert Counter(map(tuple,query('EXECUTE native_cached')))==Counter(map(tuple,expected))
    assert Counter(map(tuple,query('EXECUTE native_cached')))==Counter(map(tuple,expected))
    assert distributed_explain('EXECUTE native_cached')==join_explain
    # CROSS is now admitted. Exercise this former negative through
    # read-only planning; execution/bag semantics belong to native-relations.
    distributed_explain('SELECT l.user_id FROM business.orders l CROSS JOIN business.orders r')
    range_join='SELECT l.user_id FROM business.orders l JOIN business.orders r ON l.user_id<r.user_id'
    distributed_explain(range_join)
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
    single_wire=query('SELECT lemo_compile('+literal(single_scan)+')')[0][0]
    single_shape=assert_composition(single_wire)
    assert 'blocks 1 1' in single_shape and 'inputs 1' in single_shape and 'joins 1 1' in single_shape,single_shape
    for body in [single_scan,single_group,single_global]:
        distributed_explain(body)
    cli_wire.write_text(single_wire)
    single_cli=explain_native(['--native-query',cli_wire,'--shared-table','orders='+str(file),'--partitions','5'])
    assert_native_explain(single_cli)
    query('SET plan_cache_mode=force_generic_plan; PREPARE native_single(bigint) AS SELECT o.user_id FROM business.orders o WHERE o.amount>$1')
    assert query('EXECUTE native_single(998)')==[['999']]
    assert query('EXECUTE native_single(NULL)')==[]
    single_cached_explain=distributed_explain('EXECUTE native_single(998)')
    assert query('EXECUTE native_single(998)')==[['999']]
    assert distributed_explain('EXECUTE native_single(998)')==single_cached_explain
    query('SET plan_cache_mode=auto')
    native_distinct_count='SELECT count(DISTINCT user_id) FROM business.orders'
    assert Counter(map(tuple,query(native_distinct_count)))==native_expected(native_distinct_count)
    assert_composition(query('SELECT lemo_compile('+literal(native_distinct_count)+')')[0][0])
    distributed_explain(native_distinct_count)
    query('CREATE ROLE lemo_reader LOGIN; GRANT USAGE ON SCHEMA business TO lemo_reader; GRANT SELECT ON business.orders TO lemo_reader')
    query('SET ROLE lemo_reader; PREPARE native_acl AS '+sql)
    assert query('EXECUTE native_acl')
    query('RESET ROLE; REVOKE SELECT ON business.orders FROM lemo_reader; SET ROLE lemo_reader')
    failed('EXECUTE native_acl','42501')
    failed('EXPLAIN EXECUTE native_acl','42501')
    failed('EXECUTE native_single(998)','42501')
    failed('EXPLAIN EXECUTE native_single(998)','42501')
    query('RESET ROLE; GRANT SELECT ON business.orders TO lemo_reader; SET ROLE lemo_reader')
    assert query('EXECUTE native_acl')
    query('RESET ROLE; REVOKE EXECUTE ON FUNCTION pg_catalog.int8eq(bigint,bigint) FROM PUBLIC; SET ROLE lemo_reader')
    failed('EXECUTE native_acl','42501')
    query('RESET ROLE; GRANT EXECUTE ON FUNCTION pg_catalog.int8eq(bigint,bigint) TO PUBLIC')
    check_bind_function_revocation(client,root)
    print('PASS native PG core scenarios',flush=True)
