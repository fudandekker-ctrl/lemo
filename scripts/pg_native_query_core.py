"""Native PG core scenarios, independent of other scenario sessions."""
from collections import Counter
import struct
from pg_native_query_checks import assert_native_explain
from test_pg_custom_scan import Client, packet

def check_bind_function_revocation(admin, root, selected=None):
    """Compare PG-local and business Portals across a committed ACL change."""
    import json
    evidence = []
    for plan, mode in (('generic', 'force_generic_plan'), ('custom', 'force_custom_plan')):
        for scope, business in (('local', False), ('business', True)):
            if selected not in (None, f'bind_function_revocation_{plan}_{scope}'):
                continue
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


def run_core(*, assert_composition, client, db, distributed_explain, expected_join_rows, explain_native, failed, file, literal, native_expected, native_files, numeric_bag, query, root, sql, subcase=None):
    def check_native_query_result_and_plan():
        expected = expected_join_rows()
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
        cli_plan=explain_native(['--native-query',cli_wire,'--shared-table','orders='+str(file),'--query_partitions','5'])
        assert_native_explain(cli_plan)

    def check_scan_result_descriptions():
        for relation in ('native_values', 'native_empty'):
            if subcase not in (None, 'scan_result_descriptions', f'scan_result_{relation}'):
                continue
            extra='SELECT l.user_id,r.amount FROM business.orders l JOIN business.'+relation+' r ON l.user_id=r.user_id WHERE l.amount>=0 OR l.amount IS NULL'
            native_rows=query(extra)
            expected_rows=db.execute(extra.replace('business.orders',"read_parquet("+literal(file)+")").replace('business.'+relation,"read_parquet("+literal(native_files[relation])+")")).fetchall()
            assert Counter(map(tuple,native_rows))==Counter(tuple(None if value is None else str(value) for value in row) for row in expected_rows),(extra,native_rows)

    def check_duplicate_projection_labels():
        for case_id, projection, expected_names, expected_row in (
            ('projection_duplicate_identifiers', 'l.user_id AS same,r.user_id AS same', ['same', 'same'], ['1', '1']),
            ('projection_escaped_quote', 'l.user_id AS "Key",r.amount AS "a""b"', ['Key', 'a"b'], ['1', '1']),
            ('projection_unicode_labels', 'l.user_id AS "编号",r.amount AS "值"', ['编号', '值'], ['1', '1']),
            ('projection_duplicate_expression_labels', 'l.user_id AS same,r.amount+1 AS same', ['same', 'same'], ['1', '2']),
        ):
            if subcase not in (None, 'duplicate_projection_labels', case_id):
                continue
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

    def check_cached_join_plan():
        expected = expected_join_rows()
        join_explain=distributed_explain(sql)
        query('PREPARE native_cached AS '+sql)
        assert Counter(map(tuple,query('EXECUTE native_cached')))==Counter(map(tuple,expected))
        assert Counter(map(tuple,query('EXECUTE native_cached')))==Counter(map(tuple,expected))
        assert distributed_explain('EXECUTE native_cached')==join_explain

    def check_cross_and_range_join_plans():
        if subcase in (None, 'cross_and_range_join_plans', 'cross_join_plan'):
            distributed_explain('SELECT l.user_id FROM business.orders l CROSS JOIN business.orders r')
        if subcase in (None, 'cross_and_range_join_plans', 'range_join_plan'):
            range_join='SELECT l.user_id FROM business.orders l JOIN business.orders r ON l.user_id<r.user_id'
            distributed_explain(range_join)

    def check_prepared_join_parameter():
        query('PREPARE native_parameter(bigint) AS SELECT l.user_id FROM business.orders l JOIN business.orders r ON l.user_id=r.user_id WHERE l.amount>$1')
        if subcase in (None, 'prepared_join_parameter', 'prepared_join_one_row'):
            assert query('EXECUTE native_parameter(998)')==[['999']]
        if subcase in (None, 'prepared_join_parameter', 'prepared_join_null'):
            assert query('EXECUTE native_parameter(NULL)')==[]
        if subcase in (None, 'prepared_join_parameter', 'prepared_join_two_rows'):
            assert Counter(map(tuple,query('EXECUTE native_parameter(997)')))==Counter([('998',),('999',)])

    def check_single_input_composition_and_cli_plan():
        cli_wire=root/'native-explain.bound'
        single_scan='SELECT o.user_id AS "Key",COALESCE(o.amount,99::BIGINT) AS amount FROM business.orders o WHERE o.user_id<20'
        single_group='SELECT o.user_id,count(*),count(o.amount),CAST(sum(o.amount) AS NUMERIC(38,0)),CAST(avg(o.amount) AS DOUBLE PRECISION) FROM business.native_values o GROUP BY o.user_id HAVING count(*)>0'
        single_global='SELECT count(*),count(o.amount),CAST(sum(o.amount) AS NUMERIC(38,0)),min(o.amount),max(o.amount),CAST(avg(o.amount) AS DOUBLE PRECISION) FROM business.native_values o'
        single_cases = (
            ('single_input_scan', single_scan),
            ('single_input_grouped_aggregate', single_group),
            ('single_input_global_aggregate', single_global),
            ('single_input_group_key', 'SELECT o.user_id FROM business.native_values o GROUP BY o.user_id'),
            ('single_input_group_count', 'SELECT count(*) FROM business.native_values o GROUP BY o.user_id'),
            ('single_input_expression_group_having', 'SELECT CASE WHEN o.user_id>0 THEN 1::BIGINT ELSE 0::BIGINT END AS g,count(*) FROM business.native_values o GROUP BY CASE WHEN o.user_id>0 THEN 1::BIGINT ELSE 0::BIGINT END HAVING count(*)>1'),
            ('single_input_empty_global_aggregate', 'SELECT count(*),count(o.amount),CAST(sum(o.amount) AS NUMERIC(38,0)),CAST(avg(o.amount) AS DOUBLE PRECISION) FROM business.native_empty o'),
            ('single_input_empty_grouped_aggregate', 'SELECT o.user_id,count(*) FROM business.native_empty o GROUP BY o.user_id'),
            ('single_input_empty_projection', 'SELECT o.user_id,o.amount FROM business.native_empty o'),
            ('single_input_filtered_empty_count', 'SELECT count(*) FROM business.orders o WHERE false'),
            ('single_input_filtered_empty_group', 'SELECT o.user_id,count(*) FROM business.orders o WHERE false GROUP BY o.user_id'),
            ('single_input_constant_projection', 'SELECT 7::BIGINT FROM business.native_values'),
            ('single_input_having_removes_result', 'SELECT count(*) FROM business.orders o HAVING count(*)>10000'),
        )
        # PG float output may render 30.0 as 30. Compare numeric values for
        # these all-numeric cases while retaining NULL and bag multiplicity.
        for case_id, body in single_cases:
            if subcase not in (None, 'single_input_composition_and_cli_plan', case_id):
                continue
            actual_rows=query(body);expected_rows=native_expected(body)
            assert numeric_bag(actual_rows)==numeric_bag(expected_rows.elements()),(body,actual_rows,expected_rows)
            if subcase in ('single_input_scan', 'single_input_grouped_aggregate', 'single_input_global_aggregate'):
                distributed_explain(body)
        if subcase in (None, 'single_input_composition_and_cli_plan', 'single_input_composition_and_cli_plan_only'):
            single_wire=query('SELECT lemo_compile('+literal(single_scan)+')')[0][0]
            single_shape=assert_composition(single_wire)
            assert 'blocks 1 1' in single_shape and 'inputs 1' in single_shape and 'joins 1 1' in single_shape,single_shape
            for body in [single_scan,single_group,single_global]:
                distributed_explain(body)
            cli_wire.write_text(single_wire)
            single_cli=explain_native(['--native-query',cli_wire,'--shared-table','orders='+str(file),'--query_partitions','5'])
            assert_native_explain(single_cli)

    def check_prepared_single_input_plan():
        query('SET plan_cache_mode=force_generic_plan; PREPARE native_single(bigint) AS SELECT o.user_id FROM business.orders o WHERE o.amount>$1')
        if subcase in (None, 'prepared_single_input_plan', 'prepared_scan_one_row'):
            assert query('EXECUTE native_single(998)')==[['999']]
        if subcase in (None, 'prepared_single_input_plan', 'prepared_scan_null'):
            assert query('EXECUTE native_single(NULL)')==[]
        if subcase in (None, 'prepared_single_input_plan', 'prepared_scan_cached_plan'):
            single_cached_explain=distributed_explain('EXECUTE native_single(998)')
            assert query('EXECUTE native_single(998)')==[['999']]
            assert distributed_explain('EXECUTE native_single(998)')==single_cached_explain
        query('SET plan_cache_mode=auto')

    def check_distinct_count_exchange():
        native_distinct_count='SELECT count(DISTINCT user_id) FROM business.orders'
        assert Counter(map(tuple,query(native_distinct_count)))==native_expected(native_distinct_count)
        assert_composition(query('SELECT lemo_compile('+literal(native_distinct_count)+')')[0][0])
        distributed_explain(native_distinct_count)

    def check_read_and_function_permission_revocation():
        owned_role = owned_single = owned_acl = False
        try:
            if subcase is not None:
                query('SET plan_cache_mode=force_generic_plan')
                try:
                    query('PREPARE native_single(bigint) AS SELECT o.user_id FROM business.orders o WHERE o.amount>$1')
                    owned_single = True
                finally:
                    query('SET plan_cache_mode=auto')
            query('CREATE ROLE lemo_reader LOGIN')
            owned_role = True
            query('GRANT USAGE ON SCHEMA business TO lemo_reader; GRANT SELECT ON business.orders TO lemo_reader')
            query('SET ROLE lemo_reader; PREPARE native_acl AS '+sql)
            owned_acl = True
            assert query('EXECUTE native_acl')
            read_cases = (
                ('revoked_join_execute', 'EXECUTE native_acl'),
                ('revoked_join_explain', 'EXPLAIN EXECUTE native_acl'),
                ('revoked_scan_execute', 'EXECUTE native_single(998)'),
                ('revoked_scan_explain', 'EXPLAIN EXECUTE native_single(998)'),
            )
            if subcase in (None, 'read_and_function_permission_revocation', *(case for case, _ in read_cases)):
                query('RESET ROLE; REVOKE SELECT ON business.orders FROM lemo_reader; SET ROLE lemo_reader')
                try:
                    for case, statement in read_cases:
                        if subcase in (None, 'read_and_function_permission_revocation', case):
                            failed(statement, '42501')
                finally:
                    query('RESET ROLE; GRANT SELECT ON business.orders TO lemo_reader; SET ROLE lemo_reader')
                assert query('EXECUTE native_acl')
                for case, statement in read_cases:
                    if subcase in (None, 'read_and_function_permission_revocation', case):
                        assert query(statement)
            if subcase in (None, 'read_and_function_permission_revocation', 'revoked_function_execute'):
                query('RESET ROLE; REVOKE EXECUTE ON FUNCTION pg_catalog.int8eq(bigint,bigint) FROM PUBLIC; SET ROLE lemo_reader')
                try:
                    failed('EXECUTE native_acl', '42501')
                finally:
                    query('RESET ROLE; GRANT EXECUTE ON FUNCTION pg_catalog.int8eq(bigint,bigint) TO PUBLIC')
            else:
                query('RESET ROLE')
            query('SET ROLE lemo_reader')
            assert query('EXECUTE native_acl')
            query('RESET ROLE')
        finally:
            if subcase is not None:
                query('RESET ROLE')
                if owned_acl:
                    query('DEALLOCATE native_acl')
                if owned_single:
                    query('DEALLOCATE native_single')
                if owned_role:
                    query('DROP OWNED BY lemo_reader; DROP ROLE lemo_reader')

    def check_bind_time_function_revocation():
        owned_role = False
        try:
            if subcase is not None:
                query('CREATE ROLE lemo_reader LOGIN')
                owned_role = True
                query('GRANT USAGE ON SCHEMA business TO lemo_reader; GRANT SELECT ON business.orders TO lemo_reader')
            selected = subcase if subcase != 'bind_time_function_revocation' else None
            check_bind_function_revocation(client, root, selected=selected)
        finally:
            if owned_role:
                query('RESET ROLE; DROP OWNED BY lemo_reader; DROP ROLE lemo_reader')

    checks = {
        'native_query_result_and_plan': check_native_query_result_and_plan,
        'scan_result_descriptions': check_scan_result_descriptions,
        'duplicate_projection_labels': check_duplicate_projection_labels,
        'cached_join_plan': check_cached_join_plan,
        'cross_and_range_join_plans': check_cross_and_range_join_plans,
        'prepared_join_parameter': check_prepared_join_parameter,
        'single_input_composition_and_cli_plan': check_single_input_composition_and_cli_plan,
        'prepared_single_input_plan': check_prepared_single_input_plan,
        'distinct_count_exchange': check_distinct_count_exchange,
        'read_and_function_permission_revocation': check_read_and_function_permission_revocation,
        'bind_time_function_revocation': check_bind_time_function_revocation,
    }
    split_cases = {
        'prepared_join_parameter': ('prepared_join_one_row', 'prepared_join_null', 'prepared_join_two_rows'),
        'prepared_single_input_plan': ('prepared_scan_one_row', 'prepared_scan_null', 'prepared_scan_cached_plan'),
        'read_and_function_permission_revocation': ('revoked_join_execute', 'revoked_join_explain', 'revoked_scan_execute', 'revoked_scan_explain', 'revoked_function_execute'),
        'scan_result_descriptions': (
            'scan_result_native_values',
            'scan_result_native_empty',
        ),
        'duplicate_projection_labels': (
            'projection_duplicate_identifiers',
            'projection_escaped_quote',
            'projection_unicode_labels',
            'projection_duplicate_expression_labels',
        ),
        'cross_and_range_join_plans': (
            'cross_join_plan',
            'range_join_plan',
        ),
        'single_input_composition_and_cli_plan': (
            'single_input_scan',
            'single_input_grouped_aggregate',
            'single_input_global_aggregate',
            'single_input_group_key',
            'single_input_group_count',
            'single_input_expression_group_having',
            'single_input_empty_global_aggregate',
            'single_input_empty_grouped_aggregate',
            'single_input_empty_projection',
            'single_input_filtered_empty_count',
            'single_input_filtered_empty_group',
            'single_input_constant_projection',
            'single_input_having_removes_result',
            'single_input_composition_and_cli_plan_only',
        ),
        'bind_time_function_revocation': (
            'bind_function_revocation_generic_local',
            'bind_function_revocation_generic_business',
            'bind_function_revocation_custom_local',
            'bind_function_revocation_custom_business',
        ),
    }
    if subcase is not None:
        check = next((group for group, cases in split_cases.items() if subcase in cases), subcase)
        checks[check]()
    else:
        for check in checks.values():
            check()
