"""Native PG grouping sets scenarios."""
import shlex
import struct
import json
import os
from test_pg_custom_scan import packet

def run_grouping_sets(*, assert_composition, client, db, execute_native, explain_native, literal, native_advanced_check, query, root):
    # Explicit night-audit mutation probe: exercise the real comparison helper
    # with deliberately different exact results and an equivalent unordered bag.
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
    query('CREATE ROLE native_window_reader; GRANT USAGE ON SCHEMA business TO native_window_reader')
    # Preserve grouping-set multiplicity and distinguish actual NULL
    # keys from synthetic subtotal NULLs by the public int4 bitmap.
    native_grouping_from=' FROM business.native_values'
    native_grouping_projection='user_id,GROUPING(user_id) AS mask,count(*) AS n'
    native_grouping_cases=[
        'SELECT '+native_grouping_projection+native_grouping_from+' GROUP BY ROLLUP(user_id)',
        'SELECT '+native_grouping_projection+' FROM business.native_empty GROUP BY ROLLUP(user_id)',
        'SELECT '+native_grouping_projection+native_grouping_from+' GROUP BY GROUPING SETS ((user_id),(user_id),(),())',
        "SELECT user_id,GROUPING(user_id) AS mask,count(*) AS n,"
        "CAST(sum(CAST(COALESCE(CAST(amount AS TEXT),'seed') AS BIGINT)) "
        "FILTER (WHERE CAST(COALESCE(CAST(amount AS TEXT),'seed') AS BIGINT)>0) AS BIGINT) AS total "
        "FROM business.native_values WHERE amount IS NOT NULL GROUP BY GROUPING SETS ((user_id),(),())",
        'SELECT user_id,CAST(sum(amount) AS DECIMAL(38,0)) AS total'+native_grouping_from+' GROUP BY ROLLUP(user_id)',
        'SELECT user_id,total FROM (SELECT user_id,CAST(sum(amount) AS DECIMAL(38,0)) AS total'+native_grouping_from+' GROUP BY GROUPING SETS ((user_id),(),(user_id))) g',
        'SELECT user_id,GROUPING(user_id) AS mask,count(DISTINCT amount) FILTER (WHERE amount>10) AS n,CAST(sum(DISTINCT amount) FILTER (WHERE amount>10) AS BIGINT) AS total,stddev_pop(amount::DOUBLE PRECISION) AS spread'+native_grouping_from+' GROUP BY ROLLUP(user_id) HAVING count(*)>0 ORDER BY mask,user_id NULLS LAST LIMIT 3',
        'SELECT * FROM (SELECT user_id,total,rank() OVER (PARTITION BY user_id ORDER BY total DESC) AS rk FROM (SELECT user_id,CAST(sum(amount) AS DECIMAL(38,0)) AS total'+native_grouping_from+' GROUP BY GROUPING SETS ((user_id),(),(user_id))) g) ranked WHERE rk<=2',
        'SELECT count(*) AS n,CAST(sum(amount) AS BIGINT) AS total'+native_grouping_from+' GROUP BY GROUPING SETS ((),())',
        'SELECT count(*) AS n,CAST(sum(amount) AS BIGINT) AS total FROM business.native_empty GROUP BY GROUPING SETS ((),())',
        'SELECT user_id,GROUPING(user_id) AS mask,COUNT(*) FILTER (WHERE user_id IS NULL) AS n '
        'FROM business.native_empty GROUP BY GROUPING SETS ((user_id),(),()) HAVING COUNT(*)=0',
        'SELECT count(*) AS n FROM business.native_empty GROUP BY ()',
        'SELECT user_id,amount,GROUPING(user_id,amount) AS forward,GROUPING(amount,user_id) AS reverse,count(*) AS n'+native_grouping_from+' GROUP BY CUBE(user_id,amount)',
        'SELECT '+native_grouping_projection+native_grouping_from+' GROUP BY user_id',
        'SELECT '+native_grouping_projection+native_grouping_from+' GROUP BY GROUPING SETS ((user_id))',
        'WITH a AS MATERIALIZED (SELECT user_id,count(*) AS n'+native_grouping_from+' GROUP BY user_id) SELECT user_id,n FROM a',
        'WITH a AS NOT MATERIALIZED (SELECT '+native_grouping_projection+native_grouping_from+' GROUP BY ROLLUP(user_id)) SELECT user_id,mask,n FROM a',
        'WITH a AS MATERIALIZED (SELECT '+native_grouping_projection+native_grouping_from+' GROUP BY ROLLUP(user_id)) SELECT user_id,mask,n FROM a',
        'SELECT '+native_grouping_projection+native_grouping_from+' GROUP BY ROLLUP(user_id) EXCEPT ALL SELECT '+native_grouping_projection+' FROM business.native_empty GROUP BY ROLLUP(user_id)',
        'SELECT user_id,GROUPING(user_id) AS mask,count(*) AS n,row_number() OVER (ORDER BY GROUPING(user_id),user_id NULLS LAST) AS pos'+native_grouping_from+' GROUP BY ROLLUP(user_id)']
    for native_grouping_body in native_grouping_cases:
        native_advanced_check(native_grouping_body)
        native_grouping_wire=query('SELECT lemo_compile('+literal(native_grouping_body)+')')[0][0]
        assert_composition(native_grouping_wire)
    oversized_sets = ' GROUP BY GROUPING SETS (' + ','.join(['()'] * 1025) + ')'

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
    # The residual sets keep one arm from splitting into local states. A
    # single source partition still meets the complete input requirement.
    body = shared_scalar_aggregates(scalar_union, oversized_sets)
    _, errors, _, _ = client.query('EXPLAIN (FORMAT JSON) ' + body)
    assert any('closed global aggregate would gather input rows into one task'
               in error['M'] for error in errors), errors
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
    print('PASS shared CTE scalar aggregates: raw Gather rejection, single input, DuckDB state result '
          + json.dumps(state_rows), flush=True)
    query('SET lemo.query_partitions=' + partitions)

    single_input = 'SELECT count(*) FROM business.native_values'
    native_advanced_check(single_input + oversized_sets)
    multiple_inputs = ('SELECT count(*) FROM (SELECT * FROM business.native_values '
                       'UNION ALL SELECT * FROM business.native_values) s')
    _, errors, _, _ = client.query('EXPLAIN (FORMAT JSON) ' + multiple_inputs + oversized_sets)
    assert any('GROUPING SETS has no safe distributed plan' in error['M'] for error in errors), errors
    grouping_wire = root / 'oversized_grouping.wire'
    rule_off = ['--native-query', grouping_wire, '--partitions', '5',
                '--native-optimizer-rule', 'distributed-grouping-sets=off']
    grouping_wire.write_text(query('SELECT lemo_compile('+literal(single_input + oversized_sets)+')')[0][0])
    explain_native(rule_off)
    grouping_wire.write_text(query('SELECT lemo_compile('+literal(multiple_inputs + oversized_sets)+')')[0][0])
    explain_native(rule_off, expected_error='GROUPING SETS has no safe distributed plan')
    union_source = ('(SELECT user_id,amount FROM business.native_values UNION ALL '
                    'SELECT user_id,amount FROM business.native_values) s')
    def finite_window(source):
        return ('SELECT count(n) FROM (SELECT ntile(CAST(COALESCE(abs(user_id),1) AS INTEGER)) '
                'OVER (ORDER BY user_id NULLS LAST,amount NULLS LAST) AS n FROM ' + source +
                ' LIMIT 11) w' + oversized_sets)

    _, errors, _, _ = client.query('EXPLAIN (FORMAT JSON) ' + finite_window(union_source))
    assert any('upstream window would gather input rows' in error['M'] for error in errors), errors
    query('EXPLAIN (FORMAT JSON) ' + finite_window('business.native_values'))
    reduced_input = ('(SELECT count(*) AS user_id,count(amount) AS amount FROM ' +
                     union_source + ') a')
    query('EXPLAIN (FORMAT JSON) ' + finite_window(reduced_input))

    # The final stages have the same Single layout in these cases. The
    # difference is whether the Gather consumes raw rows or reduced input.
    def grouped_counts(source, sets):
        return f'SELECT count(*) AS n FROM ({source}) g' + sets

    def top_n(source):
        return f'SELECT amount FROM {source} ORDER BY amount NULLS LAST LIMIT 4'

    def check_upstream_result(label, body, options):
        output = execute_native(root / label, options)
        result = next(shlex.split(line.split('=', 1)[1])[0] for line in output.splitlines()
                      if line.startswith('result='))
        rows = db.execute('SELECT * FROM read_parquet(' + literal(result) + ')').fetchall()
        native_advanced_check(body, actual=[[str(value) for value in row] for row in rows])

    top_n_off = ['--native-optimizer-rule', 'distributed-topn=off']
    upstream_options = ['--native-query', grouping_wire, '--partitions', '2']
    for sets, policy in [(oversized_sets, []),
                         (' GROUP BY GROUPING SETS ((),(),())',
                          ['--native-optimizer-rule', 'distributed-grouping-sets=off',
                           '--native-optimizer-rule', 'grouping-sets=off'])]:
        options = upstream_options + policy
        body = grouped_counts(top_n(union_source), sets)
        grouping_wire.write_text(query('SELECT lemo_compile(' + literal(body) + ')')[0][0])
        explain_native(options + top_n_off,
                       expected_error='upstream operator would gather input rows into one task')
        explain_native(options)
        # With the kernel Top-N rewrite off, Sort can concentrate rows
        # before a Limit candidate sees the already-Single input.
        one_bucket = ['--native-query', grouping_wire, '--partitions', '1'] + policy
        explain_native(one_bucket + ['--native-optimizer-rule', 'top-n=off'],
                       expected_error='upstream operator would gather input rows into one task')
        if policy:
            check_upstream_result('grouping-upstream-topn', body, options)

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
        _, errors, _, _ = client.query('EXPLAIN (FORMAT JSON) ' + projection + union_source + grouping)
        assert any('native fallback would gather input rows' in error['M'] for error in errors), errors

    # Force the same native fallback for a small result so the original key
    # type, subtotal NULL and duplicate occurrences can be checked at execution.
    keyed_fallback = ('SELECT user_id,GROUPING(user_id) AS mask,count(*) FROM business.native_values '
                      'GROUP BY GROUPING SETS ((user_id),(),(user_id))')
    grouping_wire.write_text(query('SELECT lemo_compile('+literal(keyed_fallback)+')')[0][0])
    native_fallback = rule_off + ['--native-optimizer-rule', 'grouping-sets=off']
    output = execute_native(root / 'keyed-native-fallback', native_fallback)
    result = next(shlex.split(line.split('=',1)[1])[0] for line in output.splitlines() if line.startswith('result='))
    rows = db.execute('SELECT * FROM read_parquet(' + literal(result) + ')').fetchall()
    assert [str(field[1]) for field in db.description] == ['BIGINT', 'INTEGER', 'BIGINT'], db.description
    native_advanced_check(keyed_fallback, actual=[[None if value is None else str(value) for value in row] for row in rows])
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
