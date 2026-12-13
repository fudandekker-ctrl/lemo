"""Fixed parameter-domain acceptance inputs; uses an isolated PG oracle."""
import json
from collections import Counter


def run(client, oracle, root, native_baseline, *, subcase=None):
    prefix = """WITH o(id,k) AS (VALUES (1,1),(2,1),(3,2),(4,NULL::integer),(5,9)),
        r(k,g,v) AS (VALUES (1,10,7),(1,10,7),(1,20,NULL::integer),
                           (2,10,8),(NULL::integer,30,9)) """
    cases = [
        ('non_equi_count', 'SELECT id,(SELECT count(*) FROM r WHERE r.k<o.k) FROM o'),
        ('non_equi_min', 'SELECT id,(SELECT min(v) FROM r WHERE r.k<o.k) FROM o'),
        ('non_equi_having', 'SELECT id,(SELECT count(*) FROM r WHERE r.k<o.k HAVING count(*)>0) FROM o'),
        ('grouped_one', 'SELECT id,(SELECT min(v) FROM r WHERE r.k<o.k GROUP BY g HAVING g=10) FROM o'),
        ('grouped_count_pruned', 'SELECT id,(SELECT count(*) FROM r WHERE r.k<o.k GROUP BY g HAVING g=10) FROM o'),
        ('case_group_having', 'SELECT id,(SELECT min(v) FROM r WHERE CASE WHEN g=10 THEN r.k ELSE 0 END=COALESCE(o.k,0) GROUP BY CASE WHEN g=10 THEN r.k ELSE 0 END HAVING count(*)>1) FROM o'),
        ('finite_domain_prefix', 'SELECT a.id,(SELECT b.id FROM (VALUES (2),(2)) b(id) WHERE b.id=a.id) FROM (VALUES (0),(2),(1)) a(id) LIMIT 1'),
        ('empty_group', 'SELECT id,(SELECT count(*) FROM r WHERE r.k=o.k GROUP BY g) FROM o WHERE id=5'),
        ('any_null', 'SELECT id,7=ANY(SELECT v FROM r WHERE r.k<o.k),NULL::integer=ANY(SELECT v FROM r WHERE r.k<o.k) FROM o'),
        ('all_null', 'SELECT id,7<>ALL(SELECT v FROM r WHERE r.k<o.k) FROM o'),
        ('union_all', 'SELECT id,(SELECT count(*) FROM (SELECT v FROM r WHERE r.k=o.k UNION ALL SELECT v FROM r WHERE r.k=o.id) s) FROM o'),
        ('union', 'SELECT id,(SELECT count(*) FROM (SELECT v FROM r WHERE r.k=o.k UNION SELECT v FROM r WHERE r.k=o.id) s) FROM o'),
        ('intersect_all', 'SELECT id,(SELECT count(*) FROM (SELECT v FROM r WHERE r.k=o.k INTERSECT ALL SELECT v FROM r WHERE r.k=o.id) s) FROM o'),
        ('except_all', 'SELECT id,(SELECT count(*) FROM (SELECT v FROM r WHERE r.k=o.k EXCEPT ALL SELECT v FROM r WHERE r.k=o.id) s) FROM o'),
        ('window', 'SELECT id,(SELECT rn FROM (SELECT row_number() OVER (ORDER BY g,v NULLS LAST) rn FROM r WHERE r.k=o.k) s WHERE rn=1) FROM o'),
        ('top_one', 'SELECT id,(SELECT v FROM r WHERE r.k<o.k ORDER BY g,v NULLS LAST LIMIT 1) FROM o'),
        ('offset', 'SELECT id,(SELECT v FROM r WHERE r.k<o.k ORDER BY g,v NULLS LAST LIMIT 1 OFFSET 2) FROM o'),
        ('case_undemanded', 'SELECT id,CASE WHEN id=5 THEN (SELECT v FROM r WHERE r.k<o.k) ELSE 0 END FROM o WHERE id<>5'),
        ('join_input', 'SELECT id,(SELECT count(*) FROM r a JOIN r b ON a.g=b.g WHERE a.k<o.k) FROM o'),
        ('left_join_input', 'SELECT id,(SELECT count(*) FROM r a LEFT JOIN r b ON a.g=b.g WHERE a.k<o.k) FROM o'),
        ('left_join_outer_on', 'SELECT id,(SELECT count(*) FROM r a LEFT JOIN r b ON a.g=b.g AND b.k<o.k) FROM o'),
        ('set_quantified', 'SELECT id,7=ANY(SELECT v FROM r WHERE r.k=o.k UNION ALL SELECT v FROM r WHERE r.k=o.id),7<>ALL(SELECT v FROM r WHERE r.k=o.k UNION SELECT v FROM r WHERE r.k=o.id) FROM o'),
        ('window_count', 'SELECT id,(SELECT n FROM (SELECT count(*) OVER () n,row_number() OVER (ORDER BY g,v NULLS LAST) rn FROM r WHERE r.k<o.k) s WHERE rn=1) FROM o'),
        ('outer_group', 'SELECT k,(SELECT count(*) FROM r WHERE r.k<o.k) FROM o GROUP BY k'),
        ('aggregate_input', 'SELECT k,max((SELECT count(*) FROM r WHERE r.k<o.k)) FROM o GROUP BY k'),
        ('outer_having', 'SELECT k FROM o GROUP BY k HAVING (SELECT count(*) FROM r WHERE r.k<o.k)>0'),
        ('shared_outer_cte', 'SELECT * FROM (WITH c AS MATERIALIZED (SELECT * FROM r) SELECT id,(SELECT count(*) FROM c WHERE c.k<o.k),EXISTS(SELECT 1 FROM c WHERE c.k=o.k) FROM o) s'),
        ('set_branch_slice', 'SELECT id,(SELECT count(*) FROM ((SELECT v FROM r WHERE r.k<o.k ORDER BY g,v NULLS LAST LIMIT 1) UNION ALL (SELECT v FROM r WHERE r.k=o.k ORDER BY g,v NULLS LAST LIMIT 1)) s) FROM o'),
        ('distinct_on_slice', 'SELECT id,(SELECT v FROM r WHERE r.k<o.k GROUP BY g,v ORDER BY g,v NULLS LAST LIMIT 1) FROM o'),
        ('group_count_sort', 'SELECT id,(SELECT count(*) FROM r WHERE r.k<o.k ORDER BY count(*) LIMIT 1) FROM o'),
        ('group_count_sort_multiple_groups', 'SELECT id,(SELECT count(*) FROM r WHERE r.k<o.k GROUP BY g ORDER BY count(*) DESC,g LIMIT 1) FROM o'),
        ('empty_outer_expression', 'SELECT id,(SELECT CASE WHEN count(*)=0 AND o.k IS NULL THEN 42 ELSE count(*) END FROM r WHERE r.k<o.k) FROM o'),
        ('empty_having_domain', 'SELECT id,(SELECT count(*) FROM r WHERE r.k<o.k HAVING count(*)=0 OR o.k IS NULL) FROM o'),
        ('exact_decimal', "SELECT id,(SELECT t.v FROM (VALUES (1,1234567890123456789012345678.1234567890::numeric(38,10))) t(k,v) WHERE t.k<o.k) FROM o"),
        ('uuid_candidate', "SELECT id,(SELECT t.v FROM (VALUES (1,'ffffffff-ffff-ffff-ffff-ffffffffffff'::uuid)) t(k,v) WHERE t.k<o.k) FROM o"),
        ('blob_candidate', "SELECT id,(SELECT t.v FROM (VALUES (1,'\\x0080ff'::bytea)) t(k,v) WHERE t.k<o.k) FROM o"),



    ]
    unsupported_scopes = [
        ('left_join_derived', 'SELECT id,(SELECT count(*) FROM r a LEFT JOIN (SELECT * FROM r b WHERE b.k<o.k) b ON a.g=b.g) FROM o'),
        ('right_join_derived', 'SELECT id,(SELECT count(*) FROM (SELECT * FROM r a WHERE a.k<o.k) a RIGHT JOIN r b ON a.g=b.g) FROM o'),
        ('full_join_derived', 'SELECT id,(SELECT count(*) FROM (SELECT * FROM r a WHERE a.k<o.k) a FULL JOIN r b ON a.g=b.g) FROM o'),
    ]
    errors = [
        ('grouped_many', 'SELECT id,(SELECT min(v) FROM r WHERE r.k=o.k GROUP BY g) FROM o'),
        ('finite_domain_offset', 'SELECT a.id,(SELECT b.id FROM (VALUES (2),(2)) b(id) WHERE b.id=a.id) FROM (VALUES (0),(2),(1)) a(id) LIMIT 1 OFFSET 1'),
        ('finite_domain_skipped_error', 'SELECT a.id,(SELECT b.id FROM (VALUES (2),(2)) b(id) WHERE b.id=a.id) FROM (VALUES (2),(0),(1)) a(id) LIMIT 1 OFFSET 1'),
        ('duplicate_values', 'SELECT id,(SELECT v FROM r WHERE r.k<o.k) FROM o'),
        ('ties_cardinality', 'SELECT id,(SELECT v FROM r WHERE r.k<o.k ORDER BY g,v NULLS LAST FETCH FIRST 1 ROW WITH TIES) FROM o'),
    ]
    value = "abs(CASE WHEN id=3 THEN '-2147483648'::integer ELSE id END)"
    window = f"(SELECT id,lag({value}) OVER (ORDER BY id) e FROM o) w"
    cases.extend([
        ('output_filter_prefix', f'SELECT id,e FROM {window} WHERE e IS NOT NULL ORDER BY id LIMIT 1'),
        ('output_filter_second', f'SELECT id,e FROM {window} WHERE e>1 ORDER BY id LIMIT 1'),
    ])
    runtime_errors = [
        ('output_filter_requested', f'SELECT id,e FROM {window} WHERE e>1 ORDER BY id LIMIT 1 OFFSET 1'),
        ('output_filter_discarded', f'SELECT id,e FROM {window} WHERE e>100 ORDER BY id LIMIT 1'),
        ('shared_window', f'WITH w AS MATERIALIZED (SELECT id,lag({value}) OVER (ORDER BY id) e FROM o) SELECT e FROM (SELECT e FROM w ORDER BY id LIMIT 1) a UNION ALL SELECT e FROM (SELECT e FROM w ORDER BY id DESC LIMIT 1) b'),
    ]
    evidence, failures = [], []
    for name, body in unsupported_scopes:
        sql = prefix + body
        for statement in (sql, 'EXPLAIN (FORMAT JSON) ' + sql):
            rows, issues, _, _ = client.query(statement)
            assert not rows and len(issues) == 1 and issues[0]['C'] == '0A000' and (
                'ACCESSING_OUTER_QUERY_COLUMN_IS_NOT_ALLOWED' in issues[0]['M']), (name,statement,rows,issues)
        evidence.append({'name': name, 'sql': sql, 'sqlstate': '0A000', 'reason': 'non-LATERAL outer reference'})
    inner_cte = prefix + 'SELECT id,(WITH c AS MATERIALIZED (SELECT * FROM r) SELECT count(*) FROM c WHERE c.k<o.k) FROM o'
    for statement in (inner_cte, 'EXPLAIN (FORMAT JSON) ' + inner_cte):
        rows, issues, _, _ = client.query(statement)
        assert not rows and len(issues) == 1 and issues[0]['C'] == '0A000' and (
            'unsupported correlated plan in DecorrelateInnerQuery: WithCTE' in issues[0]['M']), (statement,rows,issues)
    evidence.append({'name': 'shared_inner_cte', 'sql': inner_cte, 'sqlstate': '0A000', 'reason': 'correlated WithCTE'})
    for name, body in cases:
        if subcase not in (None, name):
            continue
        sql=prefix+body
        reference=sql.replace("'\\x0080ff'::bytea","from_hex('0080ff')")
        record=native_baseline(sql,reference=reference,ordered=False);record['name']=name;evidence.append(record)
    for name, body in errors:
        if subcase not in (None, name):
            continue
        sql=prefix+body
        reference=sql.replace('ORDER BY g,v NULLS LAST FETCH FIRST 1 ROW WITH TIES','QUALIFY rank() OVER(ORDER BY g,v NULLS LAST)=1')
        record=native_baseline(sql,reference=reference,ordered=False)
        assert record.get('sqlstate')=='XX000' and record.get('message')=='more than one row',(name,record)
        record['name']=name;evidence.append(record)
    for name, body in runtime_errors:
        if subcase not in (None, name):
            continue
        sql=prefix+('SELECT * FROM ('+body+') checked' if body.startswith('WITH') else body)
        record=native_baseline(sql,ordered=False);record['name']=name;evidence.append(record)
    for mode in ('force_custom_plan', 'force_generic_plan'):
        assert not client.query('SET plan_cache_mode=' + mode)[1]
        oracle('SET plan_cache_mode=' + mode)
        for kind, expression in [('scalar', '(SELECT v FROM r WHERE r.k<o.k ORDER BY g,v NULLS LAST LIMIT $1 OFFSET $2)'),
                                 ('aggregate', '(SELECT count(*) FROM r WHERE r.k<o.k LIMIT $1 OFFSET $2)')]:
            if subcase not in (None, mode + '_' + kind):
                continue
            prepared = 'PREPARE domain_slice(bigint,bigint) AS ' + prefix + 'SELECT id,' + expression + ' FROM o ORDER BY id'
            oracle(prepared)
            _, issues, _, _ = client.query(prepared)
            if issues:
                failures.append(mode + '_' + kind + '_prepare')
                evidence.append({'sql': prepared, 'errors': issues})
            else:
                for bounds in [('1','0'), ('1','2'), ('0','0'), ('NULL','3'), ('-1','0'), ('1','-1')]:
                    sql = 'EXECUTE domain_slice(' + ','.join(bounds) + ')'
                    rows, issues, _, _ = client.query(sql)
                    if '-1' in bounds:
                        valid = bool(issues) and any('must not be negative' in str(issue) for issue in issues)
                    else:
                        expected = oracle(sql)
                        valid = not issues and rows == expected
                    name = mode + '_' + kind + '_' + '_'.join(bounds)
                    evidence.append({'name': name, 'sql': sql, 'rows': rows, 'errors': issues})
                    if not valid:
                        failures.append(name)
            client.query('DEALLOCATE domain_slice')
            oracle('DEALLOCATE domain_slice')
    if subcase is not None and not evidence:
        raise ValueError(f'unknown domain-adoption subcase: {subcase}')
    client.query('RESET plan_cache_mode')
    (root / 'domain-adoption.json').write_text(json.dumps({'cases': evidence, 'failures': failures}, indent=2) + '\n')
    assert not failures, ('parameter-domain acceptance failures', failures, str(root))
    print('PASS parameter-domain result bags and cardinality boundaries', flush=True)
