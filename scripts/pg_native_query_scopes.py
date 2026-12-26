"""Native PG scopes scenarios, independent of other scenario sessions."""
import re
from collections import Counter
from decimal import Decimal
from functools import partial
import duckdb
from plan_description import input_summaries, stage_sections, task_count

def run_ordered_exists(*, distributed_explain, native_expected, numeric_bag, query, subcase=None):
    cases = (
        ('duplicate_and_null_build_values', 'native_values', [['10'], ['11'], [None]]),
        ('empty_build', 'native_empty', [[None]]),
    )
    if subcase is not None and subcase not in {case_id for case_id, _, _ in cases}:
        raise ValueError(f'unknown ordered EXISTS subcase: {subcase}')
    for case_id, right, expected in cases:
        if subcase not in (None, case_id):
            continue
        exists = (
            'SELECT a.amount FROM business.native_values a WHERE a.user_id=2 OR EXISTS ('
            f'SELECT 1 FROM business.{right} b WHERE b.user_id=a.user_id AND b.amount>=10 AND b.amount<=11)'
        )
        reference = numeric_bag(native_expected(exists).elements())
        assert reference == numeric_bag(expected), reference
        plan = distributed_explain(exists)
        assert re.search(r'(?m)^(?:format 102 scope |region_fragment node \d+ format 102$)', plan), plan
        actual = numeric_bag(query(exists))
        assert actual == reference, (exists, actual, reference)
    print('PASS ordered EXISTS with duplicate, NULL and empty inputs', flush=True)

def run_scopes(*, assert_composition, client, distributed_explain, failed, literal, native_expected, native_ordered_expected, numeric_bag, query, inspected_native_plan, root, subcase=None):
    def check_correlated_count_subquery():
        correlated_count = (
            'SELECT a.user_id, (SELECT count(*) FROM business.native_values b '
            'WHERE (b.user_id=a.user_id AND b.amount=10) OR (b.user_id=a.user_id AND b.amount=11)) '
            'FROM business.native_values a WHERE a.user_id=1 OR a.user_id=2'
        )
        counts = Counter({('1', '2'): 2, ('2', '0'): 1})
        assert native_expected(correlated_count) == counts
        assert Counter(map(tuple, query(correlated_count))) == counts
        print('PASS correlated COUNT with matched and unmatched inputs', flush=True)

    def check_nullable_in_markers():
        mark_prefix = 'SELECT a.user_id, a.user_id IN (SELECT b.user_id FROM business.'
        for build, where, expected in (
            ('native_values', ' WHERE b.user_id=1 OR b.user_id IS NULL',
             Counter({('1', 't'): 2, (None, None): 1, ('2', None): 1})),
            ('native_values', ' WHERE b.user_id=1',
             Counter({('1', 't'): 2, (None, None): 1, ('2', 'f'): 1})),
            ('native_empty', '',
             Counter({('1', 'f'): 2, (None, 'f'): 1, ('2', 'f'): 1})),
        ):
            mark = (mark_prefix + build + ' b' + where + ') FROM business.native_values a '
                    'WHERE a.user_id IN (1,2) OR a.user_id IS NULL')
            assert native_expected(mark) == expected
            assert Counter(map(tuple, query(mark))) == expected
        print('PASS nullable IN subquery markers with matches, misses, NULLs and empty builds', flush=True)

    def check_membership_build(table, predicate, expected):
        # Distinct aliases and probes must survive RHS optimization.
        sql = f"""
            WITH keys AS (SELECT user_id AS k FROM business.{table} WHERE {predicate})
            SELECT a.user_id, a.user_id IN (SELECT k AS x FROM keys),
                   CASE WHEN a.user_id = 2 THEN 1 ELSE a.user_id END IN (SELECT k AS y FROM keys)
            FROM business.native_values a WHERE a.user_id IN (1,2) OR a.user_id IS NULL
        """
        assert native_expected(sql) == expected
        actual = Counter(map(tuple, query(sql)))
        assert actual == expected, (actual, expected)

    def check_repeated_cte_membership():
        check_membership_build('native_values', 'user_id = 1 OR user_id IS NULL',
                               Counter({('1', 't', 't'): 2, (None, None, None): 1, ('2', None, 't'): 1}))

    def check_empty_cte_membership():
        check_membership_build('native_empty', 'user_id = 1',
                               Counter({('1', 'f', 'f'): 2, (None, 'f', 'f'): 1, ('2', 'f', 'f'): 1}))

    def check_closed_cte_description():
        # Two independent definitions, disjoint source positions and a
        # nested set. SUM widens the integer input and preserves an all-NULL group.
        body = """
            ids AS (SELECT DISTINCT user_id FROM business.orders WHERE user_id IN (1, 2)),
            totals AS (
                SELECT v.user_id AS k, sum(v.amount) AS gross, count(v.amount) AS n
                FROM (SELECT user_id, amount FROM business.native_values WHERE user_id = 1
                      UNION ALL
                      SELECT user_id, amount FROM business.native_values WHERE user_id = 2) v
                GROUP BY v.user_id
            )
            SELECT i.user_id, t.gross, t.n FROM ids i JOIN totals t ON t.k = i.user_id
            ORDER BY i.user_id
        """
        expected = [(1, 21, 2), (2, None, 0)]
        assert native_ordered_expected('WITH ' + body) == expected
        # The RECURSIVE keyword keeps these nonrecursive definitions on
        # the full lexical path. Compare the entire PG RowDescription.
        descriptions = []
        for prefix in ('WITH ', 'WITH RECURSIVE '):
            rows, errors, description, _ = client.query(prefix + body)
            assert not errors and description, (prefix, errors)
            assert rows == [['1', '21', '2'], ['2', None, '0']], (prefix, rows)
            descriptions.append(description)
        assert descriptions[0] == descriptions[1], descriptions

    def check_closed_cte_permissions():
        sql = """
            WITH ids AS (SELECT DISTINCT user_id FROM business.orders WHERE user_id = 1),
                 amounts AS (SELECT user_id, amount FROM business.native_values)
            SELECT a.amount FROM ids i JOIN amounts a ON i.user_id = a.user_id
            ORDER BY a.amount
        """

        def denied(table):
            rows, errors, _, _ = client.query(sql)
            assert not rows and errors and errors[0]['C'] == '42501', (rows, errors)
            assert table in errors[0]['M'], errors

        query('CREATE ROLE lemo_reader LOGIN')
        try:
            query('GRANT USAGE ON SCHEMA business TO lemo_reader; '
                  'GRANT SELECT ON business.orders TO lemo_reader; SET ROLE lemo_reader')
            denied('native_values')
            query('RESET ROLE; GRANT SELECT ON business.native_values TO lemo_reader; SET ROLE lemo_reader')
            assert query(sql) == [['10'], ['11']]
            query('RESET ROLE; REVOKE SELECT ON business.orders FROM lemo_reader; SET ROLE lemo_reader')
            denied('orders')
            query('RESET ROLE; GRANT SELECT ON business.orders TO lemo_reader; SET ROLE lemo_reader')
            assert query(sql) == [['10'], ['11']]
        finally:
            query('RESET ROLE; DROP OWNED BY lemo_reader; DROP ROLE lemo_reader')

    def check_closed_set_and_outer_binding():
        # The UNION inputs are independent. The last scalar captures the
        # outer key and must keep its original binding despite alias reuse.
        sql = """
            SELECT o.user_id,
                   (SELECT max(k) FROM (
                       SELECT o.user_id AS k FROM business.orders o WHERE o.user_id < 4
                       UNION ALL
                       SELECT o.user_id FROM business.native_values o WHERE o.user_id = 1
                   ) u),
                   (SELECT count(*) FROM business.native_values i WHERE i.user_id = o.user_id)
            FROM business.orders o WHERE o.user_id IN (1, 2) ORDER BY o.user_id
        """
        expected = [(1, 3, 2), (2, 3, 1)]
        assert native_ordered_expected(sql) == expected
        actual = query(sql)
        assert actual == [list(map(str, row)) for row in expected], actual

    def check_relation_alias_binding():
        ddl=query("SELECT pg_catalog.lemo_source_ddl('business','orders_type_alias','orders')")[0][0]
        query(ddl)
        try:
            query('ALTER FOREIGN TABLE business.orders_type_alias ALTER COLUMN user_id TYPE TEXT')
            failed('WITH a AS (SELECT amount FROM business.orders), b AS (SELECT amount FROM business.orders_type_alias) SELECT amount FROM a UNION ALL SELECT amount FROM b','0A000')
            query('ALTER FOREIGN TABLE business.orders_type_alias ALTER COLUMN user_id TYPE BIGINT')
            body='WITH a AS (SELECT amount FROM business.orders), b AS (SELECT amount FROM business.orders_type_alias) SELECT amount FROM a UNION ALL SELECT amount FROM b'
            expected=native_expected('SELECT amount FROM business.orders UNION ALL SELECT amount FROM business.orders')
            assert numeric_bag(query(body))==numeric_bag(expected.elements())
        finally:
            query('DROP FOREIGN TABLE business.orders_type_alias')

    def check_nonrecursive_with():
        nonrecursive_with=[
            ('WITH RECURSIVE x AS (SELECT user_id FROM business.native_values) SELECT user_id FROM x',
             'WITH x AS (SELECT user_id FROM business.native_values) SELECT user_id FROM x'),
            ('WITH RECURSIVE x AS MATERIALIZED (SELECT user_id FROM business.native_values) SELECT user_id FROM x UNION ALL SELECT user_id FROM x',
             'WITH x AS MATERIALIZED (SELECT user_id FROM business.native_values) SELECT user_id FROM x UNION ALL SELECT user_id FROM x'),
            ('WITH RECURSIVE x AS NOT MATERIALIZED (SELECT user_id FROM business.native_values) SELECT user_id FROM x UNION ALL SELECT user_id FROM x',
             'WITH x AS NOT MATERIALIZED (SELECT user_id FROM business.native_values) SELECT user_id FROM x UNION ALL SELECT user_id FROM x'),
            ('WITH RECURSIVE x AS (SELECT user_id FROM y), y AS (SELECT user_id FROM business.native_values) SELECT user_id FROM x',
             'WITH y AS (SELECT user_id FROM business.native_values), x AS (SELECT user_id FROM y) SELECT user_id FROM x'),
            ('SELECT d.user_id FROM (WITH RECURSIVE x AS (SELECT user_id FROM business.native_values) SELECT user_id FROM x) d',
             'SELECT d.user_id FROM (WITH x AS (SELECT user_id FROM business.native_values) SELECT user_id FROM x) d')]
        for body,reference in nonrecursive_with:
            wire=query('SELECT lemo_compile('+literal(body)+')')[0][0]
            expected_wire=query('SELECT lemo_compile('+literal(reference)+')')[0][0]
            assert wire and wire==expected_wire,(body,wire,expected_wire)

    def check_recursive_cte_boundaries():
        recursive_definition='x(n) AS (SELECT user_id FROM business.native_values WHERE user_id=1 UNION ALL SELECT n+1 FROM x WHERE n<3)'
        for body in [
            'WITH RECURSIVE '+recursive_definition+' SELECT n FROM x',
            'WITH RECURSIVE '+recursive_definition+' SELECT user_id FROM business.native_values',
            'SELECT d.n FROM (WITH RECURSIVE '+recursive_definition+' SELECT n FROM x) d']:
            wire=query('SELECT lemo_compile('+literal(body)+')')[0][0]
            lines=assert_composition(wire)
            assert wire.startswith('LEMO_NATIVE_QUERY ') and 'recursive 1' in lines,(body,wire)
            assert any(line.startswith('input_loop ') and line!='input_loop 0' for line in lines),(body,wire)
        for body in [
            'WITH RECURSIVE x(n) AS (SELECT user_id FROM business.native_values WHERE user_id=1 UNION SELECT n FROM x) SELECT a.n,b.n FROM x a JOIN x b ON a.n=b.n',
            'WITH RECURSIVE seed(n) AS (SELECT user_id FROM business.native_values WHERE user_id=1), x(n) AS (SELECT n FROM seed UNION ALL SELECT n+1 FROM x WHERE n<3) SELECT n FROM x']:
            wire=query('SELECT lemo_compile('+literal(body)+')')[0][0]
            assert wire.startswith('LEMO_NATIVE_QUERY ') and 'recursive 1' in assert_composition(wire),(body,wire)
        for body in [
            'WITH RECURSIVE '+recursive_definition+' SEARCH DEPTH FIRST BY n SET ordering SELECT n FROM x',
            'WITH RECURSIVE '+recursive_definition+' CYCLE n SET cycle USING path SELECT n FROM x']:
            rows, errors, _, _ = client.query('SELECT lemo_compile('+literal(body)+')')
            assert not rows and errors and errors[0]['C']=='0A000' and 'recursive SEARCH/CYCLE requires owned metadata' in errors[0]['M'], (body, rows, errors)

    def check_composition_and_ordering():
        composition_cases=[
            'SELECT d.user_id FROM (SELECT user_id,abs(user_id-9223372036854775807::BIGINT-2::BIGINT) AS unused_failure FROM business.native_values) d',
            'SELECT d.user_id,d.safe_value FROM (SELECT user_id,abs(user_id-9223372036854775807::BIGINT-2::BIGINT) AS safe_value FROM business.native_values) d WHERE d.user_id>1',
            'SELECT d.x,d.y FROM (SELECT user_id AS x,amount AS y FROM business.native_values WHERE amount>0 OR amount IS NULL) d WHERE d.x<10 OR d.x IS NULL',
            'SELECT d.x,d.n,o.amount FROM (SELECT user_id AS x,count(*) AS n FROM business.native_values GROUP BY user_id HAVING count(*)>1) d LEFT JOIN business.orders o ON d.x=o.user_id',
            'SELECT d.user_id,o.amount FROM (SELECT user_id FROM business.native_values ORDER BY user_id NULLS LAST LIMIT 4 OFFSET 1) d JOIN business.orders o ON d.user_id=o.user_id',
            'SELECT DISTINCT user_id FROM business.native_values',
            'SELECT DISTINCT user_id,amount FROM business.native_values',
            'SELECT DISTINCT a.user_id,b.amount FROM business.native_values a LEFT JOIN business.orders b ON a.user_id=b.user_id',
            'SELECT DISTINCT d.user_id FROM (SELECT user_id FROM business.native_values ORDER BY user_id NULLS LAST LIMIT 5 OFFSET 1) d',
            'SELECT user_id AS x FROM business.native_values UNION ALL SELECT user_id AS y FROM business.native_values',
            'SELECT user_id FROM business.native_values UNION ALL SELECT NULL::BIGINT',
            'SELECT user_id FROM business.native_values UNION SELECT 1::BIGINT UNION SELECT NULL::BIGINT',
            'SELECT user_id AS x FROM business.native_values UNION SELECT user_id AS y FROM business.native_values',
            'SELECT user_id FROM business.native_empty UNION ALL SELECT user_id FROM business.native_values',
            'SELECT user_id FROM business.native_values UNION SELECT user_id FROM business.native_empty',
            'SELECT user_id FROM business.native_empty UNION SELECT user_id FROM business.native_empty',
            'SELECT CAST(user_id AS BIGINT) AS x FROM business.native_values UNION ALL SELECT CAST(user_id AS INTEGER) FROM business.orders WHERE user_id<3',
            'SELECT u.x,count(*),CAST(sum(u.y) AS NUMERIC(38,0)) FROM (SELECT user_id AS x,amount AS y FROM business.native_values UNION ALL SELECT user_id,amount FROM business.native_values) u GROUP BY u.x HAVING count(*)>1',
            'SELECT u.x,o.amount FROM (SELECT user_id AS x FROM business.native_values UNION SELECT user_id FROM business.native_empty) u LEFT JOIN business.orders o ON u.x=o.user_id',
            '(SELECT user_id FROM business.native_values ORDER BY user_id NULLS LAST LIMIT 3) UNION ALL (SELECT user_id FROM business.orders ORDER BY user_id DESC LIMIT 2)',
            'WITH x AS (SELECT user_id,amount FROM business.native_values) SELECT x.user_id,x.amount FROM x WHERE x.amount IS NULL OR x.amount>0',
            'WITH x AS NOT MATERIALIZED (SELECT user_id FROM business.native_values) SELECT user_id FROM x UNION ALL SELECT user_id FROM x',
            'WITH x AS MATERIALIZED (SELECT user_id,amount FROM business.native_values) SELECT a.user_id,a.amount,b.amount FROM x a LEFT JOIN x b ON a.user_id=b.user_id',
            'WITH x AS MATERIALIZED (SELECT DISTINCT user_id FROM business.native_values) SELECT user_id FROM x UNION ALL SELECT user_id FROM x',
            'WITH x AS MATERIALIZED (SELECT user_id FROM business.native_values ORDER BY user_id NULLS LAST LIMIT 3), y AS (SELECT user_id FROM x) SELECT user_id FROM y UNION SELECT user_id FROM x',
            'WITH x AS (SELECT user_id FROM business.native_values) SELECT d.user_id FROM (WITH x AS (SELECT user_id FROM business.orders WHERE user_id<3) SELECT user_id FROM x) d UNION ALL SELECT user_id FROM x']
        for body in composition_cases:
            actual=query(body);expected_composition=native_expected(body)
            assert numeric_bag(actual)==numeric_bag(expected_composition.elements()),(body,actual,expected_composition)
            composition_wire=query('SELECT lemo_compile('+literal(body)+')')[0][0]
            assert_composition(composition_wire)
        composition_ordered=[
            'SELECT DISTINCT user_id,amount FROM business.native_values ORDER BY user_id NULLS LAST,amount NULLS FIRST LIMIT 6 OFFSET 1',
            'SELECT user_id AS x FROM business.native_values UNION SELECT user_id FROM business.orders WHERE user_id<4 ORDER BY x NULLS LAST LIMIT 5 OFFSET 1',
            'SELECT u.x FROM ((SELECT user_id AS x FROM business.native_values ORDER BY user_id NULLS LAST LIMIT 3) UNION ALL (SELECT user_id FROM business.orders ORDER BY user_id DESC LIMIT 2)) u ORDER BY u.x NULLS LAST',
            'WITH x AS MATERIALIZED (SELECT user_id FROM business.native_values ORDER BY user_id NULLS LAST LIMIT 4) SELECT user_id FROM x UNION ALL SELECT user_id FROM x ORDER BY user_id NULLS LAST LIMIT 5 OFFSET 1']
        for body in composition_ordered:
            actual=query(body)
            assert [tuple(None if value is None else Decimal(value) for value in row) for row in actual]==native_ordered_expected(body),(body,actual)
            if body.startswith('SELECT u.x FROM (('):
                distributed_explain(body,pending_range=True)
                bound=root/'ordered-topk-union.bound'
                bound.write_text(query('SELECT lemo_compile('+literal(body)+')')[0][0])
                physical=inspected_native_plan(bound,['--native-query',bound,'--query_partitions','5'])
                assert physical.startswith('LEMO_PLAN 1\n') and ' native_fragment\n' in physical,physical
                routes = {
                    line.split()[1]
                    for line in physical.splitlines()
                    if line.startswith('exchange ') and ' kind 3 buckets 5 ' in line
                }
                assert routes and any(
                    task_count(stage) == 5 and any(
                        item['kind'] == '2' and item['exchange'] in routes for item in input_summaries(stage)
                    )
                    for stage in stage_sections(physical)
                ), physical
                (root/'ordered-topk-union-observed-plan.txt').write_text(physical)
            else:
                distributed_explain(body)

    def grouped_cte_cases():
        # Reordered source columns, overlapping filters and a repeated arm.
        # Compare bags, including NULL keys and duplicate groups.
        source = 'WITH x AS (SELECT user_id AS k,amount AS v FROM business.native_values) '
        first = 'SELECT k,min(v),count(*) FROM x WHERE v>=10 GROUP BY k'
        second = 'SELECT v,min(k),count(*) FROM x WHERE k<=2 GROUP BY v'
        plain = 'SELECT k,min(v),count(*) FROM x GROUP BY k'
        average = 'SELECT k,avg(v) FROM x GROUP BY k'
        distinct = 'SELECT k,count(DISTINCT v) FROM x GROUP BY k'
        filtered = 'SELECT k,count(*) FILTER (WHERE v>10) FROM x GROUP BY k'
        fallible = 'SELECT k,min(v) FROM x WHERE 100/(v+100)>0 GROUP BY k'
        return [
            ('overlap', source, [first, second, first], True),
            ('duplicate', source, [plain, plain], True),
            ('unfiltered', source, [plain, second], True),
            ('integral_avg', source, [average, 'SELECT v,avg(k) FROM x GROUP BY v'], True),
            ('float_avg', source.replace('amount AS v', 'CAST(amount AS DOUBLE PRECISION) AS v'),
             [average, average], False),
            ('empty', source.replace('native_values', 'native_empty'), [plain, second], True),
            ('materialized', source.replace('x AS (', 'x AS MATERIALIZED ('), [first, second], False),
            ('hidden_key', source, [first, second + ',k'], False),
            ('different_function', source, [first, second.replace('min(k)', 'max(k)')], False),
            ('different_source', source.rstrip() + ', y AS (SELECT amount AS v,user_id AS k FROM business.orders) ',
             [first, second.replace('FROM x', 'FROM y')], False),
            ('distinct', source, [distinct, distinct], False),
            ('filtered_call', source, [filtered, filtered], False),
            ('fallible', source, [fallible, fallible], False),
            ('global', source, [first, 'SELECT NULL,min(v),count(*) FROM x WHERE k>999'], False),
        ]

    def check_grouped_cte(name, prefix, arms, shared):
        statement = prefix + ' UNION ALL '.join(arms)
        expected = numeric_bag(native_expected(statement).elements())
        actual = numeric_bag(query(statement))
        assert actual == expected, (name, actual, expected)
        if name in ('overlap', 'duplicate'):
            assert max(actual.values()) >= 2, actual
        if name == 'duplicate':
            assert any(row[0] is None for row in actual), actual
            assert all(count == 2 for count in actual.values()), actual
        if name == 'empty':
            assert not actual, actual
        plan = distributed_explain(statement)
        (root / f'cte-grouped-{name}.plan').write_text(plan)
        expanded = bool(re.search(r'(?m)^(?:format 82 scope |region_fragment node \d+ format 82$)', plan))
        assert expanded == shared, (name, plan)
        print(f'PASS grouped CTE {name}, {sum(actual.values())} rows, expand={expanded}', flush=True)

    def check_distributed_sets_and_union():
        distributed_sets=[
            ('SELECT DISTINCT user_id FROM business.native_values',True),
            ('SELECT DISTINCT user_id,amount FROM business.native_values',True),
            ("SELECT DISTINCT CASE WHEN user_id IS NULL THEN NULL::TEXT WHEN user_id<3 THEN 'a'::TEXT ELSE '你好'::TEXT END AS k FROM business.native_values",False),
            ('SELECT DISTINCT CAST(amount AS NUMERIC(18,2)) AS k FROM business.native_values',True),
            ('SELECT DISTINCT CAST(user_id AS DOUBLE PRECISION) AS k FROM business.native_values',True),
            ('SELECT user_id,amount FROM business.native_values UNION SELECT user_id,amount FROM business.orders WHERE user_id<4',True),
            ('SELECT DISTINCT u.user_id,u.amount FROM (SELECT user_id,amount FROM business.native_values UNION ALL SELECT user_id,amount FROM business.orders WHERE user_id<4) u',True)]
        for body,numeric in distributed_sets:
            actual=query(body);expected_sets=native_expected(body)
            assert (numeric_bag(actual)==numeric_bag(expected_sets.elements()) if numeric else Counter(map(tuple,actual))==expected_sets),(body,actual)
            distributed_explain(body)
        distributed_union='SELECT user_id,amount FROM business.native_values UNION ALL SELECT user_id,amount FROM business.orders WHERE user_id<4'
        assert numeric_bag(query(distributed_union))==numeric_bag(native_expected(distributed_union).elements())
        distributed_explain(distributed_union)

    def check_materialized_shared_scope():
        distributed_shared='WITH x AS MATERIALIZED (SELECT user_id FROM business.native_values) SELECT user_id FROM x WHERE user_id<3 UNION ALL SELECT user_id FROM x WHERE user_id>=2 OR user_id IS NULL'
        assert numeric_bag(query(distributed_shared))==numeric_bag(native_expected(distributed_shared).elements())
        distributed_explain(distributed_shared)

    def check_fallible_shared_cte_demand():
        fallible_shared='WITH x AS MATERIALIZED (SELECT CASE WHEN amount>8192 THEN abs(0::BIGINT-amount-9223372036854767615::BIGINT) ELSE amount END AS v FROM business.native_hot) (SELECT v FROM x LIMIT 1) UNION ALL (SELECT v FROM x LIMIT 1)'
        # Direct CTE producer prefetch can race LIMIT cancellation. Retain
        # the exact LIMIT graph as an Explain-only boundary check; require
        # deterministic runtime failure only when all producer rows are demanded.
        distributed_explain(fallible_shared)
        demanded_shared=fallible_shared.replace(' LIMIT 1','')
        demanded_rows,demanded_errors,_,_=client.query(demanded_shared)
        assert demanded_errors and not demanded_rows and 'Overflow' in demanded_errors[0]['M'],(demanded_rows,demanded_errors)
        demanded_oracle_error=None
        try:native_expected(demanded_shared)
        except duckdb.OutOfRangeException as error:demanded_oracle_error=str(error)
        assert demanded_oracle_error and 'Overflow' in demanded_oracle_error,demanded_oracle_error

    def check_pruned_shared_cte_expression():
        pruned_shared='WITH x AS MATERIALIZED (SELECT user_id,abs(user_id-9223372036854775807::BIGINT-2::BIGINT) AS unused_failure FROM business.native_values) SELECT user_id FROM x UNION ALL SELECT user_id FROM x'
        assert numeric_bag(query(pruned_shared))==numeric_bag(native_expected(pruned_shared).elements())

    def check_prepared_scope_and_permissions():
        composition_parameter='WITH x AS MATERIALIZED (SELECT user_id FROM business.orders WHERE user_id<$1) SELECT DISTINCT u.user_id FROM (SELECT user_id FROM x UNION ALL SELECT user_id FROM x) u ORDER BY u.user_id NULLS LAST LIMIT $2 OFFSET $3'
        query('SET plan_cache_mode=force_generic_plan; PREPARE native_composition(bigint,bigint,bigint) AS '+composition_parameter)
        for values in [(6,3,1),(0,5,0),(None,3,0),(6,None,999),(6,0,0)]:
            args_text=','.join('NULL' if value is None else str(value) for value in values)
            actual=query('EXECUTE native_composition('+args_text+')')
            assert [tuple(None if value is None else Decimal(value) for value in row) for row in actual]==native_ordered_expected(composition_parameter,list(values)),(values,actual)
        composition_cache=distributed_explain('EXECUTE native_composition(6,3,1)')
        assert distributed_explain('EXECUTE native_composition(6,3,1)')==composition_cache
        assert query('EXECUTE native_composition(6,3,1)')==[['1'],['2'],['3']]
        query('SET plan_cache_mode=auto')
        owned_role = False
        try:
            query('CREATE ROLE lemo_reader LOGIN')
            owned_role = True
            query('GRANT USAGE ON SCHEMA business TO lemo_reader; GRANT SELECT ON business.orders TO lemo_reader; SET ROLE lemo_reader')
            assert query('EXECUTE native_composition(6,3,1)')==[['1'],['2'],['3']]
            query('RESET ROLE; REVOKE SELECT ON business.orders FROM lemo_reader; SET ROLE lemo_reader')
            failed('EXECUTE native_composition(6,3,1)','42501')
            failed('EXPLAIN EXECUTE native_composition(6,3,1)','42501')
            query('RESET ROLE; GRANT SELECT ON business.orders TO lemo_reader; SET ROLE lemo_reader')
            actual=query('EXECUTE native_composition(6,3,1)')
            assert [tuple(None if value is None else Decimal(value) for value in row) for row in actual]==native_ordered_expected(composition_parameter,[6,3,1]),actual
        finally:
            query('RESET ROLE; DEALLOCATE native_composition')
            if owned_role:
                query('DROP OWNED BY lemo_reader; DROP ROLE lemo_reader')

    checks = {
        'correlated_count_subquery': check_correlated_count_subquery,
        'nullable_in_markers': check_nullable_in_markers,
        'repeated_cte_membership': check_repeated_cte_membership,
        'empty_cte_membership': check_empty_cte_membership,
        'closed_cte_description': check_closed_cte_description,
        'closed_cte_permissions': check_closed_cte_permissions,
        'closed_set_and_outer_binding': check_closed_set_and_outer_binding,
        'relation_alias_binding': check_relation_alias_binding,
        'nonrecursive_with': check_nonrecursive_with,
        'recursive_cte_boundaries': check_recursive_cte_boundaries,
        'composition_and_ordering': check_composition_and_ordering,
        'distributed_sets_and_union': check_distributed_sets_and_union,
        **{'grouped_cte_' + args[0]: partial(check_grouped_cte, *args) for args in grouped_cte_cases()},
        'materialized_shared_scope': check_materialized_shared_scope,
        'fallible_shared_cte_demand': check_fallible_shared_cte_demand,
        'pruned_shared_cte_expression': check_pruned_shared_cte_expression,
        'prepared_scope_and_permissions': check_prepared_scope_and_permissions,
    }
    for check in (subcase,) if subcase else checks:
        checks[check]()
