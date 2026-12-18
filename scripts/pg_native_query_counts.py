"""Native PG counts scenarios."""
import struct
from test_pg_custom_scan import packet

def check_count_arities(client, query, subcase=None):
    def arguments(arity, second="amount"):
        return ",".join(("user_id", second)[index % 2] for index in range(arity))

    if subcase and subcase.rsplit('_', 1)[-1].isdigit():
        family, arity_text = subcase.rsplit('_', 1)
        arity = int(arity_text)
        if family == 'window_arity' and 2 <= arity <= 100:
            sql = f"SELECT COUNT({arguments(arity)}) OVER () FROM business.native_values"
            actual = query(sql)
            assert actual == [["4"]] * 6, (sql, actual)
        elif family == 'aggregate_arity' and 4 <= arity < 100:
            sql = f"SELECT COUNT({arguments(arity)}) FROM business.native_values"
            actual = query(sql)
            assert actual == [["4"]], (sql, actual)
        elif family == 'distinct_arity' and 4 <= arity < 100:
            sql = (
                f"SELECT COUNT(DISTINCT {arguments(arity, 'key_amount')}) FROM "
                "(SELECT user_id, CASE WHEN amount=11 THEN 10::BIGINT ELSE amount END AS key_amount "
                "FROM business.native_values) AS input_rows"
            )
            actual = query(sql)
            assert actual == [["3"]], (sql, actual)
        else:
            return False
        return True

    matched = False

    def selected(case_id):
        nonlocal matched
        applies = subcase in (None, case_id)
        matched = matched or applies
        return applies

    tuples = (
        " FROM (VALUES (0,1,2,3,4),(1,NULL,2,3,4),(2,1,NULL,3,4),"
        "(3,1,2,NULL,4),(4,1,2,3,NULL)) AS v(id,a,b,c,d)"
    )
    expected = [["0", "1"], ["1", "0"], ["2", "0"], ["3", "0"], ["4", "0"]]
    for case_id, modifier in (("quadruple_count", ""), ("quadruple_distinct", "DISTINCT ")):
        if not selected(case_id):
            continue
        sql = f"SELECT id, COUNT({modifier}a,b,c,d){tuples} GROUP BY id ORDER BY id"
        actual = query(sql)
        assert actual == expected, (sql, actual, expected)
    if selected('quadruple_window'):
        sql = f"SELECT id, COUNT(a,b,c,d) OVER (PARTITION BY id){tuples} ORDER BY id"
        actual = query(sql)
        assert actual == expected, (sql, actual, expected)

    pairs = "(VALUES (1,10),(1,10),(1,20),(2,10),(NULL,20),(2,NULL)) AS v(a,b)"
    for order, arguments_sql in (("forward", "a,b"), ("reverse", "b,a")):
        for qualifier, modifier, expected_count in (("default", "", "4"), ("all", "ALL ", "4"), ("distinct", "DISTINCT ", "3")):
            if not selected(f"pair_{order}_{qualifier}"):
                continue
            sql = f"SELECT COUNT({modifier}{arguments_sql}) FROM {pairs}"
            actual = query(sql)
            assert actual == [[expected_count]], (sql, actual, expected_count)

    triples = (
        "(VALUES (1,10,TRUE),(1,10,TRUE),(1,10,FALSE),"
        "(NULL,10,TRUE),(1,NULL,TRUE),(1,10,NULL)) AS v(a,b,c)"
    )
    for qualifier, modifier, expected_count in (("default", "", "3"), ("all", "ALL ", "3"), ("distinct", "DISTINCT ", "2")):
        sql = f"SELECT COUNT({modifier}a,b,c) FROM {triples}"
        if selected(f"triple_{qualifier}"):
            actual = query(sql)
            assert actual == [[expected_count]], (sql, actual, expected_count)
        if selected(f"triple_empty_{qualifier}"):
            empty_sql = sql + " WHERE FALSE"
            assert query(empty_sql) == [["0"]], empty_sql

    widest = ",".join(["a"] * 99 + ["d"])
    expected_widest = [["0", "1"], ["1", "0"], ["2", "1"], ["3", "1"], ["4", "0"]]
    for case_id, count, clause in (
        ('hundred_grouped', f"COUNT({widest})", " GROUP BY id"),
        ('hundred_grouped_distinct', f"COUNT(DISTINCT {widest})", " GROUP BY id"),
        ('hundred_partitioned_window', f"COUNT({widest}) OVER (PARTITION BY id)", ""),
    ):
        if not selected(case_id):
            continue
        sql = f"SELECT id,{count}{tuples}{clause} ORDER BY id"
        actual = query(sql)
        assert actual == expected_widest, (sql, actual, expected_widest)

    source = " FROM business.native_values"
    if selected('window_rejects_101_arguments'):
        sql = f"SELECT COUNT({arguments(101)}) OVER () AS n{source}"
        rows, errors, _, _ = client.query(sql)
        assert not rows and errors and errors[0]["C"] == "54023", (sql, rows, errors)
    if subcase is not None:
        return matched

    # Four of the six fixture rows have both input columns non-NULL.
    # Batch projections to reuse each scan while keeping one result column per arity.
    for first, stop, window, row_count in ((4, 100, "", 1), (2, 101, " OVER ()", 6)):
        for start in range(first, stop, 8):
            arities = range(start, min(start + 8, stop))
            projection = ", ".join(f"COUNT({arguments(n)}){window} AS n{n}" for n in arities)
            sql = "SELECT " + projection + source
            actual = query(sql)
            expected = [["4"] * len(arities) for _ in range(row_count)]
            assert actual == expected, (sql, actual, expected)



    # Make the two user_id=1 rows equal as complete tuples. The other
    # complete tuples stay distinct and both rows containing NULL are excluded.
    duplicate_source = (
        " FROM (SELECT user_id, CASE WHEN amount=11 THEN 10::BIGINT ELSE amount END AS key_amount"
        " FROM business.native_values) AS input_rows"
    )
    for start in range(4, 100, 4):
        arities = range(start, min(start + 4, 100))
        projection = ", ".join(f"COUNT(DISTINCT {arguments(n, 'key_amount')}) AS d{n}" for n in arities)
        sql = "SELECT " + projection + duplicate_source
        actual = query(sql)
        assert actual == [["3"] * len(arities)], (sql, actual)


def run_counts(*, assert_composition, client, literal, native_advanced_check, query, subcase=None):
    def check_public_count_arities():
        check_count_arities(client, query)

    def check_multi_count_distinct_and_window_frames():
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
        for family, fields, reference in (
            ('pair', native_count_public, native_count_oracle),
            ('triple', native_count_triple, native_count_triple_oracle),
            ('regression', native_count_regr, native_count_regr_oracle),
        ):
            for flavor, suffix in (('global', ''), ('grouped', ' GROUP BY user_id'), ('rollup', ' GROUP BY ROLLUP(user_id)')):
                prefix = 'SELECT ' + ('user_id,' if suffix else '')
                native_count_cases.append((family+'_'+flavor, prefix+fields+native_count_from+suffix, prefix+reference+native_count_from+suffix))
            native_count_cases.append((family+'_empty', 'SELECT '+fields+' FROM business.native_empty', 'SELECT '+reference+' FROM business.native_empty'))
        native_count_cases.extend((
            ('false_and_null_filter', 'SELECT user_id,count(user_id,amount) FILTER (WHERE false) AS n,count(user_id,amount) FILTER (WHERE NULL::BOOLEAN) AS z'+native_count_from+' GROUP BY user_id', 'SELECT user_id,count(*) FILTER (WHERE false) AS n,count(*) FILTER (WHERE NULL::BOOLEAN) AS z'+native_count_from+' GROUP BY user_id'),
            ('materialized_grouped_count', 'WITH q AS MATERIALIZED (SELECT user_id,'+native_count_public+native_count_from+' GROUP BY user_id) SELECT * FROM q', 'WITH q AS MATERIALIZED (SELECT user_id,'+native_count_oracle+native_count_from+' GROUP BY user_id) SELECT * FROM q'),
            ('ordered_grouped_count', 'SELECT user_id,'+native_count_public+native_count_from+' GROUP BY user_id ORDER BY d DESC,user_id NULLS LAST LIMIT 3', 'SELECT user_id,'+native_count_oracle+native_count_from+' GROUP BY user_id ORDER BY d DESC,user_id NULLS LAST LIMIT 3'),
            ('except_all_count', 'SELECT '+native_count_public+native_count_from+' EXCEPT ALL SELECT '+native_count_public+' FROM business.native_empty', 'SELECT '+native_count_oracle+native_count_from+' EXCEPT ALL SELECT '+native_count_oracle+' FROM business.native_empty'),
            ('joined_count', 'SELECT l.user_id,count(l.amount,r.amount) AS n,count(DISTINCT l.amount,r.amount) AS d FROM business.native_values l JOIN business.native_values r ON l.user_id=r.user_id GROUP BY l.user_id', 'SELECT l.user_id,count(*) FILTER (WHERE l.amount IS NOT NULL AND r.amount IS NOT NULL) AS n,count(DISTINCT struct_pack(a:=l.amount,b:=r.amount)) FILTER (WHERE l.amount IS NOT NULL AND r.amount IS NOT NULL) AS d FROM business.native_values l JOIN business.native_values r ON l.user_id=r.user_id GROUP BY l.user_id'),
        ))
        for case_id, native_count_frame in (
            ('window_rows_neighbors', '(PARTITION BY user_id ORDER BY amount NULLS FIRST ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING)'),
            ('window_groups_exclude_group', '(ORDER BY user_id NULLS FIRST GROUPS BETWEEN CURRENT ROW AND CURRENT ROW EXCLUDE GROUP)'),
        ):
            native_count_cases.append((case_id, 'SELECT user_id,amount,count(user_id,amount) FILTER (WHERE amount>10) OVER '+native_count_frame+' AS n,regr_count(amount::DOUBLE PRECISION,user_id::DOUBLE PRECISION) OVER '+native_count_frame+' AS r'+native_count_from,'SELECT user_id,amount,count(*) FILTER (WHERE amount>10 AND '+native_count_valid+') OVER '+native_count_frame+' AS n,count(*) FILTER (WHERE '+native_count_valid+') OVER '+native_count_frame+' AS r'+native_count_from))
        native_count_many=','.join(['user_id','amount']*50)
        native_count_cases.append(('hundred_argument_count_and_distinct', 'SELECT count('+native_count_many+') AS n,count(DISTINCT '+native_count_many+') AS d'+native_count_from,'SELECT count(*) FILTER (WHERE '+native_count_valid+') AS n,count(DISTINCT struct_pack(a:=user_id,b:=amount)) FILTER (WHERE '+native_count_valid+') AS d'+native_count_from))
        for case_id, native_count_body, native_count_expected in native_count_cases:
            if subcase not in (None, 'multi_count_distinct_and_window_frames', case_id):
                continue
            native_advanced_check(native_count_expected,actual=query(native_count_body))
            native_count_wire=query('SELECT lemo_compile('+literal(native_count_body)+')')[0][0]
            assert_composition(native_count_wire)
        return tuple(case_id for case_id, _, _ in native_count_cases)

    def check_floating_regr_count_distinct():
        floating_tuples="WITH x(a,b) AS (VALUES (-0.0::double precision,1::double precision),(0.0::double precision,1),('NaN'::double precision,1),('NaN'::double precision,1),('Infinity'::double precision,2),('-Infinity'::double precision,2),(NULL::double precision,1),(1,NULL::double precision),(1,2),(1,3)) "
        floating_fields='regr_count(a,b) AS n,regr_count(DISTINCT a,b) AS d,regr_count(DISTINCT b,a) AS reverse'
        floating_oracle='count(*) FILTER (WHERE a IS NOT NULL AND b IS NOT NULL) AS n,count(DISTINCT struct_pack(a:=a,b:=b)) FILTER (WHERE a IS NOT NULL AND b IS NOT NULL) AS d,count(DISTINCT struct_pack(a:=b,b:=a)) FILTER (WHERE a IS NOT NULL AND b IS NOT NULL) AS reverse'
        native_advanced_check(floating_tuples+'SELECT '+floating_oracle+' FROM x',actual=query(floating_tuples+'SELECT '+floating_fields+' FROM x'))

    def check_rejects_more_than_100_arguments():
        native_count_from=' FROM business.native_values'
        native_count_many=','.join(['user_id','amount']*50)
        _,native_count_arity_error,_,_=client.query('SELECT count('+native_count_many+',user_id)'+native_count_from)
        assert native_count_arity_error and native_count_arity_error[0]['C']=='54023',native_count_arity_error

    def check_prepared_count_and_regr_count():
        native_count_from=' FROM business.native_values'
        native_count_valid='user_id IS NOT NULL AND amount IS NOT NULL'
        native_count_parameter='SELECT user_id,count(user_id,amount,$1::BOOLEAN) FILTER (WHERE amount>$2) AS n,regr_count(amount::DOUBLE PRECISION,user_id::DOUBLE PRECISION) FILTER (WHERE $1) AS r'+native_count_from+' GROUP BY user_id'
        native_count_parameter_oracle='SELECT user_id,count(*) FILTER (WHERE '+native_count_valid+' AND $1::BOOLEAN IS NOT NULL AND amount>$2) AS n,count(*) FILTER (WHERE $1 AND '+native_count_valid+') AS r'+native_count_from+' GROUP BY user_id'
        for case_id, native_count_cache in (
            ('prepared_count_generic', 'force_generic_plan'), ('prepared_count_custom', 'force_custom_plan'),
        ):
            if subcase not in (None, 'prepared_count_and_regr_count', case_id):
                continue
            native_count_name='native_count_'+native_count_cache
            query('SET plan_cache_mode='+native_count_cache+'; PREPARE '+native_count_name+'(boolean,bigint) AS '+native_count_parameter)
            for native_count_flag,native_count_limit in [(True,0),(False,10),(None,0),(True,None)]:
                native_count_args=('NULL' if native_count_flag is None else 'TRUE' if native_count_flag else 'FALSE')+','+('NULL' if native_count_limit is None else str(native_count_limit))
                native_advanced_check(native_count_parameter_oracle,[native_count_flag,native_count_limit],query('EXECUTE '+native_count_name+'('+native_count_args+')'))
            query('SET plan_cache_mode=auto')

    def check_extended_protocol_bigint_description():
        native_count_from=' FROM business.native_values'
        native_count_valid='user_id IS NOT NULL AND amount IS NOT NULL'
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

    def check_cached_count_function_permissions():
        owned_role = False
        try:
            query('CREATE ROLE native_window_reader')
            owned_role = True
            query('GRANT USAGE ON SCHEMA business TO native_window_reader')
            # Multi-COUNT excludes rows with any NULL argument. Its independent
            # DuckDB reference expresses that predicate without the PG signature.
            native_count_from=' FROM business.native_values'
            for native_count_kind,native_count_signature,native_count_acl in [('multi','count("any",VARIADIC "any")','SELECT count(user_id,amount)'+native_count_from),('regr','regr_count(double precision,double precision)','SELECT regr_count(amount::DOUBLE PRECISION,user_id::DOUBLE PRECISION)'+native_count_from)]:
                if subcase not in (None, 'cached_count_function_permissions', 'cached_'+native_count_kind+'_count_permissions'):
                    continue
                owned_statement = function_revoked = False
                native_count_acl_name='native_count_acl_'+native_count_kind
                try:
                    query('GRANT SELECT ON business.native_values TO native_window_reader; SET ROLE native_window_reader; PREPARE '+native_count_acl_name+' AS '+native_count_acl)
                    owned_statement = True
                    assert query('EXECUTE '+native_count_acl_name)
                    query('RESET ROLE')
                    query('REVOKE EXECUTE ON FUNCTION pg_catalog.'+native_count_signature+' FROM PUBLIC')
                    function_revoked = True
                    query('SET ROLE native_window_reader')
                    _,native_count_permission,_,_=client.query('EXECUTE '+native_count_acl_name)
                    assert native_count_permission and native_count_permission[0]['C']=='42501',native_count_permission
                    query('RESET ROLE; GRANT EXECUTE ON FUNCTION pg_catalog.'+native_count_signature+' TO PUBLIC')
                    function_revoked = False
                    query('SET ROLE native_window_reader')
                    reference = ('SELECT count(*)'+native_count_from+' WHERE user_id IS NOT NULL AND amount IS NOT NULL'
                                 if native_count_kind == 'multi' else native_count_acl)
                    native_advanced_check(reference, actual=query('EXECUTE '+native_count_acl_name))
                finally:
                    query('RESET ROLE')
                    if function_revoked:
                        query('GRANT EXECUTE ON FUNCTION pg_catalog.'+native_count_signature+' TO PUBLIC')
                    if owned_statement:
                        query('DEALLOCATE '+native_count_acl_name)
        finally:
            query('RESET ROLE')
            if owned_role:
                query('DROP OWNED BY native_window_reader; DROP ROLE native_window_reader')

    checks = {
        'public_count_arities': check_public_count_arities,
        'multi_count_distinct_and_window_frames': check_multi_count_distinct_and_window_frames,
        'floating_regr_count_distinct': check_floating_regr_count_distinct,
        'rejects_more_than_100_arguments': check_rejects_more_than_100_arguments,
        'prepared_count_and_regr_count': check_prepared_count_and_regr_count,
        'extended_protocol_bigint_description': check_extended_protocol_bigint_description,
        'cached_count_function_permissions': check_cached_count_function_permissions,
    }
    if subcase is None:
        for check in checks.values():
            check()
        return
    if subcase in checks:
        checks[subcase]()
        return
    if check_count_arities(client, query, subcase):
        return
    if subcase in ('prepared_count_generic', 'prepared_count_custom'):
        check_prepared_count_and_regr_count()
        return
    if subcase in ('cached_multi_count_permissions', 'cached_regr_count_permissions'):
        check_cached_count_function_permissions()
        return
    if subcase not in check_multi_count_distinct_and_window_frames():
        raise ValueError(f'unknown native COUNT subcase: {subcase}')
