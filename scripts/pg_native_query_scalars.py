"""Native PG scalars scenarios, independent of other scenario sessions."""
from collections import Counter
from decimal import Decimal
import math
import struct

def run_scalars(*, client, literal, native_expected, query, subcase=None):
    known = set()

    def selected(case_id, scenario):
        known.add(case_id)
        return subcase in (None, case_id, scenario)

    def check_constant_in_and_not_in():
        for case_id, operator in (('computed_constant_in', 'IN'), ('computed_constant_not_in', 'NOT IN')):
            if not selected(case_id, 'constant_in_and_not_in'):
                continue
            sql = (
                f"SELECT user_id, amount {operator} (9::BIGINT+1, CAST('11'::TEXT AS BIGINT), NULL::BIGINT) "
                "FROM business.native_values"
            )
            assert Counter(map(tuple, query(sql))) == native_expected(sql), sql
        for case_id, operator in (('decimal_list_in', 'IN'), ('decimal_list_not_in', 'NOT IN')):
            if not selected(case_id, 'constant_in_and_not_in'):
                continue
            # 10 matches, 11 must not match 11.001, and the NULL probe stays unknown.
            sql = (
                f"SELECT amount, amount::NUMERIC(8,2) {operator} "
                "(10.0::NUMERIC(3,1), 11.001::NUMERIC(5,3)) FROM business.native_values"
            )
            rows = Counter(map(tuple, query(sql)))
            assert rows == native_expected(sql), (sql, rows)
            assert rows[('10', 't' if operator == 'IN' else 'f')] == 1, rows
            assert rows[('11', 'f' if operator == 'IN' else 't')] == 1, rows
            assert rows[(None, None)] == 1, rows
        for case_id, probe in (('overflowing_candidate', 'amount'), ('overflowing_candidate_null_probe', 'NULL::BIGINT')):
            if not selected(case_id, 'constant_in_and_not_in'):
                continue
            sql = (
                f"SELECT {probe} IN (10::BIGINT, 9223372036854775807::BIGINT+1::BIGINT) "
                "FROM business.native_values"
            )
            _, errors, _, _ = client.query(sql)
            assert errors and errors[0]["C"] == "0A000" and (
                "IN list requires total deterministic candidates" in errors[0]["M"]
            ), (sql, errors)
        print("PASS native IN constant arithmetic, casts, NULL and overflow", flush=True)

    def check_joined_numeric_expressions():
        expression_sql='SELECT l.user_id,l.amount+2::BIGINT AS plus,r.amount-3::BIGINT AS minus,abs(l.amount-11::BIGINT) AS magnitude,COALESCE(l.amount,99::BIGINT) AS chosen,CASE WHEN l.amount IS NULL THEN 77::BIGINT ELSE CAST(l.amount AS INTEGER) END AS branch,CAST(l.amount AS NUMERIC(18,2)) AS fixed FROM business.orders l JOIN business.orders r ON l.user_id=r.user_id WHERE l.user_id<30'
        assert Counter(map(tuple,query(expression_sql)))==native_expected(expression_sql)

    def check_text_case_conversion():
        scalar_text="CASE WHEN amount IS NULL THEN NULL::TEXT ELSE ' AbCxy '::TEXT END"
        scalar_from=' FROM business.native_values'
        for call, reference in (("upper", "' ABCXY '::TEXT"), ("lower", "' abcxy '::TEXT")):
            if subcase != 'distributed_scalar_families' and not selected('comparison_with_' + call, 'text_case_conversion'):
                continue
            body = f"SELECT user_id, {scalar_text} <> {call}({scalar_text}), {call}({scalar_text}) = {reference}" + scalar_from
            assert Counter(map(tuple, query(body))) == native_expected(body), body

    def check_floating_round_to_even():
        scalar_from=' FROM business.native_values'
        def native_scalar_numeric_bag(rows):
            return Counter(tuple(None if value is None else Decimal(value) for value in row) for row in rows)
        positive_half = "CAST(amount - amount + 5::BIGINT AS DOUBLE PRECISION) / 2::BIGINT"
        negative_half = "CAST(amount - amount - 5::BIGINT AS DOUBLE PRECISION) / 2::BIGINT"
        round_sql = f"SELECT user_id, round({positive_half}), round({negative_half})" + scalar_from
        round_oracle = f"SELECT user_id, round_even({positive_half}, 0), round_even({negative_half}, 0)" + scalar_from
        assert native_scalar_numeric_bag(query(round_sql)) == native_scalar_numeric_bag(
            native_expected(round_oracle).elements()
        ), round_sql

    def check_btrim_dialect():
        # The input depends on a column, so PG cannot fold the probe away.
        source = "CASE WHEN amount IS NULL THEN NULL::TEXT ELSE ' \u00a0x\u2003 '::TEXT END"
        sql = (f"SELECT btrim({source}), btrim({source}, ' \u00a0\u2003'), btrim({source}, '') "
               "FROM business.native_values")
        lines, errors, _, _ = client.query("EXPLAIN " + sql)
        assert not errors, errors
        plan = '\n'.join(row[0] for row in lines)
        assert 'udf_policy dialect=postgres_17_4_v1 ' in plan, plan
        assert ('comparison_policy plain_varchar equality=native_collation ordering=native_collation '
                'hash=native_collation default_null_order=from_plan') in plan, plan
        assert 'udf logical=TRIM physical=main.trim kernel=Expression inputs=VARCHAR' in plan.splitlines(), plan
        assert 'udf logical=TRIM physical=main.trim kernel=Template inputs=VARCHAR,VARCHAR' in plan.splitlines(), plan
        expected = Counter({('\u00a0x\u2003', 'x', ' \u00a0x\u2003 '): 5, (None, None, None): 1})
        actual = Counter(map(tuple, query(sql)))
        assert actual == expected, (actual, expected)

    def check_ltrim_dialect():
        # PG ltrim1 removes only leading U+0020. Keep the trailing space observable.
        source = "CASE WHEN amount IS NULL THEN NULL::TEXT ELSE '  \u00a0x\u2003 '::TEXT END"
        sql = (f"SELECT ltrim({source}), ltrim({source}, ' \u00a0\u2003'), ltrim({source}, '') "
               "FROM business.native_values")
        plan = '\n'.join(row[0] for row in query("EXPLAIN " + sql)).splitlines()
        assert 'udf logical=LTRIM physical=main.ltrim kernel=Expression inputs=VARCHAR' in plan, plan
        assert 'udf logical=LTRIM physical=main.ltrim kernel=Template inputs=VARCHAR,VARCHAR' in plan, plan
        expected = Counter({('\u00a0x\u2003 ', 'x\u2003 ', '  \u00a0x\u2003 '): 5, (None, None, None): 1})
        actual = Counter(map(tuple, query(sql)))
        assert actual == expected, (actual, expected)

    def check_rtrim_dialect():
        # A trailing EM SPACE distinguishes PG rtrim1 from DuckDB's unary overload.
        source = "CASE WHEN amount IS NULL THEN NULL::TEXT ELSE ' \u00a0x\u2003  '::TEXT END"
        sql = (f"SELECT rtrim({source}), rtrim({source}, ' \u00a0\u2003'), rtrim({source}, '') "
               "FROM business.native_values")
        plan = '\n'.join(row[0] for row in query("EXPLAIN " + sql)).splitlines()
        assert 'udf logical=RTRIM physical=main.rtrim kernel=Expression inputs=VARCHAR' in plan, plan
        assert 'udf logical=RTRIM physical=main.rtrim kernel=Template inputs=VARCHAR,VARCHAR' in plan, plan
        expected = Counter({(' \u00a0x\u2003', ' \u00a0x', ' \u00a0x\u2003  '): 5, (None, None, None): 1})
        actual = Counter(map(tuple, query(sql)))
        assert actual == expected, (actual, expected)

    def check_scalar_type_adaptation():
        source = "CASE WHEN amount IS NULL THEN NULL::TEXT ELSE 'a花'::TEXT END"
        position = f"strpos({source}, '花')"
        sql = f"SELECT {position} AS pos, repeat('X', {position}) AS repeated FROM business.native_values"
        plan = [row[0] for row in query("EXPLAIN " + sql)]
        lines = '\n'.join(plan).splitlines()
        assert 'udf logical=INSTR physical=main.strpos kernel=Template inputs=VARCHAR,VARCHAR' in lines, lines
        assert 'udf logical=REPEAT physical=main.repeat kernel=Template inputs=VARCHAR,BIGINT' in lines, lines
        rows, errors, description, _ = client.query(sql)
        assert not errors, errors
        assert Counter(map(tuple, rows)) == Counter({('2', 'XX'): 5, (None, None): 1}), rows
        assert struct.unpack_from('!H', description)[0] == 2
        first_field = description.index(b'\0', 2) + 1
        assert struct.unpack_from('!I', description, first_field + 6)[0] == 23  # PG int4

        # Keep the column dependency through the short forms and the frozen
        # text provider. NULL values are skipped by CONCAT_WS.
        tail = f"substring({source} FROM 2)"
        nested = (f"SELECT concat_ws('|', lpad({tail}, 2), rpad({tail}, 2), "
                  f"reverse(btrim(lpad({tail}, 2))), 'end') FROM business.native_values")
        actual = Counter(map(tuple, query(nested)))
        assert actual == Counter({(' 花|花 |花|end',): 5, ('end',): 1}), actual

    def check_distributed_scalar_families():
        scalar_text="CASE WHEN amount IS NULL THEN NULL::TEXT ELSE ' AbCxy '::TEXT END"
        scalar_date="CASE WHEN amount IS NULL THEN NULL::DATE ELSE DATE '2024-02-29' END"
        scalar_timestamp="CASE WHEN amount IS NULL THEN NULL::TIMESTAMP ELSE TIMESTAMP '1970-01-01 00:00:00.125' END"
        scalar_time="CASE WHEN amount IS NULL THEN NULL::TIME ELSE TIME '00:00:00.125' END"
        scalar_decimal="CAST(amount AS NUMERIC(18,2)) / 4::NUMERIC(18,2)"
        scalar_from=' FROM business.native_values'
        native_scalar_cases = (
            ('integer_arithmetic', ('SELECT user_id,amount*3::BIGINT AS product,(amount-10::BIGINT) / 3::BIGINT AS quotient,amount%3::BIGINT AS remainder'+scalar_from,'integer')),
            ('double_division_as_numeric', ('SELECT user_id,CAST(CAST(amount AS DOUBLE PRECISION)/4::DOUBLE PRECISION AS NUMERIC(18,4)) AS quotient'+scalar_from,'numeric')),
            ('lower_and_upper', ('SELECT user_id,lower('+scalar_text+') AS lo,upper('+scalar_text+') AS hi'+scalar_from,'text')),
            ('substring', ('SELECT user_id,substring('+scalar_text+' FROM 2 FOR 3) AS sub,substring('+scalar_text+' FROM 3) AS tail'+scalar_from,'text')),
            ('length_functions', ('SELECT user_id,CAST(length('+scalar_text+') AS BIGINT) AS n,CAST(char_length('+scalar_text+') AS BIGINT) AS chars,CAST(octet_length('+scalar_text+') AS BIGINT) AS bytes'+scalar_from,'numeric')),
            ('trim_functions', ('SELECT user_id,btrim('+scalar_text+') AS trimmed,ltrim('+scalar_text+',\' A\') AS leading,rtrim('+scalar_text+',\' y\') AS trailing'+scalar_from,'text')),
            ('replace_position_reverse', ('SELECT user_id,replace('+scalar_text+",'bC','-') AS changed,CAST(strpos("+scalar_text+",'C') AS BIGINT) AS position,reverse("+scalar_text+') AS reversed'+scalar_from,'text')),
            ('left_and_right', ('SELECT user_id,left('+scalar_text+',3) AS prefix,right('+scalar_text+',-2) AS suffix'+scalar_from,'text')),
            ('concat_null_handling', ('SELECT user_id,concat('+scalar_text+",NULL::TEXT,'!') AS joined,concat_ws('|',"+scalar_text+",NULL::TEXT,'!') AS separated"+scalar_from,'text')),
            ('padding_and_repeat', ('SELECT user_id,lpad('+scalar_text+",10,'xy') AS left_pad,rpad("+scalar_text+",10,'xy') AS right_pad,repeat("+scalar_text+',2) AS repeated'+scalar_from,'text')),
            ('decimal_rounding', ('SELECT user_id,CAST(round('+scalar_decimal+',1) AS NUMERIC(18,2)) AS rounded,CAST(floor('+scalar_decimal+') AS NUMERIC(18,2)) AS down,CAST(ceil('+scalar_decimal+') AS NUMERIC(18,2)) AS up,CAST(trunc('+scalar_decimal+',1) AS NUMERIC(18,2)) AS truncated,CAST(sign('+scalar_decimal+') AS BIGINT) AS signum'+scalar_from,'numeric')),
            ('membership_and_distinct', ('SELECT user_id,amount IN (1::BIGINT,2::BIGINT,NULL::BIGINT) AS member,amount NOT IN (1::BIGINT,2::BIGINT,NULL::BIGINT) AS absent,amount IS DISTINCT FROM 1::BIGINT AS distinct_value'+scalar_from,'text')),
            ('comparison_operand_binding', (
                'SELECT user_id,amount::SMALLINT <= 10 AS ordered,'
                'amount::SMALLINT IS DISTINCT FROM 10 AS different,'
                'NULLIF(amount::SMALLINT,10) AS nullable'+scalar_from,'comparison')),
            ('nullif_and_extrema', ('SELECT user_id,NULLIF(amount,1::BIGINT) AS nullable,greatest(amount,2::BIGINT,NULL::BIGINT) AS biggest,least(amount,2::BIGINT,NULL::BIGINT) AS smallest'+scalar_from,'numeric')),
            ('date_fields', ('SELECT user_id,CAST(EXTRACT(DAY FROM '+scalar_date+') AS BIGINT) AS day,CAST(EXTRACT(YEAR FROM '+scalar_date+') AS BIGINT) AS year'+scalar_from,'numeric')),
            ('timestamp_epoch_and_seconds', ('SELECT user_id,EXTRACT(EPOCH FROM '+scalar_timestamp+') AS epoch,EXTRACT(SECOND FROM '+scalar_timestamp+') AS second'+scalar_from,'temporal')),
            ('time_epoch_and_microseconds', ('SELECT user_id,EXTRACT(EPOCH FROM '+scalar_time+') AS epoch,EXTRACT(MICROSECONDS FROM '+scalar_time+') AS micros'+scalar_from,'temporal')),
            ('conditional_text', ('SELECT user_id,CASE WHEN amount IN (1::BIGINT,2::BIGINT) THEN upper(COALESCE('+scalar_text+",'empty')) ELSE lower(COALESCE("+scalar_text+",'fallback')) END AS chosen"+scalar_from,'text')),
            ('like_null_semantics', ('SELECT user_id,('+scalar_text+" LIKE '%bC%') AS matched,("+scalar_text+" NOT LIKE '%z%') AS unmatched"+scalar_from,'text')),
        )
        def result_oids(description):
            offset = 2
            oids = []
            for _ in range(struct.unpack_from('!H', description)[0]):
                offset = description.index(b'\0', offset) + 1
                oids.append(struct.unpack_from('!I', description, offset + 6)[0])
                offset += 18
            return oids

        def native_scalar_numeric_bag(rows):
            return Counter(tuple(None if value is None else Decimal(value) for value in row) for row in rows)
        explained = {
            'double_division_as_numeric': 'DIVIDE physical=main./ kernel=GuardedFloatingError',
            'length_functions': 'LENGTH physical=main.char_length kernel=Catalog',
            'substring': 'Substring physical=main.substring kernel=Template',
            'replace_position_reverse': 'REPLACE physical=main.replace kernel=Template',
        }
        for case_id, (native_scalar_sql, native_scalar_mode) in native_scalar_cases:
            if not selected(case_id, 'distributed_scalar_families'):
                continue
            if case_id in explained:
                lines, errors, _, _ = client.query("EXPLAIN " + native_scalar_sql)
                assert not errors, errors
                plan = '\n'.join(row[0] for row in lines)
                assert 'udf_policy dialect=postgres_17_4_v1 source=dialect division=error' in plan, plan
                expected = 'udf logical=' + explained[case_id]
                assert expected in plan, plan
            native_scalar_oracle=native_scalar_sql
            native_scalar_oracle=native_scalar_oracle.replace('octet_length(', 'strlen(').replace('btrim(', 'trim(')
            native_scalar_actual,native_scalar_errors,native_scalar_desc,_=client.query(native_scalar_sql)
            assert not native_scalar_errors,(native_scalar_sql,native_scalar_errors)
            native_scalar_expected=native_expected(native_scalar_oracle)
            if native_scalar_mode=='integer':
                unmatched=list(native_scalar_expected.elements())
                for row in native_scalar_actual:
                    match=next((i for i,wanted in enumerate(unmatched) if all(a==b if column!=2 else (a is None and b is None) or (a is not None and b is not None and math.isclose(float(a),float(b),rel_tol=1e-12,abs_tol=1e-12)) for column,(a,b) in enumerate(zip(row,wanted)))),None)
                    assert match is not None,(native_scalar_sql,row,unmatched);unmatched.pop(match)
                assert not unmatched,unmatched
                oids = result_oids(native_scalar_desc)
                assert oids[2]==701,oids
            elif native_scalar_mode in ('numeric','temporal'):
                assert native_scalar_numeric_bag(native_scalar_actual)==native_scalar_numeric_bag(native_scalar_expected.elements()),(native_scalar_sql,native_scalar_actual,native_scalar_expected)
                if native_scalar_mode=='temporal':
                    oids = result_oids(native_scalar_desc)
                    assert oids[1:]==[701,20],(native_scalar_sql,oids)
            else:
                assert Counter(map(tuple,native_scalar_actual))==native_scalar_expected,(native_scalar_sql,native_scalar_actual,native_scalar_expected)
                if native_scalar_mode == 'comparison':
                    oids = result_oids(native_scalar_desc)
                    assert oids[1:] == [16, 16, 21], (native_scalar_sql, oids)  # bool, bool, int2

    def check_prepared_scalar_parameters():
        native_scalar_parameter="SELECT upper($1) AS upper_value,substring($1 FROM $2 FOR 2) AS sub,repeat($1,$3) AS repeated,amount*$2::BIGINT AS product,amount / NULLIF($3::BIGINT,0::BIGINT) AS quotient,NULLIF($1,'') AS nullable FROM business.native_values WHERE user_id=1"
        for case_id, native_scalar_cache in (
            ('scalar_generic_plan', 'force_generic_plan'), ('scalar_custom_plan', 'force_custom_plan'),
        ):
            if not selected(case_id, 'prepared_scalar_parameters'):
                continue
            query('SET plan_cache_mode='+native_scalar_cache)
            native_scalar_name='native_scalar_'+native_scalar_cache
            query('PREPARE '+native_scalar_name+'(text,integer,integer) AS '+native_scalar_parameter)
            for native_scalar_values in [('AbC',1,2),('',2,0),(None,None,None),('xy',-1,1)]:
                native_scalar_args=','.join('NULL' if value is None else literal(value) if isinstance(value,str) else str(value) for value in native_scalar_values)
                native_scalar_actual=query('EXECUTE '+native_scalar_name+'('+native_scalar_args+')')
                native_scalar_expected=native_expected(native_scalar_parameter,list(native_scalar_values))
                unmatched=list(native_scalar_expected.elements())
                for actual in native_scalar_actual:
                    match=next((i for i,wanted in enumerate(unmatched) if actual[:4]==list(wanted[:4]) and actual[5]==wanted[5] and ((actual[4] is None and wanted[4] is None) or (actual[4] is not None and wanted[4] is not None and math.isclose(float(actual[4]),float(wanted[4]),rel_tol=1e-12,abs_tol=1e-12)))),None)
                    assert match is not None,(native_scalar_cache,native_scalar_values,actual,unmatched);unmatched.pop(match)
                assert not unmatched,unmatched
            query('SET plan_cache_mode=auto')

    def check_numeric_overflow_and_session_recovery():
        _,native_scalar_errors,_,_=client.query('SELECT amount*9223372036854775807::BIGINT FROM business.native_values WHERE amount>1')
        assert native_scalar_errors,native_scalar_errors
        assert query('SELECT count(*) FROM business.orders')==[['1000']]

    checks = {
        'constant_in_and_not_in': check_constant_in_and_not_in,
        'joined_numeric_expressions': check_joined_numeric_expressions,
        'text_case_conversion': check_text_case_conversion,
        'floating_round_to_even': check_floating_round_to_even,
        'btrim_dialect': check_btrim_dialect,
        'ltrim_dialect': check_ltrim_dialect,
        'rtrim_dialect': check_rtrim_dialect,
        'scalar_type_adaptation': check_scalar_type_adaptation,
        'distributed_scalar_families': check_distributed_scalar_families,
        'prepared_scalar_parameters': check_prepared_scalar_parameters,
        'numeric_overflow_and_session_recovery': check_numeric_overflow_and_session_recovery,
    }
    if subcase is None:
        for check in checks.values():
            check()
        return
    if subcase in checks:
        if subcase == 'distributed_scalar_families':
            check_text_case_conversion()
        checks[subcase]()
        return
    for check in (check_constant_in_and_not_in, check_text_case_conversion,
                  check_distributed_scalar_families, check_prepared_scalar_parameters):
        check()
        if subcase in known:
            return
    raise ValueError(f'unknown native scalar subcase: {subcase}')
