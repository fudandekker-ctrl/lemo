"""Native PG scalars scenarios, independent of other scenario sessions."""
from collections import Counter
from decimal import Decimal
import math
import struct

def run_scalars(*, client, literal, native_expected, query):
    # Exercise necessary candidate preparation through the normal PG path,
    # with a row-dependent probe and the same NULL results as DuckDB.
    for operator in ("IN", "NOT IN"):
        sql = (
            f"SELECT user_id, amount {operator} (9::BIGINT+1, CAST('11'::TEXT AS BIGINT), NULL::BIGINT) "
            "FROM business.native_values"
        )
        assert Counter(map(tuple, query(sql))) == native_expected(sql), sql
    for probe in ("amount", "NULL::BIGINT"):
        sql = (
            f"SELECT {probe} IN (10::BIGINT, 9223372036854775807::BIGINT+1::BIGINT) "
            "FROM business.native_values"
        )
        _, errors, _, _ = client.query(sql)
        assert errors and errors[0]["C"] == "0A000" and (
            "IN list requires total deterministic candidates" in errors[0]["M"]
        ), (sql, errors)
    print("PASS native IN constant arithmetic, casts, NULL and overflow", flush=True)

    expression_sql='SELECT l.user_id,l.amount+2::BIGINT AS plus,r.amount-3::BIGINT AS minus,abs(l.amount-11::BIGINT) AS magnitude,COALESCE(l.amount,99::BIGINT) AS chosen,CASE WHEN l.amount IS NULL THEN 77::BIGINT ELSE CAST(l.amount AS INTEGER) END AS branch,CAST(l.amount AS NUMERIC(18,2)) AS fixed FROM business.orders l JOIN business.orders r ON l.user_id=r.user_id WHERE l.user_id<30'
    assert Counter(map(tuple,query(expression_sql)))==native_expected(expression_sql)
    # Exercise public scalar families through the owned native builder.
    # The oracle uses native DuckDB division and the same fixed inputs;
    # only its DOUBLE quotient permits floating-point comparison tolerance.
    scalar_text="CASE WHEN amount IS NULL THEN NULL::TEXT ELSE ' AbCxy '::TEXT END"
    scalar_date="CASE WHEN amount IS NULL THEN NULL::DATE ELSE DATE '2024-02-29' END"
    scalar_timestamp="CASE WHEN amount IS NULL THEN NULL::TIMESTAMP ELSE TIMESTAMP '1970-01-01 00:00:00.125' END"
    scalar_time="CASE WHEN amount IS NULL THEN NULL::TIME ELSE TIME '00:00:00.125' END"
    scalar_decimal="CAST(amount AS NUMERIC(18,2)) / 4::NUMERIC(18,2)"
    scalar_from=' FROM business.native_values'
    # Comparisons use the binding type of the computed VARCHAR and must
    # preserve ordinary three-valued results for a NULL input.
    for call, reference in (("upper", "' ABCXY '::TEXT"), ("lower", "' abcxy '::TEXT")):
        body = f"SELECT user_id, {scalar_text} <> {call}({scalar_text}), {call}({scalar_text}) = {reference}" + scalar_from
        assert Counter(map(tuple, query(body))) == native_expected(body), body
    native_scalar_cases=[
        ('SELECT user_id,amount*3::BIGINT AS product,(amount-10::BIGINT) / 3::BIGINT AS quotient,amount%3::BIGINT AS remainder'+scalar_from,'integer'),
        ('SELECT user_id,CAST(CAST(amount AS DOUBLE PRECISION)/4::DOUBLE PRECISION AS NUMERIC(18,4)) AS quotient'+scalar_from,'numeric'),
        ('SELECT user_id,lower('+scalar_text+') AS lo,upper('+scalar_text+') AS hi'+scalar_from,'text'),
        ('SELECT user_id,substring('+scalar_text+' FROM 2 FOR 3) AS sub,substring('+scalar_text+' FROM 3) AS tail'+scalar_from,'text'),
        ('SELECT user_id,CAST(length('+scalar_text+') AS BIGINT) AS n,CAST(char_length('+scalar_text+') AS BIGINT) AS chars,CAST(octet_length('+scalar_text+') AS BIGINT) AS bytes'+scalar_from,'numeric'),
        ('SELECT user_id,btrim('+scalar_text+') AS trimmed,ltrim('+scalar_text+',\' A\') AS leading,rtrim('+scalar_text+',\' y\') AS trailing'+scalar_from,'text'),
        ('SELECT user_id,replace('+scalar_text+",'bC','-') AS changed,CAST(strpos("+scalar_text+",'C') AS BIGINT) AS position,reverse("+scalar_text+') AS reversed'+scalar_from,'text'),
        ('SELECT user_id,left('+scalar_text+',3) AS prefix,right('+scalar_text+',-2) AS suffix'+scalar_from,'text'),
        ('SELECT user_id,concat('+scalar_text+",NULL::TEXT,'!') AS joined,concat_ws('|',"+scalar_text+",NULL::TEXT,'!') AS separated"+scalar_from,'text'),
        ('SELECT user_id,lpad('+scalar_text+",10,'xy') AS left_pad,rpad("+scalar_text+",10,'xy') AS right_pad,repeat("+scalar_text+',2) AS repeated'+scalar_from,'text'),
        ('SELECT user_id,CAST(round('+scalar_decimal+',1) AS NUMERIC(18,2)) AS rounded,CAST(floor('+scalar_decimal+') AS NUMERIC(18,2)) AS down,CAST(ceil('+scalar_decimal+') AS NUMERIC(18,2)) AS up,CAST(trunc('+scalar_decimal+',1) AS NUMERIC(18,2)) AS truncated,CAST(sign('+scalar_decimal+') AS BIGINT) AS signum'+scalar_from,'numeric'),
        ('SELECT user_id,amount IN (1::BIGINT,2::BIGINT,NULL::BIGINT) AS member,amount NOT IN (1::BIGINT,2::BIGINT,NULL::BIGINT) AS absent,amount IS DISTINCT FROM 1::BIGINT AS distinct_value'+scalar_from,'text'),
        ('SELECT user_id,NULLIF(amount,1::BIGINT) AS nullable,greatest(amount,2::BIGINT,NULL::BIGINT) AS biggest,least(amount,2::BIGINT,NULL::BIGINT) AS smallest'+scalar_from,'numeric'),
        ('SELECT user_id,CAST(EXTRACT(DAY FROM '+scalar_date+') AS BIGINT) AS day,CAST(EXTRACT(YEAR FROM '+scalar_date+') AS BIGINT) AS year'+scalar_from,'numeric'),
        ('SELECT user_id,EXTRACT(EPOCH FROM '+scalar_timestamp+') AS epoch,EXTRACT(SECOND FROM '+scalar_timestamp+') AS second'+scalar_from,'temporal'),
        ('SELECT user_id,EXTRACT(EPOCH FROM '+scalar_time+') AS epoch,EXTRACT(MICROSECONDS FROM '+scalar_time+') AS micros'+scalar_from,'temporal'),
        ('SELECT user_id,CASE WHEN amount IN (1::BIGINT,2::BIGINT) THEN upper(COALESCE('+scalar_text+",'empty')) ELSE lower(COALESCE("+scalar_text+",'fallback')) END AS chosen"+scalar_from,'text'),
        ('SELECT user_id,('+scalar_text+" LIKE '%bC%') AS matched,("+scalar_text+" NOT LIKE '%z%') AS unmatched"+scalar_from,'text')]
    def native_scalar_numeric_bag(rows):
        return Counter(tuple(None if value is None else Decimal(value) for value in row) for row in rows)
    positive_half = "CAST(amount - amount + 5::BIGINT AS DOUBLE PRECISION) / 2::BIGINT"
    negative_half = "CAST(amount - amount - 5::BIGINT AS DOUBLE PRECISION) / 2::BIGINT"
    round_sql = f"SELECT user_id, round({positive_half}), round({negative_half})" + scalar_from
    round_oracle = f"SELECT user_id, round_even({positive_half}, 0), round_even({negative_half}, 0)" + scalar_from
    assert native_scalar_numeric_bag(query(round_sql)) == native_scalar_numeric_bag(
        native_expected(round_oracle).elements()
    ), round_sql
    for native_scalar_sql,native_scalar_mode in native_scalar_cases:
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
            at=2;oids=[]
            for _ in range(struct.unpack_from('!H',native_scalar_desc)[0]):
                at=native_scalar_desc.index(b'\0',at)+1;oids.append(struct.unpack_from('!I',native_scalar_desc,at+6)[0]);at+=18
            assert oids[2]==701,oids
        elif native_scalar_mode in ('numeric','temporal'):
            assert native_scalar_numeric_bag(native_scalar_actual)==native_scalar_numeric_bag(native_scalar_expected.elements()),(native_scalar_sql,native_scalar_actual,native_scalar_expected)
            if native_scalar_mode=='temporal':
                at=2;oids=[]
                for _ in range(struct.unpack_from('!H',native_scalar_desc)[0]):
                    at=native_scalar_desc.index(b'\0',at)+1;oids.append(struct.unpack_from('!I',native_scalar_desc,at+6)[0]);at+=18
                assert oids[1:]==[701,20],(native_scalar_sql,oids)
        else:
            assert Counter(map(tuple,native_scalar_actual))==native_scalar_expected,(native_scalar_sql,native_scalar_actual,native_scalar_expected)
    native_scalar_parameter="SELECT upper($1) AS upper_value,substring($1 FROM $2 FOR 2) AS sub,repeat($1,$3) AS repeated,amount*$2::BIGINT AS product,amount / NULLIF($3::BIGINT,0::BIGINT) AS quotient,NULLIF($1,'') AS nullable FROM business.native_values WHERE user_id=1"
    for native_scalar_cache in ['force_generic_plan','force_custom_plan']:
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
    _,native_scalar_errors,_,_=client.query('SELECT amount*9223372036854775807::BIGINT FROM business.native_values WHERE amount>1')
    assert native_scalar_errors,native_scalar_errors
    assert query('SELECT count(*) FROM business.orders')==[['1000']]
    print('PASS native public scalar families:',len(native_scalar_cases),'composed queries, temporal EXTRACT result OIDs, NULL/three-valued membership, integer division, generic/custom parameter rebinding and overflow recovery',flush=True)
