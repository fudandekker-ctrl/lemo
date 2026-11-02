"""Native PG scalars scenarios, independent of other scenario sessions."""
from collections import Counter
from decimal import Decimal
import math
import struct
from test_pg_custom_scan import packet

def run_scalars(*, client, db, failed, file, literal, native_expected, query):
    expression_sql='SELECT l.user_id,l.amount+2::BIGINT AS plus,r.amount-3::BIGINT AS minus,abs(l.amount-11::BIGINT) AS magnitude,COALESCE(l.amount,99::BIGINT) AS chosen,CASE WHEN l.amount IS NULL THEN 77::BIGINT ELSE CAST(l.amount AS INTEGER) END AS branch,CAST(l.amount AS NUMERIC(18,2)) AS fixed FROM business.orders l JOIN business.orders r ON l.user_id=r.user_id WHERE l.user_id<30'
    assert Counter(map(tuple,query(expression_sql)))==native_expected(expression_sql)
    # Exercise public scalar families through the owned native builder.
    # The oracle uses native DuckDB division and the same fixed inputs;
    # only its DOUBLE quotient permits floating-point comparison tolerance.
    scalar_text="CASE WHEN amount IS NULL THEN NULL::TEXT ELSE ' AbCxy '::TEXT END"
    scalar_date="CASE WHEN amount IS NULL THEN NULL::DATE ELSE DATE '2024-02-29' END"
    scalar_decimal="CAST(amount AS NUMERIC(18,2)) / 4::NUMERIC(18,2)"
    scalar_from=' FROM business.native_values'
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
        ('SELECT user_id,CASE WHEN amount IN (1::BIGINT,2::BIGINT) THEN upper(COALESCE('+scalar_text+",'empty')) ELSE lower(COALESCE("+scalar_text+",'fallback')) END AS chosen"+scalar_from,'text'),
        ('SELECT user_id,('+scalar_text+" LIKE '%bC%') AS matched,("+scalar_text+" NOT LIKE '%z%') AS unmatched"+scalar_from,'text')]
    def native_scalar_numeric_bag(rows):
        return Counter(tuple(None if value is None else Decimal(value) for value in row) for row in rows)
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
        elif native_scalar_mode=='numeric':
            assert native_scalar_numeric_bag(native_scalar_actual)==native_scalar_numeric_bag(native_scalar_expected.elements()),(native_scalar_sql,native_scalar_actual,native_scalar_expected)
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
    print('PASS native public scalar families: 16 composed queries, NULL/three-valued membership, integer division, generic/custom parameter rebinding and overflow recovery',flush=True)
    parameter_sql="SELECT $1::BIGINT AS p,CAST($4 AS INTEGER) AS i,COALESCE($3,'fallback') AS txt,CASE WHEN $2 THEN l.amount+$1 ELSE COALESCE(l.amount,0)-$1 END AS computed,NOT $2 AS inverted FROM business.orders l JOIN business.orders r ON l.user_id=r.user_id WHERE l.user_id<3 AND ($1 IS NULL OR l.amount>$1)"
    parameter_cases=[(0,True,'one',7),(1,False,None,8),(None,True,"空'\\value",None),(-2,None,'two',-7),(100,False,'none',9)]
    for mode in ['force_generic_plan','force_custom_plan']:
        query('SET plan_cache_mode='+mode)
        name='native_'+mode
        query('PREPARE '+name+'(bigint,boolean,text,integer) AS '+parameter_sql)
        for values in parameter_cases:
            arguments=','.join('NULL' if value is None else 'true' if value is True else 'false' if value is False else literal(value) if isinstance(value,str) else str(value) for value in values)
            assert Counter(map(tuple,query('EXECUTE '+name+'('+arguments+')')))==native_expected(parameter_sql,list(values)),(mode,values)
        failed("EXECUTE "+name+"('bad',true,'x',1)",'22P02')
        assert Counter(map(tuple,query('EXECUTE '+name+"(0,true,'one',7)")))==native_expected(parameter_sql,list(parameter_cases[0]))
    query('SET plan_cache_mode=auto')
    query('PREPARE native_lazy(boolean,bigint) AS SELECT CASE WHEN $1 THEN l.user_id ELSE abs($2) END AS chosen,COALESCE(l.amount,abs($2)) AS fallback FROM business.orders l JOIN business.orders r ON l.user_id=r.user_id WHERE l.user_id=1')
    assert query('EXECUTE native_lazy(true,-9223372036854775808)')==[['1','1']]
    _,errors,_,_=client.query('EXECUTE native_lazy(false,-9223372036854775808)');assert errors,errors
    assert query('EXECUTE native_lazy(false,9)')==[['9','1']]
    statement=b'native_typed'
    parse=statement+b'\0'+parameter_sql.encode()+b'\0'+struct.pack('!HIIII',4,20,16,25,23)
    client.socket.sendall(packet(b'P',parse)+packet(b'D',b'S'+statement+b'\0')+packet(b'S'))
    _,errors,statement_desc,_=client.read_until(b'Z');assert not errors and statement_desc,errors
    for number,values in enumerate(parameter_cases):
        for binary_input in [False,True]:
            portal=('native_values_'+str(number)+'_'+str(binary_input)).encode()
            bind=portal+b'\0'+statement+b'\0'+struct.pack('!HHH',1,int(binary_input),4)
            for index,value in enumerate(values):
                raw=None
                if value is not None:
                    if binary_input:raw=struct.pack('!q',value) if index==0 else bytes([int(value)]) if index==1 else value.encode() if index==2 else struct.pack('!i',value)
                    else:raw=('true' if value is True else 'false' if value is False else str(value)).encode()
                bind+=struct.pack('!i',-1 if raw is None else len(raw))+(raw or b'')
            bind+=struct.pack('!H',0)
            client.socket.sendall(packet(b'B',bind)+packet(b'D',b'P'+portal+b'\0')+packet(b'E',portal+b'\0'+struct.pack('!I',0))+packet(b'S'))
            values_rows,errors,portal_desc,_=client.read_until(b'Z')
            assert not errors and portal_desc==statement_desc and Counter(map(tuple,values_rows))==native_expected(parameter_sql,list(values)),(number,binary_input,errors,values_rows)
            client.socket.sendall(packet(b'C',b'P'+portal+b'\0')+packet(b'S'));client.read_until(b'Z')
    print('PASS native expressions and typed text/binary/NULL parameters; stable Describe and cache rebinding',flush=True)
    # Public PG values retain their declared result types across both wire
    # input formats; bound values belong to each Portal, not the template.
    import datetime as native_datetime
    import uuid as native_uuid
    native_type_oids=[1082,2950,17,1083,1114,1184,700,701,1700,20]
    native_types_sql='SELECT $1::DATE AS d,$2::UUID AS u,$3::BYTEA AS b,$4::TIME AS t,$5::TIMESTAMP AS ts,$6::TIMESTAMPTZ AS tz,$7::REAL AS f,$8::DOUBLE PRECISION AS x,CAST($9 AS NUMERIC(18,4)) AS n FROM business.orders WHERE user_id=1 AND user_id=$10'
    native_type_cases=[
        (native_datetime.date(2024,2,29),native_uuid.UUID('00112233-4455-6677-8899-aabbccddeeff'),b'\x00\xff\\A',native_datetime.time(23,59,59,123456),native_datetime.datetime(2024,2,29,12,34,56,123456),native_datetime.datetime.fromisoformat('2024-02-29T18:04:56.123456+05:30'),1.25,-2.5,Decimal('12345.6789'),1),
        (native_datetime.date(1999,12,31),native_uuid.UUID('ffffffff-0000-1111-2222-333333333333'),b'',native_datetime.time(0,0,0,1),native_datetime.datetime(1999,12,31,23,59,59,999999),native_datetime.datetime.fromisoformat('1999-12-31T18:59:59.999999-05:00'),-0.5,0.125,Decimal('-0.0100'),1),
        (None,None,None,None,None,None,None,None,None,1),
        (native_datetime.date(2000,1,1),native_uuid.UUID(int=0),b'not-returned',native_datetime.time(),native_datetime.datetime(2000,1,1),native_datetime.datetime(2000,1,1,tzinfo=native_datetime.timezone.utc),0.0,0.0,Decimal('0.0000'),0)]
    def native_numeric_binary(value):
        spelling=format(abs(value),'f');whole,_,fraction=spelling.partition('.')
        scale=len(fraction);whole=whole.zfill((len(whole)+3)//4*4);fraction=fraction.ljust((len(fraction)+3)//4*4,'0')
        digits=[int(whole[i:i+4]) for i in range(0,len(whole),4)]+[int(fraction[i:i+4]) for i in range(0,len(fraction),4)]
        weight=len(whole)//4-1
        while digits and digits[0]==0:digits.pop(0);weight-=1
        while digits and digits[-1]==0:digits.pop()
        if not digits:weight=0
        return struct.pack('!hhhh',len(digits),weight,0x4000 if value<0 else 0,scale)+b''.join(struct.pack('!h',digit) for digit in digits)
    def native_type_input(value,oid,binary_input):
        if value is None:return None
        if not binary_input:
            return ('\\x'+value.hex() if oid==17 else str(value)).encode()
        if oid==1082:return struct.pack('!i',(value-native_datetime.date(2000,1,1)).days)
        if oid==2950:return value.bytes
        if oid==17:return value
        if oid==1083:return struct.pack('!q',((value.hour*60+value.minute)*60+value.second)*1000000+value.microsecond)
        if oid in [1114,1184]:
            if oid==1184:value=value.astimezone(native_datetime.timezone.utc).replace(tzinfo=None)
            delta=value-native_datetime.datetime(2000,1,1)
            return struct.pack('!q',(delta.days*86400+delta.seconds)*1000000+delta.microseconds)
        if oid==700:return struct.pack('!f',value)
        if oid==701:return struct.pack('!d',value)
        if oid==1700:return native_numeric_binary(value)
        return struct.pack('!q',value)
    def native_type_row(row,oracle=False):
        result=[]
        for value,oid in zip(row,native_type_oids):
            if value is None:result.append(None);continue
            if oid==1082:value=native_datetime.date.fromisoformat(str(value))
            elif oid==2950:value=native_uuid.UUID(str(value))
            elif oid==17:value=bytes.fromhex(value[2:]) if isinstance(value,str) else bytes(value)
            elif oid==1083:value=native_datetime.time.fromisoformat(str(value))
            elif oid in [1114,1184]:
                value=native_datetime.datetime.fromisoformat(str(value))
                if oid==1184:
                    if oracle:
                        assert value.tzinfo is None,('oracle UTC projection is not naive',value)
                        value=value.replace(tzinfo=native_datetime.timezone.utc)
                    else:
                        assert value.tzinfo is not None,('PG TIMESTAMPTZ lost its UTC offset',value)
                        value=value.astimezone(native_datetime.timezone.utc)
            elif oid in [700,701]:value=float(value)
            elif oid==1700:value=Decimal(str(value))
            result.append(value)
        return tuple(result)
    # Avoid Python-wrapper timezone dependencies: SQL resolves the instant,
    # then returns its UTC wall time as TIMESTAMP. PG remains TIMESTAMPTZ.
    native_types_oracle=native_types_sql.replace('business.orders',"read_parquet("+literal(file)+")").replace("$6::TIMESTAMPTZ AS tz","($6::TIMESTAMPTZ AT TIME ZONE 'UTC') AS tz")
    def native_type_expected(values):
        parameters=list(values)
        if parameters[5] is not None:parameters[5]=parameters[5].isoformat()
        return [native_type_row(row,oracle=True) for row in db.execute(native_types_oracle,parameters).fetchall()]
    native_types_statement=b'native_public_types'
    parse=native_types_statement+b'\0'+native_types_sql.encode()+b'\0'+struct.pack('!H',len(native_type_oids))+b''.join(struct.pack('!I',oid) for oid in native_type_oids)
    client.socket.sendall(packet(b'P',parse)+packet(b'D',b'S'+native_types_statement+b'\0')+packet(b'S'))
    _,errors,native_types_desc,_=client.read_until(b'Z');assert not errors and native_types_desc,errors
    descriptor_oids=[];at=2
    for _ in range(struct.unpack_from('!H',native_types_desc)[0]):
        at=native_types_desc.index(b'\0',at)+1;descriptor_oids.append(struct.unpack_from('!I',native_types_desc,at+6)[0]);at+=18
    assert descriptor_oids==native_type_oids[:-1],descriptor_oids
    for zone,cache_mode in [('UTC','force_generic_plan'),('Asia/Kolkata','force_custom_plan')]:
        query('SET plan_cache_mode='+cache_mode+'; SET TIME ZONE '+literal(zone))
        for number,values in enumerate(native_type_cases):
            native_types_expected=native_type_expected(values)
            for binary_input in [False,True]:
                portal=('native_public_'+zone.replace('/','_')+'_'+str(number)+'_'+str(binary_input)).encode()
                bind=portal+b'\0'+native_types_statement+b'\0'+struct.pack('!HHH',1,int(binary_input),len(values))
                for value,oid in zip(values,native_type_oids):
                    raw=native_type_input(value,oid,binary_input);bind+=struct.pack('!i',-1 if raw is None else len(raw))+(raw or b'')
                bind+=struct.pack('!H',0)
                client.socket.sendall(packet(b'B',bind)+packet(b'D',b'P'+portal+b'\0')+packet(b'E',portal+b'\0'+struct.pack('!I',0))+packet(b'S'))
                actual,errors,portal_desc,_=client.read_until(b'Z')
                assert not errors and portal_desc==native_types_desc and [native_type_row(row) for row in actual]==native_types_expected,(zone,number,binary_input,errors,actual,native_types_expected)
                client.socket.sendall(packet(b'C',b'P'+portal+b'\0')+packet(b'S'));client.read_until(b'Z')
    query("SET plan_cache_mode=auto; SET TIME ZONE 'UTC'")
    for number,values in enumerate(native_type_cases[:3]):
        body=native_types_sql
        for index in range(len(values),0,-1):
            value=values[index-1];oid=native_type_oids[index-1]
            spelling='NULL' if value is None else literal('\\x'+value.hex() if oid==17 else str(value))
            body=body.replace('$'+str(index),spelling)
        rows=query(body)
        native_types_expected=native_type_expected(values)
        assert [native_type_row(row) for row in rows]==native_types_expected,(number,rows,native_types_expected)
    print('PASS native public DATE/UUID/BYTEA/TIME/TIMESTAMP/TIMESTAMPTZ/FLOAT/DOUBLE/DECIMAL literals and 16 typed text/binary/NULL Portal bindings with stable Describe and time-zone rebinding',flush=True)
