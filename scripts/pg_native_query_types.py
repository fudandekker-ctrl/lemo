"""Native PG types scenarios, independent of other scenario sessions."""
from decimal import Decimal
import struct
from test_pg_custom_scan import packet

def run_types(*, client, db, file, literal, query):
    derived_sum = (
        "SELECT s.total FROM (SELECT sum(amount) AS total FROM business.orders) s "
        "ORDER BY s.total"
    )
    expected = db.execute("SELECT sum(amount) FROM read_parquet(" + literal(file) + ")").fetchone()[0]
    statement = b"derived_sum_type"
    client.socket.sendall(
        packet(b"P", statement + b"\0" + derived_sum.encode() + b"\0" + struct.pack("!H", 0))
        + packet(b"D", b"S" + statement + b"\0")
        + packet(b"S")
    )
    _, errors, prepared_description, _ = client.read_until(b"Z")
    assert not errors and prepared_description, errors
    rows, errors, description, _ = client.query(derived_sum)
    assert not errors and rows == [[str(expected)]], (rows, errors)
    for metadata in (prepared_description, description):
        field = metadata.index(b"\0", 2) + 1
        assert struct.unpack_from("!I", metadata, field + 6)[0] == 1700
        assert struct.unpack_from("!i", metadata, field + 12)[0] == (38 << 16) + 4
    print("PASS derived integer SUM with PG NUMERIC(38,0) output", flush=True)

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
