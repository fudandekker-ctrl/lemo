"""Native PG parameters scenarios, independent of other scenario sessions."""
from collections import Counter
import struct
from test_pg_custom_scan import packet

def run_parameters(*, client, failed, literal, native_expected, query):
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
