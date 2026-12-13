"""Parameter acceptance cases run inside the real resident PG integration test."""
import struct
from test_pg_custom_scan import packet


PARAMETER_CASES = (
    'parameter_inference_custom_plan', 'parameter_inference_generic_plan', 'parameter_inference_auto', 'range_binary_broadcast_format',
    'invalid_bigint_text', 'bigint_text_overflow', 'incorrect_bind_arity', 'invalid_bigint_binary_width',
    'aggregate_having_parameter', 'is_null_parameter', 'join_parameter', 'mixed_bind_formats_in_join',
    'floating_parameter', 'unsupported_array_parameter', 'projected_parameter', 'sql_prepare_reuse_and_explain',
    'integer_text_binary_null', 'boolean_text_binary_null', 'text_text_binary_null', 'date_text_binary_null',
    'boolean_false', 'text_literal_and_empty', 'date_input_style', 'date_infinity_rejected',
    'oversized_text', 'numeric_predicate_text_binary_and_special_values', 'numeric_projection_and_describe', 'interleaved_portals_share_plan',
    'rollback_closes_suspended_portal', 'close_releases_suspended_portal', 'rollback_failed_bind_savepoint', 'interleaved_text_portals',
)


def check_parameters(client,query,failed,stats,empty_registry,native=False,*, subcase=None):
    if subcase is not None and subcase not in PARAMETER_CASES:
        raise ValueError(f'unknown parameter protocol subcase: {subcase}')
    def parse(name,sql,types=()):
        body=name.encode()+b'\0'+sql.encode()+b'\0'+struct.pack('!H',len(types))+b''.join(struct.pack('!I',t) for t in types)
        client.socket.sendall(packet(b'P',body)+packet(b'S'))
        rows,errors,_,_=client.read_until(b'Z');assert not errors,(sql,errors,rows)
    def bind(portal,name,values,formats=()):
        return packet(b'B',portal.encode()+b'\0'+name.encode()+b'\0'+struct.pack('!H',len(formats))+b''.join(struct.pack('!H',f) for f in formats)+struct.pack('!H',len(values))+b''.join(struct.pack('!i',-1) if v is None else struct.pack('!i',len(v))+v for v in values)+struct.pack('!H',0))
    def execute(portal,n=0):return packet(b'E',portal.encode()+b'\0'+struct.pack('!I',n))
    def bound(name,values,expected,formats=()):
        client.socket.sendall(bind('',name,values,formats)+execute('')+packet(b'S'))
        rows,errors,_,_=client.read_until(b'Z');assert not errors and rows==expected,(name,values,rows,errors)
    def bind_error(name,values,state,formats=()):
        client.socket.sendall(bind('',name,values,formats)+execute('')+packet(b'S'))
        _,errors,_,_=client.read_until(b'Z');assert errors and errors[0]['C']==state,(name,errors)
        assert query('SELECT 1')==[['1']];empty_registry()

    before=stats()
    # PG inference, one repeated parameter and custom/generic plan selection.
    range_cases = (
        'parameter_inference_custom_plan', 'parameter_inference_generic_plan',
        'parameter_inference_auto', 'range_binary_broadcast_format',
        'invalid_bigint_text', 'bigint_text_overflow', 'incorrect_bind_arity', 'invalid_bigint_binary_width',
        'rollback_closes_suspended_portal', 'rollback_failed_bind_savepoint',
    )
    if subcase is None or subcase in range_cases:
        parse('p_range','SELECT COUNT(*) FROM business.orders WHERE user_id >= $1 AND user_id < $2 AND user_id >= $1')
    for case_id, mode in (
        ('parameter_inference_custom_plan', 'force_custom_plan'),
        ('parameter_inference_generic_plan', 'force_generic_plan'),
        ('parameter_inference_auto', 'auto'),
    ):
        if subcase not in (None, case_id):
            continue
        query('SET plan_cache_mode='+mode)
        for lo,hi in ((0,4),(7,10),(-5,2),(997,1002),(0,0),(999,1000),(13,19)):
            bound('p_range',[str(lo).encode(),str(hi).encode()],[[str(max(0,min(1000,hi)-max(0,lo)))]])
        bound('p_range',[None,b'10'],[['0']])
        query('SET plan_cache_mode=auto')
    if subcase in (None, 'range_binary_broadcast_format'):
        bound('p_range',[struct.pack('!q',4),struct.pack('!q',9)],[['5']],(1,))
    if subcase in (None, 'invalid_bigint_text'):
        bind_error('p_range',[b'bad',b'3'],'22P02')
    if subcase in (None, 'bigint_text_overflow'):
        bind_error('p_range',[b'9223372036854775808',b'3'],'22003')
    if subcase in (None, 'incorrect_bind_arity'):
        bind_error('p_range',[b'1'],'08P01')
    if subcase in (None, 'invalid_bigint_binary_width'):
        bind_error('p_range',[b'bad',struct.pack('!q',3)],'08P01',(1,))
    # Explicit and inferred int4, bool, Unicode text, date and integral numeric.
    typed=[('i4','id = $1',23,b'4',struct.pack('!i',4),'1'),
           ('bool','active = $1',16,b't',b'\x01','10'),
           ('text','label = $1',25,'你好'.encode(),'你好'.encode(),'18'),
           ('date','day = $1',1082,b'2026-10-23',struct.pack('!i',9792),'23')]
    import datetime
    typed[-1]=(*typed[-1][:4],struct.pack('!i',(datetime.date(2026,10,23)-datetime.date(2000,1,1)).days),'23')
    for name,predicate,oid,text,binary,n in typed:
        case_id = {'i4': 'integer', 'bool': 'boolean', 'text': 'text', 'date': 'date'}[name] + '_text_binary_null'
        extra_cases = {
            'i4': (), 'bool': ('boolean_false',),
            'text': ('text_literal_and_empty', 'oversized_text', 'interleaved_text_portals'),
            'date': ('date_input_style', 'date_infinity_rejected'),
        }
        if subcase is not None and subcase not in (case_id, *extra_cases[name]):
            continue
        parse('p_'+name,'SELECT COUNT(*) FROM business.items WHERE '+predicate,(oid,))
        if subcase in (None, case_id):
            bound('p_'+name,[text],[[n]])
            bound('p_'+name,[binary],[[n]],(1,))
            bound('p_'+name,[None],[['0']])
            bound('p_'+name,[None],[['0']],(1,))
    if subcase in (None, 'boolean_false'):
        bound('p_bool',[b'f'],[['9']]);bound('p_bool',[b'\x00'],[['9']],(1,))
    if subcase in (None, 'text_literal_and_empty'):
        bound('p_text',[b"' OR true --"],[['0']]);bound('p_text',[b''],[['0']])
    if subcase in (None, 'date_input_style'):
        query("SET DateStyle='SQL, DMY'");bound('p_date',[b'23/10/2026'],[['23']]);query("SET DateStyle='ISO, MDY'")
    if subcase in (None, 'date_infinity_rejected'):
        bind_error('p_date',[b'infinity'],'0A000')
    if subcase in (None, 'oversized_text'):
        bind_error('p_text',[b'x'*16385],'0A000')
    if subcase in (None, 'aggregate_having_parameter'):
        parse('p_having','SELECT COUNT(*) FROM business.orders HAVING COUNT(*) > $1')
        bound('p_having',[b'999'],[['1000']]);bound('p_having',[b'1000'],[]);bound('p_having',[None],[])
    if subcase in (None, 'numeric_predicate_text_binary_and_special_values'):
        parse('p_numeric','SELECT SUM(amount) FROM business.orders HAVING SUM(amount)>$1',(1700,))
        bound('p_numeric',[b'0'],[['428429']])
        # PG numeric wire: ndigits, weight, sign, dscale, base-10000 digits.
        bound('p_numeric',[struct.pack('!hhhhH',1,0,0,0,1)],[['428429']],(1,))
        bound('p_numeric',[None],[])
        bind_error('p_numeric',[b'1.5'],'0A000');bind_error('p_numeric',[b'NaN'],'0A000');bind_error('p_numeric',[b'Infinity'],'0A000');bind_error('p_numeric',[b'-Infinity'],'0A000')
    if subcase in (None, 'numeric_projection_and_describe'):
        if native:
            sql='SELECT $1 AS value FROM business.orders WHERE user_id=1'
            body=b'p_numeric_unconstrained\0'+sql.encode()+b'\0'+struct.pack('!HI',1,1700)
            client.socket.sendall(packet(b'P',body)+packet(b'S'))
            rows,issues,_,_=client.read_until(b'Z')
            assert not rows and issues and issues[0]['C']=='0A000' and 'numeric_output_typmod' in issues[0]['M'],(sql,rows,issues)
            # Native public DECIMAL results have a fixed scale before any Bind.
            # Unconstrained NUMERIC remains tested above as an integral predicate parameter.
            parse('p_numeric_projection','SELECT CAST($1 AS numeric(18,2)) AS value FROM business.orders WHERE user_id=1',(1700,))
            client.socket.sendall(packet(b'D',b'Sp_numeric_projection\0')+packet(b'S'))
            _,errors,description,_=client.read_until(b'Z');assert not errors and description,(errors,description)
            offset=description.index(b'\0',2)+1
            assert struct.unpack_from('!I',description,offset+6)[0]==1700 and struct.unpack_from('!i',description,offset+12)[0]==((18<<16)|2)+4,description
            bound('p_numeric_projection',[b'1.0'],[['1.00']])
            bound('p_numeric_projection',[b'1.5'],[['1.50']])
            bound('p_numeric_projection',[struct.pack('!hhhhH',1,0,0,0,1)],[['1.00']],(1,))
            bound('p_numeric_projection',[None],[[None]])
            for value in [b'NaN',b'Infinity',b'-Infinity']:bind_error('p_numeric_projection',[value],'0A000')
            client.socket.sendall(bind('','p_numeric_projection',[b'10000000000000000.00'])+execute('')+packet(b'S'))
            rows,errors,_,_=client.read_until(b'Z');assert not rows and errors,(rows,errors)
            empty_registry()
        else:
            parse('p_numeric_projection','SELECT $1 AS value FROM business.orders WHERE user_id=1',(1700,))
            bound('p_numeric_projection',[b'1.0'],[['1']])
            bind_error('p_numeric_projection',[b'1.5'],'0A000')

    if subcase in (None, 'is_null_parameter'):
        parse('p_null','SELECT COUNT(*) FROM business.orders WHERE $1 IS NULL',(20,))
        bound('p_null',[None],[['1000']]);bound('p_null',[b'1'],[['0']])
    if subcase in (None, 'join_parameter'):
        parse('p_join','SELECT COUNT(*) FROM business.orders l JOIN business.orders r ON l.user_id=r.user_id WHERE l.user_id>$1')
        bound('p_join',[b'995'],[['4']]);bound('p_join',[None],[['0']])
    if subcase in (None, 'mixed_bind_formats_in_join'):
        parse('p_join_types','SELECT COUNT(*) FROM business.items l JOIN business.items r ON l.id=r.id WHERE l.label=$1 AND r.active=$2 AND l.day=$3')
        bound('p_join_types',['你好'.encode(),b'\x01',typed[-1][4]],[['8']],(0,1,1))
        bound('p_join_types',[None,b't',b'2026-10-23'],[['0']])
    if subcase in (None, 'floating_parameter'):
        query('PREPARE floating(double precision) AS SELECT user_id FROM business.orders WHERE user_id>$1 ORDER BY user_id')
        assert query('EXECUTE floating(997.5)')==[['998'],['999']]
        query('DEALLOCATE floating')
    if subcase in (None, 'unsupported_array_parameter'):
        failed('PREPARE unsupported_array(bigint[]) AS SELECT user_id FROM business.orders WHERE $1 IS NULL','0A000')
    if subcase in (None, 'projected_parameter'):
        query('PREPARE projected(bigint) AS SELECT $1 FROM business.orders')
        projected=query('EXECUTE projected(1)');assert len(projected)==1000 and all(row==['1'] for row in projected);query('DEALLOCATE projected')
    if subcase in (None, 'sql_prepare_reuse_and_explain'):
        query('PREPARE p_sql AS SELECT COUNT(*) FROM business.orders WHERE user_id>$1')
        for value,n in ((996,3),(997,2),(998,1),(999,0),(9999,0),(0,999)):
            assert query('EXECUTE p_sql('+str(value)+')')==[[str(n)]]
        assert query('EXECUTE p_sql(NULL)')==[['0']]
        failed("EXECUTE p_sql('bad')",'22P02');assert query('EXECUTE p_sql(999)')==[['0']]
        assert query('EXPLAIN EXECUTE p_sql(999)')
        assert query('EXPLAIN ANALYZE EXECUTE p_sql(999)')
        query('DEALLOCATE p_sql')
    row_portal_cases = (
        'interleaved_portals_share_plan', 'rollback_closes_suspended_portal', 'close_releases_suspended_portal',
    )
    if subcase is None or subcase in row_portal_cases:
        parse('p_rows','SELECT user_id FROM business.orders WHERE user_id>=$1 AND user_id<$2')

    def fetch(portal,n):
        client.socket.sendall(execute(portal,n)+packet(b'H'))
        rows,errors,_,kind=client.read_until(b's');assert not errors,errors
        return rows,kind

    if subcase in (None, 'interleaved_portals_share_plan'):
        query('BEGIN READ ONLY');initial=stats()
        client.socket.sendall(bind('pa','p_rows',[b'2',b'7'])+bind('pb','p_rows',[b'10',b'13'])+packet(b'D',b'Ppa\0')+packet(b'S'))
        _,errors,desc,_=client.read_until(b'Z');assert not errors and desc,errors
        empty_registry();started=stats();assert started['portal_starts']==initial['portal_starts']+2
        a,kind=fetch('pa',2);assert len(a)==2 and kind==b's'
        b,kind=fetch('pb',1);assert len(b)==1 and kind==b's'
        tail,kind=fetch('pa',0);assert kind==b'C' and sorted(int(r[0]) for r in a+tail)==list(range(2,7))
        tail,kind=fetch('pb',0);assert kind==b'C' and sorted(int(r[0]) for r in b+tail)==list(range(10,13))
        client.socket.sendall(packet(b'C',b'Ppa\0')+packet(b'C',b'Ppb\0')+packet(b'S'));_,errors,_,_=client.read_until(b'Z');assert not errors,errors
        query('COMMIT');empty_registry();assert stats()['portal_starts']==initial['portal_starts']+2

    if subcase in (None, 'rollback_closes_suspended_portal'):
        query('BEGIN READ ONLY')
        client.socket.sendall(bind('rollback_param','p_rows',[b'0',b'20'])+execute('rollback_param',1)+packet(b'H'))
        rows,errors,_,kind=client.read_until(b's');assert not errors and len(rows)==1 and kind==b's'
        client.socket.sendall(packet(b'S'));client.read_until(b'Z');query('ROLLBACK');empty_registry()
        bound('p_range',[b'1',b'3'],[['2']])
    if subcase in (None, 'close_releases_suspended_portal'):
        query('BEGIN READ ONLY')
        client.socket.sendall(bind('close_param','p_rows',[b'0',b'20'])+execute('close_param',1)+packet(b'H'))
        rows,errors,_,kind=client.read_until(b's');assert not errors and len(rows)==1 and kind==b's'
        client.socket.sendall(packet(b'C',b'Pclose_param\0')+packet(b'S'));_,errors,_,_=client.read_until(b'Z');assert not errors,errors
        empty_registry();query('COMMIT')
    if subcase in (None, 'rollback_failed_bind_savepoint'):
        query('BEGIN READ ONLY; SAVEPOINT bind_failure')
        client.socket.sendall(bind('bad_parameter','p_range',[b'bad',b'3'])+packet(b'S'))
        _,errors,_,_=client.read_until(b'Z');assert errors and errors[0]['C']=='22P02',errors
        empty_registry();query('ROLLBACK TO SAVEPOINT bind_failure')
        bound('p_range',[b'1',b'3'],[['2']]);query('COMMIT')
    if subcase in (None, 'interleaved_text_portals'):
        query('BEGIN READ ONLY')
        client.socket.sendall(bind('text_a','p_text',['你好'.encode()])+bind('text_b','p_text',[b''])+packet(b'S'))
        _,errors,_,_=client.read_until(b'Z');assert not errors,errors
        assert fetch('text_b',0)[0]==[['0']] and fetch('text_a',0)[0]==[['18']]
        client.socket.sendall(packet(b'S'));client.read_until(b'Z');query('COMMIT');empty_registry()
    after=stats();assert after['executor_entries']==before['executor_entries']==0 and after['custom_scan_plans']==0,after
    return {
        'before': before, 'after': after, 'selected_case': subcase, 'external_parameters': True,
        'text_binary_null': subcase is None or subcase.endswith('_text_binary_null'),
        'portal_isolation': subcase in (None, 'interleaved_portals_share_plan', 'interleaved_text_portals'),
        'numeric_projection_contract': (
            'fixed NUMERIC(18,2), stable Describe, fractional values admitted at explicit scale'
            if native else 'unconstrained integral NUMERIC projection'
        ) if subcase in (None, 'numeric_projection_and_describe') else None,
    }
