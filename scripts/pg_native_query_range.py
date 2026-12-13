"""Native PG range scenarios, independent of other scenario sessions."""
from decimal import Decimal
import json
import struct
from test_pg_custom_scan import packet

def run_range(*, assert_composition, client, literal, native_advanced_check, native_expected, native_files, native_oracle, query, root):
    query('CREATE ROLE native_window_reader; GRANT USAGE ON SCHEMA business TO native_window_reader')
    native_range_from=' FROM business.native_range_values'
    numeric_noop=[]
    for numeric_noop_sql,numeric_noop_reference in [
        ('SELECT id,CAST(n AS NUMERIC) AS n FROM business.native_range_values ORDER BY id','SELECT id,n FROM business.native_range_values ORDER BY id'),
        ('SELECT CAST(n AS NUMERIC) AS value,count(*) FROM business.native_range_values GROUP BY CAST(n AS NUMERIC) ORDER BY value NULLS FIRST','SELECT n AS value,count(*) FROM business.native_range_values GROUP BY n ORDER BY value NULLS FIRST')]:
        # PG's unspecified same-NUMERIC cast supplies no scale boundary.
        numeric_noop_reference=numeric_noop_reference.replace('business.native_range_values','read_parquet('+literal(native_files['native_range_values'])+')')
        numeric_noop.append(native_oracle(numeric_noop_sql,reference=numeric_noop_reference))
    (root/'native-unconstrained-numeric-cast.json').write_text(json.dumps(numeric_noop,indent=2)+'\n')
    native_range_cases=[]
    for native_range_order,native_range_offset in [('id','1::BIGINT'),('r','0.5::REAL'),('n','0.125::NUMERIC'),('n','0::NUMERIC'),('n','NULL::NUMERIC')]:
        for native_range_direction in ['ASC','DESC']:
            native_range_cases.append('SELECT id,count(*) OVER (PARTITION BY g ORDER BY '+native_range_order+' '+native_range_direction+' NULLS FIRST RANGE BETWEEN '+native_range_offset+' PRECEDING AND CURRENT ROW EXCLUDE TIES) AS n'+native_range_from)
    for direction in ('ASC','DESC'):
        time_range=('SELECT id,count(*) OVER (PARTITION BY g ORDER BY t '+direction+
                    " NULLS LAST RANGE BETWEEN INTERVAL '2 hours' PRECEDING AND INTERVAL '2 hours' "
                    'FOLLOWING EXCLUDE CURRENT ROW) AS n'+native_range_from)
        # Noon plus/minus two hours cannot wrap. The subset also keeps a NULL peer.
        native_advanced_check(time_range+' WHERE id IN (4,5)')
        try:
            native_expected(time_range)
        except Exception as oracle_error:
            _,errors,_,_=client.query(time_range)
            message=next((text for text in ('Invalid RANGE PRECEDING value','Invalid RANGE FOLLOWING value')
                          if text in str(oracle_error)),None)
            assert message and errors and errors[0]['C']!='0A000' and message in errors[0]['M'],(time_range,oracle_error,errors)
        else:
            native_advanced_check(time_range)
        assert_composition(query('SELECT lemo_compile('+literal(time_range)+')')[0][0])
    for native_range_key,native_range_interval in [('d',"INTERVAL '1 month'"),('ts',"INTERVAL '1 month 1 day'"),('tz',"INTERVAL '1 day'")]:
        for native_range_direction in ['ASC','DESC']:
            native_range_cases.append('SELECT id,count(*) OVER (PARTITION BY g ORDER BY '+native_range_key+' '+native_range_direction+' NULLS LAST RANGE BETWEEN '+native_range_interval+' PRECEDING AND '+native_range_interval+' FOLLOWING EXCLUDE CURRENT ROW) AS n'+native_range_from)
    native_range_cases.extend([
        'SELECT user_id,CAST(sum(amount) OVER (PARTITION BY user_id ORDER BY amount RANGE BETWEEN 1 PRECEDING AND CURRENT ROW) AS NUMERIC(38,0)) AS total FROM business.native_values',
        "SELECT id,count(*) OVER (ORDER BY ts RANGE BETWEEN (INTERVAL '1 month'+INTERVAL '2 days') PRECEDING AND CURRENT ROW) AS n"+native_range_from,
        'SELECT id,count(*) OVER (PARTITION BY g ORDER BY n RANGE BETWEEN 1::NUMERIC PRECEDING AND CURRENT ROW) AS n,rank() OVER (PARTITION BY n ORDER BY id) AS r'+native_range_from,
        'SELECT id,count(*) OVER (ORDER BY n RANGE BETWEEN 2::NUMERIC FOLLOWING AND 1::NUMERIC FOLLOWING) AS n'+native_range_from,
        'WITH q AS MATERIALIZED (SELECT id,g,n'+native_range_from+') SELECT id,count(*) OVER (PARTITION BY g ORDER BY n RANGE BETWEEN 1::NUMERIC PRECEDING AND CURRENT ROW) AS n FROM q',
        'SELECT id,count(*) OVER (ORDER BY n RANGE BETWEEN 1::NUMERIC PRECEDING AND CURRENT ROW) AS n'+native_range_from+' EXCEPT ALL SELECT user_id,count(*) OVER (ORDER BY amount RANGE BETWEEN 1 PRECEDING AND CURRENT ROW) AS n FROM business.native_empty',
        'SELECT l.id,r.id AS rid,count(*) OVER (PARTITION BY l.g ORDER BY r.n RANGE BETWEEN 1::NUMERIC PRECEDING AND CURRENT ROW) AS n FROM business.native_range_values l JOIN business.native_range_values r ON l.g=r.g',
        'SELECT g,n,count(*) OVER (ORDER BY n RANGE BETWEEN 1 PRECEDING AND CURRENT ROW) AS peers FROM (SELECT g,count(*) AS n'+native_range_from+' GROUP BY g) q',
        "SELECT user_id,count(*) OVER (ORDER BY amount RANGE BETWEEN NULL::BIGINT PRECEDING AND CURRENT ROW) AS n FROM business.native_empty"])
    for native_range_body in native_range_cases:
        native_advanced_check(native_range_body)
        native_range_wire=query('SELECT lemo_compile('+literal(native_range_body)+')')[0][0]
        assert_composition(native_range_wire)
        # Bound offset zero or optimized-away windows may downgrade.
    native_range_parameter='SELECT id,count(*) OVER (PARTITION BY g ORDER BY n RANGE BETWEEN $1::NUMERIC PRECEDING AND CURRENT ROW EXCLUDE TIES) AS n'+native_range_from
    native_range_interval_parameter='SELECT id,count(*) OVER (PARTITION BY g ORDER BY ts RANGE BETWEEN $1::INTERVAL PRECEDING AND $1::INTERVAL FOLLOWING) AS n'+native_range_from
    for native_range_cache in ['force_generic_plan','force_custom_plan']:
        native_range_name='native_range_'+native_range_cache
        query('SET plan_cache_mode='+native_range_cache+'; PREPARE '+native_range_name+'(numeric) AS '+native_range_parameter)
        for native_range_value in [None,Decimal('1.5'),Decimal('0.125'),Decimal('0')]:
            native_range_arg='NULL' if native_range_value is None else str(native_range_value)
            native_advanced_check(native_range_parameter,[native_range_value],query('EXECUTE '+native_range_name+'('+native_range_arg+')'))
        native_range_interval_name='native_range_interval_'+native_range_cache
        query('PREPARE '+native_range_interval_name+'(interval) AS '+native_range_interval_parameter)
        for native_range_value in [None,'1 month','2 days 03:00:00','0 seconds']:
            native_range_arg='NULL' if native_range_value is None else literal(native_range_value)
            native_advanced_check(native_range_interval_parameter,[native_range_value],query('EXECUTE '+native_range_interval_name+'('+native_range_arg+')'))
        query('SET plan_cache_mode=auto')
    # Check actual native consumption of negative offsets, including
    # empty/LIMIT-zero domains, instead of PG's historical frame guard.
    for native_range_suffix in ['', ' WHERE false',' LIMIT 0']:
        native_range_body='SELECT id,count(*) OVER (ORDER BY n RANGE BETWEEN -1::NUMERIC PRECEDING AND CURRENT ROW) AS n'+native_range_from+native_range_suffix
        native_range_reference_error=None
        try:native_range_expected=native_expected(native_range_body)
        except Exception as native_range_error:native_range_reference_error=str(native_range_error)
        native_range_actual,native_range_errors,_,_=client.query(native_range_body)
        if native_range_reference_error:
            assert native_range_errors and native_range_errors[0]['C']!='0A000',(native_range_body,native_range_reference_error,native_range_errors,native_range_actual)
        else:
            assert not native_range_errors,(native_range_body,native_range_errors,native_range_actual)
            native_advanced_check(native_range_body,actual=native_range_actual)
    for native_range_infinity in ['infinity','-infinity']:
        _,native_range_errors,_,_=client.query('EXECUTE native_range_interval_force_generic_plan('+literal(native_range_infinity)+')')
        assert native_range_errors and native_range_errors[0]['C']=='0A000',native_range_errors
    native_range_statement=b'native_range_describe'
    native_range_sql='SELECT id,count(*) OVER (ORDER BY n RANGE BETWEEN $1::NUMERIC PRECEDING AND CURRENT ROW) AS n'+native_range_from
    client.socket.sendall(packet(b'P',native_range_statement+b'\0'+native_range_sql.encode()+b'\0'+struct.pack('!HI',1,1700))+packet(b'D',b'S'+native_range_statement+b'\0')+packet(b'S'))
    _,native_range_errors,native_range_desc,_=client.read_until(b'Z')
    assert not native_range_errors and native_range_desc,native_range_errors
    native_range_oids=[];native_range_at=2
    for _ in range(struct.unpack_from('!H',native_range_desc)[0]):
        native_range_at=native_range_desc.index(b'\0',native_range_at)+1
        native_range_oids.append(struct.unpack_from('!I',native_range_desc,native_range_at+6)[0]);native_range_at+=18
    assert native_range_oids==[20,20],native_range_oids
    for native_range_number,native_range_value in enumerate([None,'1.5','0.125']):
        native_range_portal=('native_range_portal_'+str(native_range_number)).encode();native_range_raw=None if native_range_value is None else native_range_value.encode()
        native_range_bind=native_range_portal+b'\0'+native_range_statement+b'\0'+struct.pack('!HH',0,1)+struct.pack('!i',-1 if native_range_raw is None else len(native_range_raw))+(native_range_raw or b'')+struct.pack('!H',0)
        client.socket.sendall(packet(b'B',native_range_bind)+packet(b'D',b'P'+native_range_portal+b'\0')+packet(b'E',native_range_portal+b'\0'+struct.pack('!I',0))+packet(b'S'))
        native_range_rows,native_range_errors,native_range_portal_desc,_=client.read_until(b'Z')
        assert not native_range_errors and native_range_portal_desc==native_range_desc,(native_range_errors,native_range_portal_desc)
        native_advanced_check(native_range_sql,[None if native_range_value is None else Decimal(native_range_value)],native_range_rows)
        client.socket.sendall(packet(b'C',b'P'+native_range_portal+b'\0')+packet(b'S'));client.read_until(b'Z')
    query('GRANT SELECT ON business.native_range_values TO native_window_reader; SET ROLE native_window_reader; PREPARE native_range_acl AS SELECT count(*) OVER (ORDER BY n RANGE BETWEEN 0.125::NUMERIC PRECEDING AND CURRENT ROW) FROM business.native_range_values')
    assert query('EXECUTE native_range_acl')
    query('RESET ROLE; REVOKE SELECT ON business.native_range_values FROM native_window_reader; SET ROLE native_window_reader')
    _,native_range_permission,_,_=client.query('EXECUTE native_range_acl')
    assert native_range_permission and native_range_permission[0]['C']=='42501',native_range_permission
    query('RESET ROLE')
    print('PASS native typed RANGE numeric/calendar offsets: NULL peers, native negative demand, scale/interval rebinding, consumers, stable Describe and ACL',flush=True)
