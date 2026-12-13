"""Native PG protocol scenarios, independent of other scenario sessions."""
from collections import Counter
import struct
import time
from test_pg_custom_scan import packet
from plan_description import stage_sections,first_task_id

def run_protocol(*, client, distributed_explain, expected, query, root, sql, subcase=None):
    def check_portal_suspension_and_resume():
        query('BEGIN READ ONLY')
        parse=b'native_stmt\0'+sql.encode()+b'\0'+struct.pack('!H',0)
        bind=b'native_portal\0native_stmt\0'+struct.pack('!HHH',0,0,0)
        execute=lambda n:packet(b'E',b'native_portal\0'+struct.pack('!I',n))
        client.socket.sendall(packet(b'P',parse)+packet(b'B',bind)+packet(b'D',b'Pnative_portal\0')+execute(2)+packet(b'H'))
        first,errors,_,terminal=client.read_until(b's');assert not errors and terminal==b's' and len(first)==2,(errors,terminal)
        client.socket.sendall(execute(0)+packet(b'H'));rest,errors,_,terminal=client.read_until(b's');assert not errors and terminal==b'C',(errors,terminal)
        client.socket.sendall(packet(b'S'));client.read_until(b'Z');query('ROLLBACK')
        assert Counter(map(tuple,first+rest))==Counter(map(tuple,expected))

    def check_cancel_hot_join_and_recover_connection():
        hot='SELECT l.amount,r.amount FROM business.native_hot l JOIN business.native_hot r ON l.user_id=r.user_id'
        hot_physical=distributed_explain(hot)
        native_hot_stage=int(hot_physical.split('\nresult_stage ',1)[1].splitlines()[0])
        # Observe a real result-stage task from the current plan before cancelling.
        result_section=next(s for s in stage_sections(hot_physical) if int(s.split()[0])==native_hot_stage)
        native_hot_bucket=first_task_id(result_section)
        native_dispatch_offsets={path:path.stat().st_size for path in (root/'master').rglob('scheduling.log')}
        client.socket.sendall(packet(b'Q',hot.encode()+b'\0'))
        deadline=time.monotonic()+10
        while time.monotonic()<deadline:
            fresh=''.join(path.read_text()[native_dispatch_offsets.get(path,0):] for path in (root/'master').rglob('scheduling.log'))
            if '-stage-'+str(native_hot_stage)+'-task-'+str(native_hot_bucket)+'-' in fresh:break
            time.sleep(.005)
        else:raise AssertionError('native Join consumer was not dispatched before cancellation')
        client.cancel();_,errors,_,_=client.read_until(b'Z')
        assert errors and errors[0]['C']=='57014',errors
        assert query('SELECT 42')==[['42']]
        assert Counter(map(tuple,query(sql)))==Counter(map(tuple,expected))
        stats=dict(item.split('=') for item in query('SELECT lemo_execution_stats()')[0][0].split())
        assert stats['executor_entries']=='0' and stats['custom_scan_plans']=='0',stats
        assert query('SELECT 1')==[['1']]
        assert query('SELECT COUNT(*) FROM business.orders')==[['1000']]

    checks = {
        'portal_suspension_and_resume': check_portal_suspension_and_resume,
        'cancel_hot_join_and_recover_connection': check_cancel_hot_join_and_recover_connection,
    }
    for check in (subcase,) if subcase else checks:
        checks[check]()
