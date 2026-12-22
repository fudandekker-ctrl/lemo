"""Native PG protocol scenarios, independent of other scenario sessions."""
from collections import Counter
import json
import struct
import time
from test_pg_custom_scan import packet
from plan_description import stage_sections,first_task_id
from rpc_fixture import observe_queries

def run_protocol(*, client, distributed_explain, endpoint, expected, query, root, sql, subcase=None):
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
        distributed_explain(hot)
        existing_queries=set(observe_queries(endpoint))
        # Execution-time planning can coalesce the EXPLAIN stages. Match the
        # new query's actual result stage and dispatch before cancelling.
        native_dispatch_offsets={path:path.stat().st_size for path in (root/'master').rglob('scheduling.log')}
        client.socket.sendall(packet(b'Q',hot.encode()+b'\0'))
        deadline=time.monotonic()+10
        while time.monotonic()<deadline:
            observed=observe_queries(endpoint)
            active=set(observed)-existing_queries
            assert len(active)<=1,active
            if active:
                request_id=next(iter(active))
                physical=observed[request_id].execution_plan
                if '\nresult_stage ' in physical:
                    stage=int(physical.split('\nresult_stage ',1)[1].splitlines()[0])
                    section=next(s for s in stage_sections(physical) if int(s.split()[0])==stage)
                    task=first_task_id(section)
                    records=[]
                    for path in (root/'master').rglob('scheduling.log'):
                        fresh=path.read_text()[native_dispatch_offsets.get(path,0):].rpartition('\n')[0]
                        records.extend(json.loads(line) for line in fresh.splitlines() if line.startswith('{'))
                    if any(record.get('event')=='dispatch' and record.get('request_id')==request_id and
                           record.get('stage_id')==stage and record.get('task_id')==task for record in records):
                        break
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
