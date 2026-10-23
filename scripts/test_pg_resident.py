#!/usr/bin/env python3
"""Actual resident PG Portal engine -> owned plan -> master/Worker -> native rows."""
import argparse
import getpass
import ctypes
import os
import json
import sys
import signal
import shutil
from collections import Counter
from pathlib import Path
import socket
import struct
import subprocess
import tempfile
import time
import duckdb
from test_pg_custom_scan import Client,packet
from test_worker_resources import rpc
ROOT=Path(__file__).resolve().parents[1]

def literal(s):return "'"+str(s).replace("'","''")+"'"

def main():
    parser=argparse.ArgumentParser(description=__doc__);parser.add_argument('executable',type=Path);parser.add_argument('deps',type=Path);parser.add_argument('module',type=Path)
    args=parser.parse_args();assert os.environ.get('CSPARK_PRIVATE_PG_DEBUG')!='1';binary=args.executable.resolve();install=args.deps.resolve()/'install';module=args.module.resolve()
    root=Path(tempfile.mkdtemp(prefix='pg-resident-',dir=ROOT/'runs'));frontend=root/'frontend';sockets=Path(tempfile.mkdtemp(prefix='cspark-resident-'))
    print('artifacts='+str(root),flush=True)
    children=[];logs=[];started=False;clients=[]
    def run(argv):
        p=subprocess.run(list(map(str,argv)),capture_output=True,text=True,timeout=30)
        if p.returncode:raise RuntimeError(str(argv)+'\n'+p.stdout+p.stderr)
        return p.stdout
    def start(argv,label):
        path=root/(label+'.log');log=path.open('w');logs.append(log);p=subprocess.Popen(list(map(str,argv)),stdout=log,stderr=log);children.append(p)
        deadline=time.monotonic()+15
        while time.monotonic()<deadline:
            if p.poll() is not None:raise RuntimeError(path.read_text())
            for line in path.read_text().splitlines():
                if line.startswith(label+'='):return line.split()[0].split('=',1)[1]
            time.sleep(.02)
        raise RuntimeError('startup deadline '+str(path))
    try:
        file=root/'source.parquet';db=duckdb.connect();db.execute("COPY (SELECT i::BIGINT user_id, CASE WHEN i%7=0 THEN NULL ELSE i END::BIGINT amount FROM range(1000) t(i)) TO "+literal(file)+" (FORMAT PARQUET)")
        typed=root/'typed.parquet';db.execute("COPY (SELECT i::INTEGER AS id, (i*10)::BIGINT AS amount,CASE WHEN i%5=0 THEN NULL ELSE '你好' END::VARCHAR AS label,CASE WHEN i%7=0 THEN NULL ELSE i%2=0 END::BOOLEAN AS active, DATE '2026-10-23' AS day FROM range(23) t(i)) TO "+literal(typed)+" (FORMAT PARQUET)")
        endpoint=start([binary,'coordinator-serve','127.0.0.1:0',root/'master','--table','orders='+str(file),'--table','items='+str(typed),'--frontend-role',getpass.getuser(),'--frontend-role','cspark_reader','--consumer-lease-ms','2500'],'coordinator')
        master_process=children[-1]
        worker_endpoint=start([binary,'join-worker',endpoint,'127.0.0.1:0',root/'worker'],'worker');worker_process=children[-1]
        password=root/'password';password.write_text('resident-test-password\n');password.chmod(0o600)
        run([sys.executable,ROOT/'scripts/pg_frontend.py','init',frontend,'--deps',args.deps,'--module',module,'--master',endpoint,'--port','55439','--socket-dir',sockets,'--listen','','--password-file',password,'--auth-local','trust'])
        run([sys.executable,ROOT/'scripts/pg_frontend.py','start',frontend]);started=True
        postmaster=(frontend/'data/postmaster.pid').read_text().splitlines()[0]
        client=Client(sockets/'.s.PGSQL.55439');clients.append(client)
        def query(sql):
            rows,errors,desc,_=client.query(sql)
            if errors:raise AssertionError((sql,errors,(frontend/'postgres.log').read_text()))
            return rows
        run([sys.executable,ROOT/'scripts/pg_frontend.py','bind',frontend,'--schema','business','--relation','orders','--source','orders'])
        run([sys.executable,ROOT/'scripts/pg_frontend.py','bind',frontend,'--schema','business','--relation','items','--source','items'])
        def failed(sql,state):
            rows,errors,_,_=client.query(sql);assert errors and errors[0]['C']==state,(sql,errors,rows)
        def diagnostics():return rpc(endpoint,6,'CSPARK_CLUSTER 1 diagnostics')
        def empty_registry(timeout=6):
            deadline=time.monotonic()+timeout
            while 'CSPARK_QUERIES 1 0' not in diagnostics():
                assert time.monotonic()<deadline,diagnostics();time.sleep(.02)
        def describe_types(data):
            count=struct.unpack_from('!H',data)[0];offset=2;types=[]
            for _ in range(count):
                offset=data.index(b'\0',offset)+1;types.append(struct.unpack_from('!I',data,offset+6)[0]);offset+=18
            return types
        def engine_stats():
            return {key:int(value) for key,value in (item.split('=') for item in query('SELECT pg_catalog.cspark_execution_stats()')[0][0].split())}
        assert engine_stats()['backend_pid']==client.key[0]
        # Bind and Describe must prepare the external Portal without scheduling.
        query('BEGIN READ ONLY');initial=engine_stats();empty_registry()
        parse=b'never_run\0SELECT user_id FROM business.orders\0'+struct.pack('!H',0)
        bind=b'never_portal\0never_run\0'+struct.pack('!HHH',0,0,0)
        client.socket.sendall(packet(b'P',parse)+packet(b'B',bind)+packet(b'D',b'Pnever_portal\0')+packet(b'S'))
        _,errors,_,_=client.read_until(b'Z');assert not errors,errors
        bound=engine_stats();assert bound['portal_starts']==initial['portal_starts']+1 and bound['portal_runs']==initial['portal_runs']
        empty_registry()
        client.socket.sendall(packet(b'C',b'Pnever_portal\0')+packet(b'S'));client.read_until(b'Z')
        assert engine_stats()['cleaned']==bound['cleaned']+1
        query('COMMIT')
        # A separately loaded test probe verifies copyObject and node text
        # roundtrips, then deliberately attempts forbidden Executor dispatch.
        probe_dir=root/'portal-probe';probe_dir.mkdir()
        shutil.copy2(ROOT/'tests/frontend/pg_portal_probe.c',probe_dir/'cspark_portal_probe.c')
        (probe_dir/'Makefile').write_text('MODULES = cspark_portal_probe\nPGXS := $(shell $(PG_CONFIG) --pgxs)\ninclude $(PGXS)\n')
        run(['make','-C',probe_dir,'PG_CONFIG='+str(install/'bin/pg_config')])
        query('CREATE FUNCTION pg_catalog.cspark_portal_probe(text,boolean) RETURNS boolean AS '+literal(probe_dir/'cspark_portal_probe')+",'cspark_portal_probe' LANGUAGE C STRICT")
        assert query("SELECT pg_catalog.cspark_portal_probe('SELECT SUM(amount) AS total FROM business.orders',false)")==[['t']]
        probe=Client(sockets/'.s.PGSQL.55439');clients.append(probe)
        _,errors,_,_=probe.query("SELECT pg_catalog.cspark_portal_probe('SELECT COUNT(*) FROM business.orders',true)")
        assert errors and errors[0]['C']=='0A000' and 'cannot enter PG Executor' in errors[0]['M'],errors
        rows,errors,_,_=probe.query('SELECT pg_catalog.cspark_execution_stats()')
        assert not errors and 'executor_entries=1' in rows[0][0]
        probe.close();clients.remove(probe)
        query('CREATE FUNCTION pg_catalog.cspark_parameter_probe(integer) RETURNS boolean AS '+literal(probe_dir/'cspark_portal_probe')+",'cspark_parameter_probe' LANGUAGE C STRICT")
        for mode,state in ((0,'0A000'),(1,'42P02'),(2,'42804')):
            failed('SELECT pg_catalog.cspark_parameter_probe('+str(mode)+')',state)
            assert query('SELECT 1')==[['1']]
        query('DROP FUNCTION pg_catalog.cspark_parameter_probe(integer)')
        query('DROP FUNCTION pg_catalog.cspark_portal_probe(text,boolean)')
        assert query('SELECT SUM(amount) AS total FROM business.orders')==[[str(db.execute('SELECT SUM(amount) FROM read_parquet('+literal(file)+')').fetchone()[0])]]
        assert query('BEGIN READ ONLY; SELECT COUNT(*) FROM business.orders; SELECT COUNT(*) FROM business.orders; COMMIT')==[['1000'],['1000']]
        assert len(query('SELECT user_id,amount FROM business.orders'))==1000
        assert query('SELECT COUNT(*) AS n FROM business.orders')==[['1000']]
        assert query('SELECT user_id, SUM(amount) AS total FROM business.orders GROUP BY user_id HAVING COUNT(*)>0')
        assert len(query('SELECT l.user_id AS a,r.user_id AS b FROM business.orders l JOIN business.orders r ON l.user_id=r.user_id'))==1000
        assert query("SELECT pg_catalog.cspark_compile('SELECT SUM(amount) AS total FROM business.orders')")[0][0].startswith('CSPARK_BOUND_PLAN 2')
        environment=dict(os.environ,CSPARK_FRONTEND_DSN='host='+str(sockets)+' port=55439 dbname=postgres user='+getpass.getuser())
        compiled=subprocess.run([str(binary),'explain','--sql','SELECT SUM(amount) AS total FROM business.orders','--table','orders='+str(file)],env=environment,capture_output=True,text=True,timeout=30)
        assert compiled.returncode==0,(compiled.stdout,compiled.stderr)
        assert run([install/'bin/psql','-XAt','-h',sockets,'-p','55439','-d','postgres','-c','SELECT COUNT(*) FROM business.orders']).strip()=='1000'
        libraries=list((install/'lib').glob('libpq.dylib'))+list((install/'lib').glob('libpq.so'))
        pq=ctypes.CDLL(str(libraries[0]));pq.PQconnectdb.argtypes=[ctypes.c_char_p];pq.PQconnectdb.restype=ctypes.c_void_p
        pq.PQstatus.argtypes=[ctypes.c_void_p];pq.PQstatus.restype=ctypes.c_int
        pq.PQexec.argtypes=[ctypes.c_void_p,ctypes.c_char_p];pq.PQexec.restype=ctypes.c_void_p
        pq.PQresultStatus.argtypes=[ctypes.c_void_p];pq.PQresultStatus.restype=ctypes.c_int
        pq.PQgetvalue.argtypes=[ctypes.c_void_p,ctypes.c_int,ctypes.c_int];pq.PQgetvalue.restype=ctypes.c_char_p
        pq.PQclear.argtypes=[ctypes.c_void_p];pq.PQfinish.argtypes=[ctypes.c_void_p]
        connection=pq.PQconnectdb(('host='+str(sockets)+' port=55439 dbname=postgres user='+getpass.getuser()).encode())
        assert pq.PQstatus(connection)==0
        try:
            result=pq.PQexec(connection,b'SELECT COUNT(*) FROM business.orders')
            try:assert pq.PQresultStatus(result)==2 and pq.PQgetvalue(result,0,0)==b'1000'
            finally:pq.PQclear(result)
            pq.PQexecParams.argtypes=[ctypes.c_void_p,ctypes.c_char_p,ctypes.c_int,ctypes.c_void_p,ctypes.c_void_p,ctypes.c_void_p,ctypes.c_void_p,ctypes.c_int]
            pq.PQexecParams.restype=ctypes.c_void_p
            result=pq.PQexecParams(connection,b'SELECT user_id,amount FROM business.orders WHERE user_id=3',0,None,None,None,None,1)
            try:
                assert pq.PQresultStatus(result)==2
                pq.PQgetvalue.restype=ctypes.c_void_p
                assert struct.unpack('!q',ctypes.string_at(pq.PQgetvalue(result,0,0),8))[0]==3
                assert struct.unpack('!q',ctypes.string_at(pq.PQgetvalue(result,0,1),8))[0]==3
            finally:
                pq.PQgetvalue.restype=ctypes.c_char_p;pq.PQclear(result)
        finally:pq.PQfinish(connection)
        # Native errors and the read-only business transaction boundary.
        failed('SELECT missing FROM business.orders','42703');failed('SELECT user_id FROM business.orders ORDER BY user_id','0A000')
        failed('INSERT INTO business.orders VALUES (1,2)','0A000')
        # Utility wrappers cannot redirect remote business rows into PG data.
        failed('CREATE TABLE public.forbidden AS SELECT user_id FROM business.orders','0A000')
        failed('SELECT user_id INTO public.forbidden FROM business.orders','0A000')
        failed('EXPLAIN CREATE TABLE public.forbidden AS SELECT user_id FROM business.orders','0A000')
        failed('EXPLAIN ANALYZE CREATE TABLE public.forbidden AS SELECT user_id FROM business.orders','0A000')
        failed('CREATE MATERIALIZED VIEW public.forbidden_view AS SELECT user_id FROM business.orders','0A000')
        failed('CREATE TEMP TABLE local_data(n bigint)','0A000')
        failed('DO $$ BEGIN PERFORM count(*) FROM business.orders; END $$','0A000')
        assert query("SELECT to_regclass('public.forbidden') IS NULL")==[['t']]
        assert query("SELECT to_regclass('public.forbidden_view') IS NULL")==[['t']]
        query("CREATE FUNCTION public.local_function() RETURNS integer LANGUAGE SQL IMMUTABLE AS 'SELECT 1'")
        failed('SELECT public.local_function()','0A000');query('DROP FUNCTION public.local_function()')
        query('CREATE VIEW public.local_view AS SELECT 1 AS n')
        failed('SELECT n FROM (SELECT n FROM public.local_view) nested','0A000');query('DROP VIEW public.local_view')
        empty_registry()
        query('BEGIN');failed('SELECT user_id FROM business.orders','25006');query('ROLLBACK')
        query('BEGIN READ ONLY');assert query('SELECT COUNT(*) FROM business.orders')==[['1000']];query('COMMIT')
        query('BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY');failed('SELECT COUNT(*) FROM business.orders','0A000');query('ROLLBACK')
        from test_pg_parameters import check_parameters
        parameter_path=check_parameters(client,query,failed,engine_stats,empty_registry)
        (root/'parameter-path.json').write_text(json.dumps(parameter_path,indent=2)+'\n')
        query('PREPARE cached AS SELECT SUM(amount) AS total FROM business.orders');first=query('EXECUTE cached');assert query('EXECUTE cached')==first
        query('BEGIN');failed('EXECUTE cached','25006');query('ROLLBACK');assert query('EXECUTE cached')==first;query('DEALLOCATE cached')
        # Simple rows preserve all admitted scalar types through PG conversion.
        actual=query('SELECT id,amount,label,active,day FROM business.items')
        def pg_value(v):return None if v is None else ('t' if v else 'f') if isinstance(v,bool) else str(v)
        expected=[[pg_value(v) for v in row] for row in db.execute('SELECT * FROM read_parquet('+literal(typed)+')').fetchall()]
        assert Counter(map(tuple,actual))==Counter(map(tuple,expected))
        assert query('SELECT MIN(label) AS first,MAX(day) AS last,COUNT(active) AS n FROM business.items')==[['你好','2026-10-23','19']]
        query("SET DateStyle='SQL, DMY'")
        assert query("SELECT COUNT(*) AS n FROM business.items WHERE day=DATE '23/10/2026'")==[['23']]
        query("SET DateStyle='ISO, MDY'")
        # Parse/Describe must advertise the adopted NUMERIC before first Execute.
        parse=b'sum_integer\0SELECT SUM(id) AS total FROM business.items\0'+struct.pack('!H',0)
        client.socket.sendall(packet(b'P',parse)+packet(b'D',b'Ssum_integer\0')+packet(b'H'))
        _,errors,desc,_=client.read_until(b'T');assert not errors and describe_types(desc)==[1700]
        bind=b'integer_portal\0sum_integer\0'+struct.pack('!HHH',0,0,0)
        client.socket.sendall(packet(b'B',bind)+packet(b'E',b'integer_portal\0'+struct.pack('!I',0))+packet(b'H'))
        rows,errors,_,kind=client.read_until(b's');assert not errors and rows==[['253']] and kind==b'C'
        client.socket.sendall(packet(b'S'));client.read_until(b'Z')
        # One Portal pulls bounded source batches once, across Execute suspension.
        query('SET cspark.batch_rows=4; SET cspark.batch_bytes=2048')
        parse=b'rows_plan\0SELECT id,amount,label,active,day FROM business.items\0'+struct.pack('!H',0)
        bind=b'rows_portal\0rows_plan\0'+struct.pack('!HHH',0,0,0)
        execute=lambda n:packet(b'E',b'rows_portal\0'+struct.pack('!I',n))
        client.socket.sendall(packet(b'P',parse)+packet(b'B',bind)+packet(b'D',b'Prows_portal\0')+execute(2)+packet(b'H'))
        first,errors,desc,kind=client.read_until(b's');assert not errors and kind==b's' and len(first)==2 and describe_types(desc)==[23,20,25,16,1082]
        time.sleep(3);assert 'CSPARK_QUERIES 1 1' in diagnostics(),diagnostics()
        client.socket.sendall(execute(3)+packet(b'H'));second,errors,_,kind=client.read_until(b's');assert not errors and len(second)==3 and kind==b's'
        client.socket.sendall(execute(0)+packet(b'H'));rest,errors,_,kind=client.read_until(b's');assert not errors and kind==b'C'
        assert Counter(map(tuple,first+second+rest))==Counter(map(tuple,expected))
        client.socket.sendall(packet(b'S'));client.read_until(b'Z');empty_registry()
        # PG authentication and table privileges stay native. Failed privilege
        # checks must happen before remote context resolution or submission.
        query("CREATE ROLE cspark_reader LOGIN PASSWORD 'reader-fixture-password'; GRANT USAGE ON SCHEMA business TO cspark_reader")
        hba=frontend/'data/pg_hba.conf';hba.write_text('local all cspark_reader scram-sha-256\n'+hba.read_text());query('SELECT pg_reload_conf()')
        pq.PQresultErrorField.argtypes=[ctypes.c_void_p,ctypes.c_int];pq.PQresultErrorField.restype=ctypes.c_char_p
        pq.PQerrorMessage.argtypes=[ctypes.c_void_p];pq.PQerrorMessage.restype=ctypes.c_char_p
        role_dsn='host='+str(sockets)+' port=55439 dbname=postgres user=cspark_reader password='
        reader=pq.PQconnectdb((role_dsn+'wrong').encode());assert pq.PQstatus(reader)!=0;pq.PQfinish(reader)
        reader=pq.PQconnectdb((role_dsn+'reader-fixture-password').encode());assert pq.PQstatus(reader)==0,pq.PQerrorMessage(reader)
        try:
            result=pq.PQexec(reader,b'SELECT COUNT(*) FROM business.orders')
            try:assert pq.PQresultStatus(result)==7 and pq.PQresultErrorField(result,ord('C'))==b'42501'
            finally:pq.PQclear(result)
            query('GRANT SELECT ON business.orders TO cspark_reader')
            result=pq.PQexec(reader,b'SELECT COUNT(*) FROM business.orders')
            try:assert pq.PQresultStatus(result)==2 and pq.PQgetvalue(result,0,0)==b'1000'
            finally:pq.PQclear(result)
        finally:pq.PQfinish(reader)
        empty_registry()
        session_root=next((root/'master').glob('session-*'));before_dispatch=(session_root/'scheduling.log').read_bytes();before_ids=set((session_root/'.released-ids').iterdir())
        explain=query('EXPLAIN SELECT SUM(amount) AS total FROM business.orders');assert any('Cspark Portal' in row[0] for row in explain)
        empty_registry();assert (session_root/'scheduling.log').read_bytes()==before_dispatch and set((session_root/'.released-ids').iterdir())==before_ids
        analyzed=query('EXPLAIN ANALYZE SELECT COUNT(*) FROM business.orders')
        assert any('Cspark Portal' in row[0] for row in analyzed) and any('Actual Rows' in row[0] for row in analyzed)
        query('BEGIN READ ONLY; DECLARE forward_cursor NO SCROLL CURSOR FOR SELECT id FROM business.items')
        assert len(query('FETCH FORWARD 2 FROM forward_cursor'))==2
        assert len(query('FETCH FORWARD ALL FROM forward_cursor'))==21
        query('SAVEPOINT negative_fetch');failed('FETCH FORWARD -1 FROM forward_cursor','0A000');query('ROLLBACK TO SAVEPOINT negative_fetch')
        query('CLOSE forward_cursor; COMMIT');empty_registry()
        path=engine_stats();assert path['portal_starts']>0 and path['portal_runs']>0
        assert path['executor_entries']==0 and path['custom_scan_plans']==0,path
        (root/'execution-path.json').write_text(json.dumps(path,indent=2)+'\n')
        # Real native cancellation and timeout while an owned test Worker is
        # stopped. No production fault-injection switches are installed.
        query('PREPARE cancel_bound AS SELECT COUNT(*) FROM business.orders WHERE user_id >= $1')
        os.kill(worker_process.pid,signal.SIGSTOP)
        try:
            client.socket.sendall(packet(b'Q',b'EXECUTE cancel_bound(0)\0'))
            deadline=time.monotonic()+3
            while ' running ' not in diagnostics():assert time.monotonic()<deadline;time.sleep(.01)
            client.cancel();time.sleep(.05)
        finally:os.kill(worker_process.pid,signal.SIGCONT)
        _,errors,_,_=client.read_until(b'Z');assert errors and errors[0]['C']=='57014',errors
        assert query('SELECT 1')==[['1']];empty_registry()
        query("SET statement_timeout='150ms'; BEGIN READ ONLY; SAVEPOINT cancellation")
        os.kill(worker_process.pid,signal.SIGSTOP)
        try:
            client.socket.sendall(packet(b'Q',b'EXECUTE cancel_bound(0)\0'));time.sleep(.25)
        finally:os.kill(worker_process.pid,signal.SIGCONT)
        _,errors,_,_=client.read_until(b'Z');assert errors and errors[0]['C']=='57014',errors
        # Subtransaction abort must close remote state before ROLLBACK TO is sent.
        empty_registry();query('ROLLBACK TO SAVEPOINT cancellation; COMMIT; SET statement_timeout=0')
        assert query('SELECT COUNT(*) FROM business.orders')==[['1000']]
        cancel_path=engine_stats();assert cancel_path['executor_entries']==0 and cancel_path['custom_scan_plans']==0,cancel_path
        (root/'parameter-cancel-path.json').write_text(json.dumps(cancel_path,indent=2)+'\n')
        # An actual killed Worker is replaced while the same native PG query waits.
        os.kill(worker_process.pid,signal.SIGSTOP)
        client.socket.sendall(packet(b'Q',b'SELECT COUNT(*) FROM business.orders\0'))
        deadline=time.monotonic()+3
        while ' running ' not in diagnostics():assert time.monotonic()<deadline;time.sleep(.01)
        worker_process.kill();worker_process.wait(timeout=3)
        start([binary,'join-worker',endpoint,'127.0.0.1:0',root/'worker-replacement'],'worker');worker_process=children[-1]
        rows,errors,_,_=client.read_until(b'Z');assert not errors and rows==[['1000']],errors;empty_registry()
        # Disconnect and SIGKILL cover both proactive cleanup and lease fallback.
        def suspended():
            c=Client(sockets/'.s.PGSQL.55439');clients.append(c)
            assert not c.query('SET cspark.batch_rows=4')[1]
            parse=b'held\0SELECT id FROM business.items\0'+struct.pack('!H',0);bind=b'held_portal\0held\0'+struct.pack('!HHH',0,0,0)
            c.socket.sendall(packet(b'P',parse)+packet(b'B',bind)+packet(b'E',b'held_portal\0'+struct.pack('!I',2))+packet(b'H'))
            rows,errors,_,kind=c.read_until(b's');assert len(rows)==2 and not errors and kind==b's';assert 'CSPARK_QUERIES 1 1' in diagnostics();return c
        disconnected=suspended();disconnected.close();empty_registry(timeout=2)
        killed=suspended();os.kill(killed.key[0],signal.SIGKILL);killed.socket.close();empty_registry(timeout=6)
        deadline=time.monotonic()+10
        while True:
            try:replacement=Client(sockets/'.s.PGSQL.55439');break
            except (OSError,RuntimeError):assert time.monotonic()<deadline;time.sleep(.05)
        client=replacement;clients.append(client);assert query('SELECT COUNT(*) FROM business.orders')==[['1000']]
        # Losing master reports a bounded native connection error; local PG
        # metadata/session queries remain usable after that statement fails.
        held=suspended();master_process.terminate();master_process.wait(timeout=5)
        held.socket.sendall(packet(b'E',b'held_portal\0'+struct.pack('!I',0))+packet(b'H'))
        _,errors,_,kind=held.read_until(b's');assert errors and errors[0]['C']=='08006',errors
        held.socket.sendall(packet(b'S'));held.read_until(b'Z')
        assert query('SELECT 1')==[['1']]
        assert (frontend/'data/postmaster.pid').read_text().splitlines()[0]==postmaster
        (root/'result.json').write_text(json.dumps({'status':'passed','pg':'17.4','same_postmaster':True,'portal_engine':True,'pg_executor_bypassed':True,'no_custom_scan':True,'utility_and_recursive_local_side_effect_fences':True,'native_clients':['psql','libpq','raw protocol'],'scram_and_pg_permissions':True,'simple_and_parameterized_extended':True,'sql_prepare_parameters':True,'sum_integer_described_as_numeric':True,'datestyle_independent_date_constant':True,'cached_plan_and_portal_suspension':True,'native_cancel_timeout_subtransaction_cleanup':True,'worker_replacement':True,'disconnect_cleanup':True,'backend_sigkill_lease_cleanup':True,'master_loss_recovery_of_pg_session':True,'artifacts':str(root)},indent=2)+'\n')
        print('PASS resident PG Simple/Extended/Describe, typed rows, native SCRAM/permissions, cancellation/timeout/subtransaction cleanup, Worker replacement, disconnect, backend SIGKILL lease and master loss',root)
    finally:
        for client in clients:
            try:client.close()
            except Exception:pass
        if started:run([install/'bin/pg_ctl','-D',frontend/'data','-m','fast','-w','stop'])
        for p in reversed(children):
            if p.poll() is None:p.terminate()
            try:p.wait(timeout=5)
            except subprocess.TimeoutExpired:p.kill();p.wait(timeout=5)
        for log in logs:log.close()
if __name__=='__main__':main()
