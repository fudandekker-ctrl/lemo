#!/usr/bin/env python3
"""Actual resident PG CustomScan -> owned plan -> master/Worker -> native rows."""
import argparse
import getpass
import ctypes
import os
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
    root=Path(tempfile.mkdtemp(prefix='pg-resident-',dir=ROOT/'runs'));sockets=Path(tempfile.mkdtemp(prefix='cspark-resident-'))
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
        endpoint=start([binary,'coordinator-serve','127.0.0.1:0',root/'master','--table','orders='+str(file),'--frontend-role',getpass.getuser()],'coordinator')
        worker_endpoint=start([binary,'join-worker',endpoint,'127.0.0.1:0',root/'worker'],'worker')
        run([install/'bin/initdb','-D',root/'data','-A','trust','--no-locale','--encoding=UTF8','--no-sync'])
        with (root/'data/postgresql.conf').open('a') as f:
            f.write("\nshared_preload_libraries="+literal(module)+"\ncspark.master_endpoint="+literal(endpoint)+"\nlisten_addresses=''\nunix_socket_directories="+literal(sockets)+"\nport=55439\n")
        run([install/'bin/pg_ctl','-D',root/'data','-l',root/'postgres.log','-w','start']);started=True
        client=Client(sockets/'.s.PGSQL.55439');clients.append(client)
        def query(sql):
            rows,errors,desc,_=client.query(sql)
            if errors:raise AssertionError((sql,errors,(root/'postgres.log').read_text()))
            return rows
        query('CREATE FUNCTION pg_catalog.cspark_compile(text) RETURNS text AS '+literal(module)+",'cspark_compile' LANGUAGE C STRICT")
        query('CREATE FUNCTION cspark_fdw_handler() RETURNS fdw_handler AS '+literal(module)+",'cspark_fdw_handler' LANGUAGE C STRICT")
        query('CREATE FUNCTION cspark_fdw_validator(text[],oid) RETURNS void AS '+literal(module)+",'cspark_fdw_validator' LANGUAGE C STRICT")
        query('CREATE FOREIGN DATA WRAPPER cspark_fdw HANDLER cspark_fdw_handler VALIDATOR cspark_fdw_validator')
        query('CREATE SERVER cspark FOREIGN DATA WRAPPER cspark_fdw; CREATE SCHEMA business')
        query("CREATE FOREIGN TABLE business.orders(user_id BIGINT,amount BIGINT) SERVER cspark OPTIONS(source 'orders')")
        assert query('SELECT SUM(amount) AS total FROM business.orders')==[[str(db.execute('SELECT SUM(amount) FROM read_parquet('+literal(file)+')').fetchone()[0])]]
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
        finally:pq.PQfinish(connection)
        explain=query('EXPLAIN SELECT SUM(amount) AS total FROM business.orders');assert any('CsparkDistributedQuery' in row[0] for row in explain)
        print('PASS resident PG simple query, SUM/COUNT, 1000 typed rows, GROUP/HAVING, self Join and EXPLAIN',root)
    finally:
        for client in clients:
            try:client.close()
            except Exception:pass
        if started:run([install/'bin/pg_ctl','-D',root/'data','-m','immediate','-w','stop'])
        for p in reversed(children):
            if p.poll() is None:p.terminate()
            try:p.wait(timeout=5)
            except subprocess.TimeoutExpired:p.kill();p.wait(timeout=5)
        for log in logs:log.close()
if __name__=='__main__':main()
