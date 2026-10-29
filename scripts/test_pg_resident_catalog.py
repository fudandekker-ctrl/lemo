#!/usr/bin/env python3
"""Resident PG with real Catalog snapshots and transport response-loss races."""
import argparse
from collections import Counter
import getpass
import json
import os
from pathlib import Path
import socket
import socketserver
import struct
import subprocess
import sys
import tempfile
import threading
import time
import pyarrow as pa
from pyiceberg.catalog.sql import SqlCatalog
from pyiceberg.schema import Schema
from pyiceberg.types import NestedField,IntegerType,LongType,StringType
from catalog_fault_proxy import frame
from test_pg_custom_scan import Client,packet
from test_worker_resources import rpc,quote,receive
ROOT=Path(__file__).resolve().parents[1]

class Proxy:
    def __init__(self,target):
        owner=self;self.target=tuple(target.rsplit(':',1));self.lock=threading.Lock();self.requests=[];self.drops={};self.callback=None;self.callback_kind="read_context";self.errors=[];self.clients=set()
        class Handler(socketserver.BaseRequestHandler):
            def handle(self):
                with owner.lock:owner.clients.add(self.request)
                try:
                    with socket.create_connection((owner.target[0],int(owner.target[1])),timeout=5) as upstream:
                        while True:
                            packet=frame(self.request,eof_ok=True)
                            if packet is None:return
                            header,body=packet;assert len(body)<=1024*1024
                            health=header[4]==1
                            kind='health' if health else body.split(b' ',3)[2].decode()
                            upstream.sendall(header+body);reply,payload=frame(upstream)
                            if health:
                                self.request.sendall(reply+payload);continue
                            with owner.lock:
                                owner.requests.append((kind,body,payload))
                                pending=kind=='fetch_batch' and payload.startswith(b'CSPARK_RESULT_PENDING ')
                                drop=owner.drops.get(kind,0)>0 and not pending
                                if drop:owner.drops[kind]-=1
                                callback=owner.callback if kind==owner.callback_kind and not pending else None
                                if callback:owner.callback=None
                            if callback:callback()
                            if drop:return
                            self.request.sendall(reply+payload)
                except (ConnectionError,OSError):pass
                except BaseException as e:owner.errors.append(repr(e))
                finally:
                    with owner.lock:owner.clients.discard(self.request)
        class Server(socketserver.ThreadingMixIn,socketserver.TCPServer):daemon_threads=True;allow_reuse_address=True
        self.server=Server(('127.0.0.1',0),Handler);self.thread=threading.Thread(target=self.server.serve_forever,daemon=True);self.thread.start()
        self.endpoint='127.0.0.1:'+str(self.server.server_address[1])
    def arm(self,kind,n=1):
        with self.lock:self.drops[kind]=n;return len(self.requests)
    def matching(self,start,kind):
        with self.lock:return [entry for entry in self.requests[start:] if entry[0]==kind]
    def close(self):
        self.server.shutdown()
        with self.lock:
            for client in self.clients:
                try:client.shutdown(socket.SHUT_RDWR)
                except OSError:pass
        self.server.server_close();self.thread.join(timeout=2)

def main():
    p=argparse.ArgumentParser(description=__doc__);p.add_argument('binary',type=Path);p.add_argument('deps',type=Path);p.add_argument('module',type=Path);p.add_argument('extensions',type=Path)
    args=p.parse_args();assert os.environ.get('CSPARK_PRIVATE_PG_DEBUG')!='1';binary=args.binary.resolve();install=args.deps.resolve()/'install'
    root=Path(tempfile.mkdtemp(prefix='pg-resident-catalog-',dir=ROOT/'runs'));frontend=root/'frontend';sockets=Path(tempfile.mkdtemp(prefix='cspark-pg-catalog-'))
    processes=[];logs=[];clients=[];proxy=None;started=False
    print('artifacts='+str(root),flush=True)
    def run(argv):
        result=subprocess.run(list(map(str,argv)),text=True,capture_output=True,timeout=30)
        assert result.returncode==0,(argv,result.stdout,result.stderr);return result.stdout
    def start(argv,label):
        path=root/(label+'.log');log=path.open('w');logs.append(log);process=subprocess.Popen(list(map(str,argv)),stdout=log,stderr=log);processes.append(process)
        deadline=time.monotonic()+15
        while time.monotonic()<deadline:
            assert process.poll() is None,path.read_text()
            for line in path.read_text().splitlines():
                if line.startswith(label+'='):return line.split()[0].split('=',1)[1]
            time.sleep(.02)
        raise RuntimeError('service startup deadline')
    try:
        upstream=SqlCatalog('fixture',uri='sqlite:///'+str(root/'iceberg.sqlite'),warehouse=(root/'warehouse').as_uri());upstream.create_namespace('sales')
        table=upstream.create_table('sales.orders',schema=Schema(NestedField(1,'discard',IntegerType(),required=False),NestedField(2,'amount',LongType(),required=False),NestedField(3,'key',IntegerType(),required=False),NestedField(4,'label',StringType(),required=True)),properties={'format-version':'2'})
        with table.update_schema() as update:update.delete_column('discard')
        arrow=pa.schema([pa.field('amount',pa.int64()),pa.field('key',pa.int32()),pa.field('label',pa.string(),nullable=False)])
        table.append(pa.Table.from_pylist([{'amount':10,'key':1,'label':'你好'},{'amount':20,'key':2,'label':'two'},{'amount':None,'key':None,'label':'null'}],schema=arrow))
        first_uri=table.metadata_location
        catalog=start([binary,'catalog-serve','127.0.0.1:0',root/'catalog.sqlite',root/'catalog'],'catalog')
        def commit(request,revision,uri):
            kinds={'long':0,'int':5,'string':3};fields=table.schema().fields
            schema=str(len(fields))+'\n'+''.join(f'{f.field_id} {quote(f.name)} {kinds[str(f.field_type)]} 0 0 {int(not f.required)}\n' for f in fields)
            response=rpc(catalog,6,'CSPARK_CATALOG 1 commit\n'+quote(request)+' '+quote(str(table.metadata.table_uuid))+' "sales.orders" '+str(revision)+' '+quote(uri)+'\n'+schema)
            assert response.startswith('CSPARK_CATALOG 1 ok'),response
        commit('initial',0,first_uri)
        master=start([binary,'coordinator-serve','127.0.0.1:0',root/'master','--catalog',catalog,'--catalog-table','lake=sales.orders','--extensions',args.extensions.resolve(),'--frontend-role',getpass.getuser(),'--consumer-lease-ms','2500'],'coordinator')
        start([binary,'join-worker',master,'127.0.0.1:0',root/'worker'],'worker');proxy=Proxy(master)
        password=root/'password';password.write_text('catalog-test-password\n');password.chmod(0o600)
        run([sys.executable,ROOT/'scripts/pg_frontend.py','init',frontend,'--deps',args.deps,'--module',args.module,'--master',proxy.endpoint,'--socket-dir',sockets,'--port','55439','--listen','','--password-file',password,'--auth-local','trust'])
        run([sys.executable,ROOT/'scripts/pg_frontend.py','start',frontend]);started=True
        run([sys.executable,ROOT/'scripts/pg_frontend.py','bind',frontend,'--schema','business','--relation','lake','--source','lake'])
        client=Client(sockets/'.s.PGSQL.55439');clients.append(client)
        def query(sql):
            rows,errors,_,_=client.query(sql);assert not errors,(sql,errors,(frontend/'postgres.log').read_text());return rows
        def empty_registry(timeout=6):
            deadline=time.monotonic()+timeout
            while 'CSPARK_QUERIES 1 0' not in rpc(master,6,'CSPARK_CLUSTER 1 diagnostics'):
                assert time.monotonic()<deadline;time.sleep(.02)
        query('SET cspark.batch_rows=1; SET cspark.batch_bytes=512')
        assert Counter(map(tuple,query('SELECT amount,key,label FROM business.lake')))==Counter([('10','1','你好'),('20','2','two'),(None,None,'null')])
        wire=query("SELECT pg_catalog.cspark_compile('SELECT SUM(amount) AS total FROM business.lake')")[0][0]
        assert 'field 2 "amount"' in wire and 'field 3 "key"' in wire and 'field 4 "label"' in wire and first_uri in wire
        (root/'compiled-fixed.bound').write_text(wire)
        query('PREPARE fixed AS SELECT SUM(amount) AS total FROM business.lake');assert query('EXECUTE fixed')==[['30']]
        table.overwrite(pa.Table.from_pylist([{'amount':99,'key':9,'label':'new'}],schema=arrow));second_uri=table.metadata_location
        # Freeze v1 in the actual Execute's ReadContext response, commit head v2
        # before forwarding that response, then verify Submit still executes v1.
        with proxy.lock:proxy.callback=lambda:commit('advance',1,second_uri)
        assert query('EXECUTE fixed')==[['30']]
        assert query('EXECUTE fixed')==[['99']]
        # Lost Submit response retries exactly one owned identity and plan.
        mark=proxy.arm('submit_cursor_plan');assert query('SELECT SUM(amount) AS total FROM business.lake')==[['99']]
        submits=proxy.matching(mark,'submit_cursor_plan');assert len(submits)==2 and submits[0][1]==submits[1][1],submits
        # Lost Fetch response retries the same cursor/sequence, never skips rows.
        mark=proxy.arm('fetch_batch');assert query('SELECT amount,key,label FROM business.lake')==[['99','9','new']]
        batches=[entry for entry in proxy.matching(mark,'fetch_batch') if not entry[2].startswith(b'CSPARK_RESULT_PENDING ')];assert len(batches)>=2 and batches[0][1]==batches[1][1] and batches[0][2]==batches[1][2]
        # Both Submit responses lost: PG reports unknown connection outcome and
        # cleanup fences that same ID, then the remote lease removes any residue.
        mark=proxy.arm('submit_cursor_plan',2);_,errors,_,_=client.query('SELECT COUNT(*) AS n FROM business.lake')
        assert errors and errors[0]['C']=='08006',errors;empty_registry();assert query('SELECT 1')==[['1']]
        submits=proxy.matching(mark,'submit_cursor_plan');assert len(submits)==2 and submits[0][1]==submits[1][1]
        # Cancel while Submit has been accepted but its reply is still unknown.
        accepted=threading.Event();release=threading.Event()
        def hold_response():accepted.set();assert release.wait(3)
        with proxy.lock:proxy.callback_kind='submit_cursor_plan';proxy.callback=hold_response
        mark=proxy.arm('submit_cursor_plan')
        client.socket.sendall(packet(b'Q',b'SELECT COUNT(*) AS n FROM business.lake\0'))
        assert accepted.wait(3);client.cancel();time.sleep(.05);release.set()
        _,errors,_,_=client.read_until(b'Z');assert errors and errors[0]['C']=='57014',errors;empty_registry()
        assert len(proxy.matching(mark,'submit_cursor_plan'))==1
        # Completion race: master already fetched a successful result, while PG
        # is still cancellable waiting for that batch's native-protocol response.
        completed=threading.Event();release=threading.Event()
        def hold_batch():completed.set();assert release.wait(3)
        with proxy.lock:proxy.callback_kind='fetch_batch';proxy.callback=hold_batch
        client.socket.sendall(packet(b'Q',b'SELECT amount FROM business.lake\0'))
        assert completed.wait(3);client.cancel();time.sleep(.05);release.set()
        _,errors,_,_=client.read_until(b'Z');assert errors and errors[0]['C']=='57014',errors;empty_registry()
        with proxy.lock:proxy.callback_kind='read_context'
        # A real Catalog Schema change invalidates cached execution before submit.
        with table.update_schema() as update:update.rename_column('label','title')
        renamed=pa.schema([pa.field('amount',pa.int64()),pa.field('key',pa.int32()),pa.field('title',pa.string(),nullable=False)])
        table.overwrite(pa.Table.from_pylist([{'amount':7,'key':7,'title':'renamed'}],schema=renamed));commit('rename',2,table.metadata_location)
        mark=len(proxy.requests);_,errors,_,_=client.query('EXECUTE fixed');assert errors and errors[0]['C']=='0A000',errors
        assert not proxy.matching(mark,'submit_cursor_plan');empty_registry()
        query('ALTER FOREIGN TABLE business.lake RENAME COLUMN label TO title; DEALLOCATE fixed')
        assert query('SELECT SUM(amount) AS total FROM business.lake')==[['7']]
        assert query('SELECT key,title FROM business.lake')==[['7','renamed']]
        # Errors while PG constructs a Datum must release remote state too.
        table.overwrite(pa.Table.from_pylist([{'amount':8,'key':8,'title':'bad\0value'}],schema=renamed));commit('nul-value',3,table.metadata_location)
        _,errors,_,_=client.query('SELECT title FROM business.lake');assert errors and errors[0]['C']=='22021',errors;empty_registry()
        assert query('SELECT SUM(amount) AS total FROM business.lake')==[['8']]
        table.overwrite(pa.Table.from_pylist([{'amount':9,'key':9,'title':'x'*600}],schema=renamed));commit('wide-value',4,table.metadata_location)
        query('SET cspark.batch_bytes=256');_,errors,_,_=client.query('SELECT title FROM business.lake')
        assert errors and errors[0]['C']=='XX000',errors;empty_registry()
        query('SET cspark.batch_bytes=2048');assert query('SELECT title FROM business.lake')==[['x'*600]]
        empty_registry();assert not proxy.errors,proxy.errors
        (root/'result.json').write_text(json.dumps({'status':'passed','pg':'17.4','catalog_revisions':[1,2,3,4,5],'stable_field_ids':[2,3,4],'fixed_context_during_head_advance':True,'cached_plan_snapshot_refresh':True,'schema_change_fenced_before_submit':True,'submit_and_fetch_response_replay':True,'unknown_submit_cleanup':True,'cancel_submit_unknown_and_completion_race':True,'pg_datum_error_cleanup':True,'negotiated_oversized_row_rejected':True,'artifacts':str(root)},indent=2)+'\n')
        print('PASS resident PG real Catalog fixed context/head race, stable IDs, cached snapshot/schema policy and Submit/Fetch response loss',root)
    finally:
        for client in clients:
            try:client.close()
            except Exception:pass
        if started:run([install/'bin/pg_ctl','-D',frontend/'data','-m','fast','-w','stop'])
        if proxy:
            with proxy.lock:
                (root/'proxy-requests.json').write_text(json.dumps([{'kind':kind,'request':body.decode(),'response':reply.decode()} for kind,body,reply in proxy.requests],indent=2)+'\n')
                (root/'proxy-errors.json').write_text(json.dumps(proxy.errors,indent=2)+'\n')
            proxy.close()
        for process in reversed(processes):
            if process.poll() is None:process.terminate()
            try:process.wait(timeout=5)
            except subprocess.TimeoutExpired:process.kill();process.wait(timeout=5)
        for log in logs:log.close()
if __name__=='__main__':main()
