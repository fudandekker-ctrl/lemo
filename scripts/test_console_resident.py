#!/usr/bin/env python3
"""Real resident services -> Web -> PG Portal -> master -> Workers acceptance."""
import argparse
from contextlib import contextmanager
import csv
from deploy_cluster import console_ready
import getpass
import hashlib
import json
import os
from pathlib import Path
import signal
import socket
import sqlite3
import subprocess
import sys
import tempfile
import time
from urllib.parse import urlsplit
from urllib.request import Request, urlopen

ROOT=Path(__file__).resolve().parents[1]
sys.path.insert(0,str(ROOT/'modules/application/console'))
from resident import PgLibrary,rpc,observations,result_csv


class Fixture:
    def __init__(self,args):
        self.args=args;self.processes=[];self.logs=[];self.pg_started=False;self.shared_workers=[]
        self.root=Path(tempfile.mkdtemp(prefix='console-resident-test-',dir=ROOT/'runs'))
        self.frontend=self.root/'frontend';self.socket=Path(tempfile.mkdtemp(prefix='lemo-web-pg-'))
        self.config=None;self.server=None
        self.environment={k:v for k,v in os.environ.items() if k not in ('LEMO_PRIVATE_PG_DEBUG','LEMO_FRONTEND_DSN','PGPASSWORD')}
        print('artifacts='+str(self.root),flush=True)
    def run(self,argv,env=None):
        result=subprocess.run(list(map(str,argv)),env=env or self.environment,capture_output=True,text=True,timeout=90)
        if result.returncode:raise RuntimeError(str(argv)+'\n'+result.stdout+result.stderr)
        return result.stdout
    def start(self,argv,label):
        log=(self.root/(label+'.log')).open('w');self.logs.append(log)
        process=subprocess.Popen(list(map(str,argv)),env=self.environment,stdout=log,stderr=log)
        self.processes.append(process)
        deadline=time.monotonic()+20
        while time.monotonic()<deadline:
            if process.poll() is not None:raise RuntimeError(Path(log.name).read_text())
            for line in Path(log.name).read_text().splitlines():
                if line.startswith(label+'='):
                    address=line.split()[0].split('=',1)[1]
                    if label=='worker' and getattr(self.args,'shared_read_cases',False):
                        incarnation=next(token.split('=',1)[1] for token in line.split() if token.startswith('incarnation='))
                        self.shared_workers.append((address,incarnation))
                    return address
                if line.startswith('worker listening='):return line.split()[1].split('=',1)[1]
            time.sleep(.02)
        raise RuntimeError('Startup deadline: '+label)
    def start_cluster(self):
        import pyarrow as pa
        import pyarrow.parquet as pq
        from hdfs_fixture import HdfsFixture
        self.hdfs = HdfsFixture(self.root/'hdfs')
        self.environment.update(self.hdfs.storage_environment(), LEMO_STORAGE_RESULT_ROOT_URI='hdfs://warehouse/console-results')
        self.run([self.args.metadata, 'init', self.root / 'catalog'])
        a=self.args;self.catalog=self.start([a.metadata,'127.0.0.1:0',self.root/'catalog'],'metadata')
        schema=self.root/'schema';schema.write_text('2\n1 "user_id" 0 0 0 1\n2 "amount" 0 0 0 1\n')
        self.run([a.binary,'metadata-create',self.catalog,'local.default.orders','create-orders',schema])
        source_schema=pa.schema([pa.field(name,pa.int64(),metadata={b'PARQUET:field_id':str(index).encode()})
                                 for index,name in enumerate(('user_id','amount'),1)])
        # Keep two independent scan tasks so SUM exercises the Console's stage dependencies.
        table = pa.table({'user_id': list(range(3000)),
                          'amount': [None if i % 17 == 0 else i for i in range(3000)]}, schema=source_schema)
        files = [self.root / f'input-{i}.parquet' for i in range(2)]
        for i, path in enumerate(files):
            pq.write_table(table.slice(i * 1500, 1500), path)
        self.master=self.start([a.binary,'master','127.0.0.1:0',self.root/'master',
                                '--query-source-small-file-packing-enabled','off',
                                '--master-metadata-endpoint',self.catalog,'--master-catalog-table','orders=local.default.orders',
                                '--master-managed-namespace','monitor=local.default','--master-auto-rewrite-interval-ms','1000',
                                '--master-frontend-role',getpass.getuser()],'coordinator')
        self.workers=[self.start([a.binary,'worker',self.master,'127.0.0.1:0',self.root/('worker-'+str(i))],'worker') for i in range(2)]

        for index, path in enumerate(files):
            self.run([a.binary,'cluster-import-files',self.master,getpass.getuser(),'managed:monitor:orders',
                      'console-seed-'+str(index),1,self.hdfs.stage(path)])
        self.seed_reads=self.read_transactions()

    def start_frontend(self):
        a = self.args
        password=self.root/'password';password.write_text('fixture-only-password\n');password.chmod(0o600)
        with socket.socket() as frontend_port:
            frontend_port.bind(('127.0.0.1',0));port=frontend_port.getsockname()[1]
        self.run([sys.executable,ROOT/'modules/frontend/postgres/runtime/pg_frontend.py','init',self.frontend,'--frontend-pg-dependency-directory',a.pg_deps,'--frontend-pg-module-path',a.pg_module,
                  '--frontend-pg-master-endpoint',self.master,'--frontend-pg-socket-directory',self.socket,'--frontend-pg-port',str(port),'--frontend-pg-listen-address','127.0.0.1','--frontend-pg-local-auth-method','trust','--frontend-pg-password-file',password,
                  '--frontend-pg-allowed-host-network','samenet','--frontend-pg-allowed-host-network','192.0.2.0/24'])
        self.run([sys.executable,ROOT/'modules/frontend/postgres/runtime/pg_frontend.py','start',self.frontend]);self.pg_started=True
        hba=(self.frontend/'tmp/data/pg_hba.conf').read_text()
        assert 'host all all samenet scram-sha-256' in hba and 'host all all 192.0.2.0/24 scram-sha-256' in hba
        self.run([sys.executable,ROOT/'modules/frontend/postgres/runtime/pg_frontend.py','bind',self.frontend,'--frontend-pg-binding-schema','business','--frontend-pg-binding-relation','orders','--frontend-pg-binding-source','orders'])
        assert self.read_transactions()==self.seed_reads,'frontend binding created a read transaction'
        self.config=json.loads((self.frontend/'conf/frontend.json').read_text());self.postmaster=(self.frontend/'tmp/data/postmaster.pid').read_text().splitlines()[0]

    def wait_deployed_web(self, frontend_ready):
        deadline=time.monotonic()+15
        while time.monotonic()<deadline:
            state=self.api('/api/state')
            if len(state['workers'])==2 and state['frontend_ready']==frontend_ready:
                return state
            time.sleep(.1)
        raise AssertionError(state)

    def start_web(self,retention_seconds=3600,deployment_info=None):
        ready=self.root/'web-ready.json';ready.unlink(missing_ok=True)
        log=(self.root/('web-'+str(len(self.logs))+'.log')).open('w');self.logs.append(log)
        connection=['--console-master-endpoint',self.master,'--console-deployment-info-file',str(deployment_info)] if deployment_info else ['--console-metadata-endpoint',self.catalog]
        self.server=subprocess.Popen([sys.executable,str(ROOT/'modules/application/console/server.py'),'--console-frontend-directory',str(self.frontend),
                                      *connection,'--console-port','0','--console-ready-file',str(ready),
                                      '--console-workspace-directory',str(self.root/'console/tmp'),
                                      '--console-result-retention-ms',str(retention_seconds*1000),'--console-cleanup-interval-ms','50'],
                                     env=self.environment,stdout=log,stderr=log)
        deadline=time.monotonic()+15
        while not ready.exists():
            if self.server.poll() is not None or time.monotonic()>deadline:raise RuntimeError('console startup failed')
            time.sleep(.02)
        info=json.loads(ready.read_text());self.url=info['url'];self.workspace=Path(info['workspace'])
        (self.root/'preview.json').write_text(json.dumps({'url':self.url,'frontend':str(self.frontend),'catalog':self.catalog,'master':self.master}))

    def api(self,path,body=None):
        payload=None if body is None else json.dumps(body).encode()
        with urlopen(Request(self.url+path,data=payload,headers={'Content-Type':'application/json'}),timeout=20) as response:return json.load(response)
    def wait_state(self):
        deadline=time.monotonic()+15
        while time.monotonic()<deadline:
            state=self.api('/api/state')
            if len(state['catalogs'])==1 and len(state['workers'])==2 and not state['errors']:return state
            time.sleep(.1)
        raise AssertionError(state)
    def read_transactions(self):
        with sqlite3.connect((self.root/'catalog/data/catalog.db').as_uri()+'?mode=ro',uri=True) as database:
            return database.execute('SELECT transaction_id,state FROM ice_read_transactions ORDER BY catalog,transaction_id').fetchall()
    def query(self,sql,mode='execute'):
        job=self.api('/api/queries',{'sql':sql,'mode':mode,'query_partitions':4})
        assert job['query_partitions']==4 and 'partitions' not in job,job
        deadline=time.monotonic()+45
        while time.monotonic()<deadline:
            detail=self.api('/api/queries/'+job['id'])
            if detail['status'] not in ('queued','planning','running'):return detail
            time.sleep(.03)
        raise AssertionError('SQL deadline')
    def close(self, *, succeeded=False):
        if self.server and self.server.poll() is None:self.server.terminate();self.server.wait(timeout=15)
        if self.pg_started:
            stopped=subprocess.run([sys.executable,str(ROOT/'modules/frontend/postgres/runtime/pg_frontend.py'),'stop',str(self.frontend)],env=self.environment,capture_output=True,timeout=15)
            if getattr(self.args,'shared_read_cases',False):assert stopped.returncode==0,(stopped.stdout,stopped.stderr)
        for p in reversed(self.processes):
            if p.poll() is None:p.terminate();p.wait(timeout=10)
        if hasattr(self,'hdfs'):self.hdfs.close()
        for log in self.logs:log.close()
        try:self.socket.rmdir()
        except OSError:pass
        if succeeded:
            assert not (self.frontend/'tmp/data').exists() and not (self.frontend/'tmp/modules').exists()


def deployed_console_detects_frontend_readiness(fixture):
    deployment=fixture.root/'console-deployment.json'
    missing_worker='127.0.0.1:1'
    deployment.write_text(json.dumps({'name':'fixture','commit':'fixture-version','release':'fixture-bundle',
                                      'phase':'start','host':'localhost','failed':False,'updated_at':time.time(),
                                      'workers':fixture.workers+[missing_worker]}))
    fixture.start_web(deployment_info=deployment)
    assert console_ready(urlsplit(fixture.url).port,'fixture','fixture-bundle')==fixture.url+'/'
    state=fixture.wait_deployed_web(frontend_ready=False)
    assert state['deployment']['missing_workers']==[missing_worker] and not state['catalog_configured'],state
    assert not state['frontend_ready'] and not state['catalogs'],state
    fixture.start_frontend()
    state=fixture.wait_deployed_web(frontend_ready=True)
    assert state['deployment']['missing_workers']==[missing_worker] and not state['catalog_configured'],state
    fixture.server.terminate();fixture.server.wait(timeout=15)
    print('PASS deployed Web serves before PG and without Catalog, reports missing Worker and detects PG readiness',flush=True)


def observe_compaction_state(fixture):
    state = fixture.wait_state()
    deadline=time.monotonic()+15
    while state['compaction']['pending_tables'] is None and time.monotonic()<deadline:
        time.sleep(.1)
        state=fixture.api('/api/state')
    assert state['compaction']['pending_tables']==1, state['compaction']
    assert state['compaction']['slot_limit']==0 and state['compaction']['mode']=='independent'


def observe_cluster_configuration(fixture):
    state = fixture.wait_state()
    configuration=state['configuration']
    pg=configuration['postgresql']
    assert set(pg)=={'postgres_version','portal_abi','master','user','settings','auth_rules','mappings'}
    assert isinstance(pg['auth_rules'],list) and pg['auth_rules']
    assert pg['postgres_version']=='17.4' and pg['portal_abi']==2 and pg['master']==fixture.master
    assert pg['settings']['port']==str(fixture.config['port']) and pg['settings']['listen_addresses']=='127.0.0.1'
    assert pg['settings']['max_connections'] and pg['settings']['lemo.query_result_batch_rows']
    assert configuration['master']['endpoint']==fixture.master and configuration['master']['sources'][0]['source']=='orders'
    assert configuration['catalog']['endpoint']==fixture.catalog and configuration['catalog']['directories'][0]['name']=='local'


def observe_external_services(fixture):
    state = fixture.wait_state()
    assert {s['role'] for s in state['services']}=={'frontend','catalog','master','compaction'}
    selector=next(s for s in state['services'] if s['role']=='compaction')
    assert selector['state']=='未启动' and selector['pid'] is None
    assert next(s for s in state['services'] if s['role']=='frontend')['protocol']=='PostgreSQL'
    assert all(s['state']=='在线' for s in state['services'] if s['role']!='compaction') and not state['processes']
    assert next(s['endpoint'] for s in state['services'] if s['role']=='frontend').startswith('127.0.0.1:')
    assert all(not w['owned'] and w['membership']=='alive' for w in state['workers'])
    expected_services={'catalog':fixture.processes[0].pid,'master':fixture.processes[1].pid,'frontend':int(fixture.postmaster)}
    assert {s['role']:s['pid'] for s in state['services'] if s['role']!='compaction'}==expected_services
    assert {w['endpoint']:w['pid'] for w in state['workers']}==dict(zip(fixture.workers,[p.pid for p in fixture.processes[2:]]))
    assert all(s['pid']!=fixture.server.pid for s in state['services'])


@contextmanager
def hidden_catalog_manifests(fixture):
    manifests = list(fixture.hdfs.root.rglob('*.avro'))
    assert manifests, 'fixture must contain real manifests'
    hidden_manifests = []
    try:
        for manifest in manifests:
            hidden = manifest.with_suffix('.avro.hidden')
            manifest.rename(hidden)
            hidden_manifests.append((manifest, hidden))
        yield
    finally:
        for manifest, hidden in reversed(hidden_manifests):
            hidden.rename(manifest)


def catalog_without_manifests(fixture):
    with hidden_catalog_manifests(fixture):
        binding = fixture.api('/api/catalog/resolve', {'table': 'local.default.orders'})
        assert 'layout' in binding and 'layout_error' not in binding
        assert fixture.read_transactions() == fixture.seed_reads, 'binding acquired a read transaction'
    assert binding['location'].startswith(fixture.environment['LEMO_METADATA_WAREHOUSE_URI'] + '/')
    assert len(binding['mapping']['fields'])==2 and binding['mapping']['pg_schema']=='business' and binding['mapping']['pg_relation']=='orders'
    assert isinstance(binding['snapshot']['snapshot_id'],str)
    layout=binding['layout']
    assert layout['snapshot_id']==binding['snapshot']['snapshot_id'] and layout['revision']==binding['snapshot']['catalog_revision']
    assert layout['specs']==[{'id':0,'fields':[]}]
    assert not any(key in layout for key in ('file_count','record_count','bytes','group_count','groups','files'))



def preview_without_manifests(fixture):
    with hidden_catalog_manifests(fixture):
        preview = fixture.query('SELECT SUM(amount) AS total FROM business.orders', 'explain')
        assert preview['status'] == 'succeeded' and preview['plan_origin'] == 'preview', preview
        assert fixture.read_transactions() == fixture.seed_reads, 'compile preview acquired a read transaction'


def compile_only_preview(fixture):
    def executions():
        return [{key: value for key, value in record.items() if key != 'observed_at'}
                for record in observations(fixture.master)]
    before=executions()
    explain=fixture.query('SELECT SUM(amount) AS total FROM business.orders','explain')
    assert explain['status']=='succeeded' and not explain['execution_id'] and explain['plan'].startswith('LEMO_NATIVE_QUERY ')
    assert explain['plan_origin']=='preview' and not explain['stages'] and not explain['attempts']
    assert executions()==before
    assert fixture.read_transactions()==fixture.seed_reads,'compile-only created a read transaction'


def query_execution_details(fixture):
    before = dict(fixture.read_transactions())
    expected=str(sum(i for i in range(3000) if i%17))
    query=fixture.query('SELECT SUM(amount) AS total FROM business.orders')
    assert query['status']=='succeeded',query
    assert query['result']['rows']==[[expected]] and query['execution_id'],query
    # The Worker close proof may already have arrived before the HTTP response.
    # Track this query's new snapshot transaction through its successful commit.
    reads = dict(fixture.read_transactions())
    created = reads.keys() - before.keys()
    assert len(created) == 1, (before, reads)
    transaction = next(iter(created))
    deadline = time.monotonic() + 10
    while reads[transaction] != 'committed':
        assert reads[transaction] == 'active' and time.monotonic() < deadline, reads
        time.sleep(.02)
        reads = dict(fixture.read_transactions())
    execution=fixture.api('/api/executions/'+query['execution_id'])
    assert execution['sql_query_id']==query['id'] and execution['attempts']
    assert sum(s['tasks'] for s in execution['stages'])>0 and any(s['parents'] for s in execution['stages'])
    assert {a['worker'] for a in execution['attempts']}.issubset(set(fixture.workers))
    assert all(a['stage_round']>0 for a in execution['attempts'])
    assert all(a['started_at'] and a['finished_at'] and int(a['duration_ns'])>0 and a['elapsed_seconds']>0 and a['clock_source']=='master' for a in execution['attempts'])


def query_csv_download(fixture):
    from role_layout_fixture import check_role_layout
    scan=fixture.query('SELECT user_id,amount FROM business.orders')
    assert scan['status']=='succeeded' and scan['result']['row_count']=='3000' and len(scan['result']['rows'])==100
    assert not list((fixture.workspace/scan['id']).glob('result.*'))
    for directory, role in (('catalog', 'metadata'), ('master', 'master'), ('worker-0', 'worker'),
                            ('worker-1', 'worker'), ('frontend', 'frontend'), ('console', 'console')):
        check_role_layout(fixture.root / directory, role)
    assert fixture.workspace.parent == fixture.root / 'console/tmp'
    before=[key for key,_ in fixture.read_transactions()]
    for attempt in range(2):
        if hasattr(fixture,'hdfs'):
            assert list((fixture.hdfs.root/'console-results').rglob('*.parquet'))
            fixture.hdfs.requests.clear()
        with urlopen(fixture.url+'/api/queries/'+scan['id']+'/result') as response:
            rows=list(csv.reader(response.read().decode().splitlines()))
            assert response.headers['Content-Type'].startswith('text/csv') and len(rows)==3001 and any(r[1]=='\\N' for r in rows[1:])
            assert rows[0]==['user_id','amount']
            assert sorted((int(key),value) for key,value in rows[1:])==[
                (i,str(i) if i%17 else '\\N') for i in range(3000)]
        if hasattr(fixture,'hdfs'):
            assert any(q.get('op')==['OPEN'] for _,_,q in fixture.hdfs.requests)
            assert not list(fixture.root.glob('worker-*/**/*-held.parquet'))
        if attempt == 0:
            # An independent reader cannot retry the HTTP handler's pending close.
            # Its admission proves the first download released the cursor at EOF.
            pending_close={}
            reader=result_csv(fixture.master,scan['execution_id'],scan['result']['columns'],3000,pending_close)
            try:
                assert next(reader)==b'"user_id","amount"\r\n'
            finally:
                reader.close()  # Stop before consuming any data rows, as on disconnect.
            assert not pending_close, 'early disconnect left the result cursor open'
    assert before==[key for key,_ in fixture.read_transactions()]
    assert not list((fixture.workspace/scan['id']).glob('result.*'))


def failed_binding_has_no_read_transaction(fixture):
    before_bad=fixture.read_transactions()
    bad=fixture.query('SELECT missing_column FROM business.orders')
    assert bad['status']=='failed' and bad['sqlstate']=='42703' and not bad['execution_id']
    assert fixture.read_transactions()==before_bad,'failed binding acquired a read transaction'


def reject_multiple_statements(fixture):
    multiple=fixture.query('SELECT * FROM business.orders; SELECT * FROM business.orders')
    assert multiple['status']=='failed' and not multiple['execution_id']


def observe_external_pg_execution(fixture):
    connection=PgLibrary(fixture.config['install']).connect(fixture.config)
    try:
        assert connection.query('SELECT COUNT(*) FROM business.orders')==[['3000']]
        external_id=connection.query("SELECT current_setting('lemo.session_last_query_id')")[0][0]
    finally:connection.close()
    deadline=time.monotonic()+10
    while time.monotonic()<deadline:
        state=fixture.api('/api/state')
        external=[q for q in state['executions'] if q['id']==external_id]
        if external:break
        time.sleep(.1)
    assert external and external[0]['sql_query_id'] is None
    assert (fixture.frontend/'tmp/data/postmaster.pid').read_text().splitlines()[0]==fixture.postmaster


def crash_restart_removes_stale_results(fixture):
    scan = fixture.query('SELECT user_id,amount FROM business.orders')
    assert scan['status'] == 'succeeded', scan
    old_workspace=fixture.workspace
    assert (old_workspace/scan['id']/'query.json').exists()
    fixture.server.kill();fixture.server.wait(timeout=10)
    assert old_workspace.exists(), 'crash test did not leave a stale console session'
    fixture.start_web(retention_seconds=1)
    deadline=time.monotonic()+10
    while old_workspace.exists() and time.monotonic()<deadline:time.sleep(.02)
    assert not old_workspace.exists(),'restart did not asynchronously collect the abandoned session'
    state=fixture.api('/api/state')
    assert not state['queries'] and state['result_retention_seconds']==1


def result_expiration(fixture):
    assert fixture.api('/api/state')['result_retention_seconds'] == 1
    expected = str(sum(i for i in range(3000) if i % 17))
    retained=fixture.query('SELECT SUM(amount) AS total FROM business.orders')
    assert retained['status']=='succeeded' and retained['expires_at']-retained['finished_at']==1,retained
    with urlopen(fixture.url+'/api/queries/'+retained['id']+'/result') as response:
        assert expected in response.read().decode()
    from urllib.error import HTTPError
    deadline=time.monotonic()+10
    while time.monotonic()<deadline:
        try:fixture.api('/api/queries/'+retained['id'])
        except HTTPError as error:
            assert error.code==404;break
        time.sleep(.03)
    else:raise AssertionError('expired console result remained accessible')
    deadline=time.monotonic()+5
    while (fixture.workspace/retained['id']).exists() and time.monotonic()<deadline:time.sleep(.02)
    assert not (fixture.workspace/retained['id']).exists()
    try:fixture.api('/api/queries/'+retained['id']+'/result')
    except HTTPError as error:assert error.code==404
    else:raise AssertionError('expired CSV download was admitted')
    assert not fixture.api('/api/state')['queries']


def shutdown_preserves_cluster(fixture):
    fixture.server.terminate();fixture.server.wait(timeout=15)
    assert all(p.poll() is None for p in fixture.processes),'Web stopped a cluster service'
    connection=PgLibrary(fixture.config['install']).connect(fixture.config)
    try:
        assert connection.query('SELECT COUNT(*) FROM business.orders')==[['3000']]
        connection.query("SELECT current_setting('lemo.session_last_query_id')")[0][0]
    finally:connection.close()
    assert rpc(fixture.catalog)


CONSOLE_CASES = {
    'deployed_console_detects_frontend_readiness': deployed_console_detects_frontend_readiness,
    'observe_compaction_state': observe_compaction_state,
    'observe_cluster_configuration': observe_cluster_configuration,
    'observe_external_services': observe_external_services,
    'catalog_without_manifests': catalog_without_manifests,
    'preview_without_manifests': preview_without_manifests,
    'compile_only_preview': compile_only_preview,
    'query_execution_details': query_execution_details,
    'query_csv_download': query_csv_download,
    'failed_binding_has_no_read_transaction': failed_binding_has_no_read_transaction,
    'reject_multiple_statements': reject_multiple_statements,
    'observe_external_pg_execution': observe_external_pg_execution,
    'crash_restart_removes_stale_results': crash_restart_removes_stale_results,
    'result_expiration': result_expiration,
    'shutdown_preserves_cluster': shutdown_preserves_cluster,
}


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--binary',type=Path,default=ROOT/'build/lemo')
    parser.add_argument('--metadata',type=Path,required=True)
    parser.add_argument('--pg-deps',type=Path,default=ROOT/'.deps/pg-portal')
    parser.add_argument('--pg-module',type=Path,default=ROOT/'build/lemo_pg.so')
    parser.add_argument('--shared-read-cases',action='store_true',help=argparse.SUPPRESS)
    parser.add_argument('--preview',action='store_true',help='Keep the independently provisioned fixture alive')
    parser.add_argument('--case', choices=CONSOLE_CASES, help='Run one resident Console scenario')
    args = parser.parse_args()
    if args.shared_read_cases and (args.preview or args.case):
        parser.error('Shared Console fixture requires per-case read requests')
    if args.preview and args.case:
        parser.error('--preview and --case are mutually exclusive')
    fixture = Fixture(args)
    passed = []
    from e2e_shared_environment import FixtureTimings, announce_fixture_root, serve_shared_cases
    timings=FixtureTimings(fixture.root) if args.shared_read_cases else None
    if args.shared_read_cases:announce_fixture_root(fixture.root)
    try:
        fixture.start_cluster()
        from resident_shared_cases import SHARED_CONSOLE_CASES
        selected = () if args.shared_read_cases else (args.case,) if args.case else tuple(CONSOLE_CASES)
        if not args.preview and selected and selected[0] == 'deployed_console_detects_frontend_readiness':
            deployed_console_detects_frontend_readiness(fixture)
            passed.append(selected[0])
            selected = selected[1:]
        if selected or args.preview or args.shared_read_cases:
            if not fixture.pg_started:
                fixture.start_frontend()
            fixture.start_web(retention_seconds=1 if args.case == 'result_expiration' else 3600)
            fixture.wait_state()
        if args.preview:
            print(json.dumps({'preview':fixture.url,'artifacts':str(fixture.root)}),flush=True)
            signal.signal(signal.SIGTERM,lambda *_:sys.exit(0))
            while True:time.sleep(1)
        if args.shared_read_cases:
            from test_worker_resources import rpc as fixture_rpc
            from rpc_fixture import active_queries
            def manifest_state():
                return [(str(path.relative_to(fixture.root)),hashlib.sha256(path.read_bytes()).hexdigest())
                        for path in sorted(fixture.hdfs.root.rglob('*.avro'))]
            manifests=manifest_state()
            from iceberg_read_environment import catalog_state, validate_catalog_transition, object_digests
            local_object = fixture.hdfs.path
            catalog_baseline=catalog_state(fixture.root/'catalog/data')
            object_baseline=object_digests(catalog_baseline,local_object)
            def clean_read_state():
                assert fixture.server.poll() is None and all(p.poll() is None for p in fixture.processes), 'Console shared service exited'
                assert manifest_state()==manifests, 'Console manifest fixture was not restored'
                assert len(fixture.shared_workers)==2, 'Shared Worker identities missing'
                deadline=time.monotonic()+10
                while True:
                    diagnostic=fixture_rpc(fixture.master,6,'LEMO_CLUSTER 1 diagnostics')
                    capacities=[list(map(int,fixture_rpc(address,7,json.dumps(incarnation)).split())) for address,incarnation in fixture.shared_workers]
                    current=catalog_state(fixture.root/'catalog/data')
                    reads_done=all(row[5] in ('committed','aborted') for row in current['ice_read_transactions'])
                    pins_done=all(row[5]==1 for row in current['ice_reads'])
                    if reads_done and pins_done and active_queries(diagnostic)==0 and all(running==queued==0 for _,running,queued in capacities):break
                    assert time.monotonic()<deadline,(diagnostic,capacities)
                    time.sleep(.02)
                validate_catalog_transition(catalog_baseline,current)
                assert object_digests(current,local_object)==object_baseline, 'Console fixed objects changed'
                assert manifest_state()==manifests, 'Console manifests changed during drain'
            def execute_read(case):
                nonlocal catalog_baseline
                phases={};phase='case_preparation';began=time.monotonic();passed_case=False
                def mark(next_phase):
                    nonlocal phase,began
                    now=time.monotonic();phases[phase]=phases.get(phase,0.0)+now-began;phase,began=next_phase,now
                try:
                    clean_read_state()
                    fixture.seed_reads=fixture.read_transactions()
                    mark('case_execution')
                    CONSOLE_CASES[case](fixture)
                    mark('case_cleanup');clean_read_state()
                    if case!='observe_external_pg_execution':
                        assert fixture.read_transactions()==fixture.seed_reads, 'Read-free Console case acquired a read transaction'
                    catalog_baseline=catalog_state(fixture.root/'catalog/data');passed_case=True
                    return phases
                finally:
                    mark('finished')
                    directory=fixture.root/'shared-cases';directory.mkdir(exist_ok=True)
                    (directory/(case+'.json')).write_text(json.dumps({'case':case,'passed':passed_case,'seconds_by_phase':phases},indent=2)+'\n')
            clean_read_state();timings.switch('shared_environment')
            serve_shared_cases(fixture.root,execute_read,SHARED_CONSOLE_CASES)
            return
        for case_id in selected:
            CONSOLE_CASES[case_id](fixture)
            passed.append(case_id)
        report = {'status': 'passed', 'cases': passed, 'artifacts': str(fixture.root)}
        (fixture.root/'result.json').write_text(json.dumps(report, ensure_ascii=False, indent=2))
        print(json.dumps(report, ensure_ascii=False))
    finally:
        succeeded=sys.exc_info()[0] is None and not args.preview
        cleanup_ok=False
        try:
            if timings:timings.switch('environment_cleanup')
            fixture.close(succeeded=succeeded)
            cleanup_ok=True
        finally:
            if args.shared_read_cases:
                (fixture.root/'environment-cleanup.json').write_text(json.dumps({'cleanup_confirmed':cleanup_ok,'body_passed':succeeded})+'\n')
            if timings:timings.finish('passed' if succeeded and cleanup_ok else 'failed')


if __name__ == '__main__':
    main()
