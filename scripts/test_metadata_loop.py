#!/usr/bin/env python3
"""Real metadata service / owned plans / Workers; normal resident frontend at the end."""
import argparse
from pathlib import Path
from collections import Counter
import os,subprocess,tempfile,time,sqlite3,shlex,json,hashlib,signal,sys,getpass
from test_pg_custom_scan import Client
import pyarrow as pa
import pyarrow.parquet as pq
from pyiceberg.table import StaticTable
from test_worker_resources import Worker,quote,rpc
ROOT=Path(__file__).resolve().parents[1]
def main():
 p=argparse.ArgumentParser();p.add_argument('binary',type=Path);p.add_argument('metadata',type=Path);p.add_argument('--plan-fixture',type=Path,required=True);p.add_argument('--pg-deps',type=Path,default=ROOT/'.deps/pg-portal');p.add_argument('--pg-module',type=Path,default=ROOT/'build/cspark_pg.so');a=p.parse_args();binary=a.binary.resolve();metadata=a.metadata.resolve()
 root=Path(tempfile.mkdtemp(prefix='metadata-loop-',dir=ROOT/'runs'));print('artifacts='+str(root),flush=True)
 processes=[];logs=[];workers=[];endpoint=None;frontend=None;pg_started=False;pg_client=None
 env={k:v for k,v in os.environ.items() if k not in ('CSPARK_PRIVATE_PG_DEBUG','CSPARK_FRONTEND_DSN')}
 def run(args,success=True):
  r=subprocess.run([str(binary),*map(str,args)],env=env,text=True,capture_output=True,timeout=100)
  if success:assert r.returncode==0,(args,r.stdout,r.stderr)
  else:assert r.returncode!=0,(args,r.stdout,r.stderr)
  return r.stdout+r.stderr
 def start(fault=None):
  log=(root/('metadata-'+str(len(processes))+'.log')).open('w');logs.append(log);proc=subprocess.Popen([str(metadata),'127.0.0.1:0',str(root/'store')] if not fault else [str(metadata.parent/'metadata_fault_worker'),str(root/'store'),fault],stdout=log,stderr=log);processes.append(proc)
  for _ in range(500):
   assert proc.poll() is None,Path(log.name).read_text()
   text=Path(log.name).read_text()
   for line in text.splitlines():
    if line.startswith('metadata='):return line.strip().split('=',1)[1]
   time.sleep(.02)
  raise RuntimeError('metadata startup deadline')
 def call(body,success=True):return run(['metadata-rpc',endpoint,body],success)
 def current():
  with sqlite3.connect(root/'store/catalog.db') as db:return db.execute("SELECT metadata FROM ice_tables WHERE name='orders'").fetchone()[0]
 def oracle(location):return StaticTable.from_metadata(location).scan().to_arrow().to_pylist()
 try:
  endpoint=start()
  # Exercise public C++17 CLI management against the independently built service.
  run(['metadata-catalog',endpoint,'create','analytics','c03-create'])
  catalog_description=run(['metadata-catalog',endpoint,'describe','analytics'])
  run(['metadata-namespace',endpoint,'create','analytics','sales','c03-sales','owner=finance'])
  run(['metadata-namespace',endpoint,'replace','analytics','sales','c03-properties','team=data'])
  assert 'data' in run(['metadata-namespace',endpoint,'describe','analytics','sales'])
  assert 'sales' in run(['metadata-namespace',endpoint,'list','analytics'])
  assert 'analytics' in run(['metadata-catalog',endpoint,'list'])
  run(['metadata-namespace',endpoint,'create','analytics','empty','c03-empty'])
  run(['metadata-namespace',endpoint,'drop','analytics','empty','c03-drop-empty'])
  run(['metadata-namespace',endpoint,'drop','analytics','empty','c03-drop-empty'])
  run(['metadata-catalog',endpoint,'rename','analytics','blocked','c03-blocked'],False)
  for i in range(2):workers.append(Worker(binary,root/f'worker-{i}','134217728','1').ready())
  schema=root/'schema';schema.write_text('2 1 "user_id" 0 0 0 1 2 "amount" 0 0 0 1')
  run(['metadata-create',endpoint,'local.default.orders','create-orders',schema]);empty=current();assert oracle(empty)==[]
  file=root/'input.parquet';pq.write_table(pa.table({'user_id':pa.array([1,2,None],pa.int64()),'amount':pa.array([10,None,30],pa.int64())}),file)
  def query(job,shape='rows',mode='',source=None,operation=None,native=False):
   plan=root/(job+'.bound')
   subprocess.run([str(a.plan_fixture), 'parquet' if source else 'metadata', str(source or endpoint), shape, str(plan), *(['--native'] if native else [])],env=env,check=True,timeout=30)
   args=['metadata-sql',endpoint,root/job,'--table','local.default.orders','--bound-plan' if native else '--historical-bound-plan',plan]
   if mode:args+=['--write',mode,'--request-id',operation or job]
   if source:args+=['--input',source]
   for w in workers:args+=['--worker',w.endpoint]
   return run(args)
  query('append-one',mode='append',source=file);first=current();assert len(oracle(first))==3
  # Description remains available with manifest and Parquet files unavailable.
  md=json.loads(Path(first).read_text())
  manifest=Path(next(s['manifest-list'] for s in md['snapshots'] if s['snapshot-id']==md['current-snapshot-id']))
  data_files=[Path(task.file.file_path) for task in StaticTable.from_metadata(first).scan().plan_files()]
  with sqlite3.connect(root/'store/catalog.db') as db:before_pins=db.execute('SELECT count(*) FROM ice_reads').fetchone()[0]
  hidden=[]
  try:
   for path in [manifest,*data_files]:
    moved=path.with_name(path.name+'.hidden');path.rename(moved);hidden.append((path,moved))
   description=run(['metadata-describe',endpoint,'orders'])
   assert first in description and 'iceberg' in description
   assert run(['metadata-exists',endpoint,'default.orders']).strip()=='1'
   assert 'orders' in run(['metadata-tables',endpoint,'local','default'])
  finally:
   for path,moved in reversed(hidden):moved.rename(path)
  with sqlite3.connect(root/'store/catalog.db') as db:assert db.execute('SELECT count(*) FROM ice_reads').fetchone()[0]==before_pins
  query('read-one');actual=pq.read_table(root/'read-one/result.parquet').to_pylist();assert len(actual)==3
  query('append-two',mode='append',source=file);second=current();assert len(oracle(second))==6 and len(oracle(first))==3
  # Exact saved identity confirms earlier success even after head moved.
  run(['metadata-resume',endpoint,root/'append-one']);assert current()==second
  query('overwrite',shape='key-two',mode='overwrite');third=current();assert oracle(third)==[{'user_id':2,'amount':None}]*2 and len(oracle(first))==3
  # Empty full overwrite remains a committed empty snapshot.
  query('empty-overwrite',shape='key-999',mode='overwrite');assert oracle(current())==[]
  query('append-again',mode='append',source=file)
  run(['metadata-catalog',endpoint,'create','scratch','scratch-create'])
  run(['metadata-catalog',endpoint,'rename','scratch','renamed','scratch-rename'])
  run(['metadata-catalog',endpoint,'drop','renamed','scratch-drop'])
  # Reader pin survives service process death and later head movement.
  read=call('acquire "local" "default" "orders" "held-reader" 0');held=shlex.split(read)[5]
  processes[-1].kill();processes[-1].wait();endpoint=start()
  assert run(['metadata-catalog',endpoint,'describe','analytics'])==catalog_description
  run(['metadata-catalog',endpoint,'create','analytics','c03-create'])
  assert 'data' in run(['metadata-namespace',endpoint,'describe','analytics','sales'])
  again=call('acquire "local" "default" "orders" "held-reader" 0');assert shlex.split(again)[5]==held
  run(['metadata-resume',endpoint,root/'append-one'])
  call('release "local" "default" "orders" "held-reader"')
  # Captured sealed file set recovers without original Worker/master files.
  target=call('acquire "local" "default" "orders" "manual-target" 0');r=shlex.split(target);table_id=r[4];base=r[5];schema_id=r[7]
  manual='"local" "default" "orders" "manual" "q-manual" '+quote(table_id)+' '+quote(base)+' 0 '+schema_id+' '+schema.read_text()
  call('begin '+manual)
  data=pq.read_table(file);good=root/'field-ids.parquet';fields=[pa.field('user_id',pa.int64(),metadata={b'PARQUET:field_id':b'1'}),pa.field('amount',pa.int64(),metadata={b'PARQUET:field_id':b'2'})];pq.write_table(data.cast(pa.schema(fields)),good)
  sha=hashlib.sha256(good.read_bytes()).hexdigest();descriptor='1 "q-manual" 9 0 1 '+quote(str(good))+' 3 '+str(good.stat().st_size)+' '+quote(sha)
  call('seal '+manual+' '+descriptor);good.unlink()
  processes[-1].kill();processes[-1].wait();endpoint=start()
  call('commit '+manual);assert len(oracle(current()))==6
  call('commit '+manual);assert len(oracle(current()))==6
  call('abort '+manual,False);call('reclaim '+manual,False)
  # Real process death after candidate metadata is durable, before pointer CAS,
  # and after atomic publication before any success response.
  for fault in ['before','after']:
   crash=manual.replace('"manual"',quote('crash-'+fault));call('begin '+crash)
   regenerated=root/('crash-'+fault+'.parquet');pq.write_table(data.cast(pa.schema(fields)),regenerated)
   descriptor='1 "q-manual" 10 0 1 '+quote(str(regenerated))+' 3 '+str(regenerated.stat().st_size)+' '+quote(hashlib.sha256(regenerated.read_bytes()).hexdigest())
   call('seal '+crash+' '+descriptor);regenerated.unlink()
   processes[-1].kill();processes[-1].wait();endpoint=start(fault)
   call('commit '+crash,False);processes[-1].wait(timeout=5);assert processes[-1].returncode==74
   endpoint=start();call('commit '+crash);call('commit '+crash)
  # A real second SqlCatalog transaction commits properties between candidate
  # generation and CAS. Upstream Transaction must refresh/retry the append.
  concurrent=manual.replace('"manual"','"native-retry"');call('begin '+concurrent)
  path=root/'retry-source.parquet';pq.write_table(data.cast(pa.schema(fields)),path)
  descriptor='1 "q-manual" 11 0 1 '+quote(str(path))+' 3 '+str(path.stat().st_size)+' '+quote(hashlib.sha256(path.read_bytes()).hexdigest())
  call('seal '+concurrent+' '+descriptor);path.unlink();processes[-1].kill();processes[-1].wait();endpoint=start('conflict')
  call('commit '+concurrent);assert json.loads(Path(current()).read_text())['properties']['cspark.concurrent-test']=='yes'
  assert 'injected real concurrent' in Path(logs[-1].name).read_text()
  processes[-1].kill();processes[-1].wait();endpoint=start()
  bad=manual.replace('"manual"','"bad-fields"');call('begin '+bad)
  # Missing field IDs must be rejected, and partial files retained safely.
  fbytes=file.stat().st_size;fsha=hashlib.sha256(file.read_bytes()).hexdigest()
  descriptor='1 "q-manual" 9 0 1 '+quote(str(file))+' 3 '+str(fbytes)+' '+quote(fsha)
  call('seal '+bad+' '+descriptor,False);call('abort '+bad);call('reclaim '+bad)
  malformed=manual.replace('"manual"','"malformed-parquet"');call('begin '+malformed)
  invalid=root/'not-parquet';invalid.write_bytes(b'not a valid parquet footer')
  desc='1 "q-manual" 12 0 1 '+quote(str(invalid))+' 3 '+str(invalid.stat().st_size)+' '+quote(hashlib.sha256(invalid.read_bytes()).hexdigest())
  call('seal '+malformed+' '+desc,False);call('status '+malformed);call('abort '+malformed)
  # A sealed, confirmed abandoned output is reclaimed; committed historical
  # snapshots stay readable and aborted identities remain permanently fenced.
  abandoned=manual.replace('"manual"','"abandoned"');call('begin '+abandoned)
  disposable=root/'abandoned-source.parquet';pq.write_table(data.cast(pa.schema(fields)),disposable)
  desc='1 "q-manual" 12 0 1 '+quote(str(disposable))+' 3 '+str(disposable.stat().st_size)+' '+quote(hashlib.sha256(disposable.read_bytes()).hexdigest())
  call('seal '+abandoned+' '+desc)
  with sqlite3.connect(root/'store/catalog.db') as db:owned=[Path(row[0]) for row in db.execute("SELECT path FROM ice_objects WHERE operation='abandoned'")]
  assert owned and all(path.exists() for path in owned)
  call('abort '+abandoned);call('reclaim '+abandoned);call('reclaim '+abandoned)
  assert all(not path.exists() for path in owned) and len(oracle(first))==3
  call('seal '+abandoned+' '+desc,False)
  # Multiple selected Tasks use the upstream MergeAppend implementation.
  merge=manual.replace('"manual"','"merge-tasks"');call('begin '+merge);descs=[]
  for task in range(2):
   path=root/('merge-'+str(task)+'.parquet');pq.write_table(data.cast(pa.schema(fields)),path)
   descs.append('"q-manual" 13 '+str(task)+' 1 '+quote(str(path))+' 3 '+str(path.stat().st_size)+' '+quote(hashlib.sha256(path.read_bytes()).hexdigest()))
  call('seal '+merge+' 2 '+' '.join(descs));call('commit '+merge)
  # A full overwrite based on an older head is rejected instead of rebased.
  stale=shlex.split(manual);stale[3]='stale-overwrite';stale[7]='1'
  stale=' '.join(quote(t) if i<7 else t for i,t in enumerate(stale))
  head=current();call('begin '+stale,False);assert current()==head;call('abort '+stale)
  # Duplicate task selection / conflicting payload rejected before publication.
  duplicate=manual.replace('"manual"','"duplicate"');call('begin '+duplicate)
  call('seal '+duplicate+' 2 '+descriptor.split(' ',1)[1]+' '+descriptor.split(' ',1)[1],False)
  call('begin '+manual.replace('"q-manual"','"different-query"'),False)
  call('release "local" "default" "orders" "manual-target"')
  # Normal resident frontend (no private PG flag) compiles the write SELECT and
  # executes native PG reads through master and an independently registered Worker.
  def external(args):
   result=subprocess.run(list(map(str,args)),env={k:v for k,v in os.environ.items() if k!='CSPARK_PRIVATE_PG_DEBUG'},capture_output=True,text=True,timeout=45)
   assert result.returncode==0,(args,result.stdout,result.stderr)
   return result.stdout
  def start_role(args,label):
   log=(root/(label+'.log')).open('w');logs.append(log);proc=subprocess.Popen(list(map(str,args)),stdout=log,stderr=log,env={k:v for k,v in os.environ.items() if k!='CSPARK_PRIVATE_PG_DEBUG'});processes.append(proc)
   for _ in range(500):
    assert proc.poll() is None,Path(log.name).read_text()
    for line in Path(log.name).read_text().splitlines():
     if line.startswith(label+'='):return line.split()[0].split('=',1)[1]
    time.sleep(.02)
   raise RuntimeError('role startup deadline')
  master=start_role([binary,'coordinator-serve','127.0.0.1:0',root/'master','--metadata',endpoint,'--catalog-table','orders=local.default.orders','--frontend-role',getpass.getuser()],'coordinator')
  start_role([binary,'join-worker',master,'127.0.0.1:0',root/'resident-worker'],'worker')
  frontend=root/'frontend';sockets=Path(tempfile.mkdtemp(prefix='cspark-metadata-pg-'));password=root/'password';password.write_text('metadata-test-password\n');password.chmod(0o600)
  external([sys.executable,ROOT/'scripts/pg_frontend.py','init',frontend,'--deps',a.pg_deps,'--module',a.pg_module,'--master',master,'--socket-dir',sockets,'--port','55441','--listen','','--password-file',password,'--auth-local','trust'])
  external([sys.executable,ROOT/'scripts/pg_frontend.py','start',frontend]);pg_started=True
  external([sys.executable,ROOT/'scripts/pg_frontend.py','bind',frontend,'--schema','business','--relation','orders','--source','orders'])
  pg_client=Client(sockets/'.s.PGSQL.55441')
  def pg(sql):
   rows,errors,_,_=pg_client.query(sql);assert not errors,(sql,errors);return rows
  expected=oracle(current());before_native=len(expected);native_added=sum(row['user_id']==1 for row in expected)
  assert pg('SELECT COUNT(*) FROM business.orders')==[[str(before_native)]]
  env.pop('CSPARK_PRIVATE_PG_DEBUG',None);env['CSPARK_FRONTEND_DSN']='host='+str(sockets)+' port=55441 dbname=postgres user='+getpass.getuser()
  run(['metadata-sql',endpoint,root/'resident-append','--table','local.default.orders','--alias','orders','--sql','SELECT user_id,amount FROM business.orders WHERE user_id=1','--write','append','--request-id','resident-append','--worker',workers[0].endpoint])
  assert pg('SELECT COUNT(*) FROM business.orders')==[[str(before_native+native_added)]]
  # Native saved plans share the existing target/receipt authority. Retain all
  # historical recovery samples and exercise this dispatch as an extra slice.
  before_native_metadata=len(oracle(current()))
  query('native-append',mode='append',source=file,native=True)
  native_metadata=current();assert len(oracle(native_metadata))==before_native_metadata+3
  run(['metadata-resume',endpoint,root/'native-append']);assert current()==native_metadata
  query('native-read',shape='key-two',native=True)
  assert Counter(tuple(sorted(row.items())) for row in pq.read_table(root/'native-read/result.parquet').to_pylist())==Counter(tuple(sorted(row.items())) for row in oracle(native_metadata) if row['user_id']==2)
  query('native-overwrite',mode='overwrite',source=file,native=True)
  assert len(oracle(current()))==3
  assert 'native_fragment' in (root/'native-overwrite/plan.txt').read_text()
  print('PASS C++ Iceberg append/overwrite/empty, fixed reads, two Workers, sealed recovery, crash boundaries, resident PG compiler/protocol, identities and safe reclaim',flush=True)
 finally:
  if pg_client:
   try:pg_client.close()
   except Exception:pass
  if pg_started:
   subprocess.run([str(a.pg_deps/'install/bin/pg_ctl'),'-D',str(frontend/'data'),'-m','fast','-w','stop'],capture_output=True,timeout=20)
  for w in workers:w.stop()
  for proc in reversed(processes):
   if proc.poll() is None:proc.terminate()
   try:proc.wait(timeout=5)
   except subprocess.TimeoutExpired:proc.kill();proc.wait()
  for log in logs:log.close()
if __name__=='__main__':main()
