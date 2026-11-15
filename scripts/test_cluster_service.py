#!/usr/bin/env python3
"""Persistent membership and query service with real worker processes and owned plans."""
import concurrent.futures
import json
import os
from pathlib import Path
import shlex
import signal
import subprocess
import sys
import tempfile
import time
import duckdb
import grpc
from grpc_transport import channel, call as typed_call, _messages
from rpc_fixture import convert,values,query_id,bind_query,label_text

binary=Path(sys.argv[1]).resolve()
fixture=Path(sys.argv[2]).resolve()
plan_fixture=Path(sys.argv[3]).resolve()
root=Path(tempfile.mkdtemp(prefix='cluster-service-',dir=Path(__file__).resolve().parents[1]/'runs'))
children=[]

def cli(*args,ok=True):
    label=None
    if args[0]=='cluster-submit':
        label=args[2];args=(*args[:2],*args[3:])
    elif args[0] in ('cluster-status','cluster-result','cluster-cancel','cluster-release'):
        args=(*args[:2],query_id(args[1],args[2]),*args[3:])
    result=subprocess.run([str(binary),*map(str,args)],capture_output=True,text=True,timeout=40)
    if label is not None and result.returncode==0:
        bind_query(args[1],label,result.stdout.split('query_id=',1)[1].splitlines()[0])
    assert coor.poll() is None,('coordinator exited',coor.returncode,coor.args)
    if ok and result.returncode:
        raise AssertionError((args,result.stdout,result.stderr))
    if not ok:
        assert result.returncode, (args,'unexpected success')
    return label_text(args[1],result.stdout)

def start(args,directory,label):
    directory.mkdir(parents=True,exist_ok=True)
    log=directory/'process.log'
    with log.open('w') as out:
        proc=subprocess.Popen(list(map(str,args)),stdout=out,stderr=subprocess.STDOUT,
                              env=dict(os.environ,CSPARK_QUERY_TRACE='1'))
    children.append(proc)
    def endpoint():
        assert proc.poll() is None,log.read_text()
        for line in log.read_text().splitlines():
            if line.startswith(label+'='):
                return line.split()[0].split('=',1)[1]
    return proc,wait(endpoint),log

def wait(predicate,timeout=30):
    deadline=time.monotonic()+timeout
    while time.monotonic()<deadline:
        result=predicate()
        if result:
            return result
        time.sleep(.03)
    raise AssertionError('deadline: '+str(predicate))

def members(endpoint):
    lines=cli('cluster-members',endpoint).splitlines()
    assert lines[0].startswith('CSPARK_MEMBERS 1 '),lines
    result=[]
    for line in lines[1:]:
        fields=shlex.split(line)
        assert len(fields)==10,fields
        result.append(dict(id=fields[0],inc=fields[1],registration=fields[2],endpoint=fields[3],state=fields[4],
                           slots=int(fields[5]),threads=int(fields[6]),memory=int(fields[7]),reserved=int(fields[8]),occupied=int(fields[9])))
    return result

def reserved(endpoint,count):
    ms=members(endpoint)
    return ms if sum(m['reserved'] for m in ms)==count else None

def state(endpoint,id):
    fields=shlex.split(cli('cluster-status',endpoint,id))
    assert fields[:2]==['CSPARK_QUERY','1'],fields
    return fields[2]

def finish(endpoint,id,expected='succeeded'):
    terminal=wait(lambda: (s if (s:=state(endpoint,id)) in ('succeeded','failed','cancelled') else None))
    assert terminal==expected,cli('cluster-status',endpoint,id)

def worker(coordinator,name):
    return start([binary,'join-worker',coordinator,'127.0.0.1:0',root/name,'--heartbeat-ms','250'],root/name,'worker')

def stop(proc):
    if proc.poll() is None:
        proc.kill();proc.wait(timeout=10)

try:
    db=duckdb.connect()
    data=root/'data.parquet'
    db.execute(f"COPY (SELECT 1::BIGINT user_id,2::BIGINT amount) TO '{data}' (FORMAT PARQUET)")
    retired_root=root/'retired-source-master'
    retired=subprocess.run([str(binary),'coordinator-serve','127.0.0.1:0',str(retired_root),
                            '--table','orders='+str(data)],capture_output=True,text=True,timeout=10)
    assert retired.returncode and 'unknown Coordinator option' in retired.stderr,(retired.stdout,retired.stderr)
    assert not retired_root.exists(),'retired source option created a master service'
    fixture_query=root/'fixture.native'
    subprocess.run([str(fixture),'--query-plan',str(fixture_query)],check=True)
    fixture_message=convert('decode-plan',fixture_query.read_bytes(),values().NativeQuery)
    coor,address,_=start([fixture,root/'fixture',data],root/'fixture','coordinator')
    # Existing service paths are never owned by a submitted query or release.
    cli('cluster-release',address,'rpc',ok=False)
    assert next((root/'fixture').glob('session-*/rpc')).is_dir()
    cli('cluster-release',address,'.query-logs',ok=False)
    assert next((root/'fixture').glob('session-*/.query-logs')).is_dir()
    # Query may wait for a node to join; clients never send a Worker list.
    cli('cluster-submit',address,'before-join','--native-query',fixture_query,'--principal','fast')
    assert state(address,'before-join')=='running'
    w1,e1,_=worker(address,'w1');w2,e2,_=worker(address,'w2')
    wait(lambda: len([m for m in members(address) if m['state']=='alive'])==2)
    finish(address,'before-join')
    initial_job=next((root/'fixture').glob('session-*/'+query_id(address,'before-join')))
    previous=query_id(address,'before-join')
    cli('cluster-submit',address,'new-submission','--native-query',fixture_query,'--principal','fast')
    assert query_id(address,'new-submission')!=previous
    finish(address,'new-submission')
    # Admission order alone does not block capacity while an earlier resolver waits.
    cli('cluster-submit',address,'gated','--native-query',fixture_query,'--principal','gated')
    cli('cluster-submit',address,'gated-second','--native-query',fixture_query,'--principal','gated')
    wait(lambda: state(address,'gated')=='running' and state(address,'gated-second')=='running')
    # Both earlier callers are blocked in the real fixture resolver. A third
    # query must finish before either gate opens, not just eventually converge.
    cli('cluster-submit',address,'bypass-idle','--native-query',fixture_query,'--principal','fast')
    finish(address,'bypass-idle')
    assert state(address,'gated')=='running' and state(address,'gated-second')=='running'
    (root/'release-gate').touch()
    finish(address,'gated'); finish(address,'gated-second')
    # Freeze membership admission until both ready sets are visible; this also
    # checks ordered ready work when eligibility changes between scheduler polls.
    initial=members(address)
    for m in initial: cli('cluster-drain',address,m['id'])
    cli('cluster-submit',address,'fifo-first','--native-query',fixture_query,'--principal','slow-many')
    cli('cluster-submit',address,'fifo-second','--native-query',fixture_query,'--principal','fast')
    def queued():
        text=cli('cluster-diagnostics',address)
        rows=[shlex.split(line) for line in text.splitlines() if '"fifo-' in line and line.split()[0].isdigit()]
        return rows if len(rows)==2 and int(rows[0][2])==8 and int(rows[1][2])==2 else None
    wait(queued)
    assert all(m['reserved']==0 for m in members(address))
    cli('cluster-resume',address,initial[0]['id'])
    # Serial preparation or a busy query lock may let the younger query use a
    # free slot. Check the shared ledger without imposing strict global FIFO.
    reservation_snapshot=wait(lambda: reserved(address,2))
    assert sum(member['reserved'] for member in reservation_snapshot)==2,reservation_snapshot
    assert all(0<=m['reserved']<=m['slots'] and 0<=m['occupied']<=m['slots']
               for m in reservation_snapshot),reservation_snapshot
    assert all(m['reserved']==0 for m in reservation_snapshot if m['id']!=initial[0]['id']),reservation_snapshot
    diagnostics=cli('cluster-diagnostics',address)
    assert 'CSPARK_RESOURCES 1' in diagnostics,diagnostics
    finish(address,'fifo-first'); finish(address,'fifo-second')
    first_job=next((root/'fixture').glob('session-*/'+query_id(address,'fifo-first')))
    second_job=next((root/'fixture').glob('session-*/'+query_id(address,'fifo-second')))
    grants=[json.loads(line) for line in (first_job.parent.parent/'logs'/'scheduling.log').read_text().splitlines()]
    # Compare each query's first dispatch per Attempt, allowing inter-query
    # overlap and reselection of the same Attempt after a known non-admission.
    # The controlled taskset_offers case proves Query priority when both queries
    # can accept offers; this real-service case also has bounded preparation.
    for name,suffixes in (
            ('fifo-first',[f'-stage-{i}-task-0-attempt-0' for i in range(9)]),
            ('fifo-second',[f'-stage-0-task-{i}-attempt-0' for i in range(2)])):
        dispatches=[row for row in grants if row['event']=='dispatch' and row['request_id']==query_id(address,name)]
        attempts=list(dict.fromkeys(row['task'] for row in dispatches))
        assert len(attempts)==len(suffixes),dispatches
        assert all(task.endswith(suffix) for task,suffix in zip(attempts,suffixes)),dispatches
        assert all(row['worker']==initial[0]['endpoint'] for row in dispatches),dispatches
    for job,count in ((first_job,9),(second_job,2)):
        events=[json.loads(line) for line in (job/'events.log').read_text().splitlines()]
        for row in events:
            assert row['log_version']==1 and row['event']=='attempt_state' and row['role']=='master',row
            assert row['request_id']==job.name and row['worker_id']==initial[0]['id'],row
            assert (row['incarnation'],row['registration'])==(initial[0]['inc'],initial[0]['registration']),row
            assert isinstance(row['timestamp_ms'],int) and isinstance(row['message'],str),row
            execution_ids={grant['query_id'] for grant in grants if grant['request_id']==job.name}
            assert execution_ids=={row['query_id']} and all(isinstance(row[key],int) for key in
                ('stage_id','task_id','attempt_id','stage_round')),row
        selected=[row for row in events if row['state']=='selected']
        assert len(selected)==count and len({row['task'] for row in selected})==count,selected
        assert all(row['stage_round']>0 for row in selected),selected
        assert not (job/'stages.log').exists() and not (job/'stage-rounds').exists()
    wait(lambda: all(m['reserved']==0 for m in members(address)))
    # Cancel a waiting query and verify the next query can use the released queue.
    cli('cluster-submit',address,'queue-head','--native-query',fixture_query,'--principal','slow-many')
    cli('cluster-submit',address,'queue-cancel','--native-query',fixture_query,'--principal','fast')
    wait(lambda: '"queue-cancel"' in cli('cluster-diagnostics',address))
    cli('cluster-cancel',address,'queue-cancel');finish(address,'queue-cancel','cancelled')
    cli('cluster-cancel',address,'queue-head');finish(address,'queue-head','cancelled')
    cli('cluster-submit',address,'after-queue-cancel','--native-query',fixture_query,'--principal','fast');finish(address,'after-queue-cancel')
    for m in initial: cli('cluster-resume',address,m['id'])
    # Reuse one typed connection so CLI process startup cannot hide the brief
    # four-reservation overlap. The typed slow workload and kill boundary stay intact.
    with channel(address) as live:
        m=_messages()
        for query in ('parallel-a','parallel-b'):
            bind_query(address,query,typed_call(live,'Cluster','SubmitPlan',m.SubmitPlanRequest(submission_version=1,partitions=2,principal='slow',plan=fixture_message)).query_id)
        def simultaneous():
            rows=typed_call(live,'Cluster','Members').members
            if sum(row.reserved for row in rows)!=4:return None
            return [dict(id=row.worker_id,inc=row.incarnation,registration=row.registration,
                         endpoint=row.endpoint.host+':'+str(row.endpoint.port),slots=row.slots,
                         occupied=row.occupied,reserved=row.reserved,state=row.state) for row in rows]
        observed=wait(simultaneous)
    assert all(m['occupied']<=m['slots'] for m in observed),observed
    old=next(m for m in observed if m['endpoint']==e1)
    # Kill while tasks are in flight; remaining Worker must retry without selecting dead attempts.
    stop(w1)
    finish(address,'parallel-a'); finish(address,'parallel-b')
    jobs=[next((root/'fixture').glob('session-*/'+query_id(address,label))) for label in ('parallel-a','parallel-b')]
    events=[json.loads(line) for job in jobs for line in (job/'events.log').read_text().splitlines()]
    lost=[e for e in events if e['state']=='lost' and e['worker']==e1]
    assert lost,events
    assert all(row['incarnation']==old['inc'] and row['registration']==old['registration'] and
               row['worker_id']==old['id'] for row in lost),lost
    assert {row['request_id'] for row in events}=={query_id(address,label) for label in ('parallel-a','parallel-b')},events
    assert all(not any(all(e[k]==old_attempt[k] for k in ('query_id','task','worker')) and e['state']=='selected' for e in events) for old_attempt in lost),events
    assert any(e['state']=='selected' and e['attempt_id']==1 for e in events),events
    history_path=root/'fixture'/'logs'/'query-history.log'
    def released_history(label):
        request=query_id(address,label)
        def read():
            if not history_path.exists():
                return None
            rows=[json.loads(line) for line in history_path.read_text().splitlines(keepends=True)
                  if line.endswith('\n')]
            rows=[row for row in rows if row.get('request_id')==request]
            return rows if any(row['event']=='query_released' for row in rows) else None
        return wait(read)
    for label,job in zip(('parallel-a','parallel-b'),jobs):
        cli('cluster-release',address,label)
        rows=released_history(label)
        assert not job.exists()
        stages=[row for row in rows if row['event']=='stage_state' and row['state']=='completed']
        assert len(stages)==3,rows
        for stage in stages:
            attempts=[row for row in rows if row['event']=='attempt_state' and row['stage_id']==stage['stage_id']
                      and row['stage_round']==stage['stage_round']]
            assert stage['round_tasks']==stage['round_selected_tasks']==1 and stage['duration_ns']>0,stage
            assert stage['round_output_rows']==(2 if stage['stage_id']==2 else 1) and stage['round_output_bytes']>0,stage
            assert sum(row['state']=='lost' for row in attempts)==stage['failed_attempts'],attempts
            assert sum(row['state']=='selected' and row['attempt_id']>0 for row in attempts)==stage['retried_attempts'],attempts
    wait(lambda: all(m['reserved']==0 for m in members(address) if m['state']=='alive'))
    w1,e1,_=worker(address,'w1')
    restarted=wait(lambda: next((m for m in members(address) if m['id']==old['id'] and m['inc']!=old['inc'] and m['state']=='alive'),None))
    assert restarted['registration']!=old['registration']
    # Restarted Worker keeps ID; drain survives heartbeat and prevents new reservations.
    cli('cluster-drain',address,restarted['id'])
    wait(lambda: next(m for m in members(address) if m['id']==old['id'])['state']=='draining')
    # Keep admission, occupancy observation and cancellation on one connection:
    # CLI startup must not consume the short pre-publication cancellation window.
    # This is a Query cancellation check, not a CPU-execution barrier.
    with channel(address) as live:
        m=_messages()
        submitted=typed_call(live,'Cluster','SubmitPlan',m.SubmitPlanRequest(
            submission_version=1,partitions=2,principal='slow',plan=fixture_message))
        assert submitted.query_id,submitted
        bind_query(address,'cancel-running',submitted.query_id)
        def cancel_capacity():
            rows=typed_call(live,'Cluster','Members').members
            return rows if sum(row.reserved for row in rows)==2 else None
        during=wait(cancel_capacity)
        assert next(row for row in during if row.worker_id==old['id']).reserved==0
        cancelled=typed_call(live,'Cluster','CancelQuery',m.QueryId(request_id=submitted.query_id))
        assert cancelled.state=='accepted',cancelled
    finish(address,'cancel-running','cancelled')
    cli('cluster-cancel',address,'cancel-running')
    cli('cluster-cancel',address,'cancel-running')
    cli('cluster-release',address,'cancel-running')
    cancel_history=released_history('cancel-running')
    assert any(row['event']=='query_state' and row['state']=='cancelled' for row in cancel_history),cancel_history
    assert any(row['event']=='stage_state' and row['state']=='cancelled' and row['round_ended']==1
               for row in cancel_history),cancel_history
    cli('cluster-resume',address,restarted['id'])
    # Force one small request onto the replacement generation; preserve the
    # existing failure scenario, task counts and timeout settings above.
    survivor=next(member for member in members(address) if member['id']!=old['id'])
    cli('cluster-drain',address,survivor['id'])
    cli('cluster-submit',address,'after-restart','--native-query',fixture_query,'--principal','fast')
    finish(address,'after-restart')
    replacement_job=next((root/'fixture').glob('session-*/'+query_id(address,'after-restart')))
    replacement_events=[json.loads(line) for line in (replacement_job/'events.log').read_text().splitlines()]
    assert replacement_events and all(row['request_id']==query_id(address,'after-restart') and row['worker_id']==old['id'] and
        row['incarnation']==restarted['inc'] and row['registration']==restarted['registration'] for row in replacement_events),replacement_events
    cli('cluster-resume',address,survivor['id'])
    cli('cluster-submit',address,'healthy','--native-query',fixture_query,'--principal','fast');finish(address,'healthy')
    cli('cluster-result',address,'healthy',root/'healthy.parquet')
    assert db.execute(f"SELECT * FROM read_parquet('{root/'healthy.parquet'}') ORDER BY ALL").fetchall()==[(1,2),(1,2)]
    cli('cluster-result',address,'healthy',root/'healthy.parquet',ok=False)
    healthy_job=next((root/'fixture').glob('session-*/'+query_id(address,'healthy')))
    cli('cluster-release',address,'healthy')
    healthy_history=released_history('healthy')
    assert any(row['event']=='query_state' and row['state']=='succeeded' and row['finished_ms']>=row['started_ms']
               for row in healthy_history),healthy_history
    cli('cluster-release',address,'healthy',ok=False) # released handles are no longer retained
    assert not healthy_job.exists()
    cli('cluster-status',address,'healthy',ok=False)
    cli('cluster-result',address,'healthy',root/'released-result.parquet',ok=False)
    cli('cluster-submit',address,'healthy-again','--native-query',fixture_query,'--principal','fast');finish(address,'healthy-again')
    assert data.exists(), 'release deleted source data'
    # An invalid query fails explicitly and leaves healthy capacity reusable.
    cli('cluster-submit',address,'bad','--native-query',fixture_query,'--principal','unknown');finish(address,'bad','failed')
    stop(w1);stop(w2);stop(coor)
    # Public CLI submits owned plans; separate processes, two files and NULL semantics.
    a=root/'orders-a.parquet';b=root/'orders-b.parquet'
    db.execute('CREATE TABLE orders AS SELECT (i%13)::BIGINT user_id, CASE WHEN i%7=0 THEN NULL ELSE i::BIGINT END amount FROM range(20000) t(i)')
    for i,path in enumerate((a,b)):
        db.execute(f"COPY (SELECT * FROM orders WHERE rowid%2={i}) TO '{path}' (FORMAT PARQUET)")
    coor,address,_=start([binary,'coordinator-serve','127.0.0.1:0',root/'pg','--frontend-role','fixture','--shared-table',f'orders={a}','--shared-table',f'orders={b}'],root/'pg','coordinator')
    w1,_,_=worker(address,'pg-w1');w2,_,_=worker(address,'pg-w2')
    wait(lambda: len(members(address))==2)
    queries=["SELECT user_id,COUNT(*) AS n,SUM(amount) AS total,MIN(amount) AS lo,MAX(amount) AS hi FROM orders GROUP BY user_id HAVING COUNT(*)>1",
             "SELECT COUNT(*) AS n,COUNT(amount) AS nn,SUM(amount) AS total FROM orders WHERE user_id>2",
             "SELECT a.user_id,COUNT(*) AS n FROM orders a JOIN orders b ON a.user_id=b.user_id GROUP BY a.user_id"]
    source=root/'service-source.bound'
    subprocess.run([str(plan_fixture),'source',str(a),str(source)],check=True)
    # Binding metadata stays readable even though it is not an executable query.
    m=_messages()
    with channel(address) as live:
        context=typed_call(live,'Cluster','ReadContext',m.ReadContextRequest(principal='fixture',sources=['orders']))
        assert len(context.bindings)==1 and context.bindings[0].source_name=='orders',context
        malformed=typed_call(live,'Cluster','DescribeNative',m.NativeDescribeRequest(
            principal='fixture',analysis=b'invalid-analysis'))
        assert malformed.HasField('error') and malformed.error.sqlstate=='0A000',malformed
        denied=typed_call(live,'Cluster','ExplainPlan',m.PlanExplanationRequest(
            principal='fixture',partitions=3,plan=source.read_bytes()))
        assert denied.HasField('error') and denied.error.sqlstate=='0A000',denied
        # Metadata cannot be submitted in the native query slot, even when
        # deliberately serialized as opaque query bytes.
        request=m.SubmitPlanRequest(submission_version=1,partitions=3,principal='fixture')
        request.plan.native_plan=context.bindings[0].SerializeToString()
        try:
            typed_call(live,'Cluster','SubmitPlan',request)
        except grpc.RpcError as error:
            assert error.code()==grpc.StatusCode.INVALID_ARGUMENT,error
        else:
            raise AssertionError('metadata accepted as native query')
    sessions=list((root/'pg').glob('session-*'));assert len(sessions)==1,sessions
    assert not (sessions[0]/'historical-refused').exists(), 'historical rejection created an execution job'
    failures=list((sessions[0].parent/'logs'/'failures'/'historical-refused').glob('events-tail.log'))
    assert all(' pending ' not in path.read_text() and ' running ' not in path.read_text() for path in failures),failures
    assert all(member['reserved']==0 for member in members(address))
    plans=[]
    for shape in ('service-group','service-global','service-join'):
        path=root/(shape+'.bound');subprocess.run([str(plan_fixture),shape,str(source),str(path),'--native'],check=True);plans.append(path)
        with channel(address) as live:
            described=typed_call(live,'Cluster','ExplainPlan',m.PlanExplanationRequest(
                principal='fixture',partitions=3,plan=path.read_bytes()),timeout=6)
            assert not described.HasField('error'),described
            explanation=described.description
        assert explanation.startswith('planning_path native'),(shape,explanation)
        (root/(shape+'-explain.log')).write_text(explanation)
    # Exercise the typed server decoder directly; CLI admission cannot hide a
    # mixed envelope or historical value mislabeled as a native payload.
    with channel(address) as live:
        for identity,payload,mixed in (
            ('native-mixed-envelope',plans[0].read_bytes(),True),
            ('native-historical-payload',source.read_bytes(),False)):
            request=m.SubmitPlanRequest(submission_version=1,partitions=3,principal='fixture')
            request.plan.native_plan=payload + (b' trailing' if mixed else b'')
            try:
                typed_call(live,'Cluster','SubmitPlan',request)
            except grpc.RpcError as error:
                assert error.code()==grpc.StatusCode.INVALID_ARGUMENT,(identity,error)
                assert error.details(),(identity,error.details())
            else:
                raise AssertionError((identity,'invalid typed native plan accepted'))
            assert not (sessions[0]/identity).exists(),(identity,'created an execution job')
            try:
                typed_call(live,'Cluster','QueryStatus',m.QueryId(request_id=identity))
            except grpc.RpcError as error:
                assert error.code()==grpc.StatusCode.INVALID_ARGUMENT and 'unknown query' in error.details(),(identity,error)
            else:
                raise AssertionError((identity,'invalid plan created a query identity'))
    assert all(member['reserved']==0 for member in members(address))
    def query(i):
        job=root/f'pg-query-{i}'
        cli('cluster-sql',address,job,'--native-query',plans[i],'--principal','fixture','--partitions','3')
        local=duckdb.connect()
        local.execute(f"CREATE VIEW orders AS SELECT * FROM read_parquet(['{a}','{b}'])")
        actual=local.execute(f"SELECT * FROM read_parquet('{job/'result.parquet'}') ORDER BY ALL").fetchall()
        expected=local.execute(f'SELECT * FROM ({queries[i]}) ORDER BY ALL').fetchall()
        assert actual==expected,(actual,expected)
        actual_types=[row[1] for row in local.execute(f"DESCRIBE SELECT * FROM read_parquet('{job/'result.parquet'}')").fetchall()]
        # SUM's declared public boundary is DECIMAL(38,0); the unchanged
        # DuckDB value oracle computes its integer SUM internally as HUGEINT.
        public_types=[['BIGINT','BIGINT','DECIMAL(38,0)','BIGINT','BIGINT'],
                      ['BIGINT','BIGINT','DECIMAL(38,0)'],['BIGINT','BIGINT']][i]
        assert actual_types==public_types,(actual_types,public_types)
    with concurrent.futures.ThreadPoolExecutor(2) as executor:
        list(executor.map(query,range(len(queries))))
    # The same client request ID in another master boot is a separate execution.
    cli('cluster-submit',address,'after-restart','--native-query',plans[0],'--principal','fixture')
    finish(address,'after-restart')
    next_master_job=next((root/'pg').glob('session-*/'+query_id(address,'after-restart')))
    next_master_events=[json.loads(line) for line in (next_master_job/'events.log').read_text().splitlines()]
    assert next_master_events and all(row['request_id']==query_id(address,'after-restart') for row in next_master_events),next_master_events
    assert {row['master_session'] for row in next_master_events}.isdisjoint(
        {row['master_session'] for row in replacement_events}),(next_master_events,replacement_events)
    assert {row['query_id'] for row in next_master_events}.isdisjoint(
        {row['query_id'] for row in replacement_events}),(next_master_events,replacement_events)
    # Graceful shutdown must stop query threads and release the root lock.
    coor.send_signal(signal.SIGTERM); assert coor.wait(timeout=10)==0
    evidence={'passed':['late worker join','FIFO ready sets and membership resume','idle predecessor bypass','queued cancellation','live task selection and stage rounds','scheduler diagnostics','server query identity and expired handle rejection','global resource reservations','real Worker SIGKILL and retry',
                        'stable ID restart and new generation','drain/resume','running cancellation','result transfer','explicit terminal result release','service path ownership rejection',
                        'concurrent owned plans and Join aggregate versus DuckDB','graceful Coordinator shutdown'],
              'root':str(root),'physical_multi_host':False,
              'fifo_baseline':{'workers':1,'slots':2,'first_ready_tasks':8,'first_collection_tasks':1,'second_tasks':2,
                               'ready_to_reserve_ns':[row['wait_ns'] for row in grants if row['request_id'] in (first_job.name,second_job.name)],
                               'scope':'controlled fixture including drain wait; not a production throughput benchmark'}}
    (root/'validation.json').write_text(json.dumps(evidence,indent=2))
    print(json.dumps(evidence,indent=2))
finally:
    for proc in reversed(children):stop(proc)
    print('evidence='+str(root),flush=True)
