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

if len(sys.argv) != (6 if sys.argv[2:3] in (['s3-download'], ['remote-result']) else 5):
    raise ValueError('Usage: test_cluster_service.py <lemo> <scheduler|cli|identity|remote-result|s3-download> <fixture> [membership-fixture-or-extensions] <metadata-binary>')
binary = Path(sys.argv[1]).resolve()
mode = sys.argv[2]
case_fixture = Path(sys.argv[3]).resolve()
metadata_binary = Path(sys.argv[-1]).resolve()
if mode not in ('scheduler', 'cli', 'identity', 'remote-result', 's3-download'):
    raise ValueError(f'Unknown cluster service fixture: {mode}')
root = Path(tempfile.mkdtemp(prefix=f'cluster-service-{mode}-', dir=Path(__file__).resolve().parents[1]/'runs'))
children = []
coordinators = {}
worker_addresses = {}

def cli(*args,ok=True):
    label=None
    if args[0]=='cluster-submit':
        label=args[2];args=(*args[:2],*args[3:])
    elif args[0] in ('cluster-status','cluster-result','cluster-cancel','cluster-release'):
        args=(*args[:2],query_id(args[1],args[2]),*args[3:])
    result=subprocess.run([str(binary),*map(str,args)],capture_output=True,text=True,timeout=40)
    if label is not None and result.returncode==0:
        bind_query(args[1],label,result.stdout.split('query_id=',1)[1].splitlines()[0])
    coordinator = coordinators[str(args[1])]
    assert coordinator.poll() is None, ('coordinator exited', coordinator.returncode, coordinator.args)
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
                              env=dict(os.environ,LEMO_QUERY_TRACE_ENABLED='1'))
    children.append(proc)
    def endpoint():
        assert proc.poll() is None,log.read_text()
        for line in log.read_text().splitlines():
            if line.startswith(label+'='):
                return line.split()[0].split('=',1)[1]
    address = wait(endpoint)
    if label == 'coordinator':
        coordinators[address] = proc
    return proc, address, log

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
    assert lines[0].startswith('LEMO_MEMBERS 1 '),lines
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
    assert fields[:2]==['LEMO_QUERY','1'],fields
    return fields[2]

def finish(endpoint,id,expected='succeeded'):
    terminal=wait(lambda: (s if (s:=state(endpoint,id)) in ('succeeded','failed','cancelled') else None))
    assert terminal==expected,cli('cluster-status',endpoint,id)

def fixture_catalog():
    subprocess.run([metadata_binary, 'init', root / 'catalog'], check=True, timeout=30)
    _, catalog, _ = start([metadata_binary, '127.0.0.1:0', root/'catalog'], root/'metadata', 'metadata')
    os.environ['LEMO_TEST_CATALOG'] = catalog


def worker(coordinator,name):
    process, endpoint, log = start([binary,'worker',coordinator,worker_addresses.get(name, '127.0.0.1:0'),root/name,'--worker-heartbeat-interval-ms','250'],root/name,'worker')
    worker_addresses[name] = endpoint
    return process, endpoint, log

def stop(proc):
    if proc.poll() is None:
        proc.kill();proc.wait(timeout=10)

def verify_s3_download():
    import boto3
    from moto.server import ThreadedMotoServer
    from unittest.mock import patch
    server = ThreadedMotoServer(ip_address='127.0.0.1', port=0, verbose=False)
    server.start()
    try:
        host, port = server.get_host_and_port()
        settings = dict(AWS_ACCESS_KEY_ID='fixture', AWS_SECRET_ACCESS_KEY='fixture', AWS_REGION='us-east-1',
                        AWS_SESSION_TOKEN='', LEMO_STORAGE_S3_ENDPOINT=f'{host}:{port}',
                        LEMO_STORAGE_S3_SSL_ENABLED='false', LEMO_STORAGE_S3_URL_STYLE='path',
                        LEMO_STORAGE_S3_CONDITIONAL_DELETE_SUPPORTED='true',
                        LEMO_METADATA_WAREHOUSE_URI='s3://lemo-results/tables',
                        LEMO_EXTENSION_DIRECTORY=str(Path(sys.argv[4]).resolve()))
        with patch.dict(os.environ, settings), duckdb.connect() as db:
            for key in ('LEMO_STORAGE_RESULT_MODE', 'LEMO_STORAGE_RESULT_ROOT_URI'):
                os.environ.pop(key, None)
            store = boto3.client('s3', endpoint_url=f'http://{host}:{port}')
            store.create_bucket(Bucket='lemo-results')
            os.environ['LEMO_QUERY_RESULT_ARCHIVE_RETENTION_MS'] = '6000'
            fixture_catalog()
            data, plan = root/'input.parquet', root/'plan.native'
            db.execute(f"COPY (SELECT 1::BIGINT user_id, 2::BIGINT amount) TO '{data}' (FORMAT PARQUET)")
            subprocess.run([str(case_fixture), '--query-plan', str(plan)], check=True)
            _, address, _ = start([case_fixture, root/'master', data, '--short-consumer-lease'], root/'master', 'coordinator')
            node, _, _ = worker(address, 'worker')
            wait(lambda: any(m['state'] == 'alive' for m in members(address)))
            cli('cluster-submit', address, 'slow-export', '--query-native-plan-file', plan, '--query-principal', 'fast')
            finish(address, 'slow-export')
            objects = lambda: store.list_objects_v2(Bucket='lemo-results', Prefix='tables-query-results/')['KeyCount']
            assert objects() == 2
            assert not list((root/'worker').rglob('*-held.parquet'))
            node.send_signal(signal.SIGSTOP)
            try:
                output = root/'result.parquet'
                process = subprocess.Popen([str(binary), 'cluster-result', address, query_id(address, 'slow-export'), str(output)],
                                           stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
                children.append(process)
                wait(lambda: list(root.glob('.lemo-export-*')), timeout=10)
                # Hold the first transfer across the 2s lease and multiple 100ms sweeps.
                try:
                    process.wait(timeout=3)
                    raise AssertionError('download exited while the first Worker transfer was blocked')
                except subprocess.TimeoutExpired:
                    pass
            finally:
                node.send_signal(signal.SIGCONT)
            stdout, stderr = process.communicate(timeout=30)
            assert process.returncode == 0, (stdout, stderr)
            assert db.execute("SELECT * FROM read_parquet(?)", [str(output)]).fetchall() == [(1, 2), (1, 2)]
            wait(lambda: objects() == 0)
            return {'passed': ['S3 multi-partition download survives a slow first transfer and releases its objects']}
    finally:
        for proc in reversed(children):
            stop(proc)
        server.stop()


def verify_remote_result():
    from hdfs_fixture import HdfsFixture
    from unittest.mock import patch
    fixture = HdfsFixture(root / 'hdfs')
    data, plan = root / 'first.parquet', root / 'fixture.native'
    from remote_fixture_storage import storage_environment
    settings = fixture.storage_environment()
    try:
        with patch.dict(os.environ, settings), duckdb.connect() as db:
            for key in ('LEMO_STORAGE_RESULT_MODE', 'LEMO_STORAGE_RESULT_ROOT_URI'):
                os.environ.pop(key, None)
            for path, value in ((data, 7), (root / 'second.parquet', 3)):
                db.execute(f"COPY (SELECT {value}::BIGINT user_id, 2::BIGINT amount) TO '{path}' (FORMAT PARQUET)")
            subprocess.run([str(case_fixture), '--query-plan', str(plan)], check=True)
            fixture_catalog()
            os.environ.update(storage_environment(os.environ))
            membership, registry, _ = start([sys.argv[4], '127.0.0.1', root/'registry'],
                                            root/'membership-launcher', 'endpoint')
            coordinators[registry] = membership
            probe, _, _ = worker(registry, 'membership-worker')
            wait(lambda: any(m['state'] == 'alive' for m in members(registry)))
            stop(probe)
            stop(membership)
            def launch():
                master, address, _ = start([case_fixture, root/'master', data], root/'master', 'coordinator')
                os.environ['LEMO_TEST_MASTER_PORT'] = address.split(':')[-1]
                node, _, _ = worker(address, 'worker')
                wait(lambda: any(m['state'] == 'alive' for m in members(address)))
                return master, address, node
            def verify(path):
                assert db.execute("SELECT * FROM read_parquet(?)", [str(path)]).fetchall() == [(7, 2), (3, 2)]
            master, address, node = launch()
            args = ('--query-native-plan-file', plan, '--query-principal', 'download')
            fixture.pause_create = True
            cli('cluster-submit', address, 'cancel-upload', *args)
            assert fixture.create_entered.wait(15), 'query did not reach WebHDFS upload'
            assert state(address, 'cancel-upload') == 'running'
            cli('cluster-cancel', address, 'cancel-upload')
            fixture.pause_create = False
            fixture.create_release.set()
            finish(address, 'cancel-upload', 'cancelled')
            remote = fixture.root / 'tables-query-results'
            wait(lambda: not list(remote.rglob('*.parquet')))
            cli('cluster-submit', address, 'download', *args)
            finish(address, 'download')
            request = query_id(address, 'download')
            files = list(remote.rglob('*.parquet'))
            assert len(files) == 2, files
            assert not list((root/'worker').rglob('*-held.parquet'))
            assert not list((root/'master').rglob('result.parquet'))
            cli('cluster-result', address, 'download', root/'download.parquet')
            verify(root/'download.parquet')
            cli('cluster-sql', address, root/'job', *args)
            verify(root/'job'/'result.parquet')
            assert len(list(remote.rglob('*.parquet'))) == 4
            # Crash both owners. A new boot sweeps only disposable sessions,
            # preserving the HDFS receipts required for a fresh result cursor.
            old_sessions = []
            for role in ('master', 'worker'):
                base = root / role
                assert not list(base.glob('session-*'))
                session, = (base / 'tmp').glob('session-*')
                old_sessions.append(session)
                (session / 'abandoned').write_text('old')
            stop(master)
            stop(node)
            assert all(path.exists() for path in old_sessions)
            master, address, node = launch()
            assert not any(path.exists() for path in old_sessions)
            bind_query(address, 'reopened', request)
            cli('cluster-result', address, 'reopened', root/'reopened.parquet')
            verify(root/'reopened.parquet')
            files[0].write_bytes(b'x' * files[0].stat().st_size)
            cli('cluster-result', address, 'reopened', root/'bad.parquet', ok=False)
            assert not (root/'bad.parquet').exists() and not list(root.glob('.lemo-export-*'))
            assert state(address, 'reopened') == 'succeeded'
            return {'passed': ['cancelled upload cleanup', 'ordered WebHDFS partition export', 'restart and corrupted download isolation']}
    finally:
        for proc in reversed(children):
            stop(proc)
        fixture.close()


def verify_scheduler():
    fixture = case_fixture
    db=duckdb.connect()
    data=root/'data.parquet'
    db.execute(f"COPY (SELECT 1::BIGINT user_id,2::BIGINT amount) TO '{data}' (FORMAT PARQUET)")
    retired_root=root/'retired-source-master'
    retired=subprocess.run([str(binary),'master','127.0.0.1:0',str(retired_root),
                            '--table','orders='+str(data)],capture_output=True,text=True,timeout=10)
    assert retired.returncode and 'unknown Coordinator option' in retired.stderr,(retired.stdout,retired.stderr)
    assert not retired_root.exists(),'retired source option created a master service'
    fixture_query=root/'fixture.native'
    subprocess.run([str(fixture),'--query-plan',str(fixture_query)],check=True)
    fixture_message=convert('decode-plan',fixture_query.read_bytes(),values().NativeQuery)
    coor,address,_=start([fixture,root/'fixture',data,'--scheduler'],root/'fixture','coordinator')
    # Existing service paths are never owned by a submitted query or release.
    cli('cluster-release',address,'rpc',ok=False)
    assert next((root/'fixture/tmp').glob('session-*/rpc')).is_dir()
    cli('cluster-release',address,'.query-logs',ok=False)
    assert next((root/'fixture/tmp').glob('session-*/.query-logs')).is_dir()
    # Query may wait for a node to join; clients never send a Worker list.
    cli('cluster-submit',address,'before-join','--query-native-plan-file',fixture_query,'--query-principal','fast')
    assert state(address,'before-join')=='running'
    w1,e1,_=worker(address,'w1');w2,e2,_=worker(address,'w2')
    wait(lambda: len([m for m in members(address) if m['state']=='alive'])==2)
    finish(address,'before-join')
    initial_job=next((root/'fixture/tmp').glob('session-*/'+query_id(address,'before-join')))
    previous=query_id(address,'before-join')
    cli('cluster-submit',address,'new-submission','--query-native-plan-file',fixture_query,'--query-principal','fast')
    assert query_id(address,'new-submission')!=previous
    finish(address,'new-submission')
    # Admission order alone does not block capacity while an earlier resolver waits.
    cli('cluster-submit',address,'gated','--query-native-plan-file',fixture_query,'--query-principal','gated')
    cli('cluster-submit',address,'gated-second','--query-native-plan-file',fixture_query,'--query-principal','gated')
    wait(lambda: state(address,'gated')=='running' and state(address,'gated-second')=='running')
    # Both earlier callers are blocked in the real fixture resolver. A third
    # query must finish before either gate opens, not just eventually converge.
    cli('cluster-submit',address,'bypass-idle','--query-native-plan-file',fixture_query,'--query-principal','fast')
    finish(address,'bypass-idle')
    assert state(address,'gated')=='running' and state(address,'gated-second')=='running'
    (root/'release-gate').touch()
    finish(address,'gated'); finish(address,'gated-second')
    # Freeze membership admission until both ready sets are visible; this also
    # checks ordered ready work when eligibility changes between scheduler polls.
    initial=members(address)
    for m in initial: cli('cluster-drain',address,m['id'])
    cli('cluster-submit',address,'fifo-first','--query-native-plan-file',fixture_query,'--query-principal','slow-many')
    cli('cluster-submit',address,'fifo-second','--query-native-plan-file',fixture_query,'--query-principal','fast')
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
    assert 'LEMO_RESOURCES 1' in diagnostics,diagnostics
    finish(address,'fifo-first'); finish(address,'fifo-second')
    first_job=next((root/'fixture/tmp').glob('session-*/'+query_id(address,'fifo-first')))
    second_job=next((root/'fixture/tmp').glob('session-*/'+query_id(address,'fifo-second')))
    grants=[json.loads(line) for line in (root/'fixture/logs/scheduling.log').read_text().splitlines()]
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
    cli('cluster-submit',address,'queue-head','--query-native-plan-file',fixture_query,'--query-principal','slow-many')
    cli('cluster-submit',address,'queue-cancel','--query-native-plan-file',fixture_query,'--query-principal','fast')
    wait(lambda: '"queue-cancel"' in cli('cluster-diagnostics',address))
    cli('cluster-cancel',address,'queue-cancel');finish(address,'queue-cancel','cancelled')
    cli('cluster-cancel',address,'queue-head');finish(address,'queue-head','cancelled')
    cli('cluster-submit',address,'after-queue-cancel','--query-native-plan-file',fixture_query,'--query-principal','fast');finish(address,'after-queue-cancel')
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
    jobs=[next((root/'fixture/tmp').glob('session-*/'+query_id(address,label))) for label in ('parallel-a','parallel-b')]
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
    def linked_spool(job):
        for path in (job.parent/'.query-logs').glob('*/events.log'):
            try:
                if path.samefile(job/'events.log'):
                    return path.parent
            except FileNotFoundError:
                continue
        raise AssertionError(f'missing event log for {job}')
    spools={job:linked_spool(job) for job in jobs}
    for label in ('parallel-a', 'parallel-b'):
        cli('cluster-release',address,label)
    for label,job in zip(('parallel-a','parallel-b'),jobs):
        rows=released_history(label)
        wait(lambda: not spools[job].exists())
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
    cli('cluster-submit',address,'after-restart','--query-native-plan-file',fixture_query,'--query-principal','fast')
    finish(address,'after-restart')
    replacement_job=next((root/'fixture/tmp').glob('session-*/'+query_id(address,'after-restart')))
    replacement_events=[json.loads(line) for line in (replacement_job/'events.log').read_text().splitlines()]
    assert replacement_events and all(row['request_id']==query_id(address,'after-restart') and row['worker_id']==old['id'] and
        row['incarnation']==restarted['inc'] and row['registration']==restarted['registration'] for row in replacement_events),replacement_events
    cli('cluster-resume',address,survivor['id'])
    cli('cluster-submit',address,'healthy','--query-native-plan-file',fixture_query,'--query-principal','fast');finish(address,'healthy')
    cli('cluster-result',address,'healthy',root/'healthy.parquet')
    assert db.execute(f"SELECT * FROM read_parquet('{root/'healthy.parquet'}') ORDER BY ALL").fetchall()==[(1,2),(1,2)]
    cli('cluster-result',address,'healthy',root/'healthy.parquet',ok=False)
    healthy_job=next((root/'fixture/tmp').glob('session-*/'+query_id(address,'healthy')))
    healthy_spool=linked_spool(healthy_job)
    cli('cluster-release',address,'healthy')
    assert healthy_spool.is_dir()
    cli('cluster-result',address,'healthy',root/'detached.parquet')
    assert db.execute("SELECT * FROM read_parquet(?) ORDER BY ALL", [str(root/'detached.parquet')]).fetchall()==[(1,2),(1,2)]
    healthy_history=released_history('healthy')
    wait(lambda: not healthy_spool.exists())
    assert any(row['event']=='result_consumer_detached' for row in healthy_history)
    assert any(row['event']=='query_state' and row['state']=='succeeded' and row['finished_ms']>=row['started_ms']
               for row in healthy_history),healthy_history
    cli('cluster-release',address,'healthy',ok=False) # released handles are no longer retained
    assert not healthy_job.exists()
    cli('cluster-status',address,'healthy',ok=False)
    cli('cluster-result',address,'healthy',root/'released-result.parquet',ok=False)
    cli('cluster-submit',address,'healthy-again','--query-native-plan-file',fixture_query,'--query-principal','fast');finish(address,'healthy-again')
    assert data.exists(), 'release deleted source data'
    # An invalid query fails explicitly and leaves healthy capacity reusable.
    cli('cluster-submit',address,'bad','--query-native-plan-file',fixture_query,'--query-principal','unknown');finish(address,'bad','failed')
    stop(w1);stop(w2);stop(coor)
    return {
        'passed': ['late worker join', 'FIFO ready sets and membership resume', 'idle predecessor bypass',
                   'queued cancellation', 'live task selection and stage rounds', 'scheduler diagnostics',
                   'server query identity and expired handle rejection', 'global resource reservations',
                   'real Worker SIGKILL and retry', 'stable ID restart and new generation', 'drain/resume',
                   'running cancellation', 'result transfer', 'explicit terminal result release',
                   'service path ownership rejection'],
        'fifo_baseline': {
            'workers': 1, 'slots': 2, 'first_ready_tasks': 8,
            'first_collection_tasks': 1, 'second_tasks': 2,
            'ready_to_reserve_ns': [row['wait_ns'] for row in grants
                                    if row['request_id'] in (first_job.name, second_job.name)],
            'scope': 'controlled fixture including drain wait; not a production throughput benchmark',
        },
    }


def orders_files(db):
    a=root/'orders-a.parquet';b=root/'orders-b.parquet'
    db.execute('CREATE TABLE orders AS SELECT (i%13)::BIGINT user_id, CASE WHEN i%7=0 THEN NULL ELSE i::BIGINT END amount FROM range(20000) t(i)')
    for i,path in enumerate((a,b)):
        db.execute(f"COPY (SELECT * FROM orders WHERE rowid%2={i}) TO '{path}' (FORMAT PARQUET)")
    return a, b


def seed_sources(sources):
    """Initialize before starting the read-only subject (including no-Worker gates)."""
    from managed_table_fixture import initialize_parquet_table,parquet_columns
    warehouse=root/'metastore';warehouse.mkdir()
    subprocess.run([metadata_binary, 'init', warehouse], check=True, timeout=30)
    _,catalog,_=start([metadata_binary,'127.0.0.1:0',warehouse],root/'metadata','metadata')
    aliases=[item for name in sources for item in
             ('--master-internal-table',name+'=local.fixture.'+name.replace('.','_'))]
    _,master,_=start([binary,'master','127.0.0.1:0',root/'seed-master',
        '--master-metadata-endpoint',catalog,'--master-frontend-role','fixture',*aliases],root/'seed-master','coordinator')
    seed_master=children[-1]
    seed_worker,_,_=worker(master,'seed-worker')
    wait(lambda: any(member['state']=='alive' for member in members(master)))
    result=subprocess.run([str(binary),'metadata-namespace',catalog,'create','local','fixture','fixture-namespace'],
        capture_output=True,text=True,timeout=30)
    assert result.returncode==0,(result.stdout,result.stderr)
    for name,files in sources.items():
        initialize_parquet_table(binary,catalog,master,'fixture',name,'local.fixture.'+name.replace('.','_'),
            'seed-'+name,files,parquet_columns(files[0]),root,partitions=len(files))
    for process in (seed_worker,seed_master):
        stop(process);children.remove(process)
    return ['--master-metadata-endpoint',catalog,*aliases]


def verify_cli():
    plan_fixture = case_fixture
    db = duckdb.connect()
    a, b = orders_files(db)
    db.execute("""CREATE TABLE report_orders(user_id BIGINT, amount BIGINT);
                  INSERT INTO report_orders VALUES
                  (1, 4), (1, 6), (2, 10), (2, NULL), (3, NULL), (3, NULL),
                  (4, 12), (4, -1), (NULL, 7), (0, 50),
                  (5, 9223372036854775807), (5, 1),
                  (6, 9223372036854775807), (6, 2), (7, 1), (7, 1)""")
    report_a = root/'report-a.parquet'
    report_b = root/'report-b.parquet'
    for i, path in enumerate((report_a, report_b)):
        db.execute(f"COPY (SELECT * FROM report_orders WHERE rowid%2={i}) TO '{path}' (FORMAT PARQUET)")
    db.execute("CREATE TABLE report_lookup(user_id BIGINT, weight BIGINT)")
    db.execute("INSERT INTO report_lookup VALUES (1, 100), (1, 101), (3, 300), (9, 900), (NULL, 999)")
    lookup = root/'report-lookup.parquet'
    db.execute(f"COPY report_lookup TO '{lookup}' (FORMAT PARQUET)")
    source_options=seed_sources({'orders':[a,b],'public.orders':[a],
        'report_orders':[report_a,report_b],'report_lookup':[lookup]})
    coor,address,_=start([binary,'master','127.0.0.1:0',root/'pg','--master-frontend-role','fixture',
                         *source_options],root/'pg','coordinator')
    spark_settings = dict(os.environ, LEMO_SPARK_SQL_MASTER=address,
                          LEMO_SPARK_SQL_ROLE='fixture',
                          LEMO_SPARK_SQL_READ_SOURCES='orders\npublic.orders\nreport_orders\nreport_lookup')
    # Admit a query before workers exist so it cannot finish before SIGINT.
    spark = subprocess.Popen([str(binary), 'frontend', 'spark-sql', '-e', 'SELECT * FROM orders'],
                             env=spark_settings, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
    children.append(spark)
    spark_history = root/'pg'/'logs'/'query-history.log'

    def spark_events():
        if not spark_history.exists():
            return []
        return [json.loads(line) for line in spark_history.read_text().splitlines(keepends=True)
                if line.endswith('\n')]

    request = wait(lambda: next((row['request_id'] for row in spark_events()
                                  if row['event'] == 'query_state'), None))
    spark.send_signal(signal.SIGINT)
    out, err = spark.communicate(timeout=10)
    assert spark.returncode != 0 and not out and 'query interrupted' in err, (out, err)
    wait(lambda: any(row['event'] == 'query_released' and row['request_id'] == request
                     for row in spark_events()), timeout=8)
    assert any(row['event'] == 'query_state' and row['state'] == 'cancelled'
               and row['request_id'] == request for row in spark_events())

    w1,_,_=worker(address,'pg-w1');w2,_,_=worker(address,'pg-w2')
    wait(lambda: len(members(address))==2)
    for sql, expected in (
            ('SELECT 1', ['1']),
            ('SELECT `user_id` FROM `public`.`orders` WHERE user_id = 2 LIMIT 3', ['2', '2', '2']),
            ('SELECT amount FROM orders WHERE user_id = -1', [])):
        spark = subprocess.run([str(binary), 'frontend', 'spark-sql', '-e', sql], env=spark_settings,
                               capture_output=True, text=True, timeout=30)
        assert spark.returncode == 0 and spark.stdout.splitlines() == expected, (sql, spark.stdout, spark.stderr)
    def spark_result_cleanup(count):
        events = spark_events()
        released = {row['request_id'] for row in events if row['event'] == 'query_released'} - {request}
        closed = {row['request_id'] for row in events if row['event'] == 'result_cursor_closed'}
        return len(released & closed) == count

    wait(lambda: spark_result_cleanup(3))
    bigint_report = ("SELECT user_id, COUNT(*) AS n, SUM(amount) AS total FROM report_orders "
              "WHERE user_id > 0 GROUP BY user_id ORDER BY total DESC, user_id LIMIT 10")
    # Spark integral SUM has a BIGINT result. Use an explicit wide
    # input for the result-ordering matrix and keep the overflow case below.
    report = bigint_report.replace("SUM(amount)", "SUM(CAST(amount AS DECIMAL(38,0)))")
    for sql, oracle in (
            (report, report),
            (report.replace('LIMIT 10', 'LIMIT 4'), report.replace('LIMIT 10', 'LIMIT 4')),
            (report.removesuffix(' LIMIT 10'), report.removesuffix(' LIMIT 10')),
            (report.replace('total DESC', 'total DESC NULLS FIRST'),
             report.replace('total DESC', 'total DESC NULLS FIRST')),
            (report.replace('> 0', '> 100'), report.replace('> 0', '> 100')),
            ("SELECT COUNT(*) AS n, SUM(CAST(amount AS DECIMAL(38,0))) AS total FROM report_orders",
             "SELECT COUNT(*) AS n, SUM(CAST(amount AS DECIMAL(38,0))) AS total FROM report_orders"),
            ("SELECT COUNT(*) AS n, SUM(CAST(amount AS DECIMAL(38,0))) AS total FROM report_orders WHERE user_id > 100",
             "SELECT COUNT(*) AS n, SUM(CAST(amount AS DECIMAL(38,0))) AS total FROM report_orders WHERE user_id > 100"),
            ("SELECT user_id AS k, SUM(CAST(amount AS DECIMAL(38,0))) AS total FROM report_orders GROUP BY user_id ORDER BY k LIMIT 10",
             "SELECT user_id AS k, SUM(CAST(amount AS DECIMAL(38,0))) AS total FROM report_orders GROUP BY user_id ORDER BY k NULLS FIRST LIMIT 10"),
            ("SELECT user_id AS k, COUNT(*) AS n FROM report_orders GROUP BY user_id "
             "ORDER BY n DESC, k DESC NULLS FIRST LIMIT 10",
             "SELECT user_id AS k, COUNT(*) AS n FROM report_orders GROUP BY user_id "
             "ORDER BY n DESC, k DESC NULLS FIRST LIMIT 10")):
        expected = ['\t'.join(r'\N' if value is None else str(value) for value in row)
                    for row in db.execute(oracle).fetchall()]
        spark = subprocess.run([str(binary), 'frontend', 'spark-sql', '-e', sql], env=spark_settings,
                               capture_output=True, text=True, timeout=30)
        assert spark.returncode == 0 and spark.stdout.splitlines() == expected, (
            sql, expected, spark.stdout, spark.stderr)
    wait(lambda: spark_result_cleanup(12))
    for sql, error in (
            (bigint_report, 'out of range for the destination type INT64'),
            ('SELECT user_id, COUNT(*) FROM report_orders', 'must appear in GROUP BY'),
            ('SELECT SUM(amount) AS total FROM report_orders ORDER BY amount', 'requires a projected name')):
        spark = subprocess.run([str(binary), 'frontend', 'spark-sql', '-e', sql], env=spark_settings,
                               capture_output=True, text=True, timeout=30)
        assert spark.returncode != 0 and error in spark.stderr, (sql, spark.stdout, spark.stderr)

    for sql, oracle in (
            ("SELECT a.user_id AS k, b.amount AS v FROM report_orders a "
             "INNER JOIN report_orders AS b ON a.user_id = b.user_id WHERE a.user_id < 5",
             None),
            ("SELECT a.user_id AS k, COUNT(*) AS n FROM report_orders a "
             "JOIN public.orders b ON b.user_id = a.user_id GROUP BY a.user_id",
             "SELECT a.user_id AS k, COUNT(*) AS n FROM report_orders a "
             "JOIN orders b ON b.user_id = a.user_id WHERE b.rowid % 2 = 0 GROUP BY a.user_id")):
        expected = sorted('\t'.join(r'\N' if value is None else str(value) for value in row)
                          for row in db.execute(oracle or sql).fetchall())
        spark = subprocess.run([str(binary), 'frontend', 'spark-sql', '-e', sql], env=spark_settings,
                               capture_output=True, text=True, timeout=30)
        assert spark.returncode == 0 and sorted(spark.stdout.splitlines()) == expected, (
            sql, expected, spark.stdout, spark.stderr)
    for sql, error in (
            ("SELECT user_id FROM report_orders a JOIN report_orders b ON a.user_id = b.user_id",
             "ambiguous column"),
            ("SELECT a.user_id FROM report_orders a JOIN private.orders b ON a.user_id = b.user_id",
             "source is not authorized: private.orders")):
        spark = subprocess.run([str(binary), 'frontend', 'spark-sql', '-e', sql], env=spark_settings,
                               capture_output=True, text=True, timeout=30)
        assert spark.returncode != 0 and error in spark.stderr, (sql, spark.stdout, spark.stderr)
    for kind, suffix in (('LEFT OUTER', ''), ('RIGHT', ''), ('FULL OUTER', ''),
                         ('LEFT', ' WHERE b.weight > 100 AND a.user_id > 0'),
                         ('LEFT', ' AND b.weight > 100'),
                         ('FULL', ' AND b.weight > 100'),
                         ('LEFT', ' AND (b.weight = 100 OR b.weight = 300) WHERE b.weight IS NULL'),
                         ('LEFT', ' WHERE b.weight IS NULL OR b.weight > 100 AND NOT (a.user_id = 3)'),
                         ('LEFT', ' WHERE (b.weight IS NULL OR b.weight > 100) AND a.user_id IS NOT NULL')):
        sql = ("SELECT a.user_id AS left_key, b.user_id AS right_key, b.weight AS weight "
               f"FROM report_orders a {kind} JOIN report_lookup b ON a.user_id = b.user_id{suffix}")
        expected = sorted('\t'.join(r'\N' if value is None else str(value) for value in row)
                          for row in db.execute(sql).fetchall())
        spark = subprocess.run([str(binary), 'frontend', 'spark-sql', '-e', sql], env=spark_settings,
                               capture_output=True, text=True, timeout=30)
        assert spark.returncode == 0 and sorted(spark.stdout.splitlines()) == expected, (
            sql, expected, spark.stdout, spark.stderr)
    compound_join = ("SELECT a.user_id AS k, b.amount AS v FROM report_orders a "
                     "JOIN report_orders b ON a.user_id = b.user_id AND b.amount = a.amount "
                     "WHERE a.user_id > 0 AND a.amount = b.amount")
    expected = sorted('\t'.join(str(value) for value in row)
                      for row in db.execute(compound_join).fetchall())
    spark = subprocess.run([str(binary), 'frontend', 'spark-sql', '-e', compound_join],
                           env=spark_settings, capture_output=True, text=True, timeout=30)
    assert spark.returncode == 0 and sorted(spark.stdout.splitlines()) == expected, (
        compound_join, expected, spark.stdout, spark.stderr)
    no_key = ("SELECT a.user_id AS k FROM report_orders a "
              "JOIN report_lookup b ON a.user_id = b.user_id OR b.weight = 100")
    expected = sorted('\t'.join(r'\N' if value is None else str(value) for value in row)
                      for row in db.execute(no_key).fetchall())
    spark = subprocess.run([str(binary), 'frontend', 'spark-sql', '-e', no_key],
                           env=spark_settings, capture_output=True, text=True, timeout=30)
    assert spark.returncode == 0 and sorted(spark.stdout.splitlines()) == expected, (
        no_key, expected, spark.stdout, spark.stderr)
    for sql in (
            "SELECT DISTINCT user_id, amount FROM report_orders ORDER BY user_id DESC, amount DESC",
            "SELECT DISTINCT * FROM report_orders WHERE user_id = 3",
            "SELECT user_id AS k, COUNT(*) AS rows_n, COUNT(amount) AS present, "
            "COUNT(DISTINCT amount) AS unique_n FROM report_orders GROUP BY user_id",
            "SELECT COUNT(amount) AS present, COUNT(DISTINCT amount) AS unique_n "
            "FROM report_orders WHERE user_id > 100",
            "SELECT COUNT(DISTINCT a.user_id) AS unique_n, COUNT(b.weight) AS matched "
            "FROM report_orders a LEFT JOIN report_lookup b ON a.user_id = b.user_id"):
        expected = ['\t'.join(r'\N' if value is None else str(value) for value in row)
                    for row in db.execute(sql).fetchall()]
        spark = subprocess.run([str(binary), 'frontend', 'spark-sql', '-e', sql], env=spark_settings,
                               capture_output=True, text=True, timeout=30)
        actual = spark.stdout.splitlines()
        if "ORDER BY" not in sql:
            actual, expected = sorted(actual), sorted(expected)
        assert spark.returncode == 0 and actual == expected, (sql, expected, spark.stdout, spark.stderr)
    for suffix in ("", " WHERE user_id > 100", " GROUP BY user_id"):
        sql = ("SELECT COUNT(user_id, amount) AS present, "
               "COUNT(DISTINCT user_id, amount) AS unique_n FROM report_orders" + suffix)
        oracle = ("SELECT COUNT(*) FILTER (WHERE user_id IS NOT NULL AND amount IS NOT NULL), "
                  "COUNT(DISTINCT ROW(user_id, amount)) "
                  "FILTER (WHERE user_id IS NOT NULL AND amount IS NOT NULL) FROM report_orders"
                  + suffix)
        expected = sorted('\t'.join(str(value) for value in row) for row in db.execute(oracle).fetchall())
        spark = subprocess.run([str(binary), 'frontend', 'spark-sql', '-e', sql], env=spark_settings,
                               capture_output=True, text=True, timeout=30)
        assert spark.returncode == 0 and sorted(spark.stdout.splitlines()) == expected, (
            sql, expected, spark.stdout, spark.stderr)
    for sql in (
            "SELECT user_id AS k, MIN(amount) AS lo, MAX(amount) AS hi, AVG(amount) AS mean "
            "FROM report_orders WHERE user_id < 5 GROUP BY user_id "
            "ORDER BY mean DESC, k DESC LIMIT 10",
            "SELECT MIN(amount) AS lo, MAX(amount) AS hi, AVG(amount) AS mean "
            "FROM report_orders WHERE user_id > 100",
            "SELECT MIN(amount) AS lo, MAX(amount) AS hi, AVG(DISTINCT amount) AS mean "
            "FROM report_orders WHERE user_id < 5"):
        spark = subprocess.run([str(binary), 'frontend', 'spark-sql', '-e', sql], env=spark_settings,
                               capture_output=True, text=True, timeout=30)
        assert spark.returncode == 0, (sql, spark.stdout, spark.stderr)
        expected = db.execute(sql).fetchall()
        cells = [line.split('\t') for line in spark.stdout.splitlines()]
        assert len(cells) == len(expected), (sql, expected, spark.stdout)
        for row, oracle in zip(cells, expected):
            assert len(row) == len(oracle), (sql, row, oracle)
            values = tuple(None if value == r'\N' else float(value) if isinstance(want, float) else int(value)
                           for value, want in zip(row, oracle))
            assert values == oracle, (sql, values, oracle)
    for sql in (
            "SELECT user_id AS k, COUNT(*) AS n FROM report_orders GROUP BY user_id "
            "HAVING n > 1 AND SUM(CAST(amount AS DECIMAL(38,0))) IS NOT NULL ORDER BY k DESC",
            "SELECT user_id AS k FROM report_orders GROUP BY user_id "
            "HAVING user_id > 0 AND (COUNT(*) = 2 OR SUM(CAST(amount AS DECIMAL(38,0))) IS NULL) ORDER BY k DESC",
            "SELECT 1 AS present FROM report_orders WHERE user_id > 100 HAVING COUNT(*) = 0",
            "SELECT user_id AS k, SUM(CAST(amount AS DECIMAL(38,0))) AS total FROM report_orders GROUP BY user_id "
            "HAVING SUM(CAST(amount AS DECIMAL(38,0))) > 9223372036854775807 ORDER BY total DESC LIMIT 10",
            "SELECT COUNT(*) AS n FROM report_orders HAVING n < 0"):
        expected = ['\t'.join(r'\N' if value is None else str(value) for value in row)
                    for row in db.execute(sql).fetchall()]
        spark = subprocess.run([str(binary), 'frontend', 'spark-sql', '-e', sql], env=spark_settings,
                               capture_output=True, text=True, timeout=30)
        assert spark.returncode == 0 and spark.stdout.splitlines() == expected, (
            sql, expected, spark.stdout, spark.stderr)
    rejected = subprocess.run(
        [str(binary), 'frontend', 'spark-sql', '-e',
         'SELECT user_id AS k FROM report_orders GROUP BY user_id HAVING amount > 0'],
        env=spark_settings, capture_output=True, text=True, timeout=30)
    assert rejected.returncode != 0 and '42803: [MISSING_AGGREGATION]' in rejected.stderr, (
        rejected.stdout, rejected.stderr)
    wait(lambda: spark_result_cleanup(41))

    queries=["SELECT user_id,COUNT(*) AS n,SUM(amount) AS total,MIN(amount) AS lo,MAX(amount) AS hi FROM orders GROUP BY user_id HAVING COUNT(*)>1",
             "SELECT COUNT(*) AS n,COUNT(amount) AS nn,SUM(amount) AS total FROM orders WHERE user_id>2",
             "SELECT a.user_id,COUNT(*) AS n FROM orders a JOIN orders b ON a.user_id=b.user_id GROUP BY a.user_id"]
    source=root/'service-source.bound'
    subprocess.run([str(plan_fixture),'source',address,str(source)],check=True)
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
    sessions=list((root/'pg/tmp').glob('session-*'));assert len(sessions)==1,sessions
    assert not (sessions[0]/'historical-refused').exists(), 'historical rejection created an execution job'
    failures=list((root/'pg/logs/failures/historical-refused').glob('events-tail.log'))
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
        cli('cluster-sql',address,job,'--query-native-plan-file',plans[i],'--query-principal','fixture','--query_partitions','3')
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
    # Graceful shutdown must stop query threads and release the root lock.
    coor.send_signal(signal.SIGTERM); assert coor.wait(timeout=10)==0
    return {'passed': ['Spark SQL CLI cancellation, reads, ordered aggregates and outer joins against DuckDB',
                       'concurrent owned plans and Join aggregate versus DuckDB',
                       'historical and mixed plan rejection', 'graceful Coordinator shutdown']}


def verify_master_identity():
    plan_fixture = case_fixture
    with duckdb.connect() as db:
        a, b = orders_files(db)
    source = root/'service-source.bound'
    plan = root/'service-group.bound'
    workspace = root/'identity-master'
    arguments = [binary, 'master', '127.0.0.1:0', workspace, '--master-frontend-role', 'fixture',
                 *seed_sources({'orders':[a,b]})]
    sessions = []
    executed = []
    requests = []
    for boot in (1, 2):
        coor, address, _ = start(arguments, root/f'identity-boot-{boot}', 'coordinator')
        if boot==1:
            subprocess.run([str(plan_fixture),'source',address,str(source)],check=True)
            subprocess.run([str(plan_fixture),'service-group',str(source),str(plan),'--native'],check=True)
        first, _, _ = worker(address, f'identity-{boot}-w1')
        second, _, _ = worker(address, f'identity-{boot}-w2')
        wait(lambda: len([member for member in members(address) if member['state'] == 'alive']) == 2)
        if requests:
            with channel(address) as live:
                try:
                    typed_call(live, 'Cluster', 'QueryStatus', _messages().QueryId(request_id=requests[0]))
                except grpc.RpcError as error:
                    assert error.code() == grpc.StatusCode.INVALID_ARGUMENT, error
                    assert 'unknown query (released or expired)' in error.details(), error.details()
                else:
                    raise AssertionError('new Master accepted the old query handle')
        label = 'after-restart'
        cli('cluster-submit', address, label, '--query-native-plan-file', plan, '--query-principal', 'fixture')
        finish(address, label)
        request = query_id(address, label)
        job = next((workspace/'tmp').glob(f'session-*/{request}'))
        events = [json.loads(line) for line in (job/'events.log').read_text().splitlines()]
        assert events and all(row['request_id'] == request for row in events), events
        sessions.append({row['master_session'] for row in events})
        executed.append({row['query_id'] for row in events})
        requests.append(request)
        coor.send_signal(signal.SIGTERM)
        assert coor.wait(timeout=10) == 0
        stop(first)
        stop(second)
    assert requests[0] != requests[1], requests
    assert sessions[0].isdisjoint(sessions[1]), sessions
    assert executed[0].isdisjoint(executed[1]), executed
    return {
        'passed': ['same native plan in two Master boots', 'fresh query and Master session identity',
                   'old query handle fenced after graceful restart'],
        'boots': [{'request_id': request, 'master_sessions': sorted(session), 'query_ids': sorted(queries)}
                  for request, session, queries in zip(requests, sessions, executed)],
    }


storage = None
try:
    if mode in ('scheduler', 'cli', 'identity'):
        from hdfs_fixture import HdfsFixture
        storage = HdfsFixture(root / 'hdfs')
        os.environ.update(storage.storage_environment())
        if mode in ('scheduler', 'cli'):
            # Both scenarios wait for final reclamation after consumer detach.
            os.environ['LEMO_QUERY_RESULT_ARCHIVE_RETENTION_MS'] = '6000'
        if mode == 'scheduler':
            fixture_catalog()
    run = {'s3-download': verify_s3_download, 'remote-result': verify_remote_result, 'scheduler': verify_scheduler, 'cli': verify_cli, 'identity': verify_master_identity}
    evidence = run[mode]()
    evidence.update(root=str(root), physical_multi_host=False)
    (root/'validation.json').write_text(json.dumps(evidence, indent=2))
    print(json.dumps(evidence, indent=2))
finally:
    for proc in reversed(children):stop(proc)
    if storage:
        storage.close()
    print('evidence='+str(root),flush=True)
