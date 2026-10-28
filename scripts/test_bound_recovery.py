"""Saved PG semantics and live-Coordinator recovery; process restart is unsupported."""
from collections import Counter
import os
import shlex
import subprocess
import time
from test_worker_resources import Worker


def _restart_at_same_address(binary, worker):
    """Restart only this test's Worker, keeping the direct endpoint discoverable."""
    endpoint, old_session = worker.endpoint, worker.session
    worker.stop()
    (worker.root / 'endpoint').unlink()
    worker.log = (worker.root / 'worker.log').open('a')
    env = {key: value for key, value in os.environ.items()
           if not key.startswith('CSPARK_WORKER_')}
    env.update(CSPARK_WORKER_MEMORY_BYTES='512000000', CSPARK_WORKER_THREADS='2')
    host, port = endpoint.split(':')
    worker.process = subprocess.Popen([str(binary), 'serve', host, port, str(worker.root)],
                                      stdout=worker.log, stderr=worker.log, env=env)
    worker.ready()
    assert worker.endpoint == endpoint and worker.session != old_session


def _assert_memory_only(job):
    assert not (job / 'tasks').exists(), 'retired attempt authority was recreated'
    for name in ('execution.context', 'stage-rounds', 'coordinator.lock'):
        assert not (job / name).exists(), name
    assert not [file for file in job.rglob('*') if file.suffix in ('.selected', '.reservation', '.remote')]


def check_bound_recovery(binary,root,bound,source,db,expected,prefix='cte-shared-recovery',kind='bound'):
    recovery=[];worker_root=root/('worker-'+prefix);worker=Worker(binary,worker_root,'512000000','2').ready();gated=None
    try:
        for mode in ('selected','restart-lineage','budget','coordinator-death'):
            job=root/(prefix+'-'+mode)
            log_path=root/(prefix+'-'+mode+'.log')
            with log_path.open('w') as log:
                gated=subprocess.Popen(list(map(str,[binary.parent/'typed_recovery_fixture',job,source,worker.endpoint,'1' if mode=='budget' else '3',kind,bound])),stdout=log,stderr=log)
                ready=job/'test-consumer-ready';deadline=time.monotonic()+15
                while not ready.exists() or not ready.read_text().strip():
                    if gated.poll() is not None or time.monotonic()>deadline:raise AssertionError('bound coordinator did not reach recovery gate '+mode+' '+log_path.read_text())
                    time.sleep(.01)
                query=ready.read_text().strip();producer=int((job/'test-shared-producer').read_text());consumer=int((job/'test-consumer-stage').read_text())
                saved=(job/'execution.plan').read_bytes()
                _assert_memory_only(job)
                # The gate is reached only after producer selection. Its payload
                # must actually exist before either reuse or loss is exercised.
                payloads=list((worker.root/('session-'+worker.session)/'tasks').rglob('*.parquet'))
                assert payloads,(mode,'selected producer has no output')
                prerequisites=[]
                if kind in ('bound-aliases','bound-scalar'):
                    prerequisites=[tuple(map(int,line.split())) for line in (job/'test-prerequisite-tasks').read_text().splitlines()]
                    assert prerequisites and len(set(prerequisites))==len(prerequisites),prerequisites
                if mode=='coordinator-death':
                    gated.kill();gated.wait(timeout=5);gated=None
                    resumed=subprocess.run([str(binary),'resume-query',str(job),query,worker.endpoint],text=True,capture_output=True,timeout=10)
                    (root/(prefix+'-'+mode+'-resume.log')).write_text(resumed.stdout+resumed.stderr)
                    assert resumed.returncode==2 and 'cspark serve' in resumed.stderr,(resumed.returncode,resumed.stderr)
                    assert not (job/'result.parquet').exists() and not (job/'test-attempts').exists()
                    assert (job/'execution.plan').read_bytes()==saved
                    _assert_memory_only(job)
                    recovery.append({'mode':mode,'pg_stopped':True,'coordinator_restart_supported':False,'resume_rejected':True,'saved_dag_unchanged':True})
                    continue
                if mode!='selected':
                    for file in payloads:file.unlink()
                    _restart_at_same_address(binary,worker)
                (job/'test-release').touch()
                code=gated.wait(timeout=40);gated=None
            output=log_path.read_text()
            assert (job/'execution.plan').read_bytes()==saved,'live recovery replanned original DAG'
            _assert_memory_only(job)
            attempts=[]
            for line in (job/'test-attempts').read_text().splitlines():
                stage,task,attempt,round_id,state,detail=shlex.split(line)
                attempts.append((int(stage),int(task),int(attempt),int(round_id),state,detail))
            originals=[a for a in attempts if a[0]==producer and a[2]==0]
            assert len(originals)==1,(mode,originals)
            repairs=[a for a in attempts if a[0]==producer and a[2]==1]
            original_pairs={(a[0],a[1]) for a in attempts if a[2]==0 and a[4] in ('selected','invalidated')}
            assert set(prerequisites)<=original_pairs,(mode,prerequisites,attempts)
            if mode=='budget':
                assert code==1 and 'attempt limit reached after fetch failure' in output and not (job/'result.parquet').exists(),(mode,output)
                assert not [a for a in attempts if a[2]>0],'budget allocated unauthorized attempt'
                assert originals[0][4]=='invalidated',(mode,originals)
                assert any(a[0]==consumer and a[2]==0 and a[4]=='fetch_failed' for a in attempts),(mode,attempts)
            else:
                assert not code,(mode,output)
                path=str(job/'result.parquet').replace("'","''")
                actual=db.execute("SELECT * FROM read_parquet('"+path+"')").fetchall();assert Counter(actual)==Counter(expected),(mode,actual,expected)
                assert len(repairs)==(0 if mode=='selected' else 1),(mode,repairs)
                assert all(a[4]=='selected' for a in repairs),(mode,repairs)
                if mode=='selected':
                    assert not [a for a in attempts if a[2]>0 or a[4]=='invalidated'],attempts
                else:
                    assert originals[0][4]=='invalidated',(mode,originals)
                if prerequisites:
                    actual_repairs={(a[0],a[1]) for a in attempts if a[0]!=consumer and a[2]==1 and a[4]=='selected'}
                    expected_repairs=set() if mode=='selected' else set(prerequisites)
                    assert actual_repairs==expected_repairs,(mode,actual_repairs,expected_repairs)
                # A live consumer can discover lost input before its sibling
                # tasks are fenced. These are retries of the retired consumer
                # Stage Attempt, separate from producer lineage repairs.
                consumer_retries=[a for a in attempts if a[0]==consumer and a[2]>0]
                retired=[a for a in attempts if a[0]==consumer and a[2]==0 and a[4] in ('fetch_failed','cancelled','lost')]
                assert {(a[0],a[1]) for a in consumer_retries}=={(a[0],a[1]) for a in retired},(mode,consumer_retries,retired)
                for retry in consumer_retries:
                    previous=next(a for a in retired if a[1]==retry[1])
                    assert retry[2]==1 and retry[4]=='selected' and retry[3]>previous[3],(mode,previous,retry)
            recovery.append({'mode':mode,'pg_stopped':True,'coordinator_alive':True,'saved_dag_unchanged':True,'source_partitions':len(originals),'repairs':len(repairs),'budget_rejected':mode=='budget','budget_boundary':'consumer-fetch-failure' if mode=='budget' else None,'source_less':kind in ('empty','bound-pruned'),'memory_only':True})
            if prerequisites:recovery[-1].update({'prerequisite_tasks':[list(pair) for pair in prerequisites],'total_lineage_repairs':len([a for a in attempts if a[0]!=consumer and a[2]==1 and a[4]=='selected'])})
    finally:
        if gated and gated.poll() is None:gated.kill();gated.wait(timeout=5)
        worker.stop()
    return recovery
