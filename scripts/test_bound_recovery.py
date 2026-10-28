"""Focused recovery of a PG-produced bound plan using the existing coordinator gate."""
from collections import Counter
import subprocess
import time
from test_worker_resources import Worker


def check_bound_recovery(binary,root,bound,source,db,expected,prefix='cte-shared-recovery',kind='bound'):
    recovery=[];worker_root=root/('worker-'+prefix);worker=Worker(binary,worker_root,'512000000','2').ready();gated=None
    try:
        for mode in ('selected','restart-lineage','budget'):
            job=root/(prefix+'-'+mode)
            with (root/(prefix+'-'+mode+'.log')).open('w') as log:
                gated=subprocess.Popen(list(map(str,[binary.parent/'typed_recovery_fixture',job,source,worker.endpoint,'1' if mode=='budget' else '3',kind,bound])),stdout=log,stderr=log)
                ready=job/'test-consumer-ready';deadline=time.monotonic()+15
                while not ready.exists() or not ready.read_text().strip():
                    if gated.poll() is not None or time.monotonic()>deadline:raise AssertionError('bound coordinator did not reach recovery gate '+mode)
                    time.sleep(.01)
                query=ready.read_text().strip();producer=int((job/'test-shared-producer').read_text())
                gated.kill();gated.wait(timeout=5);gated=None
            saved=(job/'execution.plan').read_bytes()
            originals=list((job/'tasks').glob('stage-'+str(producer)+'-task-*-attempt-0.selected'));assert len(originals)==1,(mode,originals)
            prerequisites=[]
            if kind in ('bound-aliases','bound-scalar'):
                prerequisites=[tuple(map(int,line.split())) for line in (job/'test-prerequisite-tasks').read_text().splitlines()]
                assert prerequisites and len(set(prerequisites))==len(prerequisites),prerequisites
                for stage,task in prerequisites:assert (job/'tasks'/('stage-'+str(stage)+'-task-'+str(task)+'-attempt-0.selected')).exists(),(mode,stage,task)

            if mode!='selected':
                files=list((worker.root/('session-'+worker.session)/'tasks').rglob('*.parquet'));assert files
                for file in files:file.unlink()
                old=worker.session;worker.stop();worker=Worker(binary,worker_root,'512000000','2',existing=True).ready();assert old!=worker.session
            resumed=subprocess.run([str(binary),'resume-query',str(job),query,worker.endpoint],text=True,capture_output=True,timeout=30)
            (root/(prefix+'-'+mode+'-resume.log')).write_text(resumed.stdout+resumed.stderr)
            assert (job/'execution.plan').read_bytes()==saved,'bound recovery replanned original DAG'
            repairs=list((job/'tasks').glob('stage-'+str(producer)+'-task-*-attempt-1.reservation'))
            if mode=='budget':
                assert resumed.returncode and 'attempt limit reached during lineage recovery' in resumed.stderr and not (job/'result.parquet').exists(),(mode,resumed.stderr)
                assert not list((job/'tasks').glob('*attempt-1.reservation')),'budget allocated unauthorized attempt'
            else:
                assert not resumed.returncode,(mode,resumed.stderr)
                path=str(job/'result.parquet').replace("'","''")
                actual=db.execute("SELECT * FROM read_parquet('"+path+"')").fetchall();assert Counter(actual)==Counter(expected),(mode,actual,expected)
                assert len(repairs)==(0 if mode=='selected' else 1),(mode,repairs)
                if prerequisites:
                    actual={file.name for file in (job/'tasks').glob('*attempt-1.reservation')}
                    expected_repairs=set() if mode=='selected' else {'stage-'+str(stage)+'-task-'+str(task)+'-attempt-1.reservation' for stage,task in prerequisites}
                    assert actual==expected_repairs,(mode,actual,expected_repairs)

            recovery.append({'mode':mode,'pg_stopped':True,'saved_dag_unchanged':True,'source_partitions':len(originals),'repairs':len(repairs),'budget_rejected':mode=='budget','source_less':kind in ('empty','bound-pruned')})
            if prerequisites:recovery[-1].update({'prerequisite_tasks':[list(pair) for pair in prerequisites],'total_lineage_repairs':len(list((job/'tasks').glob('*attempt-1.reservation')))})
    finally:
        if gated and gated.poll() is None:gated.kill();gated.wait(timeout=5)
        worker.stop()
    return recovery
