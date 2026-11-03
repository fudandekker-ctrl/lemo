"""Resident PG aqe scenarios, using the production fixture and pinned oracle."""
from collections import Counter
from pathlib import Path
import hashlib
import json
import os
import shutil
import struct
import shlex
import subprocess
import time
from test_pg_custom_scan import packet
from test_worker_resources import rpc
from rpc_fixture import observe_queries

def run_aqe(*, binary, client, db, endpoint, peer_endpoint, root, worker_endpoint):
    def check_main_path_aqe(aqe_sql,label,join=False):
        aqe_expected=[[None if v is None else str(v) for v in row] for row in db.execute(aqe_sql).fetchall()]
        before_queries=set(observe_queries(endpoint))
        parse=b'aqe_stmt\0'+aqe_sql.encode()+b'\0'+struct.pack('!H',0)
        bind=b'aqe_portal\0aqe_stmt\0'+struct.pack('!HHH',0,0,0)
        execute_aqe=lambda n:packet(b'E',b'aqe_portal\0'+struct.pack('!I',n))
        client.socket.sendall(packet(b'P',parse)+packet(b'B',bind)+execute_aqe(1)+packet(b'H'))
        aqe_first,errors,_,kind=client.read_until(b's')
        assert not errors and kind==b's' and len(aqe_first)==1,(errors,kind)
        observed=observe_queries(endpoint)
        active_queries=set(observed)-before_queries
        assert len(active_queries)==1,active_queries
        query_id=next(iter(active_queries));original_text=observed[query_id].execution_plan
        assert original_text.startswith('CSPARK_PLAN 1'),original_text
        jobs=[path for path in (root/'master').rglob(query_id) if path.is_dir()]
        assert len(jobs)==1,jobs
        job=jobs[0]
        assert not (job/'execution.plan').exists() and not (job/'plan.txt').exists()
        assert not (job/'result-coalescing.plan').exists()
        assert not (job/'adaptive-revisions').exists()
        assert not any(p.suffix in ('.reservation','.remote','.selected') for p in (job/'tasks').glob('*'))
        assert not (job/'result-coalescing.plan').exists() and not (job/'adaptive-revisions').exists(),list(job.iterdir())
        statistics=(job/'stage-statistics.txt').read_text()
        first_stage=next(shlex.split(line) for line in statistics.splitlines() if line.startswith('stage '))
        original_hash=first_stage[first_stage.index('plan_sha256')+1]
        diagnostic_path=Path(os.environ.get('CSPARK_QUERY_TRACE_DIR','cspark-traces'))/query_id/'aqe-diagnostics.json'
        diagnostic=json.loads(diagnostic_path.read_text())
        assert diagnostic['advisory'] and diagnostic['version']==1 and diagnostic['omitted']==0,diagnostic
        events=diagnostic['events'];rule='coalesce'
        # Current coalesce accepts both unary aggregate and binary Join read groups.
        # Both must prove their input snapshots, installation order and task reduction.
        activated=[i for i,e in enumerate(events) if e['phase']=='activation' and e['outcome']=='completed']
        assert activated and any(e['phase']=='candidate' and e['rule']==rule and e['outcome']=='selected' for e in events),diagnostic
        assert not any(e['phase'] in ('publication','writer-install') for e in events),diagnostic
        snapshots=[]
        for index in activated:
            event=events[index];scope=lambda e:e['stage']==event['stage'] and e['revision']==event['revision']
            selected=[e for e in events[:index] if scope(e) and e['phase']=='candidate' and e['rule']==rule and e['outcome']=='selected']
            inputs=[e for e in events[:index] if scope(e) and e['phase']=='input-snapshot' and e['outcome']=='observed']
            assert selected and len(inputs)==(2 if join else 1) and all(e['source_stage'] is not None and e['generation']>0 and e['blocks']>0 for e in inputs),diagnostic
            previous=-1
            for phase in ('proof-validation','output-install','stage-install','coordinator-install'):
                completed=[i for i,e in enumerate(events[:index]) if scope(e) and e['phase']==phase and e['outcome']=='completed']
                assert len(completed)==1 and previous<completed[0],(phase,diagnostic)
                previous=completed[0]
            snapshots.extend(inputs)
        evidence=root/label;shutil.copytree(job,evidence)
        shutil.copy2(diagnostic_path,evidence/'aqe-diagnostics.json')
        (evidence/'observed-plan.txt').write_text(original_text)
        diagnostic=json.loads((evidence/'aqe-diagnostics.json').read_text())
        assert diagnostic['advisory'] and diagnostic['version']==1 and diagnostic['omitted']==0,diagnostic
        events=diagnostic['events'];rule='coalesce'
        choices=[e for e in events if e['phase']=='candidate' and e['outcome']=='selected' and e['rule']==rule]
        assert choices,diagnostic
        original_tasks={};output_buckets={};stage=None
        # Parse only top-level plan records; quoted LocalPlans contain SQL.
        for line in original_text.splitlines():
            if line.startswith('stage '):stage=int(line.split()[1]);original_tasks[stage]=0
            elif line.startswith('task '):original_tasks[stage]+=1
            elif line.startswith('output_port '):
                fields=shlex.split(line);output_buckets[stage]=int(fields[fields.index('buckets')+1])
        effective_tasks={};effective_selected={};stage=None
        for line in (evidence/'stage-statistics.txt').read_text().splitlines():
            if line.startswith('stage '):
                stage=int(line.split()[1]);effective_tasks[stage]=0;effective_selected[stage]=[]
            elif line.startswith('selected '):
                effective_tasks[stage]+=1;effective_selected[stage].append(tuple(map(int,line.split()[1:])))
        for choice in choices:
            consumer=choice['stage'];revision=choice['revision']
            choice_activated=[i for i,e in enumerate(events) if e['stage']==consumer and e['revision']==revision and e['phase']=='activation' and e['outcome']=='completed']
            assert len(choice_activated)==1,diagnostic
            before=events[:choice_activated[0]]
            for phase in ('proof-validation','output-install','stage-install','coordinator-install'):
                assert any(e['stage']==consumer and e['revision']==revision and e['phase']==phase and e['outcome']=='completed' for e in before),(phase,diagnostic)
            choice_snapshots=[e for e in before if e['stage']==consumer and e['revision']==revision and e['phase']=='input-snapshot']
            assert len(choice_snapshots)==(2 if join else 1),choice_snapshots
            for snapshot in choice_snapshots:
                producer=snapshot['source_stage']
                assert snapshot['generation']>0 and snapshot['blocks']>0,snapshot
                if effective_tasks[producer]!=original_tasks[producer]:
                    # A Merge can be a consumer in one revision and the frozen
                    # producer of a later Final revision. Its earlier reduction
                    # must already have been installed, never caused by this choice.
                    assert any(e['stage']==producer and e['phase']=='activation' and
                               e['outcome']=='completed' for e in before),diagnostic
                    assert effective_tasks[producer]<original_tasks[producer],(original_tasks,effective_tasks)
                assert snapshot['blocks']==effective_tasks[producer]*output_buckets[producer],snapshot
            assert effective_tasks[consumer]<original_tasks[consumer],(original_tasks,effective_tasks)

        proof_hashes={name:hashlib.sha256((evidence/name).read_bytes()).hexdigest()
                      for name in ('observed-plan.txt','aqe-diagnostics.json')}
        client.socket.sendall(execute_aqe(0)+packet(b'H'))
        aqe_rest,errors,_,kind=client.read_until(b's')
        assert not errors and kind==b'C',(errors,kind)
        assert Counter(map(tuple,aqe_first+aqe_rest))==Counter(map(tuple,aqe_expected))
        client.socket.sendall(packet(b'C',b'Saqe_stmt\0')+packet(b'S'));client.read_until(b'Z')
        deadline=time.monotonic()+6
        while 'CSPARK_QUERIES 1 0' not in rpc(endpoint,6,'CSPARK_CLUSTER 1 diagnostics'):
            assert time.monotonic()<deadline;time.sleep(.02)
        # This entry validates live Portal ownership and advisory AQE
        # observation. Disk attempt selection/replay is retired; live
        # coordinator fixtures own retry/output fencing coverage.
        replay=root/(label+'-unsupported-resume');shutil.copytree(evidence,replay)
        resumed=subprocess.run(list(map(str,[binary,'resume-query',replay,'unsupported-retired-resume',worker_endpoint,peer_endpoint])),
                               capture_output=True,text=True,timeout=30)
        assert resumed.returncode==2 and 'Usage:' in resumed.stderr and 'resume-query' not in resumed.stderr,resumed
        assert all(hashlib.sha256((replay/name).read_bytes()).hexdigest()==digest for name,digest in proof_hashes.items())
        (root/(label+'.json')).write_text(json.dumps({
            'sql':aqe_sql,'rows':len(aqe_expected),'partitions':3,'original_sha256':original_hash,
            'selected':effective_selected,'original_tasks':original_tasks,'effective_tasks':effective_tasks,
            'advisory_sha256':proof_hashes,'workers':[worker_endpoint,peer_endpoint],'evidence':str(evidence),
            'activation': [events[i] for i in activated], 'input_snapshots':snapshots,
            'unsupported_resume':str(replay),
            'verification_scope':'live Portal rows, candidate/input/proof/install/activation diagnostics; no disk attempt replay authority'},indent=2)+'\n')
    check_main_path_aqe('SELECT user_id,COUNT(*) AS n FROM orders WHERE user_id<23 GROUP BY user_id','main-path-aqe')
    check_main_path_aqe('SELECT a.user_id,a.amount FROM orders a JOIN orders b ON a.user_id=b.user_id WHERE a.user_id<23','main-path-aqe-join',True)
