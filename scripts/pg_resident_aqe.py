"""Resident PG aqe scenarios, using the production fixture and pinned oracle."""
from collections import Counter
from pathlib import Path
import hashlib
import json
import shutil
import struct
import shlex
import subprocess
import time
from test_pg_custom_scan import packet
from test_worker_resources import rpc
from rpc_fixture import observe_queries
from plan_description import task_counts

def run_aqe(*, binary, client, db, endpoint, peer_endpoint, root, worker_endpoint, execute_native, literal, observed_native_plan, query, subcase=None, fixture_root=None):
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
        assert original_text.startswith('LEMO_PLAN 1'),original_text
        jobs=[path for path in ((root if fixture_root is None else fixture_root)/'master').rglob(query_id) if path.is_dir()]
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
        evidence=root/label;shutil.copytree(job,evidence)
        (evidence/'observed-plan.txt').write_text(original_text)
        original_tasks=task_counts(original_text)
        effective_tasks={};effective_selected={};stage=None
        for line in (evidence/'stage-statistics.txt').read_text().splitlines():
            if line.startswith('stage '):
                stage=int(line.split()[1]);effective_tasks[stage]=0;effective_selected[stage]=[]
            elif line.startswith('selected '):
                effective_tasks[stage]+=1;effective_selected[stage].append(tuple(map(int,line.split()[1:])))
        reduced=[stage for stage,count in effective_tasks.items() if count<original_tasks[stage]]
        assert reduced,(original_tasks,effective_tasks)
        assert all(count<=original_tasks[stage] for stage,count in effective_tasks.items()),(original_tasks,effective_tasks)
        proof_hashes={name:hashlib.sha256((evidence/name).read_bytes()).hexdigest()
                      for name in ('observed-plan.txt','stage-statistics.txt')}
        client.socket.sendall(execute_aqe(0)+packet(b'H'))
        aqe_rest,errors,_,kind=client.read_until(b's')
        assert not errors and kind==b'C',(errors,kind)
        assert Counter(map(tuple,aqe_first+aqe_rest))==Counter(map(tuple,aqe_expected))
        client.socket.sendall(packet(b'C',b'Saqe_stmt\0')+packet(b'S'));client.read_until(b'Z')
        deadline=time.monotonic()+6
        while 'LEMO_QUERIES 1 0' not in rpc(endpoint,6,'LEMO_CLUSTER 1 diagnostics'):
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
            'reduced_stages':reduced,
            'unsupported_resume':str(replay),
            'verification_scope':'live Portal rows and selected Task-domain reduction; no internal phase attribution or disk replay authority'},indent=2)+'\n')
    if subcase in (None, 'aggregate_portal_coalescing'):
        check_main_path_aqe('SELECT user_id,COUNT(*) AS n FROM orders WHERE user_id<23 GROUP BY user_id','main-path-aqe')
    if subcase in (None, 'join_portal_coalescing'):
        join_sql = 'SELECT a.user_id,a.amount FROM orders a JOIN orders b ON a.user_id=b.user_id WHERE a.user_id<23'
        check_main_path_aqe(join_sql,'main-path-aqe-join',True)
        expected = Counter(db.execute(join_sql).fetchall())
        bound = root / 'dual-hash-policy.bound'
        bound.write_text(query('SELECT pg_catalog.lemo_compile(' + literal(join_sql) + ')')[0][0])
        options = ['--native-query', bound, '--query_partitions', '3', '--join-strategy', 'shuffle']
        for label, policy in [('aqe-off', ['--aqe', 'off']), ('coalesce-off', ['--aqe-rule', 'coalesce=off'])]:
            job = root / ('dual-hash-' + label)
            output = execute_native(job, options + policy)
            plan = observed_native_plan(options + policy, output)
            (job / 'observed-plan.txt').write_text(plan)
            result_stage = int(next(line.split()[1] for line in plan.splitlines() if line.startswith('result_stage ')))
            assert task_counts(plan)[result_stage] == 3, plan
            stats = (job / 'stage-statistics.txt').read_text().splitlines()
            result_start = next(i for i, line in enumerate(stats) if line.startswith(f'stage {result_stage} '))
            result_end = stats.index('end_stage', result_start)
            assert sum(line.startswith('selected ') for line in stats[result_start:result_end]) == 3, stats
            result = next(shlex.split(line.split('=', 1)[1])[0] for line in output.splitlines() if line.startswith('result='))
            assert Counter(db.execute('SELECT * FROM read_parquet(' + literal(result) + ')').fetchall()) == expected, label
