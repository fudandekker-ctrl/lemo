#!/usr/bin/env python3
"""Crash a typed coordinator at a durable Stage boundary and resume production CLI."""
import argparse
import json
import os
import shlex
import re
from pathlib import Path
import subprocess
import tempfile
import time
import duckdb
from test_worker_resources import Worker, quote
ROOT=Path(__file__).resolve().parents[1]


def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('binary',type=Path);p.add_argument('fixture',type=Path)
    p.add_argument('--case',choices=('all','shared','shuffle','cbo','fractional','quantified','frames','values','lazy','framevalue','literal'),default='all')
    p.add_argument('--aqe',choices=('on','off'),default='on')
    args=p.parse_args();binary=args.binary.resolve();fixture=args.fixture.resolve()
    root=Path(tempfile.mkdtemp(prefix='typed-recovery-',dir=ROOT/'runs'))
    db=duckdb.connect();source=root/'source.parquet'
    db.execute("COPY (SELECT k::BIGINT user_id,v::BIGINT amount FROM (VALUES (1,10),(1,NULL),(2,5),(NULL,7),(2,5)) t(k,v)) TO '"+str(source)+"' (FORMAT PARQUET)")
    workers=[];child=None;evidence=[]
    try:
        worker=Worker(binary,root/'worker','512000000','2').ready();workers.append(worker)
        modes=('selected','restart-retained','restart-lineage','budget','table-selected','table-restart-lineage','table-budget',
                     'diamond-selected','diamond-restart-lineage','diamond-budget','ordered-selected','ordered-restart-lineage','ordered-budget','complete-selected','complete-restart-lineage','complete-budget','shared-selected','shared-restart-lineage','shared-budget','range-selected','range-restart-lineage','range-budget','window-selected','window-restart-lineage','window-budget','offset-selected','offset-restart-lineage','offset-budget','fractional-selected','fractional-restart-lineage','fractional-budget','quantified-selected','quantified-restart-lineage','quantified-budget','frames-selected','frames-restart-lineage','frames-budget','values-selected','values-restart-lineage','values-budget','lazy-selected','lazy-restart-lineage','lazy-budget','framevalue-selected','framevalue-restart-lineage','framevalue-budget','literal-selected','literal-restart-lineage','literal-budget','cbo-selected','cbo-restart-lineage','cbo-budget')
        for mode in modes:
            cbo=mode.startswith('cbo-')
            if args.case=='cbo' and not cbo:continue
            if args.case=='shared' and not mode.startswith('shared-'):continue
            if args.case=='fractional' and not mode.startswith('fractional-'):continue
            if args.case=='quantified' and not mode.startswith('quantified-'):continue
            if args.case=='frames' and not mode.startswith('frames-'):continue
            if args.case=='values' and not mode.startswith('values-'):continue
            if args.case=='lazy' and not mode.startswith('lazy-'):continue
            if args.case=='framevalue' and not mode.startswith('framevalue-'):continue
            if args.case=='literal' and not mode.startswith('literal-'):continue
            shuffle=mode.startswith(('range-','window-','offset-','fractional-','quantified-','frames-','values-','lazy-','framevalue-','literal-'))
            if args.case=='shuffle' and not shuffle:continue
            range_sort=mode.startswith('range-');window=mode.startswith('window-');offset=mode.startswith('offset-');fractional=mode.startswith('fractional-');quantified=mode.startswith('quantified-');frames=mode.startswith('frames-');values=mode.startswith('values-');lazy=mode.startswith('lazy-');framevalue=mode.startswith('framevalue-');literal=mode.startswith('literal-')
            shared=mode.startswith('shared-');table=mode.startswith('table-');diamond=mode.startswith('diamond-');ordered=mode.startswith('ordered-');complete=mode.startswith('complete-')
            base_mode=mode.split('-',1)[1] if table or diamond or ordered or complete or shared or shuffle or cbo else mode
            job=root/mode
            with (root/(mode+'-coordinator.log')).open('w') as log:
                child=subprocess.Popen([str(fixture),str(job),str(source),worker.endpoint,'1' if base_mode=='budget' else '3']+(['table'] if table else ['diamond'] if diamond else ['ordered'] if ordered else ['complete'] if complete else ['shared'] if shared else ['range'] if range_sort else ['window'] if window else ['offset'] if offset else ['fractional'] if fractional else ['quantified'] if quantified else ['frames'] if frames else ['values'] if values else ['lazy'] if lazy else ['framevalue'] if framevalue else ['literal'] if literal else ['cbo'] if cbo else []),stdout=log,stderr=log,env={**os.environ,'CSPARK_TEST_AQE_OFF':'1' if args.aqe=='off' else '0'})
                ready=job/'test-consumer-ready';deadline=time.monotonic()+15
                while not ready.exists() or not ready.read_text().strip():
                    if child.poll() is not None or time.monotonic()>deadline:raise RuntimeError('coordinator did not reach gate '+mode)
                    time.sleep(.01)
                query=ready.read_text().strip()
                if mode=='selected':
                    # Submit a fresh typed attempt and abandon its response;
                    # replaying that exact contract must execute it only once.
                    selected=list((job/'tasks').glob('*.selected'))
                    if len(selected)!=1:raise AssertionError('missing durable producer')
                    request=selected[0].with_suffix('.remote').read_text()
                    replay_query='typed-lost-submit-reply'
                    request=request.replace(query,replay_query,1)
                    payload=(quote(worker.session)+'\n'+request).encode()
                    import grpc
                    from grpc_transport import ProxyServer, call, channel
                    def lose_reply(message, context, upstream):
                        reply = call(upstream, message.command, message.body)
                        assert reply.status == 0
                        context.abort(grpc.StatusCode.UNAVAILABLE, 'lost accepted submit response')
                    proxy = ProxyServer(worker.endpoint, lose_reply)
                    proxy.start()
                    try:
                        with channel(proxy.endpoint) as connection:
                            try:
                                call(connection, 2, payload)
                                raise AssertionError('lost reply was delivered')
                            except grpc.RpcError as error:
                                assert error.code() == grpc.StatusCode.UNAVAILABLE
                    finally:
                        proxy.close()
                    worker.call(2,request)
                    key='q'+replay_query.encode().hex()+'-'+selected[0].stem
                    deadline=time.monotonic()+5
                    while True:
                        status=shlex.split(worker.call(3,key))
                        if status[0]=='succeeded':break
                        if status[0] in ('failed','cancelled','fetch_failed') or time.monotonic()>deadline:
                            raise AssertionError('lost reply attempt failed '+str(status))
                        time.sleep(.01)
                    if status[1]!='1':raise AssertionError('typed replay executed twice')
                    worker.call(9,quote(replay_query))
                child.kill();child.wait(timeout=5);child=None
            context=(job/'execution.context').read_text()
            if not context.startswith('CSPARK_EXECUTION_CONTEXT '+('2' if args.aqe=='off' else '1')+'\n'):
                raise AssertionError('saved AQE context version mismatch '+mode)
            if args.aqe=='off' and '\naqe 0\n' not in context:raise AssertionError('missing saved off policy')
            saved=(job/'execution.plan').read_bytes()
            if not saved.startswith(b'CSPARK_EXECUTION_PLAN 12\n' if range_sort else b'CSPARK_EXECUTION_PLAN 11\n' if table else b'CSPARK_EXECUTION_PLAN 3\n'):raise AssertionError('legacy execution format')
            selections=list((job/'tasks').glob('*.selected'))
            # The gate is before the result Stage. Every ancestor Task must
            # have a durable selection, even when layout satisfaction fuses
            # branches and removes previously required Exchange stages.
            result_stage=next(int(shlex.split(line)[1]) for line in saved.decode().splitlines() if line.startswith('result '))
            planned_producers=set();stage=None
            for line in saved.decode().splitlines():
                if line.startswith('stage '):stage=int(line.split()[1])
                elif line.startswith('task ') and stage!=result_stage:planned_producers.add((stage,int(line.split()[1])))
            selected_producers=set()
            for selected in selections:
                identity=re.fullmatch(r'stage-(\d+)-task-(\d+)-attempt-0\.selected',selected.name)
                if identity is None:raise AssertionError('unexpected initial producer identity '+selected.name)
                selected_producers.add(tuple(map(int,identity.groups())))
            if selected_producers!=planned_producers or len(selections)!=len(planned_producers) or (job/'mirror').exists():
                raise AssertionError('producer selection differs from saved graph or Master mirror retained '+mode)
            shared_selections=[file for file in selections if '\noutput 1 0 ' in file.read_text()]
            if (diamond or shared) and len(shared_selections)!=2:raise AssertionError('missing multi-output shared producer')
            if base_mode!='selected':
                old_files=list((worker.root/('session-'+worker.session)/'tasks').rglob('*.parquet'))
                if not old_files:raise AssertionError('missing original Worker outputs')
                if base_mode in ('restart-lineage','budget'):
                    for file in old_files:file.unlink()
                old_session=worker.session;old_id=(worker.root/'worker.id').read_text();worker.stop()
                worker=Worker(binary,root/'worker','512000000','2',existing=True).ready();workers.append(worker)
                if worker.session==old_session or (worker.root/'worker.id').read_text()!=old_id:
                    raise AssertionError('Worker persistent identity/incarnation contract failed')
            advisory=job/'aqe-diagnostics.json'
            if advisory.exists():(job/'aqe-diagnostics.before-corruption.json').write_bytes(advisory.read_bytes())
            advisory.write_text('deliberately invalid advisory data; never recovery evidence\n')
            resumed=subprocess.run([str(binary),'resume-table-handoff' if table else 'resume-query',str(job),query,worker.endpoint],text=True,capture_output=True,timeout=20)
            (root/(mode+'-resume.log')).write_text(resumed.stdout+resumed.stderr)
            def check_resume_diagnostics():
                diagnostic=json.loads((job/'aqe-diagnostics.resume.json').read_text())
                if not diagnostic['advisory']:raise AssertionError('diagnostic became recovery authority')
                if any(e['phase'] in ('candidate','publication','activation') for e in diagnostic['events']):raise AssertionError('resume reran AQE candidates or activation')
            if (job/'execution.plan').read_bytes()!=saved:raise AssertionError('resume replanned original graph')
            if literal and str(source).encode() in saved:raise AssertionError('literal graph retained external source')
            if base_mode=='budget':
                if resumed.returncode==0 or (job/('table-output/selected.txt' if table else 'result.parquet')).exists():raise AssertionError('exhausted producer budget published result')
                if 'attempt limit reached during lineage recovery' not in resumed.stderr or 'failed' not in (job/'terminal.intent').read_text():
                    raise AssertionError('budget case did not fail for the saved attempt limit')
                if list((job/'tasks').glob('*attempt-1.reservation')):raise AssertionError('budget allocated an unauthorized attempt')
                check_resume_diagnostics()
                evidence.append({'mode':mode,'saved_graph_unchanged':True,'budget_rejection':True,'unauthorized_attempts':0})
                continue
            if resumed.returncode:raise RuntimeError(mode+': '+resumed.stderr)
            check_resume_diagnostics()
            actual="SELECT * FROM read_parquet('"+str(job/('table-output/*.parquet' if table else 'result.parquet'))+"')"
            expected="SELECT user_id,SUM(amount)::DECIMAL(38,0) total FROM read_parquet('"+str(source)+"') GROUP BY user_id"
            if diamond or shared:
                scan="read_parquet(['"+str(source)+"','"+str(source)+"'])"
                expected="SELECT * FROM "+scan+" WHERE user_id>=1 UNION ALL SELECT * FROM "+scan+" WHERE user_id<=2"
            if cbo:
                inputs=["read_parquet('"+str((job.parent/(job.name+'-fixture'))/('rbo'+str(i)+'.parquet'))+"')" for i in range(1,5)]
                expected='SELECT a.k,a.v,b.v,c.v,d.v FROM '+inputs[0]+' a,'+inputs[1]+' b,'+inputs[2]+' c,'+inputs[3]+' d WHERE a.k=c.k AND b.k=d.k AND c.k=d.k'
                if 'CBO left-deep DP' not in saved.decode():raise AssertionError('saved CBO plan missing decision')
            if complete:expected="SELECT user_id,count(DISTINCT amount) ndv,stddev_samp(amount) sd,count(amount) n,sum(amount)::DECIMAL(38,0) total FROM read_parquet('"+str(source)+"') GROUP BY user_id"
            if ordered:expected+=' ORDER BY user_id DESC NULLS FIRST LIMIT 2'
            if range_sort:expected="SELECT * FROM read_parquet('"+str(source)+"') ORDER BY user_id DESC NULLS FIRST,amount ASC NULLS LAST"
            if window:expected="SELECT *,SUM(amount) OVER(PARTITION BY user_id)::DECIMAL(38,0) total FROM read_parquet('"+str(source)+"')"
            if offset:expected="SELECT *,SUM(amount) OVER(PARTITION BY user_id)::DECIMAL(38,0) total,LAG(amount) OVER(PARTITION BY user_id ORDER BY amount NULLS FIRST) previous FROM read_parquet('"+str(source)+"')"
            if fractional:expected="SELECT *,SUM(amount) OVER(PARTITION BY user_id)::DECIMAL(38,0) total,PERCENT_RANK() OVER(PARTITION BY user_id ORDER BY amount NULLS FIRST) p,CUME_DIST() OVER(PARTITION BY user_id ORDER BY amount NULLS FIRST) c FROM read_parquet('"+str(source)+"')"
            if quantified:expected="SELECT *,amount<ANY(SELECT amount FROM read_parquet('"+str(source)+"')) AS matched FROM read_parquet('"+str(source)+"')"
            if frames:expected="SELECT *,SUM(amount) OVER(PARTITION BY user_id ORDER BY amount NULLS FIRST GROUPS BETWEEN 1 PRECEDING AND 1 FOLLOWING EXCLUDE TIES)::DECIMAL(38,0) AS total,CUME_DIST() OVER(PARTITION BY user_id ORDER BY amount NULLS FIRST) AS c FROM read_parquet('"+str(source)+"')"
            if values:expected="SELECT *,CAST(SUM(amount) OVER w AS DECIMAL(38,0)) AS total,FIRST_VALUE(amount) OVER w AS first_value,LAST_VALUE(amount) OVER w AS last_value,NTH_VALUE(amount,2) OVER w AS nth_value FROM read_parquet('"+str(source)+"') WINDOW w AS (PARTITION BY user_id ORDER BY amount NULLS FIRST GROUPS BETWEEN 1 PRECEDING AND 1 FOLLOWING EXCLUDE TIES)"
            if framevalue:expected="SELECT *,SUM(amount) OVER w::DECIMAL(38,0) AS total,CAST(FIRST_VALUE(100.0/amount) OVER w AS INTEGER) AS first_value,CAST(LAST_VALUE(100.0/amount) OVER w AS INTEGER) AS last_value,NTH_VALUE(amount,1) OVER w AS nth_value FROM read_parquet('"+str(source)+"') WINDOW w AS (PARTITION BY user_id ORDER BY amount NULLS FIRST ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING)"
            if literal:expected="SELECT user_id,SUM(amount)::DECIMAL(38,0) total FROM (VALUES (1::BIGINT,10::BIGINT),(1,NULL),(2,5),(NULL,7),(2,5)) t(user_id,amount) GROUP BY user_id"
            if lazy:expected="SELECT *,SUM(amount) OVER(PARTITION BY user_id)::DECIMAL(38,0) AS total,1.0/amount AS previous FROM read_parquet('"+str(source)+"')"
            difference=('WITH actual AS MATERIALIZED ('+actual+'), expected AS MATERIALIZED ('+expected+') '
                        '(SELECT * FROM actual EXCEPT ALL SELECT * FROM expected) UNION ALL '
                        '(SELECT * FROM expected EXCEPT ALL SELECT * FROM actual)')
            if db.execute(difference).fetchall():raise AssertionError('resume bag mismatch '+mode)
            if (ordered or range_sort) and db.execute(actual).fetchall()!=db.execute(expected).fetchall():raise AssertionError('resumed Sort/Limit order changed '+mode)
            if shuffle:
                replacements=list((job/'tasks').glob('*-attempt-1.reservation'))
                if bool(replacements)!=(base_mode!='selected'):raise AssertionError('shuffle producer reuse/recompute mismatch '+mode)
            elif ordered:
                for selected in selections:
                    replacement=selected.with_name(selected.name.replace('-attempt-0.selected','-attempt-1.reservation'))
                    if replacement.exists()!=(base_mode!='selected'):raise AssertionError('ordered producer reuse/recompute mismatch '+mode)
            elif diamond or shared:
                producer_stage=shared_selections[0].name.split('-task-')[0]
                replacements=list((job/'tasks').glob(producer_stage+'-task-*-attempt-1.reservation'))
                if len(replacements)!=(0 if base_mode=='selected' else 2):raise AssertionError('shared producer was not repaired exactly once '+mode)
            else:
                producer_stage=selections[0].name.split('-task-')[0]
                replacements=list((job/'tasks').glob(producer_stage+'-task-0-attempt-1.reservation'))
                if (base_mode!='selected') != bool(replacements):raise AssertionError('unexpected producer recomputation '+mode)
            if (job/'mirror').exists() or (job/'depot').exists():raise AssertionError('resume retained intermediates')
            evidence.append({'mode':mode,'saved_graph_unchanged':True,'bag_equal':True,'producer_selections':len(selections),'shared_producer_selections':len(shared_selections) if shared or diamond else 0})
        (root/'recovery-acceptance.json').write_text(json.dumps({'cases':evidence,'scope':args.case,'aqe':args.aqe},indent=2)+'\n')
        print('PASS typed query/table/diamond/shared coordinator SIGKILL/resume, fixed graph, Worker restart, lost submit reply, incarnation fence with retained files, lineage repair and original budget',root)
    finally:
        if child and child.poll() is None:child.kill();child.wait()
        for worker in workers:worker.stop()
        db.close()


if __name__=='__main__':main()
