"""Production PG shared Join branches; no injected AQE rules or partition specs."""
from collections import Counter
import json
import threading
from plan_description import input_summaries, stage_sections, task_counts
from rpc_fixture import observe_queries


def run_cross_join_reuse(client, db, scan, root, endpoint, case, query):
    query('SET lemo.query_partitions=6')
    branch = 'SELECT l.amount AS a,r.amount AS b,count(*) AS n FROM business.orders l JOIN {} r ON l.user_id=r.user_id GROUP BY l.amount,r.amount'
    wrap = lambda text: 'SELECT a,sum(n) AS n FROM (' + text + ') grouped GROUP BY a'
    branches = [branch.format('business.orders'), branch.format('(SELECT user_id,amount FROM business.orders WHERE amount%100=0)')]
    direct = case.startswith('spark-cross-join-direct-')
    sql = ' UNION ALL '.join(branches if direct else map(wrap, branches))
    expected = [[None if value is None else str(value) for value in row]
                for row in db.execute(sql.replace('business.orders', scan)).fetchall()]
    previous = set(observe_queries(endpoint))
    captured={}
    failures=[]
    stop=threading.Event()
    def monitor():
        try:
            while not stop.is_set():
                for identity, value in observe_queries(endpoint).items():
                    if identity in previous:continue
                    for line in value.events.splitlines():
                        if not line.startswith('{'):continue
                        try:event=json.loads(line)
                        except json.JSONDecodeError:continue
                        if event.get('event')=='adaptive_source_revision':captured[json.dumps(event,sort_keys=True)]=event
                stop.wait(0.01)
        except Exception as error:failures.append(str(error))
    watcher=threading.Thread(target=monitor)
    watcher.start()
    try:
        rows, errors, _, _ = client.query(sql)
    finally:
        stop.set()
        watcher.join(timeout=10)
    assert not watcher.is_alive() and not failures, failures
    assert not errors, errors
    assert Counter(map(tuple, rows)) == Counter(map(tuple, expected)), (len(rows),len(expected))
    observed=observe_queries(endpoint)
    added=set(observed)-previous
    assert len(added)==1,added
    observation=observed[added.pop()]
    plan=observation.execution_plan
    (root/'cross-join-plan.txt').write_text(plan)
    (root/'cross-join-statistics.txt').write_text(observation.stage_statistics)
    (root/'cross-join-events.log').write_text(observation.events)
    joins=[]
    for section in stage_sections(plan):
        ports=[p for p in input_summaries(section) if int(p['kind'])==2]
        if len(ports)==2 and len({p['port'] for p in ports})==2:joins.append(ports)
    assert len(joins)==2,plan
    domains=[{(p['producer_stage_id'],p['exchange']) for p in ports} for ports in joins]
    shared=domains[0]&domains[1]
    assert bool(shared)==(not case.endswith('-reuse-off')),domains
    events=[json.loads(line) for line in observation.events.splitlines() if line.startswith('{')]
    revisions=list(captured.values())
    for event in events:
        if event.get('event')=='adaptive_source_revision' and event not in revisions:revisions.append(event)
    selected={}
    stage=None
    for line in observation.stage_statistics.splitlines():
        if line.startswith('stage '):stage=int(line.split()[1]);selected[stage]=[]
        elif line.startswith('selected '):selected[stage].append(int(line.split()[1]))
    source_stages={int(p['producer_stage_id']) for ports in joins for p in ports}
    initial=task_counts(plan)
    result_stage=int(next(line.split()[1] for line in plan.splitlines() if line.startswith('result_stage ')))
    candidates={stage:ids for stage,ids in selected.items()
                if stage not in source_stages and stage!=result_stage and len(ids)<6}
    if case.endswith('-on'):
        assert {len(ids) for ids in candidates.values()}=={1,2},(candidates,selected)
        assert all(ids[0]==0 for ids in candidates.values()),candidates
        if direct:
            assert selected[result_stage] == [0, 6], (selected,initial)
            assert any(not e.get('graph_replacement') and e['consumer_stage']==result_stage and
                       e['tasks_before']==12 and e['tasks_after']==2 for e in revisions), revisions
        installed=[e for e in revisions if not e.get('graph_replacement') and e['consumer_stage'] in candidates]
        assert {e['tasks_after'] for e in installed}=={1,2},(installed,candidates)
        assert all(len(selected[e['consumer_stage']])==e['tasks_after'] for e in installed),(installed,selected)
    if case.endswith('-coalesce-off'):
        assert all(e.get('graph_replacement') or e['tasks_before']==e['tasks_after'] for e in revisions),revisions
        assert all(len(ids)==initial.get(stage,6) for stage,ids in selected.items()),(initial,selected)
    evidence={'case':case,'rows':len(rows),'shared_domains':sorted(shared),'original_tasks':task_counts(plan),'revisions':revisions,'selected_tasks':selected}
    (root/'cross-join-reuse.json').write_text(json.dumps(evidence,indent=2)+'\n')
    print('PG_CROSS_JOIN_REUSE '+json.dumps(evidence,sort_keys=True),flush=True)
