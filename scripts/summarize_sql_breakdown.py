#!/usr/bin/env python3
"""Same-host, mutually exclusive SQL wall-time ledger from aligned intervals.

A label means that activity covered a wall interval, not that its CPU caused the
entire delay. Master prep/completion overlaps remain a separate bucket.
"""
import argparse
import json
import re
import shlex
from collections import defaultdict
from pathlib import Path


def ledger(spans, begin, end):
    first_task = min((lo for owner, name, lo, hi in spans if owner == 'master' and name == 'task_build' and hi > begin), default=begin)
    events = defaultdict(list)
    events[begin] = []
    events[end] = []
    for owner, name, lo, hi in spans:
        lo, hi = max(begin, lo), min(end, hi)
        if hi <= lo:
            continue
        events[lo].append((owner, name, 1))
        events[hi].append((owner, name, -1))
    active = defaultdict(lambda: defaultdict(int))
    totals = defaultdict(int)
    detail_no_attempt = defaultdict(int)
    slices = []
    previous = begin
    prep = {'task_build', 'task_admission', 'task_prepare', 'task_reserve', 'task_worker_check', 'task_prepare_callback', 'task_request_save', 'task_submit'}
    completion = {'result_status', 'result_validate', 'result_select', 'result_checkpoint', 'result_publish', 'result_apply', 'result_collect', 'result_commit', 'result_lifecycle'}
    for instant in sorted(events):
        if instant > previous:
            d = instant - previous
            master = active['master']
            gateway = active['gateway']
            frontend = active['frontend']
            attempt = execute = fetch = False
            for owner, a in active.items():
                if not owner.startswith('worker:'):
                    continue
                if (a['execute'] or a['fetch'] or a['pipeline']) and not a['attempt']:
                    raise ValueError('Worker phase outside its Attempt')
                attempt |= a['attempt'] > 0
                execute |= a['execute'] > 0 and (a['pipeline'] == 0 or a['pipeline_consume'] > 0)
                fetch |= a['fetch'] > 0 or (a['pipeline'] > 0 and a['pipeline_consume'] == 0)
            if master['stages']:
                if execute:
                    name = 'stage.worker_execute'
                elif fetch:
                    name = 'stage.fetch_without_execution'
                elif attempt:
                    name = 'stage.worker_other'
                else:
                    for phase, count in master.items():
                        if count:
                            detail_no_attempt[phase] += d
                    preparing = any(master[p] for p in prep)
                    completing = any(master[p] for p in completion)
                    name = ('stage.prep_and_completion' if preparing and completing else
                            'stage.prepare_dispatch' if preparing else
                            'stage.completion' if completing else
                            'stage.scheduler_turn_only' if master['scheduler_turn'] else
                            'stage.dag_wait_only' if master['dag_poll'] else
                            'stage.startup_before_first_task' if previous < first_task else
                            'stage.unattributed')
            elif master['planning']:
                name = 'outside.master_planning'
            elif master['initialization']:
                name = 'outside.coordinator_initialization'
            elif master['setup']:
                child = next((p for p in ['setup_validation', 'setup_records'] if master[p]), 'setup_other')
                name = 'outside.' + child
            elif master['cleanup']:
                child = next((p for p in ['cleanup_detach', 'cleanup_workers', 'cleanup_files'] if master[p]), 'cleanup_other')
                name = 'outside.' + child
            elif any(master[p] for p in ['final_fetch', 'finish', 'statistics']):
                name = 'outside.' + next(p for p in ['final_fetch', 'finish', 'statistics'] if master[p])
            elif any(frontend[p] for p in ['query_convert', 'preplan_prepare', 'pg_planner', 'postplan_bindings', 'portal_prepare']):
                name = 'outside.frontend.' + next(p for p in ['query_convert', 'preplan_prepare', 'pg_planner', 'postplan_bindings', 'portal_prepare'] if frontend[p])
            elif gateway['cleanup']:
                name = 'outside.gateway_cleanup'
            elif gateway['refresh']:
                name = 'outside.gateway_refresh'
            elif gateway['submit']:
                name = 'outside.gateway_submit_excluding_master'
            elif gateway['open'] or gateway['fetch_rpc']:
                name = 'outside.gateway_result_rpc'
            elif gateway['query_wait']:
                name = 'outside.query_wait_unattributed'
            elif gateway['session']:
                name = 'outside.gateway_other'
            else:
                name = 'outside.sql_unattributed'
            totals[name] += d
            if slices and slices[-1][0] == name and slices[-1][2] == previous:
                slices[-1][2] = instant
            else:
                slices.append([name, previous, instant])
        for owner, name, delta in events[instant]:
            active[owner][name] += delta
            if active[owner][name] < 0:
                raise ValueError('negative nesting')
        previous = instant
    assert sum(totals.values()) == end - begin
    return dict(totals), dict(detail_no_attempt), slices


def self_test():
    spans = [('master', 'stages', 0, 10), ('master', 'task_prepare', 0, 4),
             ('master', 'result_validate', 3, 8), ('worker:a', 'attempt', 1, 3),
             ('worker:a', 'execute', 1, 3), ('master', 'dag_poll', 0, 10)]
    totals, detail, _ = ledger(spans, 0, 10)
    assert totals == {'stage.prepare_dispatch': 1, 'stage.worker_execute': 2,
                      'stage.prep_and_completion': 1, 'stage.completion': 4, 'stage.dag_wait_only': 2}
    assert detail['task_prepare'] == 2 and sum(totals.values()) == 10
    totals, _, _ = ledger([('gateway', 'submit', 0, 10), ('master', 'planning', 2, 6)], 0, 10)
    assert totals == {'outside.gateway_submit_excluding_master': 6, 'outside.master_planning': 4}
    spans = [('master', 'stages', 0, 10), ('worker:a', 'attempt', 0, 10),
             ('worker:a', 'execute', 1, 9), ('worker:a', 'pipeline', 3, 7),
             ('worker:a', 'pipeline_consume', 4, 6)]
    totals, _, _ = ledger(spans, 2, 8)
    assert totals == {'stage.worker_execute': 4, 'stage.fetch_without_execution': 2}



def summarize(root):
    report = json.loads((root / 'report.json').read_text())
    cycles = json.loads((root / 'query-cycles.json').read_text())
    frontend = []
    pattern = r'CSPARK_FRONTEND_PHASE phase=([a-z_]+) ns=([0-9]+) begin_unix_ns=([0-9]+) end_unix_ns=([0-9]+)'
    for name, duration, begin, end in re.findall(pattern, (root / 'frontend/postgres.log').read_text(errors='replace')):
        assert int(end) - int(begin) == int(duration)
        frontend.append(('frontend', name, int(begin), int(end)))
    workers = defaultdict(list)
    worker_counts = defaultdict(int)
    worker_tasks = defaultdict(set)
    for path in root.glob('worker-*/session-*/execution-traces/*.intervals'):
        lines = path.read_text().splitlines()
        header = shlex.split(lines[0])
        if header[:3] != ['CSPARK_WORKER_INTERVALS', '1', '1'] or len(header) != 5:
            raise ValueError('incomplete Worker intervals')
        query, task = header[3:]
        if task in worker_tasks[query]:
            raise ValueError('duplicate Worker Attempt')
        worker_tasks[query].add(task)
        owner = 'worker:' + str(path.parent.parent.parent.name) + ':' + task
        worker_counts[query] += 1
        for line in lines[1:]:
            name, begin, end = line.split()
            workers[query].append((owner, name, int(begin), int(end)))
    output = []
    for row in report['queries']:
        q = row['query']
        cycle = next(r for r in cycles['rows'] if r['query'] == q)
        if row['comparison'] not in ('ordered_equal', 'bag_equal') or cycle['issues']:
            raise ValueError('invalid SQL sample')
        begin, end = row['request_begin_unix_ns'], row['request_end_unix_ns']
        spans = list(frontend)
        tasks = 0
        observed_tasks = set()
        for directory in row['diagnostic_queries']:
            target = root / directory
            first = (target / 'events.log').read_text().splitlines()[0]
            identity = json.loads(first)['query_id'] if first.lstrip().startswith('{') else shlex.split(first)[0]
            spans.extend(workers[identity])
            tasks += worker_counts[identity]
            observed_tasks.update(worker_tasks[identity])
            for filename, owner, key in [('query-service-timings.json', 'master', 'timeline'),
                                          ('gateway-timings.json', 'gateway', 'timeline'),
                                          ('coordinator-intervals.json', 'master', None)]:
                value = json.loads((target / filename).read_text())
                if key:
                    value = value[key]
                if value['dropped_spans']:
                    raise ValueError('dropped intervals')
                spans.extend((owner, name, lo, hi) for name, lo, hi in value['spans'])
            control = json.loads((target / 'control-intervals.json').read_text())
            if control['dropped_spans'] or cycle['coordinator']['control']['dropped_spans']:
                raise ValueError('dropped control intervals')
            names = list(cycle['coordinator']['control']['phases'])
            epoch = control['epoch_ns']
            spans.extend(('master', names[index], epoch+lo, epoch+hi) for index, lo, hi in control['spans'])
        if tasks != cycle['worker_delta']['completed_attempts'] or observed_tasks != {a['task'] for a in cycle['attempts']}:
            raise ValueError('incomplete Worker coverage')
        totals, detail, slices = ledger(spans, begin, end)
        stage_wall = sum(v for k, v in totals.items() if k.startswith('stage.')) / 1e9
        if abs(stage_wall - cycle['coordinator']['stages_ns']/1e9) > .001:
            raise ValueError('Stage span and scalar mismatch')
        sql = (end-begin)/1e9
        output.append({'query': q, 'tasks': tasks, 'sql_seconds': sql,
                       'seconds': {k:v/1e9 for k,v in totals.items()},
                       'percent': {k:100*v/(end-begin) for k,v in totals.items()},
                       'stage_no_attempt_phase_coverage_seconds': {k:v/1e9 for k,v in detail.items()},
                       'segments': slices, 'raw_spans': spans})
    result = {'rows': output, 'boundary': __doc__, 'limitations': ['Same host epoch+monotonic alignment; not physical multi-host proof.', 'No-attempt detail is overlapping phase coverage and cannot be added.', 'An observed wait does not by itself identify why progress was delayed.', 'SQL/Stage unattributed buckets retain unmeasured work and instrumentation costs.']}
    (root / 'sql-breakdown.json').write_text(json.dumps(result, indent=2) + '\n')
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('directory', nargs='?', type=Path)
    parser.add_argument('--self-test', action='store_true')
    args = parser.parse_args()
    if args.self_test:
        self_test()
        print('PASS exclusive ledger, overlap retention and submit/planning de-overlap')
    if args.directory:
        result = summarize(args.directory)
        for row in result['rows']:
            print('Q%02d' % row['query'], row['sql_seconds'], row['seconds'])


if __name__ == '__main__':
    main()
