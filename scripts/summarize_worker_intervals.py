#!/usr/bin/env python3
"""Partition single-host SQL wall time using actual Worker phase intervals.

Execution is WorkerNode::execute minus unhidden pipeline input wait. It includes
local validation/planning, DuckDB execution, consume/output work; it is not CPU
or pure DuckDB operator time. Download work hidden by execution is not added.
"""
import argparse
import json
import shlex
from collections import defaultdict
from pathlib import Path


def partition(spans):
    """Union by presence, prioritizing execution, then exposed fetch, then other.

    Pipeline is nested in execute; its consumer is execution and the remainder
    is exposed input wait. Keep each task's nesting separate before unioning.
    """
    events = defaultdict(list)
    for task, phase, begin, end in spans:
        if phase not in ('attempt', 'execute', 'fetch', 'pipeline', 'pipeline_consume'):
            raise ValueError('unknown interval phase')
        if end < begin:
            raise ValueError('backwards interval')
        events[begin].append((task, phase, 1))
        events[end].append((task, phase, -1))
    active = defaultdict(lambda: defaultdict(int))
    totals = dict(execute=0, fetch_without_execute=0, worker_other=0, active=0)
    cumulative = 0
    previous = None
    for instant in sorted(events):
        if previous is not None:
            duration = instant - previous
            execution_count = 0
            fetch = attempt = False
            for counts in active.values():
                executing = counts['execute'] > 0 and (counts['pipeline'] == 0 or counts['pipeline_consume'] > 0)
                if (counts['execute'] or counts['fetch'] or counts['pipeline']) and not counts['attempt']:
                    raise ValueError('phase outside its own attempt')
                execution_count += executing
                fetch |= counts['fetch'] > 0 or (counts['pipeline'] > 0 and counts['pipeline_consume'] == 0)
                attempt |= counts['attempt'] > 0
            if (execution_count or fetch) and not attempt:
                raise ValueError('phase outside attempt')
            if attempt:
                totals['active'] += duration
                totals['execute' if execution_count else 'fetch_without_execute' if fetch else 'worker_other'] += duration
            cumulative += execution_count * duration
        for task, phase, delta in events[instant]:
            active[task][phase] += delta
            if active[task][phase] < 0:
                raise ValueError('negative nesting')
        previous = instant
    assert all(not count for counts in active.values() for count in counts.values())
    assert totals['active'] == sum(totals[k] for k in ('execute', 'fetch_without_execute', 'worker_other'))
    return {**totals, 'execute_cumulative': cumulative}


def self_test():
    # Task a: execute [1,9], pipeline wait [3,4] and [6,7].
    # Task b overlaps [2,5]. Execution union [1,6] + [7,9] = 7.
    spans = [('a', 'attempt', 0, 10), ('a', 'execute', 1, 9),
             ('a', 'pipeline', 3, 7), ('a', 'pipeline_consume', 4, 6),
             ('b', 'attempt', 2, 5), ('b', 'execute', 2, 5)]
    assert partition(spans) == dict(execute=7, fetch_without_execute=1, worker_other=2, active=10, execute_cumulative=9)
    assert partition([('a', 'attempt', 0, 10), ('a', 'fetch', 0, 4), ('a', 'execute', 4, 10)])['execute'] == 6


def summarize(root):
    cycles = json.loads((root / 'query-cycles.json').read_text())
    report = json.loads((root / 'report.json').read_text())
    recorded = defaultdict(list)
    task_names = defaultdict(set)
    for path in root.glob('worker-*/session-*/execution-traces/*.intervals'):
        lines = path.read_text().splitlines()
        header = shlex.split(lines[0])
        if len(header) != 5 or header[:3] != ['CSPARK_WORKER_INTERVALS', '1', '1']:
            raise ValueError(f'incomplete interval trace: {path}')
        query, task = header[3:]
        key = str(path.parent.parent.parent.name) + ':' + task
        if key in task_names[query]:
            raise ValueError('duplicate interval task')
        task_names[query].add(key)
        for line in lines[1:]:
            phase, begin, end = line.split()
            recorded[query].append((key, phase, int(begin), int(end)))
    output = []
    for row in cycles['rows']:
        query = next(q for q in report['queries'] if q['query'] == row['query'])
        identities = set()
        for directory in query['diagnostic_queries']:
            for line in (root / directory / 'events.log').read_text().splitlines():
                fields = [json.loads(line)['query_id']] if line.lstrip().startswith('{') else shlex.split(line)
                if fields:
                    identities.add(fields[0])
        spans = [s for identity in identities for s in recorded[identity]]
        tasks = sum(len(task_names[i]) for i in identities)
        if tasks != row['worker_delta']['completed_attempts'] or not spans or row['issues']:
            raise ValueError(f"Q{row['query']}: incomplete coverage ({tasks} tasks)")
        totals = partition(spans)
        # Different adjacent clock reads introduce tiny boundary differences.
        scalar = row['worker_delta']['task_execute_ns']
        if abs(totals['execute_cumulative'] - scalar) > max(1000000, scalar * .01):
            raise ValueError('interval execution and scalar counter disagree')
        sql = row['request_seconds']
        seconds = {k: v / 1e9 for k, v in totals.items()}
        seconds['outside_worker'] = sql - seconds['active']
        if seconds['outside_worker'] < 0:
            raise ValueError('Worker time outside SQL measurement')
        output.append({'query': row['query'], 'sql_seconds': sql, 'tasks': tasks, 'comparison': row['comparison'],
                       'seconds': seconds, 'percent': {k: 100 * v / sql for k, v in seconds.items()}})
    return {'rows': output, 'boundary': __doc__, 'classification': 'Execution has priority over concurrent fetch/other Worker work. Fetch_without_execute and worker_other only count when no Worker executes. Outside_worker means no recorded attempt is active, not pure framework CPU.', 'clock': 'Single host wall epoch + per-attempt monotonic offsets; not valid for unsynchronized physical hosts.'}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('directory', nargs='?', type=Path)
    parser.add_argument('--self-test', action='store_true')
    args = parser.parse_args()
    if args.self_test:
        self_test()
        print('PASS parallel interval union and pipeline subtraction')
    if args.directory:
        result = summarize(args.directory)
        (args.directory / 'worker-intervals.json').write_text(json.dumps(result, indent=2) + '\n')
        for row in result['rows']:
            print(f"Q{row['query']:02}: SQL={row['sql_seconds']:.6f}s execution union={row['seconds']['execute']:.6f}s ({row['percent']['execute']:.2f}%)")


if __name__ == '__main__':
    main()
