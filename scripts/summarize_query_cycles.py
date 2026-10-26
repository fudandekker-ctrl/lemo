#!/usr/bin/env python3
"""Summarize SQL latency, query phases and isolated Worker work per query."""
import argparse
import json
import shlex
from pathlib import Path


def interval_union(intervals):
    total, previous_end = 0, 0
    for begin, end in sorted(intervals):
        if end < begin:
            raise ValueError('Worker wall clock moved backwards')
        total += max(0, end - max(begin, previous_end))
        previous_end = max(end, previous_end)
    return total


def summarize(directory):
    report = json.loads((directory / 'report.json').read_text())
    rows = []
    for query in report['queries']:
        row = {'query': query['query'], 'comparison': query['comparison'],
               'request_seconds': query.get('request_seconds'), 'issues': []}
        if 'portal_prepare_capture_count' in query:
            row['portal_prepare_capture_count'] = query['portal_prepare_capture_count']
            if row['portal_prepare_capture_count'] != 1:
                row['issues'].append('portal_prepare_coverage')
        if 'portal_prepare_ns' in query:
            row['portal_prepare_ns'] = query['portal_prepare_ns']
        if 'frontend_phases' in query:
            row['frontend_phases'] = query['frontend_phases']
        counters = {}
        for endpoint, before in query.get('worker_before', {}).items():
            after = query['worker_after'][endpoint]
            if before['incarnation'] != after['incarnation']:
                row['issues'].append('worker_restarted')
                continue
            for key in ('completed_attempts', 'total_ns', 'input_fetch_ns', 'task_execute_ns', 'publication_ns'):
                delta = after[key] - before[key]
                if delta < 0:
                    row['issues'].append('counter_decreased:' + key)
                counters[key] = counters.get(key, 0) + delta
        row['worker_delta'] = counters
        attempts = {}
        intervals = []
        for diagnostic in query.get('diagnostic_queries', []):
            target = directory / diagnostic
            for filename, key in [('coordinator-timings.json', 'coordinator'),
                                  ('query-service-timings.json', 'service'),
                                  ('gateway-timings.json', 'gateway')]:
                path = target / filename
                if path.exists():
                    row[key] = json.loads(path.read_text())
                else:
                    row['issues'].append('missing:' + filename)
            timing = target / 'task-timings.log'
            if not timing.exists():
                row['issues'].append('missing:task-timings.log')
                continue
            for line in timing.read_text().splitlines():
                fields = shlex.split(line)
                if len(fields) != 11 or fields[2:5] != ['CSPARK_ATTEMPT_TIMINGS', '1', '1']:
                    row['issues'].append('invalid_attempt_timing')
                    continue
                key = (fields[0], int(fields[1]))
                if key in attempts:
                    row['issues'].append('duplicate_attempt_timing')
                begin, end, total, fetch, execute, publication = map(int, fields[5:])
                attempts[key] = {'task': key[0], 'round': key[1], 'started_ms': begin, 'finished_ms': end,
                                 'total_ns': total, 'input_fetch_ns': fetch, 'task_execute_ns': execute,
                                 'publication_ns': publication}
        for attempt in attempts.values():
            intervals.append((attempt['started_ms'], attempt['finished_ms']))
        row['attempts'] = list(attempts.values())
        row['attempt_timing_complete'] = len(attempts) == counters.get('completed_attempts')
        if not row['attempt_timing_complete']:
            row['issues'].append('attempt_timing_coverage')
        for key in ('total_ns', 'input_fetch_ns', 'task_execute_ns', 'publication_ns'):
            if sum(a[key] for a in attempts.values()) != counters.get(key, 0):
                row['issues'].append('attempt_counter_mismatch:' + key)
        row['worker_attempt_active_union_seconds'] = interval_union(intervals) / 1000
        if row.get('gateway') and row.get('request_seconds') is not None:
            row['request_minus_gateway_seconds'] = row['request_seconds'] - row['gateway']['session_ns'] / 1e9
        rows.append(row)
    return {'run_status': report['status'], 'binary_sha256': report['binary_sha256'],
            'module_sha256': report['module_sha256'], 'rows': rows,
            'limitations': ['Worker counters are cumulative work, not SQL latency or CPU time.',
                           'Attempt active union includes fetch/other work, has millisecond precision, uses wall clocks and is valid only for this single-host fixture.',
                           'Request minus Gateway includes PG/adapter work and other unmeasured boundaries; it is not pure PG planning.',
                           'Failed queries and incomplete task coverage must not be used as complete performance comparisons.']}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('directory', type=Path)
    args = parser.parse_args()
    directory = args.directory.resolve()
    result = summarize(directory)
    (directory / 'query-cycles.json').write_text(json.dumps(result, indent=2) + '\n')
    lines = ['# Query cycle timing', '',
             'Seconds. Worker execute is summed task work; active union includes fetch/wait and is not CPU or a DAG critical path.', '',
             '| SQL | comparison | request | Portal prepare | Master planning | Stage | statistics export | Worker execute sum | Worker attempt active union | request minus Gateway | issues |',
             '|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---|']
    def seconds(row, key, field):
        return f"{row[key][field] / 1e9:.6f}" if field in row.get(key, {}) else 'missing'
    for row in result['rows']:
        portal = f"{row['portal_prepare_ns']/1e9:.6f}" if 'portal_prepare_ns' in row else 'missing'
        lines.append(f"| Q{row['query']:02} | {row['comparison']} | {row.get('request_seconds', 0):.6f} | "
                     f"{portal} | "
                     f"{seconds(row, 'service', 'planning_ns')} | {seconds(row, 'coordinator', 'stages_ns')} | "
                     f"{seconds(row, 'coordinator', 'statistics_ns')} | "
                     f"{row['worker_delta'].get('task_execute_ns', 0)/1e9:.6f} | "
                     f"{row['worker_attempt_active_union_seconds']:.6f} | "
                     f"{row.get('request_minus_gateway_seconds', 0):.6f} | {','.join(row['issues'])} |")
    (directory / 'query-cycles.md').write_text('\n'.join(lines) + '\n')
    print('\n'.join(lines))


if __name__ == '__main__':
    main()
