#!/usr/bin/env python3
"""Summarize selected attempt profiles without treating them as execution evidence."""
import argparse
import json
import math
import pathlib
import re

ATTEMPT = re.compile(r'stage-(\d+)-task-(\d+)-attempt-(\d+)')


def number(node, key):
    value = node.get(key)
    if type(value) not in (int, float) or not math.isfinite(value) or value < 0:
        raise ValueError(f'invalid profiling metric: {key}')
    return value


def summarize_job(job):
    job = pathlib.Path(job)
    selected = []
    logical = set()
    for path in sorted((job / 'tasks').glob('*.selected')):
        match = ATTEMPT.fullmatch(path.stem)
        if not match:
            raise ValueError('invalid selection filename')
        if path.with_suffix('.invalidated').exists():
            continue
        identity = tuple(map(int, match.groups()[:2]))
        if identity in logical:
            raise ValueError('multiple non-invalidated selections for one task')
        logical.add(identity)
        selected.append(path.stem)
    if not selected:
        raise ValueError('no selected attempt records')
    report = {'version': 1, 'selected_attempts': len(selected), 'profiled_attempts': 0,
              'missing_profiles': [], 'operators': {}, 'profile_latency_sum_seconds': 0,
              'duckdb_total_bytes_read_sum': 0, 'max_attempt_buffer_bytes': 0,
              'notes': ['Selection filenames filter diagnostics; this tool does not validate checkpoints or query success.',
                        'Only noncumulative operator_timing is summed; nested cpu_time is not summed.',
                        'Concurrent attempt/operator times are not query wall time or OS CPU time.',
                        'TABLE_SCAN includes decoding and execution, not only storage I/O.',
                        'Maximum per-attempt DuckDB buffer memory is not cluster peak or process RSS.']}
    for name in selected:
        path = job / 'profiles' / (name + '.json')
        if not path.exists():
            report['missing_profiles'].append(name)
            continue
        if path.stat().st_size > 8 * 1024 * 1024:
            raise ValueError('profile exceeds 8 MiB')
        raw = json.loads(path.read_text())
        if not raw.get('query_name', '').startswith('CREATE TEMP TABLE computed AS '):
            raise ValueError('profile is not the task compute statement')
        report['profiled_attempts'] += 1
        report['profile_latency_sum_seconds'] += number(raw, 'latency')
        report['duckdb_total_bytes_read_sum'] += number(raw, 'total_bytes_read')
        report['max_attempt_buffer_bytes'] = max(report['max_attempt_buffer_bytes'], number(raw, 'system_peak_buffer_memory'))
        pending = list(raw['children'])
        while pending:
            node = pending.pop()
            kind = node.get('operator_type')
            if not isinstance(kind, str) or not kind:
                raise ValueError('missing operator type')
            group = report['operators'].setdefault(kind, {'nodes': 0, 'operator_seconds_sum': 0, 'rows_scanned_sum': 0})
            group['nodes'] += 1
            group['operator_seconds_sum'] += number(node, 'operator_timing')
            group['rows_scanned_sum'] += number(node, 'operator_rows_scanned')
            pending.extend(node['children'])
    report['coverage_complete'] = not report['missing_profiles']
    return report


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('job', type=pathlib.Path)
    parser.add_argument('--output', type=pathlib.Path, help='new JSON output file; defaults to stdout')
    args = parser.parse_args()
    result = json.dumps(summarize_job(args.job), indent=2, allow_nan=False) + '\n'
    if args.output:
        with args.output.open('x') as out:
            out.write(result)
    else:
        print(result, end='')


if __name__ == '__main__':
    main()
