"""Compare two completed tpcds_baseline --telemetry runs under aqe-on/off."""
import argparse
import csv
import json
import re
from collections import Counter, defaultdict
from pathlib import Path

parser = argparse.ArgumentParser(description=__doc__)
parser.add_argument('directory', type=Path, help='contains aqe-on/report.json and aqe-off/report.json')
ROOT = parser.parse_args().directory.resolve()

def union_ns(intervals):
    total = 0
    end = -1
    for lo, hi in sorted(intervals):
        total += max(0, hi - max(lo, end))
        end = max(end, hi)
    return total

def read_run(mode):
    base = ROOT / ('aqe-' + mode)
    report = json.loads((base / 'report.json').read_text())
    rows = {}
    for q in report['queries']:
        row = dict(q)
        phase = defaultdict(lambda: {'calls': 0, 'inclusive_ns': 0, 'exclusive_ns': 0, 'errors': 0})
        row['trace_checks'] = []
        row['trace_dropped'] = 0
        timings = []
        for rel in q.get('diagnostic_queries', []):
            directory = base / rel
            trace_path = directory / 'aqe-trace.json'
            if not trace_path.exists():
                row['trace_checks'].append('missing_trace')
                continue
            trace = json.loads(trace_path.read_text())
            row['trace_dropped'] += trace['dropped_spans']
            spans = trace['traceEvents']
            ids = {s['args']['span_id']: s for s in spans}
            children = defaultdict(list)
            for s in spans:
                a = s['args']
                if a['parent_span_id']:
                    parent = ids.get(a['parent_span_id'])
                    if not parent or not (parent['args']['begin_ns'] <= a['begin_ns'] <= a['end_ns'] <= parent['args']['end_ns']):
                        row['trace_checks'].append('invalid_parent')
                    children[a['parent_span_id']].append((a['begin_ns'], a['end_ns']))
            for s in spans:
                a = s['args']; duration = a['end_ns'] - a['begin_ns']
                p = phase[s['name']]
                p['calls'] += 1; p['inclusive_ns'] += duration; p['errors'] += a['error']
                p['exclusive_ns'] += duration - union_ns(children[a['span_id']])
            local = defaultdict(lambda: [0, 0, 0])
            for s in spans:
                a = s['args']; v = local[s['name']]
                v[0] += 1; v[1] += a['end_ns']-a['begin_ns']; v[2] += a['error']
            metric_path = directory / 'aqe-metrics.prom'
            if not metric_path.exists():
                row['trace_checks'].append('missing_metrics')
            else:
                metrics = metric_path.read_text()
                for name, (calls, ns, errors) in local.items():
                    for metric, expected in [('cspark_aqe_phase_seconds_count',calls), ('cspark_aqe_phase_seconds_sum',ns/1e9), ('cspark_aqe_phase_errors_total',errors)]:
                        match = re.search(r'^'+metric+r'\{phase="'+name+r'"\} ([^\n]+)', metrics, re.M)
                        if not match or abs(float(match[1])-expected) > 1e-8:
                            row['trace_checks'].append('metric_mismatch:'+name+':'+metric)
                if mode == 'off' and spans:
                    row['trace_checks'].append('off_has_aqe_spans')
            timing_path = directory / 'coordinator-timings.json'
            if timing_path.exists():
                t = json.loads(timing_path.read_text()); timings.append(t)
                c = t['control']
                if sum(c['coverage_ns']) != c['window_ns']:
                    row['trace_checks'].append('invalid_control_partition')
                if t['aqe_enabled'] != (mode == 'on'):
                    row['trace_checks'].append('wrong_aqe_policy')
        row['trace_phases'] = dict(phase)
        row['coordinator_timings'] = timings
        rows[q['query']] = row
    return report, rows

runs = {mode: read_run(mode) for mode in ('on', 'off')}
assert all(r[0]['status'] == 'completed' and len(r[1]) == 99 for r in runs.values())
for field in ('binary_sha256', 'module_sha256', 'manifest_sha256', 'runner_sha256', 'statement_timeout_seconds', 'coordinator_timeout_ms'):
    assert runs['on'][0][field] == runs['off'][0][field], field
success = lambda q: q['comparison'] in ('bag_equal', 'ordered_equal')
common = [n for n in range(1, 100) if all(success(runs[m][1][n]) for m in runs)]
summary = {'common_correct_queries': common, 'modes': {}, 'rows': {}}
for mode, (report, rows) in runs.items():
    phase = defaultdict(lambda: {'calls': 0, 'inclusive_ns': 0, 'exclusive_ns': 0, 'errors': 0})
    control = defaultdict(int)
    coverage = [0] * 8
    for q in rows.values():
        for name, p in q['trace_phases'].items():
            for key, value in p.items(): phase[name][key] += value
        for t in q['coordinator_timings']:
            for name, p in t['control']['phases'].items(): control[name] += p['cumulative_ns']
            coverage = [a+b for a,b in zip(coverage, t['control']['coverage_ns'])]
    summary['modes'][mode] = {
        'comparison_counts': dict(Counter(q['comparison'] for q in rows.values())),
        'execution_counts': dict(Counter(q['execution'] for q in rows.values())),
        'request_seconds_all': sum(q.get('request_seconds', 0) for q in rows.values()),
        'request_seconds_common_correct': sum(rows[n]['request_seconds'] for n in common),
        'timing_captured_queries': sum(bool(q['coordinator_timings']) for q in rows.values()),
        'diagnostic_query_count': sum(len(q.get('diagnostic_queries', [])) for q in rows.values()),
        'trace_dropped': sum(q['trace_dropped'] for q in rows.values()),
        'trace_checks': dict(Counter(c for q in rows.values() for c in q['trace_checks'])),
        'trace_phases': dict(phase), 'control_phase_cumulative_ns': dict(control), 'control_coverage_ns': coverage,
        'worker_stats': report['worker_stats'],
    }
summary['rows'] = {m: r[1] for m,r in runs.items()}
(ROOT / 'comparison.json').write_text(json.dumps(summary, indent=2, ensure_ascii=False)+'\n')
fields = ['query', 'on_comparison', 'off_comparison', 'on_seconds', 'off_seconds', 'on_minus_off_seconds', 'on_record_seconds', 'on_activation_seconds', 'on_stage_seconds', 'off_stage_seconds', 'on_timing_captured', 'off_timing_captured']
with (ROOT / 'comparison.csv').open('w') as f:
    writer = csv.DictWriter(f, fields); writer.writeheader()
    for n in range(1,100):
        a,b = (runs[m][1][n] for m in ('on','off'))
        seconds = lambda q: q.get('request_seconds')
        stage = lambda q: sum(t['stages_ns'] for t in q['coordinator_timings'])/1e9 if q['coordinator_timings'] else None
        phase_s = lambda name: a['trace_phases'].get(name,{}).get('inclusive_ns',0)/1e9
        writer.writerow(dict(zip(fields, [n,a['comparison'],b['comparison'],seconds(a),seconds(b), seconds(a)-seconds(b) if seconds(a) is not None and seconds(b) is not None else None, phase_s('record'),phase_s('activation'),stage(a),stage(b),bool(a['coordinator_timings']),bool(b['coordinator_timings'])])))
print(json.dumps({k:v for k,v in summary.items() if k!='rows'}, indent=2))
