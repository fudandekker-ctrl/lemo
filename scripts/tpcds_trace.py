"""Summarize RPC boundaries from an owned selected-query observation.

Durations overlap. Task intervals include queueing, execution and notification;
none of these metrics claim to be DuckDB operator CPU time.
"""
from collections import Counter, defaultdict
import html
import json
import re
from pathlib import Path


def render_trace(directory):
    directory = Path(directory)
    observation = json.loads((directory / 'lemo-single-round.json').read_text())
    records = []
    seen = set()
    for path in sorted(directory.glob('lemo-nightly-*.log')):
        for line in path.read_text(errors='replace').splitlines():
            try:
                row = json.loads(line)
            except ValueError:
                continue
            if not isinstance(row, dict) or row.get('event') not in ('rpc_span', 'rpc_task_link', 'shuffle_writer_timing', 'shuffle_store_timing', 'parquet_internal_timing', 'parquet_reader_timing', 'shuffle_input_link', 'shuffle_input_io', 'fragment_execution_timing', 'task_execution_timing', 'task_result_confirmation_timing', 'hdfs_request_summary', 'native_hdfs_result_sealed'):
                continue
            key = json.dumps(row, sort_keys=True)
            if key not in seen:
                seen.add(key)
                records.append(row)
    spans = {r['span_id']: r for r in records if r['event'] == 'rpc_span'}
    methods = defaultdict(list)
    for r in spans.values():
        methods[(r['side'], r['method'])].append(r['duration_ns'] / 1e6)
    request_queries = {}
    dispatched = defaultdict(set)
    for path in directory.glob('results/master/logs/scheduling*.log'):
        for line in path.read_text(errors='replace').splitlines():
            try:
                row = json.loads(line)
            except ValueError:
                continue
            if row.get('request_id') and row.get('query_id'):
                request_queries.setdefault(row['request_id'], set()).add(row['query_id'])
                if row.get('event') == 'dispatch':
                    dispatched[row['query_id']].add((row['stage_id'], row['task_id'], row['attempt_id']))
    queries = []
    for item in observation['queries']:
        query_id = item['lemo'].get('query_id')
        execution_ids = request_queries.get(query_id, set())
        tasks = {}
        for link in records:
            if link['event'] != 'rpc_task_link' or link.get('query_id') not in execution_ids or link.get('state') != 'succeeded':
                continue
            submitted = spans.get(link['linked_span_id'])
            notified = spans.get(link['span_id'])
            if not submitted or not notified:
                continue
            # The linked server SubmitTask belongs to the Worker. Follow its
            # parent to the master client and use only the master's clock.
            client = spans.get(submitted.get('parent_span_id'))
            if not client or client['process'] != notified['process'] or notified['side'] != 'SERVER':
                continue
            elapsed = (notified['begin_steady_ns'] - client['begin_steady_ns']) / 1e6
            if elapsed < 0:
                continue
            tasks[(link['stage_id'], link['task_id'], link['attempt_id'])] = {
                'stage': link['stage_id'], 'task': link['task_id'], 'attempt': link['attempt_id'],
                'begin_ms': client['begin_steady_ns'] / 1e6, 'end_ms': notified['begin_steady_ns'] / 1e6,
                'submit_to_notification_ms': elapsed, 'worker_process': submitted['process']}
        stages = []
        for stage in sorted({t['stage'] for t in tasks.values()}):
            values = [t for t in tasks.values() if t['stage'] == stage]
            stages.append({'stage': stage, 'tasks': len(values),
                           'wall_envelope_ms': max(t['end_ms'] for t in values) - min(t['begin_ms'] for t in values),
                           'max_task_ms': max(t['submit_to_notification_ms'] for t in values),
                           'sum_task_ms': sum(t['submit_to_notification_ms'] for t in values),
                           'worker_tasks': dict(Counter(t['worker_process'] for t in values))})
        writers = []
        stores = []
        parquet = []
        for row in records:
            if row['event'] not in ('shuffle_writer_timing', 'shuffle_store_timing', 'parquet_internal_timing'):
                continue
            identity = re.search(r'q([0-9a-f]+)-stage-(\d+)-task-(\d+)-attempt-(\d+)', row.get('output_path', ''))
            if not identity:
                continue
            try:
                execution_id = bytes.fromhex(identity[1]).decode('ascii')
            except (ValueError, UnicodeError):
                continue
            if execution_id in execution_ids:
                target = writers if row['event'] == 'shuffle_writer_timing' else stores if row['event'] == 'shuffle_store_timing' else parquet
                target.append(dict(row, execution_query_id=execution_id, stage=int(identity[2]),
                                    task=int(identity[3]), attempt=int(identity[4])))
        fragment_timings = [r for r in records if r['event'] == 'fragment_execution_timing' and r.get('query_id') in execution_ids]
        input_links = [r for r in records if r['event'] == 'shuffle_input_link' and r.get('query_id') in execution_ids]
        input_paths = {r['input_path'] for r in input_links}
        read_timings = [r for r in records if r['event'] == 'parquet_reader_timing' and r.get('input_path') in input_paths]
        input_io = [r for r in records if r['event'] == 'shuffle_input_io' and r.get('input_path') in input_paths]
        task_timings = [r for r in records if r['event'] == 'task_execution_timing' and r.get('query_id') in execution_ids]
        hdfs = [r for r in records if r['event'] == 'hdfs_request_summary' and r.get('query_id') in execution_ids]
        writes = [r for r in records if r['event'] == 'native_hdfs_result_sealed' and r.get('query_id') in execution_ids]
        confirmation_timings = [r for r in records if r['event'] == 'task_result_confirmation_timing' and r.get('query_id') in execution_ids]
        expected_tasks = set().union(*(dispatched[q] for q in execution_ids))
        explain_path = directory / 'results' / ('q%d-r%d-explain.json' % (item['query'], item.get('round', 0)))
        explain = json.loads(explain_path.read_text()) if explain_path.exists() else None
        explain_failure = explain if isinstance(explain, dict) and explain.get('status') == 'failed' else None
        queries.append({'query': item['query'], 'round': item.get('round', 0), 'query_id': query_id, 'execution_query_ids': sorted(execution_ids),
                        'seconds': item['lemo']['seconds'], 'execution_status': item['lemo']['status'],
                        'oracle_check': item['check'], 'explain_diagnostic_failure': explain_failure, 'linked_tasks': len(tasks), 'dispatched_attempts': len(expected_tasks),
                        'task_link_coverage_complete': bool(expected_tasks) and expected_tasks == set(tasks),
                        'stages': stages, 'tasks': list(tasks.values()), 'writer_breakdown': writers,
                        'store_breakdown': stores, 'parquet_breakdown': parquet, 'hdfs_reads': hdfs,
                        'hdfs_result_writes': writes,
                        'input_links': input_links, 'reader_breakdown': read_timings, 'input_io': input_io,
                        'fragment_timings': fragment_timings, 'task_timings': task_timings,
                        'result_confirmation_timings': confirmation_timings})
    report = {'mode': 'lemo-trace', 'main_commit': observation['main_commit'],
              'source_sha256': observation['source_sha256'], 'queries': queries,
              'span_count': len(spans), 'task_link_records': sum(r['event'] == 'rpc_task_link' for r in records),
              'unobserved_status_spans': sum(not r.get('status_observed') for r in spans.values()),
              'rpc_methods': [{'side': side, 'method': method, 'count': len(v), 'sum_ms': sum(v), 'max_ms': max(v)}
                              for (side, method), v in sorted(methods.items())],
              'limits': ('%d consecutive traced rounds in one session, no independent warmup.' % len(observation.get('rounds', [0]))) + ' RPC and stage durations overlap. Task intervals include queueing, computation and notification. Internal timers are inclusive; compression is nested in row-group preparation, storage and fingerprint work may overlap callbacks. Uninstrumented waits and logging loss are not excluded.'}
    if 'trace_cbo' in observation:
        report['trace_cbo'] = observation['trace_cbo']
    (directory / 'trace-summary.json').write_text(json.dumps(report, ensure_ascii=False, indent=2) + '\n')
    esc = html.escape
    content = ['<!doctype html><meta charset="utf-8"><title>TPC-DS selected trace</title>',
               '<style>body{font:16px system-ui;max-width:1100px;margin:40px auto;padding:0 20px}table{border-collapse:collapse}td,th{padding:8px 16px;border:1px solid #ccc}pre{white-space:pre-wrap}</style>',
               '<h1>TPC-DS selected trace</h1><p>Commit: ' + esc(report['main_commit']) + '</p>',
               '<p>' + esc(report['limits']) + '</p>',
               '<p>RPC spans: %d; task links: %d; unobserved statuses: %d</p>' %
               (report['span_count'], report['task_link_records'], report['unobserved_status_spans'])]
    if 'trace_cbo' in report:
        content.append('<p>Master base CBO ' + esc(report['trace_cbo']) + '</p>')
    for q in queries:
        content.append('<h2>Q%d R%d — %.3f s</h2><p>Execution: %s; oracle equal: %s; linked/dispatched tasks: %d/%d; coverage complete: %s</p>' %
                       (q['query'], q['round'], q['seconds'], esc(q['execution_status']),
                        'not verified' if q['oracle_check']['comparison_ok'] is None else q['oracle_check']['comparison_ok'],
                        q['linked_tasks'], q['dispatched_attempts'], q['task_link_coverage_complete']))
        if q['explain_diagnostic_failure']:
            content.append('<p>EXPLAIN diagnostic failed; timed SQL and oracle status are reported separately.</p><pre>' + esc(json.dumps(q['explain_diagnostic_failure'], ensure_ascii=False, indent=2)) + '</pre>')
        content.append('<table><tr><th>Stage</th><th>Tasks</th><th>Envelope ms</th><th>Max task ms</th></tr>')
        for s in sorted(q['stages'], key=lambda s: s['wall_envelope_ms'], reverse=True):
            content.append('<tr><td>%d</td><td>%d</td><td>%.2f</td><td>%.2f</td></tr>' %
                           (s['stage'], s['tasks'], s['wall_envelope_ms'], s['max_task_ms']))
        content.append('</table>')
        if q['writer_breakdown']:
            content.append('<details><summary>Writer trace (inclusive nanoseconds; I/O may overlap callbacks)</summary><pre>' +
                           esc(json.dumps(q['writer_breakdown'], ensure_ascii=False, indent=2)) + '</pre></details>')
        for key, label in [('hdfs_result_writes', 'Native HDFS result candidates'), ('hdfs_reads', 'HDFS scan requests'), ('parquet_breakdown', 'Parquet internal timing'), ('store_breakdown', 'Managed storage timing'), ('reader_breakdown','Shuffle Parquet reader timing'), ('input_io','Shuffle file read timing'), ('result_confirmation_timings','Master result confirmation timing')]:
            if q[key]:
                content.append('<details><summary>' + label + ' (inclusive nanoseconds)</summary><pre>' +
                               esc(json.dumps(q[key], ensure_ascii=False, indent=2)) + '</pre></details>')
        content.append('<details><summary>EXPLAIN</summary><pre>')
        plan = directory / 'results' / ('q%d-r%d-explain.json' % (q['query'], q['round']))
        content.append(esc(plan.read_text() if plan.exists() else 'Not collected'))
        content.append('</pre></details>')
    cleanup = ' · <a href="cleanup.json">Cleanup</a>' if (directory / 'cleanup.json').is_file() else ''
    content.append('<p><a href="trace-summary.json">Raw summary</a>' + cleanup + '</p>')
    (directory / 'nightly.html').write_text('\n'.join(content))
    (directory / 'report.html').write_text('\n'.join(content))
    return report
