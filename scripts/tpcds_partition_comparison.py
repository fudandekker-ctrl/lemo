"""Add historical unpartitioned cspark results to the SF10 layout report."""

import argparse
from pathlib import Path
import json

from nightly_report import render


def read(path):
    return json.loads(path.read_text())


def events(path, names):
    with path.open() as stream:
        for line in stream:
            if line.startswith('{'):
                item = json.loads(line)
                if item['event'] in names:
                    yield item


def observations(root):
    master = list(events(root / 'coordinator-1.log', {'query_state', 'stage_state'}))
    phases = [e for e in events(root / 'metadata-0.log', {'metadata_phase'})
              if e['phase'] == 'plan_files']
    return master, phases


def profile(timing, logs):
    master, phases = logs
    start = int(timing['begin_epoch'] * 1000)
    end = int((timing['begin_epoch'] + timing['seconds']) * 1000) + 1
    planning = {}
    planning_ms = []
    query_ids = set()
    for event in master:
        if event['event'] != 'query_state' or not start <= event['timestamp_ms'] <= end:
            continue
        request = event['request_id']
        if event['state'] == 'running' and event['phase'] == 'planning':
            planning[request] = event['timestamp_ms']
        if event['state'] == 'running' and event['phase'] == 'execution' and request in planning:
            planning_ms.append(event['timestamp_ms'] - planning[request])
            query_ids.add(event['query_id'])
    stages = [{'stage': e['stage_id'], 'tasks': e['round_selected_tasks'], 'ms': e['duration_ns'] / 1e6,
               'rows': e['round_output_rows'], 'bytes': e['round_output_bytes']}
              for e in master if e['event'] == 'stage_state' and e['state'] == 'completed'
              and e.get('query_id') in query_ids and 'round_selected_tasks' in e]
    return {'planning_ms': sum(planning_ms) if planning_ms else None,
            'file_planning_ms': sum(e['duration_ns'] for e in phases if start <= e['timestamp_ms'] <= end) / 1e6,
            'stages': stages, 'tasks': sum(s['tasks'] for s in stages),
            'largest_stage_tasks': max((s['tasks'] for s in stages), default=0)}


def build(history, partitioned):
    current = read(partitioned / 'managed-partition-single-round.json')
    previous = read(history / 'nightly.json')
    assert previous['metadata']['dataset']['manifest_sha256'] == current['dataset_manifest_sha256']
    assert previous['metadata']['cohorts'] == current['cohorts']
    logs = observations(partitioned)
    rows = []
    for old, new in zip(previous['queries'], current['queries'], strict=True):
        q = old['query']
        assert q == new['query']
        a, b = old['cspark'], new['cspark']
        scans = [s['files'] for s in b['store_sales_scans']]
        rows.append({'query': q, 'plain_seconds': a['seconds'], 'partition_seconds': b['seconds'],
                     'plain_success': a['success'], 'partition_success': b['status'] == 'succeeded',
                     'plain_oracle': old['oracle_checks'], 'partition_oracle': (
                         new['check']['comparison_ok'] if new['check']['status'] == 'compared' else None),
                     'store_sales_files': scans})
    totals = []
    for count in (65, 91, 99):
        members = [rows[q - 1] for q in current['cohorts'][str(count)]]
        totals.append({'count': count, 'plain_seconds': sum(r['plain_seconds'] for r in members),
                       'partition_seconds': sum(r['partition_seconds'] for r in members),
                       'plain_oracle': sum(r['plain_oracle'] is True for r in members),
                       'partition_oracle': sum(r['partition_oracle'] is True for r in members)})
    cases = []
    for q in (55, 88, 1):
        timing = current['queries'][q - 1]['cspark']
        cases.append(dict(rows[q - 1], profile=profile(timing, logs)))
    return {'historical_run': str(history), 'historical_time': previous['metadata']['time'],
            'historical_commit': previous['main_commit'], 'historical_resources': previous['metadata']['resources'],
            'rows': rows, 'totals': totals, 'cases': cases, 'partition_files': current['layout']['files']}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('history', type=Path)
    parser.add_argument('partitioned', type=Path)
    args = parser.parse_args()
    history, partitioned = args.history.resolve(), args.partitioned.resolve()
    result = build(history, partitioned)
    display = read(partitioned / 'cspark-single-round-report.json')
    display['cspark_layout_comparison'] = result
    output = partitioned / 'cspark-layout-comparison.json'
    output.write_text(json.dumps(result, ensure_ascii=False, indent=2) + '\n')
    (partitioned / 'nightly.html').write_text(render(display))


if __name__ == '__main__':
    main()
