"""Local PG experiment for initial Hash Exchange sizing. Invoked by the Catalog fixture."""
from collections import Counter
import json
import re
import time

import pyarrow as pa
from plan_description import source_stages, task_counts

SQL = 'SELECT key, count(*), sum(amount) FROM business.lake GROUP BY key'
COUNTS = (2, 4, 8, 16)
ROWS = 65536


def prepare_input(table, schema, shape):
    files = 16 if shape == 'small_files' else 4
    expected = Counter()
    for start in range(0, ROWS, ROWS // files):
        ids = range(start, start + ROWS // files)
        keys = [0 if shape == 'skew' and i % 10 else i % 257 for i in ids]
        expected.update(keys)
        table.append(pa.Table.from_arrays([
            pa.array([k + 1 for k in keys], pa.int64()), pa.array(keys, pa.int32()),
            pa.array(['row'] * len(ids))], schema=schema))
    assert len(list(table.scan().plan_files())) == files
    return sorted((key, n, n * (key + 1)) for key, n in expected.items()), files


def measure(root, query, records, case, expected, files):
    result = {'case': case, 'rows': ROWS, 'files': files, 'samples': [], 'diagnostics': []}
    result['worker_resources'] = [(root / worker / 'resources.state').read_text().strip()
                                  for worker in ('worker', 'worker-2')]
    assert len(set(result['worker_resources'])) == 1, result['worker_resources']
    path = root / 'initial-shuffle.json'

    def run(count):
        query(f'SET lemo.query_partitions={count}')
        start = time.monotonic_ns()
        rows = query(SQL)
        elapsed = time.monotonic_ns() - start
        assert sorted(tuple(map(int, row)) for row in rows) == expected, (case, count, rows[:5])
        return elapsed

    # Every count occupies each position once. Keep trace work out of measured requests.
    query('SET trace = off')
    for round_id, order in enumerate((COUNTS, (2, 4, 16, 8), (4, 8, 2, 16),
                                      (8, 16, 4, 2), (16, 2, 8, 4))):
        for count in order:
            result['samples'].append(dict(round=round_id, partitions=count, request_ns=run(count)))
        path.write_text(json.dumps(result, indent=2) + '\n')

    query('SET trace = on')
    for count in COUNTS:
        query(f'SET lemo.query_partitions={count}')
        plan = '\n'.join(row[0] for row in query('EXPLAIN (ANALYZE FALSE) ' + SQL))
        (root / f'plan-{count}.txt').write_text(plan)
        counts = task_counts(plan)
        assert [counts[s] for s in source_stages(plan)] == [files], plan
        assert re.findall(r'^exchange \d+ output_port \d+ kind 0 buckets (\d+) ', plan, re.M) == [str(count)], plan
        run(count)
    # One PG session executes requests serially. EXPLAIN does not dispatch tasks.
    deadline = time.monotonic() + 5
    while True:
        master = records('coordinator.log')
        completed = [e for e in master if e['event'] == 'query_state' and e['state'] == 'succeeded']
        workers = records('worker.log') + records('worker-2.log')
        timed = [e for e in workers if e['event'] == 'task_execution_timing']
        traced = {q['query_id'] for q in completed if 'trace_parent' in q}
        expected_tasks = sum(e['round_selected_tasks'] for e in master
                             if e['event'] == 'stage_state' and e['state'] == 'completed'
                             and e['query_id'] in traced)
        if (len(completed) == len(result['samples']) + len(COUNTS)
                and len(traced) == len(COUNTS) and len(timed) == expected_tasks):
            break
        assert time.monotonic() < deadline, (case, len(completed), len(timed), expected_tasks)
        time.sleep(.05)

    io = Counter()
    for event in workers:
        if event['event'] == 'shuffle_input_io':
            io[event['input_path']] += event['read_bytes']
    samples = result['samples']
    for index, request in enumerate(completed):
        qid = request['query_id']
        stages = [e for e in master if e['event'] == 'stage_state' and e['state'] == 'completed'
                  and e['query_id'] == qid]
        assert len(stages) == 2 and all(s['failed_attempts'] == s['retried_attempts'] == 0 for s in stages), stages
        source, final = stages
        assert source['round_selected_tasks'] == files and final['round_output_rows'] == len(expected), stages
        sample = samples[index] if index < len(samples) else {'partitions': COUNTS[index - len(samples)]}
        count = sample['partitions']
        readers = final['round_selected_tasks']
        assert 1 <= readers <= count and (case.endswith('_on') or readers == count), stages
        sample.update(query_id=qid, scan_tasks=files, readers=readers, shuffle_bytes=source['round_output_bytes'],
                      partial_rows=source['round_output_rows'])
        if index < len(samples):
            continue
        trace = request['trace_parent'].split('-')[1]
        scans = [e for e in master if e['event'] == 'source_partitions' and e['trace_parent'].split('-')[1] == trace]
        assert len(scans) == 1, scans
        scan = scans[0]
        assert scan['query_source_small_file_packing_enabled'] == 'off' and scan['query_partitions'] == count
        assert scan['fixed_ranges'] == scan['scan_partitions'] == files
        tasks = [e for e in timed if e['query_id'] == qid]
        assert len(tasks) == files + readers, tasks
        blocks = [e for e in workers if e['event'] == 'shuffle_block_link' and e['query_id'] == qid]
        assert all(e['input_path'] in io and e['stage_id'] == final['stage_id'] for e in blocks), qid
        assert {b['bucket'] for b in blocks} == set(range(count)), (case, count, blocks)
        read_bytes = Counter()
        for block in blocks:
            read_bytes[block['task_id']] += io[block['input_path']]
        assert len(read_bytes) == readers, read_bytes
        sample.update(max_task_ns=max(t['task_ns'] for t in tasks),
                      linked_buckets=len({b['bucket'] for b in blocks}), read_bytes_by_task=dict(read_bytes))
        result['diagnostics'].append(sample)
    path.write_text(json.dumps(result, indent=2) + '\n')
