"""Explicit local Parquet split experiment using the resident PG catalog fixture."""
from collections import Counter
import json
import random
import time

import pyarrow as pa
import pyarrow.parquet as pq

from plan_description import source_stages, task_counts


def prepare_groups(table, schema, shape):
    rng = random.Random(1234)
    values = []
    for i in range(65536):
        amount = rng.randrange(1 << 48)
        if shape == 'uneven' and i // 8192 not in (1, 2, 6, 7):
            amount = 1
        values.append((amount, i % 257, 'row'))
    table.append(pa.Table.from_arrays([pa.array(col, field.type) for col, field in
                                       zip(zip(*values), schema)], schema=schema))
    file, = table.scan().plan_files()
    footer = pq.read_metadata(file.file.file_path)
    assert footer.num_row_groups == (1 if shape == 'single' else 8)
    groups = [footer.row_group(i) for i in range(footer.num_row_groups)]
    sizes = [sum(g.column(c).total_compressed_size for c in range(g.num_columns)) for g in groups]
    assert min(sizes) > 1 and sum(sizes) < 128 << 20, sizes
    if shape == 'uneven':
        assert max(sizes) > 4 * min(sizes), sizes
    return values, sizes


def measure_groups(root, query, records, case, target, dataset):
    values, sizes = dataset
    counts, sums = Counter(), Counter()
    for amount, key, _ in values:
        counts[key] += 1
        sums[key] += amount
    expected = sorted((k, n, sums[k]) for k, n in counts.items())
    resources = [(root / w / 'resources.state').read_text().strip() for w in ('worker', 'worker-2')]
    assert resources[0] == resources[1]
    sql = 'SELECT key, count(*), sum(amount) FROM business.lake GROUP BY key'
    query('SET lemo.query_partitions=2')
    query('SET trace = off')

    def run():
        start = time.monotonic_ns()
        rows = query(sql)
        elapsed = time.monotonic_ns() - start
        assert sorted(tuple(map(int, row)) for row in rows) == expected, case
        return elapsed

    warmup = run()
    samples = [run() for _ in range(4)]
    query('SET trace = on')
    plan = '\n'.join(row[0] for row in query('EXPLAIN (ANALYZE FALSE) ' + sql))
    (root / 'scan-plan.txt').write_text(plan)
    source, = source_stages(plan)
    tasks = task_counts(plan)[source]
    if len(sizes) == 1 or target == 128 << 20:
        assert tasks == 1, (sizes, plan)
    elif target == 1:
        assert tasks == len(sizes), plan
    else:
        if case == 'even_medium':
            assert 2 * max(sizes) <= target < 3 * min(sizes) and tasks == 4, (sizes, plan)
        else:
            assert max(sum(sizes[:4]), sum(sizes[4:])) <= target < sum(sizes)
            assert tasks == 2, (sizes, plan)
    run()
    deadline = time.monotonic() + 5
    while True:
        master = records('coordinator.log')
        completed = [e for e in master if e['event'] == 'query_state' and e['state'] == 'succeeded']
        workers = records('worker.log') + records('worker-2.log')
        timed = [e for e in workers if e['event'] == 'task_execution_timing']
        if len(completed) == 6 and len(timed) == tasks + 2:
            break
        assert time.monotonic() < deadline, (case, len(completed), len(timed))
        time.sleep(.05)
    diagnostic = completed[-1]
    trace = diagnostic['trace_parent'].split('-')[1]
    scan, = [e for e in master if e['event'] == 'source_partitions'
             and e['trace_parent'].split('-')[1] == trace]
    assert scan['query_source_partition_bytes'] == target and scan['query_partitions'] == 2
    assert scan['query_source_row_group_splitting_enabled'] == 'on'
    assert scan['query_source_small_file_packing_enabled'] == 'off'
    assert scan['fixed_ranges'] == 1 and scan['before_packing'] == scan['scan_partitions'] == tasks
    stages = []
    for q in completed:
        first, last = [e for e in master if e['event'] == 'stage_state'
                       and e['state'] == 'completed' and e['query_id'] == q['query_id']]
        assert all(s['failed_attempts'] == s['retried_attempts'] == 0 for s in (first, last))
        assert first['round_selected_tasks'] == tasks and last['round_selected_tasks'] == 2
        stages.append(first)
    scan_ns = [e['task_ns'] for e in timed if e['query_id'] == diagnostic['query_id']
               and e['stage_id'] == stages[-1]['stage_id']]
    assert len(scan_ns) == tasks
    query('SET trace = off')
    rows = query('SELECT amount,key,label FROM business.lake')
    assert Counter((int(a), int(k), label) for a, k, label in rows) == Counter(values), case
    result = dict(case=case, target=target, compressed_bytes=sizes, worker_resources=resources,
                  warmup_ns=warmup, request_ns=samples, scan_tasks=tasks, diagnostic_task_ns=scan_ns,
                  source_stages=stages)
    (root / 'row-groups.json').write_text(json.dumps(result, indent=2) + '\n')
