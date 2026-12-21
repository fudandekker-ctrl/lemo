"""Local PG comparison of runtime broadcast after two initial Hash Exchanges."""
from collections import Counter
import hashlib
import json
from pathlib import Path
import random
import re
import time
from urllib.parse import unquote, urlsplit

import pyarrow as pa

SQL = ('SELECT f.amount, d.amount FROM business.lake f '
       'LEFT JOIN business.dimension d ON f.key = d.key')


def prepare_adaptive_join(fact, dimension, schema, shape):
    rng = random.Random(1234)
    size = 8192 if shape in ('dense_large', 'two_buckets') else 256
    keys = 1 if shape == 'sparse_probe' else 12288
    probe = [(i + 1, None if i % 127 == 0 else i % keys, 'f') for i in range(16384)]
    build = [(rng.randrange(1 << 40), i, 'd') for i in range(size)]
    hashes = {}
    for name, table, rows, files in [('probe', fact, probe, 4), ('build', dimension, build, 1)]:
        step = len(rows) // files
        for start in range(0, len(rows), step):
            block = rows[start:start + step]
            table.append(pa.Table.from_arrays([pa.array(col, field.type) for col, field in
                                               zip(zip(*block), schema)], schema=schema))
        hashes[name] = sorted(hashlib.sha256(Path(unquote(urlsplit(task.file.file_path).path)).read_bytes()).hexdigest()
                              for task in table.scan().plan_files())
        assert len(hashes[name]) == files
    amounts = {key: str(value) for value, key, _ in build}
    expected = Counter((str(value), amounts.get(key)) for value, key, _ in probe)
    return expected, hashes, size


def measure_adaptive_join(root, query, records, case, mode, dataset):
    expected, hashes, size = dataset
    bucket_count = 2 if case.startswith('two_buckets_') else 16
    names = ('worker', 'worker-2')
    resources = [(root / n / 'resources.state').read_text().strip() for n in names]
    assert resources[0] == resources[1], resources
    query(f'SET lemo.query_partitions={bucket_count}')
    query('SET trace = off')

    def run():
        start = time.monotonic_ns()
        rows = query(SQL)
        elapsed = time.monotonic_ns() - start
        assert Counter(map(tuple, rows)) == expected, (case, len(rows), rows[:3])
        return elapsed

    warmup = run()
    samples = [run() for _ in range(4)]
    query('SET trace = on')
    plan = '\n'.join(row[0] for row in query('EXPLAIN (ANALYZE FALSE) ' + SQL))
    (root / 'adaptive-join-plan.txt').write_text(plan)
    exchanges = re.findall(r'^exchange \d+ output_port \d+ kind (\d+) buckets (\d+) ', plan, re.M)
    assert exchanges == [('0', str(bucket_count))] * 2, plan
    run()
    deadline = time.monotonic() + 5
    while True:
        master = records('coordinator.log')
        done = [e for e in master if e['event'] == 'query_state' and e['state'] == 'succeeded']
        if len(done) == 6:
            break
        assert time.monotonic() < deadline, (case, len(done))
        time.sleep(.05)
    trace = done[-1]['trace_parent'].split('-')[1]
    policy, = [e for e in master if e['event'] == 'physical_policy'
               and e.get('trace_parent', '').split('-')[1:2] == [trace]]
    assert (policy['query_join_strategy'], policy['query_auto_broadcast_enabled'],
            policy['initial_threshold_bytes']) == ('auto', 'off', '-1'), policy
    stages = []
    for request in done:
        completed = [e for e in master if e['event'] == 'stage_state' and e['state'] == 'completed'
                     and e['query_id'] == request['query_id']]
        assert all(s['failed_attempts'] == s['retried_attempts'] == 0 for s in completed), completed
        probe, = [s for s in completed[:-1] if s['round_selected_tasks'] == 4]
        build, = [s for s in completed[:-1] if s['round_selected_tasks'] == 1]
        final = completed[-1]
        assert probe['round_output_rows'] == final['round_output_rows'] == len(expected), completed
        assert build['round_output_rows'] == size and final['round_selected_tasks'] == bucket_count, completed
        # A sparse preserved side can only demote the build if its statistics are available.
        assert len(completed) in (3, 4), completed
        if mode == 'off' or not case.startswith('sparse_probe'):
            assert len(completed) == (4 if mode == 'on' else 3), completed
        extra = [s for s in completed[:-1] if s not in (probe, build)]
        if extra:
            assert (extra[0]['round_selected_tasks'], extra[0]['round_output_rows']) == (bucket_count, size), extra
        stages.append(completed)
    links = [e for n in names for e in records(n + '.log') if e['event'] == 'shuffle_block_link'
             and e['query_id'] == done[-1]['query_id']]
    verify_reads(case, bucket_count, links, probe, build, extra, final)
    result = dict(case=case, buckets=bucket_count, sql=SQL, files=hashes, worker_resources=resources, policy=policy,
                  warmup_ns=warmup, request_ns=samples, stages=stages, links=links)
    (root / 'adaptive-join.json').write_text(json.dumps(result, indent=2) + '\n')


def verify_reads(case, bucket_count, links, probe, build, extra, final):
    # Worker links describe nonempty blocks. Empty partitions have no input path.
    def routes(source, target):
        return sorted((e['task_id'], e['map_task'], e['bucket']) for e in links
                      if e['producer_stage'] == source['stage_id'] and e['stage_id'] == target['stage_id'])

    probe_reads = routes(probe, final)
    buckets = sorted({b for _, _, b in probe_reads})
    assert len(buckets) == (2 if case.startswith('sparse_probe') else bucket_count), buckets
    assert sorted((m, b) for _, m, b in probe_reads) == [(m, b) for m in range(4) for b in buckets]
    build_reads = routes(build, extra[0] if extra else final)
    assert build_reads == [(b, 0, b) for b in range(bucket_count)], build_reads
    if extra:
        broadcast = routes(extra[0], final)
        assert broadcast == [(task, m, 0) for task in range(bucket_count) for m in range(bucket_count)], broadcast
        assert len(links) == len(probe_reads) + len(build_reads) + len(broadcast)
    else:
        assert all(task == b for task, _, b in probe_reads), probe_reads
        assert len(links) == len(probe_reads) + len(build_reads)
