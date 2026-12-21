"""Local initial Join selection experiment, driven by the PG Catalog fixture."""
import hashlib
import json
from pathlib import Path
import random
import re
import time
from urllib.parse import unquote, urlsplit

import pyarrow as pa

from test_resource_sampling import ResourceSampling


SQL = ('SELECT count(*), count(d.amount), sum(f.amount), sum(d.amount) '
       'FROM business.lake f LEFT JOIN business.dimension d ON f.key = d.key')


def prepare_join(fact, dimension, schema, size):
    rng = random.Random(1234)
    probe = [(i + 1, None if i % 127 == 0 else i % 40960, 'f') for i in range(65536)]
    build = [(rng.randrange(1 << 40), i, 'd') for i in range(size)]
    hashes = {}
    for name, table, rows, files in [('lake', fact, probe, 4), ('dimension', dimension, build, 1)]:
        step = len(rows) // files
        for start in range(0, len(rows), step):
            block = rows[start:start + step]
            table.append(pa.Table.from_arrays([pa.array(col, field.type) for col, field in
                                               zip(zip(*block), schema)], schema=schema))
        hashes[name] = sorted(hashlib.sha256(Path(unquote(urlsplit(task.file.file_path).path)).read_bytes()).hexdigest()
                              for task in table.scan().plan_files())
        assert len(hashes[name]) == files
    prices = {key: value for value, key, _ in build}
    matched = [prices[key] for _, key, _ in probe if key in prices]
    expected = (len(probe), len(matched), sum(value for value, _, _ in probe), sum(matched))
    return expected, hashes


def measure_join(root, query, records, case, mode, pids, dataset):
    expected, hashes = dataset
    names = ['worker', 'worker-2'][:len(pids)]
    resources = [(root / name / 'resources.state').read_text().strip() for name in names]
    assert len(set(resources)) == 1, resources
    query('SET lemo.query_partitions=4')
    query('SET trace = off')

    def run():
        start = time.monotonic_ns()
        rows = query(SQL)
        elapsed = time.monotonic_ns() - start
        assert len(rows) == 1 and tuple(map(int, rows[0])) == expected, (case, rows, expected)
        return elapsed

    warmup = run()
    samples = [run() for _ in range(4)]
    query('SET trace = on')
    plan = '\n'.join(row[0] for row in query('EXPLAIN (ANALYZE FALSE) ' + SQL))
    (root / 'join-plan.txt').write_text(plan)
    broadcast = mode == 'forced'
    exchanges = re.findall(r'^exchange \d+ output_port \d+ kind (\d+) buckets (\d+) ', plan, re.M)
    expected_plan = [('1', '1')] if broadcast else [('0', '4'), ('0', '4')]
    assert exchanges == expected_plan + [('2', '1')], (case, plan)
    sampler = ResourceSampling(root / 'diagnostic-rss.jsonl')
    sampler.start()
    try:
        run()
    finally:
        sampling = sampler.finish()
    rss = []
    for line in sampler.path.read_text().splitlines():
        processes = [r for r in json.loads(line)['processes'] if r['pid'] in pids]
        if len(processes) == len(pids):
            rss.append(sum(r['rss_bytes'] for r in processes))
    evidence = join_evidence(records, case, mode, names, len(hashes['lake']))
    result = dict(case=case, mode=mode, files=hashes, expected=expected, worker_resources=resources,
                  evidence=evidence, sampling_errors=sampling['errors'],
                  warmup_ns=warmup, request_ns=samples, worker_rss_bytes=rss)
    (root / 'initial-broadcast.json').write_text(json.dumps(result, indent=2) + '\n')


def join_evidence(records, case, mode, names, probe_files):
    broadcast = mode == 'forced'
    deadline = time.monotonic() + 5
    while True:
        master = records('coordinator.log')
        done = [e for e in master if e['event'] == 'query_state' and e['state'] == 'succeeded']
        workers = [(name, e) for name in names for e in records(name + '.log')]
        timed = [e for _, e in workers if e['event'] == 'task_execution_timing']
        if len(done) == 6 and len(timed) == (6 if broadcast else 10):
            break
        assert time.monotonic() < deadline, (case, len(done), len(timed))
        time.sleep(.05)
    diagnostic = done[-1]
    trace = diagnostic['trace_parent'].split('-')[1]
    traced = [e for e in master if e.get('trace_parent', '').split('-')[1:2] == [trace]]
    policy, = [e for e in traced if e['event'] == 'physical_policy']
    assert policy['query_join_strategy'] == ('broadcast-right' if broadcast else 'auto')
    assert policy['query_auto_broadcast_enabled'] == 'on'
    assert int(policy['initial_threshold_bytes']) == (-1 if mode == 'disabled' else 10 << 20)
    stats = {e['source']: e for e in traced if e['event'] == 'source_statistics'}
    build_rows = 256 if case.startswith('tiny_') else 32768
    assert (stats['lake']['rows'], stats['dimension']['rows']) == (65536, build_rows)
    assert (stats['lake']['file_occurrences'], stats['dimension']['file_occurrences']) == (probe_files, 1)

    stages = []
    for request in done:
        completed = [e for e in master if e['event'] == 'stage_state' and e['state'] == 'completed'
                     and e['query_id'] == request['query_id']]
        assert len(completed) == (3 if broadcast else 4), completed
        assert all(s['failed_attempts'] == s['retried_attempts'] == 0 for s in completed)
        # Identify producers by their executed output, independent of completion order.
        build, = [s for s in completed if s['round_output_rows'] == build_rows]
        assert build['round_selected_tasks'] == 1 and build['round_output_bytes'] > 0
        if not broadcast:
            probe, = [s for s in completed if s['round_output_rows'] == 65536]
            assert probe['round_selected_tasks'] == probe_files
        join, = [s for s in completed if s['round_output_rows'] == 4]
        assert join['round_selected_tasks'] == 4 and completed[-1]['round_output_rows'] == 1
        stages.append(completed)

    links = [(name, e) for name, e in workers if e['event'] == 'shuffle_block_link'
             and e['query_id'] == diagnostic['query_id'] and e['producer_stage'] == build['stage_id']
             and e['stage_id'] == join['stage_id']]
    assert sorted((e['task_id'], e['bucket']) for _, e in links) == [
        (i, 0 if broadcast else i) for i in range(4)], links
    receivers = sorted({name for name, _ in links})
    return dict(policy=policy, stats=stats, stages=stages, receivers=receivers,
                build_bytes=build['round_output_bytes'],
                estimated_replica_bytes=build['round_output_bytes'] * len(receivers) if broadcast else None)
