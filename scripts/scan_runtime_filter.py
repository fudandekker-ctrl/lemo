"""Measure optional broadcast row filtering on a grouped PG probe."""
from collections import Counter
import hashlib
import json
from pathlib import Path
import re
import time
from urllib.parse import unquote, urlsplit

import pyarrow as pa


SQL = ('SELECT p.key, d.amount FROM (SELECT DISTINCT key FROM business.lake) p '
       'JOIN business.dimension d ON p.key = d.key WHERE d.amount > 0')


def prepare_filter(fact, dimension, schema, shape):
    probe = [(i, None if i % 16384 == 0 else i % 8192, 'p') for i in range(65536)]
    matches = 8192 if shape == 'large_dense' else 32
    count = 32 if shape == 'small_sparse' else 8192
    build = [(i + 1, i if i < matches else i + 8192, 'b') for i in range(count)]
    build.append((-1, 0, 'b'))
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
    keys = {key for _, key, _ in probe if key is not None}
    expected = Counter((str(key), str(value)) for value, key, _ in build if key in keys and value > 0)
    assert len(expected) == matches
    return expected, hashes, count, len(keys)


def measure_filter(root, query, records, case, mode, dataset):
    expected, hashes, count, nonnull_keys = dataset
    names = ('worker', 'worker-2')
    resources = [(root / name / 'resources.state').read_text().strip() for name in names]
    assert resources[0] == resources[1], resources
    query('SET lemo.query_partitions=4')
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
    (root / 'filter-plan.txt').write_text(plan)
    exchanges = re.findall(r'^exchange \d+ output_port \d+ kind (\d+) buckets (\d+) ', plan, re.M)
    assert sorted(exchanges) == [('0', '4'), ('1', '1')], plan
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
    policy, = [e for e in master if e['event'] == 'broadcast_scan_preparation'
               and e.get('trace_parent', '').split('-')[1:2] == [trace]]
    assert (policy['runtime_filter'], policy['row_candidates'], policy['row_bindings'],
            policy['partition_bindings']) == (mode, 1, int(mode == 'on'), 0), policy
    worker_events = [e for name in names for e in records(name + '.log')
                     if e['event'] in ('optional_scan_input_ready', 'optional_input_skipped')]
    requests = []
    for request in done:
        qid = request['query_id']
        stages = [e for e in master if e['event'] == 'stage_state' and e['state'] == 'completed'
                  and e['query_id'] == qid]
        assert len(stages) == 3 and all(s['failed_attempts'] == s['retried_attempts'] == 0 for s in stages), stages
        build, = [s for s in stages[:-1] if s['round_selected_tasks'] == 1]
        probe, = [s for s in stages[:-1] if s['round_selected_tasks'] == 4]
        assert build['round_output_rows'] == count and stages[-1]['round_output_rows'] == len(expected), stages
        inputs = [e for e in worker_events if e.get('query_id') == qid]
        ready = [e for e in inputs if e['event'] == 'optional_scan_input_ready']
        assert mode == 'on' or not inputs, inputs
        assert all(e['stage_id'] == probe['stage_id'] and e['blocks'] == 1 and not e['empty'] for e in ready)
        # Inner equality excludes NULL even without O12. Every file has all non-null keys.
        assert len({e['task_id'] for e in ready}) == len(ready) <= 4
        expected_rows = len(ready) * len(expected) + (4 - len(ready)) * nonnull_keys
        assert probe['round_output_rows'] == expected_rows, (probe, inputs)
        starts = {e['stage_id']: e['timestamp_ms'] for e in master if e['event'] == 'stage_state'
                  and e['state'] == 'running' and e['query_id'] == qid}
        requests.append(dict(build=build, probe=probe, final=stages[-1], inputs=inputs,
                             build_start_ms=starts[build['stage_id']], probe_start_ms=starts[probe['stage_id']]))
    result = dict(case=case, sql=SQL, files=hashes, worker_resources=resources, policy=policy,
                  warmup_ns=warmup, request_ns=samples, requests=requests)
    (root / 'scan-filter.json').write_text(json.dumps(result, indent=2) + '\n')
