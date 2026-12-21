"""Local grouped aggregation experiment through the PG Catalog fixture."""
import hashlib
import json
from pathlib import Path
import re
import time
from urllib.parse import unquote, urlsplit

import pyarrow as pa


def prepare_aggregate(table, schema, layout, width):
    groups = 64 if layout == 'low' else 16384
    values = [[] for _ in range(groups)]
    rows = []
    partial_rows = 0
    for start in range(0, 65536, 16384):
        block = []
        for i in range(start, start + 16384):
            if layout == 'clustered':
                key, occurrence = divmod(i, 4)
            else:
                occurrence, key = divmod(i, groups)
            amount = None
            if key % 97 and occurrence % 7 != 3:
                amount = (key * 7919 + occurrence * 113) % 100003 - 50001
                values[key].append(amount)
            block.append((amount, key, 'x'))
        table.append(pa.Table.from_arrays([pa.array(col, field.type) for col, field in
                                           zip(zip(*block), schema)], schema=schema))
        partial_rows += len({key for _, key, _ in block})
        rows.extend(block)

    expected = []
    for key, amounts in enumerate(values):
        result = (key, sum(amounts) if amounts else None)
        if width == 'wide':
            result += (len(rows) // groups, len(amounts), min(amounts, default=None), max(amounts, default=None))
        expected.append(result)
    hashes = sorted(hashlib.sha256(Path(unquote(urlsplit(task.file.file_path).path)).read_bytes()).hexdigest()
                    for task in table.scan().plan_files())
    assert len(hashes) == 4
    digest = hashlib.sha256(json.dumps(sorted(rows, key=str)).encode()).hexdigest()
    return expected, hashes, digest, partial_rows


def measure_aggregate(root, query, records, case, width, mode, dataset):
    expected, hashes, digest, partial_rows = dataset
    resources = [(root / name / 'resources.state').read_text().strip() for name in ('worker', 'worker-2')]
    assert resources[0] == resources[1], resources
    extra = ', count(*), count(amount), min(amount), max(amount)' if width == 'wide' else ''
    sql = f'SELECT key, sum(amount){extra} FROM business.lake GROUP BY key'
    query('SET lemo.query_partitions=4')
    query('SET trace = off')

    def run():
        start = time.monotonic_ns()
        rows = query(sql)
        elapsed = time.monotonic_ns() - start
        actual = sorted((tuple(None if x is None else int(x) for x in row) for row in rows),
                        key=lambda row: row[0])
        assert actual == expected, (case, len(rows), actual[:3], expected[:3])
        return elapsed

    warmup = run()
    samples = [run() for _ in range(4)]
    query('SET trace = on')
    plan = '\n'.join(row[0] for row in query('EXPLAIN (ANALYZE FALSE) ' + sql))
    (root / 'aggregate-plan.txt').write_text(plan)
    assert re.findall(r'^exchange \d+ output_port \d+ kind (\d+) buckets (\d+) ', plan, re.M) == [('0', '4')], plan
    assert re.findall(r'^task_count (\d+)$', plan, re.M) == ['4', '4'], plan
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
               and e['trace_parent'].split('-')[1] == trace]
    assert policy['query_state_aggregates_enabled'] == mode, policy
    stages = []
    for request in done:
        producer, final = [e for e in master if e['event'] == 'stage_state' and e['state'] == 'completed'
                           and e['query_id'] == request['query_id']]
        for stage in (producer, final):
            assert stage['failed_attempts'] == stage['retried_attempts'] == 0, stage
            assert stage['round_selected_tasks'] == 4, stage
        assert producer['round_output_rows'] == (partial_rows if mode == 'on' else 65536), producer
        assert producer['round_output_bytes'] > 0, producer
        assert final['round_output_rows'] == len(expected), final
        stages.append([producer, final])
    result = dict(case=case, sql=sql, files=hashes, input_digest=digest, worker_resources=resources,
                  policy=policy, stages=stages, warmup_ns=warmup, request_ns=samples)
    (root / 'aggregate-stages.json').write_text(json.dumps(result, indent=2) + '\n')
