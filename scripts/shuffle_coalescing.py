"""Compare AQE readers of the same 16-bucket grouped Hash Exchange."""
from collections import Counter
import hashlib
import json
from pathlib import Path
import random
import re
import time
from urllib.parse import unquote, urlsplit

import pyarrow as pa

BUCKETS = 16
MAPS = 4
SQL = ('SELECT key, count(*), sum(amount), min(amount), max(amount) '
       'FROM business.lake GROUP BY key')


def prepare_coalescing(table, schema, groups):
    rng = random.Random(1234)
    values = [[] for _ in range(groups)]
    keys = [i % groups for i in range(65536)]
    for _ in range(MAPS):
        amounts = [rng.randrange(-(1 << 40), 1 << 40) for _ in keys]
        for key, value in zip(keys, amounts):
            values[key].append(value)
        table.append(pa.Table.from_arrays([
            pa.array(amounts, pa.int64()), pa.array(keys, pa.int32()),
            pa.array(['x'] * len(keys))], schema=schema))
    hashes = sorted(hashlib.sha256(Path(unquote(urlsplit(task.file.file_path).path)).read_bytes()).hexdigest()
                    for task in table.scan().plan_files())
    assert len(hashes) == MAPS
    expected = [(key, len(v), sum(v), min(v), max(v)) for key, v in enumerate(values)]
    return expected, hashes


def measure_coalescing(root, query, records, case, mode, dataset):
    expected, hashes = dataset
    names = ('worker', 'worker-2')
    resources = [(root / n / 'resources.state').read_text().strip() for n in names]
    assert resources[0] == resources[1], resources
    query(f'SET lemo.query_partitions={BUCKETS}')
    query('SET trace = off')

    def run():
        start = time.monotonic_ns()
        rows = query(SQL)
        elapsed = time.monotonic_ns() - start
        actual = sorted(tuple(map(int, row)) for row in rows)
        assert actual == expected, (case, len(rows), actual[:2], expected[:2])
        return elapsed

    warmup = run()
    samples = [run() for _ in range(4)]
    query('SET trace = on')
    plan = '\n'.join(row[0] for row in query('EXPLAIN (ANALYZE FALSE) ' + SQL))
    (root / 'coalescing-plan.txt').write_text(plan)
    assert re.findall(r'^exchange \d+ output_port \d+ kind (\d+) buckets (\d+) ', plan, re.M) == [('0', str(BUCKETS))], plan
    run()
    deadline = time.monotonic() + 5
    while True:
        master = records('coordinator.log')
        done = [e for e in master if e['event'] == 'query_state' and e['state'] == 'succeeded']
        workers = [e for n in names for e in records(n + '.log')]
        links = [e for e in workers if e['event'] == 'shuffle_block_link']
        timing = [e for e in workers if e['event'] == 'task_execution_timing']
        if len(done) == 6 and len(links) == MAPS * BUCKETS:
            final = [e for e in master if e['event'] == 'stage_state' and e['state'] == 'completed'
                     and e['query_id'] == done[-1]['query_id']]
            if len(final) == 2 and len(timing) == MAPS + final[-1]['round_selected_tasks']:
                break
        assert time.monotonic() < deadline, (case, len(done), len(links), len(timing))
        time.sleep(.05)

    stages = []
    for request in done:
        source, result = [e for e in master if e['event'] == 'stage_state' and e['state'] == 'completed'
                          and e['query_id'] == request['query_id']]
        assert all(s['failed_attempts'] == s['retried_attempts'] == 0 for s in (source, result))
        assert (source['round_selected_tasks'], source['round_output_rows']) == (MAPS, MAPS * len(expected)), source
        assert result['round_output_rows'] == len(expected), result
        readers = result['round_selected_tasks']
        assert (1 <= readers < BUCKETS if mode == 'on' else readers == BUCKETS), result
        if mode == 'on' and case.startswith('compact_'):
            assert readers == 1, result
        if mode == 'on' and case.startswith('expanded_'):
            assert readers > 1, result
        stages.append([source, result])

    # Only the last request is traced. Check each physical block, not just the bucket union.
    assert all(e['query_id'] == result['query_id'] for e in links + timing)
    assert all(e['producer_stage'] == source['stage_id'] and e['stage_id'] == result['stage_id'] for e in links)
    assert sorted((e['map_task'], e['bucket']) for e in links) == [
        (m, b) for m in range(MAPS) for b in range(BUCKETS)]
    reader_ns = {e['task_id']: e['task_ns'] for e in timing if e['stage_id'] == result['stage_id']}
    assert len(reader_ns) == readers
    buckets = {task: sorted({e['bucket'] for e in links if e['task_id'] == task}) for task in reader_ns}
    assert set(buckets) == {e['task_id'] for e in links}
    assert all(ids and ids == list(range(ids[0], ids[-1] + 1)) for ids in buckets.values()), buckets
    assert sorted(b for ids in buckets.values() for b in ids) == list(range(BUCKETS)), buckets
    io = Counter()
    for e in workers:
        if e['event'] == 'shuffle_input_io':
            io[e['input_path']] += e['read_bytes']
    read_bytes = Counter()
    for link in links:
        assert link['input_path'] in io, link
        read_bytes[link['task_id']] += io[link['input_path']]
    data = dict(case=case, sql=SQL, files=hashes, worker_resources=resources, warmup_ns=warmup,
                request_ns=samples, stages=stages, buckets=buckets, reader_ns=reader_ns, read_bytes=read_bytes)
    (root / 'coalescing.json').write_text(json.dumps(data, indent=2) + '\n')
