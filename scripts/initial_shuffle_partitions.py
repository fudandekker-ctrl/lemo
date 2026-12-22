"""Local PG experiment for initial Hash Exchange sizing. Invoked by the Catalog fixture."""
from collections import Counter
import hashlib
import json
from pathlib import Path
import re
import time
from urllib.parse import unquote, urlsplit

import pyarrow as pa
from plan_description import source_stages, task_counts
from test_resource_sampling import ResourceSampling
from shuffle_estimate_comparison import compare, summarize

SQL = 'SELECT key, count(*), sum(amount) FROM business.lake GROUP BY key'
COUNTS = (2, 4, 8, 16)
SCALED_ROWS = 1 << 20


def prepare_input(table, schema, shape):
    files = 16 if shape == 'small_files' else 4
    scaled = shape in ('low_cardinality', 'high_cardinality')
    rows = SCALED_ROWS if scaled else 65536
    per_file = rows // files
    frequencies = Counter()
    totals = Counter()
    for start in range(0, rows, per_file):
        ids = range(start, start + per_file)
        if scaled:
            # Exactly 257 keys occur once per file. The rest either repeat
            # many times or occur once globally. Keep amounts identical.
            keys = list(range(257))
            if shape == 'low_cardinality':
                keys.extend(257 + i % 257 for i in ids[257:])
            else:
                keys.extend(257 + i for i in ids[257:])
            amounts = range(start + 1, start + per_file + 1)
        else:
            keys = [0 if shape == 'skew' and i % 10 else i % 257 for i in ids]
            if shape == 'sparse':
                keys = [k * 10000 for k in keys]
            elif shape == 'single_key':
                keys = [42] * per_file
            frequencies.update(keys)
            amounts = [k + 1 for k in keys]
            if shape == 'noisy':
                # Preserve every key and its frequency. The 48-bit values keep sums in int64.
                amounts = [int.from_bytes(hashlib.sha256(str(i).encode()).digest()[:6], 'big') for i in ids]
            for key, amount in zip(keys, amounts):
                totals[key] += amount
        table.append(pa.Table.from_arrays([
            pa.array(amounts, pa.int64()), pa.array(keys, pa.int32()),
            pa.array(['row'] * len(ids))], schema=schema))
    hashes = sorted(hashlib.sha256(Path(unquote(urlsplit(task.file.file_path).path)).read_bytes()).hexdigest()
                    for task in table.scan().plan_files())
    assert len(hashes) == files
    if scaled:
        expected = [(k, 4, 4 * (k + 1) + 6 * per_file) for k in range(257)]
    else:
        expected = sorted((k, n, totals[k]) for k, n in frequencies.items())
        if shape == 'count_only':
            expected = [(k, n) for k, n, _ in expected]
    return rows, hashes, expected


class WorkerSampling(ResourceSampling):
    """Observe only the two fixture Workers during the untimed trace."""
    def __init__(self, root, pids, count):
        super().__init__(root / f'workers-{count}.jsonl')
        self.spill = {}
        for pid, name in zip(pids, ('worker', 'worker-2')):
            directory, = (root / name).glob('session-*/spill')
            self.spill[pid] = directory
        assert len(self.spill) == 2

    def snapshot(self):
        workers = [r for r in super().snapshot() if r['pid'] in self.spill]
        for worker in workers:
            size = 0
            for path in self.spill[worker['pid']].rglob('*'):
                try:
                    if path.is_file():
                        size += path.stat().st_size
                except FileNotFoundError:
                    continue  # DuckDB released the file during the sample.
            worker['spill_bytes'] = size
        return workers

    def summary(self):
        samples = [json.loads(line)['processes'] for line in self.path.read_text().splitlines()]
        pairs = [pair for pair in samples if len(pair) == 2]
        return dict(samples=len(pairs), errors=self.errors,
                    **{field: max((sum(p[field] for p in pair) for pair in pairs), default=None)
                       for field in ('rss_bytes', 'spill_bytes')})


def measure(root, query, records, case, dataset, worker_pids):
    rows, hashes, expected = dataset
    files = len(hashes)
    scaled = rows == SCALED_ROWS
    single = case.startswith('single_key_')
    count_only = case.startswith('count_only_')
    sql = SQL + (' HAVING count(*) = 4' if scaled else '')
    if count_only:
        sql = 'SELECT key, count(*) FROM business.lake GROUP BY key'
    result = {'case': case, 'rows': rows, 'files': files, 'file_sha256': hashes, 'sql': sql,
              'samples': [], 'diagnostics': []}
    result['worker_resources'] = [(root / worker / 'resources.state').read_text().strip()
                                  for worker in ('worker', 'worker-2')]
    assert len(set(result['worker_resources'])) == 1, result['worker_resources']
    path = root / 'initial-shuffle.json'

    def run(count):
        query(f'SET lemo.query_partitions={count}')
        start = time.monotonic_ns()
        rows = query(sql)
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
    diagnostic_ns = {}
    resources = {}
    for count in COUNTS:
        query(f'SET lemo.query_partitions={count}')
        plan = '\n'.join(row[0] for row in query('EXPLAIN (ANALYZE FALSE) ' + sql))
        (root / f'plan-{count}.txt').write_text(plan)
        counts = task_counts(plan)
        assert [counts[s] for s in source_stages(plan)] == [files], plan
        assert re.findall(r'^exchange \d+ output_port \d+ kind 0 buckets (\d+) ', plan, re.M) == [str(count)], plan
        if scaled:
            sampler = WorkerSampling(root, worker_pids, count)
            sampler.start()
            try:
                diagnostic_ns[count] = run(count)
            finally:
                sampler.finish()
            resources[count] = sampler.summary()
        else:
            diagnostic_ns[count] = run(count)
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

    # The Catalog fixture has unpartitioned, single-row-group files. The
    # key is Iceberg field 3 (not its physical ordinal). No file stores NDV.
    key_stats = [e for e in master if e['event'] == 'source_range_decision'
                 and e['column_id'] == 3 and e['column'] == 'key']
    assert key_stats, case
    for event in key_stats:
        assert event['fixed_files'] == event['files_with_exact_range'] == files, event
        assert event['files_with_null_count'] == files, event
        assert event['files_with_distinct_count'] == (files if single else 0), event
        assert not event['usable'] and event['reason'] == 'missing-column-statistics', event

    # File extrema bound the domain but do not prove that every value occurs.
    upper = rows if case.startswith(('high_cardinality_', 'sparse_')) else files * (514 if scaled else 257)
    if single:
        upper = files
    estimates = [e for e in master if e['event'] == 'partial_group_rows']
    assert len(estimates) == 2 * len(COUNTS), estimates  # EXPLAIN and execution
    for event in estimates:
        assert event['column_id'] == 3 and event['scan_tasks'] == files, event
        assert event['upper_rows'] == upper and 'estimated_rows' not in event, event
        if single:
            assert event['reason'] == 'exact' and event['exact_rows'] == files, event
        else:
            assert event['reason'] == 'bound' and 'exact_rows' not in event, event
    result['partial_upper_rows'] = upper

    layouts = [e for e in master if e['event'] == 'partial_shuffle_bytes']
    assert Counter(e['buckets'] for e in layouts) == Counter({n: 2 for n in COUNTS}), layouts
    assert Counter(e['trace_parent'] for e in layouts) == Counter(e['trace_parent'] for e in estimates)
    state_width = 8 if count_only else 24
    details = [e for e in master if e['event'] == 'partial_task_estimate']
    assert len(details) == files * len(layouts), (case, len(details))
    # One equal-sized file per task. The generator fixes the group count
    # independently of footer ranges and the observed stage totals.
    groups_per_task = (rows // files if case.startswith('high_cardinality_') else
                       514 if scaled else 1 if single else 257)
    for event in layouts:
        tasks = [t for t in details if t['trace_parent'] == event['trace_parent']
                 and t['shuffle_id'] == event['shuffle_id']]
        assert event['task_details'] == len(tasks) == files, tasks
        assert sorted(t['scan_partition'] for t in tasks) == list(range(files)), tasks
        assert event['state_plain_bytes_at_row_cap'] == upper * state_width, event
        assert ('state_plain_bytes_at_point' in event) == single, event
        if single:
            assert event['state_plain_bytes_at_point'] == files * state_width, event
        for task in tasks:
            assert task['upper_rows'] == upper // files >= groups_per_task, task
            assert task['state_plain_bytes_at_row_cap'] == upper // files * state_width, task
            assert 'estimated_rows' not in task, task
            if single:
                assert task['exact_rows'] == groups_per_task, task
                assert task['state_plain_bytes_at_point'] == state_width, task
            else:
                assert task['reason'] == 'bound' and 'exact_rows' not in task, task
                assert 'state_plain_bytes_at_point' not in task, task
        assert event['key_plain_width'] == 4 and event['state_plain_width'] == state_width, event
        assert event['plain_bytes_at_row_cap'] == upper * (4 + state_width), event
        assert event['nonempty_blocks_upper'] == (files if single else files * event['buckets']), event
        if single:
            assert event['plain_bytes_at_point'] == files * (4 + state_width), event
        else:
            assert 'plain_bytes_at_point' not in event, event

    result['partial_task_check'] = dict(groups_per_task=groups_per_task, row_cap=upper // files,
                                        state_plain_bytes_at_row_cap=upper // files * state_width,
                                        state_plain_bytes_at_observed_rows=groups_per_task * state_width)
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
        assert source['round_output_rows'] <= upper, source
        assert source['round_output_rows'] == files * groups_per_task, source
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
        assert all(b['producer_stage'] == source['stage_id'] for b in blocks), qid
        comparison = compare(request, source['stage_id'], master, count_only)
        sample['comparison'] = comparison
        if comparison['reason'] == 'matched':
            sample['write_scenario'] = comparison.pop('write_scenario')
            assert comparison['buckets'] == count and comparison['output_port'] == 0, comparison
            # Only this fixture excludes repairs. Round totals are an independent cross-check.
            assert comparison['rows'] == sample['partial_rows'] and comparison['row_slack'] >= 0, comparison
            assert comparison['stored_bytes'] == sample['shuffle_bytes'], comparison
            assert len(blocks) == sample['write_scenario']['nonempty_blocks_upper'], blocks
            assert ('scenario_error' in comparison) == (not count_only), comparison
            assert ('row_error' in comparison) == single, comparison
            assert comparison['estimate_ns'] >= 0, comparison
        if single:
            assert source['round_output_rows'] == files, blocks
            assert {b['map_task'] for b in blocks} == set(range(files)), blocks
            assert len({b['bucket'] for b in blocks}) == 1, blocks
        else:
            assert {b['bucket'] for b in blocks} == set(range(count)), (case, count, blocks)
        read_bytes = Counter()
        for block in blocks:
            read_bytes[block['task_id']] += io[block['input_path']]
        assert len(read_bytes) == (1 if single else readers), read_bytes
        sample.update(diagnostic_request_ns=diagnostic_ns[count],
                      max_task_ns=max(t['task_ns'] for t in tasks),
                      linked_buckets=len({b['bucket'] for b in blocks}), read_bytes_by_task=dict(read_bytes))
        if scaled:
            assert sorted((b['map_task'], b['bucket']) for b in blocks) == [
                (m, bucket) for m in range(files) for bucket in range(count)], qid
            assert len({(b['bucket'], b['task_id']) for b in blocks}) == count, qid
            reader_ns = {e['task_id']: e['task_ns'] for e in tasks if e['stage_id'] == final['stage_id']}
            assert reader_ns.keys() == read_bytes.keys(), (reader_ns, read_bytes)
            sample.update(reader_ns_by_task=reader_ns, sampled_worker_peaks=resources[count])
        result['diagnostics'].append(sample)
    summary = summarize([s['comparison'] for s in result['diagnostics']])
    result['estimate_summary'] = summary
    path.write_text(json.dumps(result, indent=2) + '\n')
    assert summary['matched'] == len(COUNTS), summary
    assert len([e for e in master if e['event'] == 'selected_hash_exchange']) == len(COUNTS), case
