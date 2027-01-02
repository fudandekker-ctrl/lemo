"""Exercise default Master routing with real frontend, Catalog and Worker processes."""
from contextlib import contextmanager, ExitStack
import json
import os
from pathlib import Path
import subprocess
import tempfile
import time
from unittest.mock import patch

import pytest

from e2e_duckdb_frontend import execute, frontend_pool
from hdfs_fixture import install_warehouse
from plan_description import producer_stages, source_stages, task_counts
from spark_sql_cluster_fixture import close_cluster, start, start_cluster, start_metastore, wait_for


SQL = 'SELECT user_id, amount AS a, amount AS b FROM slice_source WHERE amount IS NOT NULL'
ROWS = sorted(['1\t4\t4', '1\t6\t6', '2\t10\t10', '4\t12\t12', '4\t-1\t-1', '\\N\t7\t7', '0\t50\t50'])


@contextmanager
def cluster(e2e_command, *, planner=None, pack_files=True, authenticated=False, join_strategy=None,
            optimizer_rule=None):
    python, executable, metadata, extensions = e2e_command
    binary = Path(executable).resolve()
    with tempfile.TemporaryDirectory(prefix='duckdb-fragments-') as directory, ExitStack() as stack:
        root = Path(directory)
        # Unkeyed controls must stay unkeyed even in a configured shell.
        stack.enter_context(patch.dict(os.environ))
        os.environ.pop('LEMO_DUCKDB_PLAN_KEY_FILE', None)
        install_warehouse(stack, root)
        children = []
        stack.callback(close_cluster, root, children)
        catalog = start_metastore(metadata, root, children)
        sources = ('--master-internal-table', 'showdb.slice_source=local.default.slice_source_part0')
        if planner:
            # The existing Metadata fixture owns prepare, commit and ack.
            # Its protobuf and Iceberg dependencies live in the runner's data Python.
            subprocess.run([python, '-c', '''
import sys
from grpc_transport import channel
from test_iceberg_partition_overwrite_hdfs import create_partitioned_table
with channel(sys.argv[1]) as peer:
    create_partitioned_table(peer, dict(catalog='local', ns='default', name='slice_source'),
        columns=[dict(id=i, name=name, type={}, nullable=True)
                 for i, name in enumerate(('user_id', 'amount'), 1)])
''', catalog], cwd=Path(__file__).resolve().parent, check=True, timeout=30)
            sources = ('--query-iceberg-scan-planner', planner, '--master-extension-directory', extensions)
        if planner or authenticated:
            key = stack.enter_context(tempfile.NamedTemporaryFile(dir=root))
            key.write(os.urandom(32))
            key.flush()
            os.environ['LEMO_DUCKDB_PLAN_KEY_FILE'] = key.name
        if join_strategy:
            sources += ('--query-join-strategy', join_strategy, '--query-hash-partition-reuse-enabled', 'on')
        if optimizer_rule:
            sources += ('--query-optimizer-rule', optimizer_rule)
        if not pack_files:
            sources += ('--query-source-small-file-packing-enabled', 'off')
        with patch.dict(os.environ, LEMO_QUERY_TRACE_ENABLED='1'):
            settings = start_cluster(binary, root, children, sources, catalog=catalog, existing_source=bool(planner))
        if planner:
            # Use a BIGINT literal that the Binder need not widen from INTEGER.
            seed = 'INSERT INTO slice_source SELECT CAST(2147483648 AS BIGINT), CAST(91 AS BIGINT)'
            subprocess.run([binary, 'frontend', 'spark-sql', '-e', seed],
                           env=dict(settings, LEMO_SPARK_SQL_WRITE_TARGETS='slice_source'),
                           check=True, timeout=30)
        yield (binary, root, settings['LEMO_SPARK_SQL_MASTER'], python), children


def history(root):
    path = root / 'master/logs/query-history.log'
    return [json.loads(line) for line in path.read_text().split('\n')[:-1] if line.startswith('{')]


def check_join_graph(result, scans, shape, partitions):
    text = '\n'.join(result)
    tasks = task_counts(text)
    if shape == 'local':
        assert list(tasks.values()) == [1] and all(s['scan_partitions'] == 1 for s in scans), result
        return
    writers = source_stages(text)
    assert len(writers) == 2, text
    assert sorted(tasks[w] for w in writers) == sorted(s['scan_partitions'] for s in scans), text
    downstream = set(tasks) - writers
    joined, = [stage for stage in downstream if producer_stages(text, stage) == writers]
    assert tasks[joined] == partitions, text
    if shape == 'fused':
        assert downstream == {joined}, text
    else:
        assert shape == 'regroup', shape
        final, = downstream - {joined}
        assert tasks[final] == partitions and producer_stages(text, final) == {joined}, text


def submit_once(instance, peers, sql, route, sealed_empty, inspect_scan, group_partitions, join, shared_groups,
                early_decline):
    binary, root, _, _ = instance
    # This fixture owns the Master and submits one request at a time. Exclude
    # seed writes, prior reads and the previous process after a restart.
    log = max(root.glob('coordinator-*.log'), key=lambda path: int(path.stem.split('-')[-1]))
    offset = log.stat().st_size
    with patch.dict(os.environ, LEMO_QUERY_TRACE_ENABLED='1'):
        result = execute(binary, peers, sql)
    # Wait for an event emitted after planning even when no standard
    # preparation was expected. The process log is asynchronous.
    deadline = time.monotonic() + 5
    while True:
        with log.open('rb') as trace:
            trace.seek(offset)
            records = [json.loads(line) for line in trace if line.startswith(b'{') and line.endswith(b'\n')]
        if sql.startswith('EXPLAIN '):
            if any(e.get('side') == 'SERVER' and e.get('method', '').endswith('/ExplainPlan') for e in records):
                break
        elif any(e.get('phase') == 'query.compile' for e in records):
            break
        assert time.monotonic() < deadline, (sql, log.name, [(e.get('event'), e.get('phase')) for e in records][-12:])
        time.sleep(.05)
    for event in ('cbo_policy', 'limit_candidates', 'physical_policy'):
        assert sum(e.get('event') == event for e in records) == 1, (sql, event)
    # A skipped SQLConf alone cannot show that we avoided building the
    # standard planning environment. This Master creates per-query roots.
    # Both EXPLAIN and execution have positive controls on the standard path.
    timings = [e for e in records if e.get('event') == 'startup_timing']
    # Exactly one ordinary request check, including on a late decline.
    # An authenticated LP never passes through NativeQuery.
    entry = [e['phase'] for e in timings if e.get('phase') in ('query.check_native_read', 'query.compile_projection')]
    assert len(entry) == 1, (sql, route, entry)
    attempts = sum(e.get('phase') == 'fragment.compile_read' for e in timings)
    contracts = sum(e.get('phase') == 'fragment.capture_contract' for e in timings)
    assert contracts == attempts, (sql, entry, contracts, attempts)
    if early_decline:
        assert entry == ['query.check_native_read'] and attempts == 0, (sql, entry, attempts)
    elif route == 'fragment':
        assert attempts == int(entry == ['query.check_native_read']), (sql, entry, attempts)
    for phase in ('query.prepare_native_read', 'spark_read.request_capture',
                  'spark_read.owner_setup', 'spark_read.roots_setup'):
        observed = [e for e in timings if e.get('phase') == phase]
        assert len(observed) == (0 if route == 'fragment' else 1), (sql, route, phase, observed)
    # A recipe miss must build once, and a hit must not build a discarded LP.
    built = sum(e.get('phase') == 'spark_read.build_logical' for e in timings)
    reused = sum(e.get('event') == 'bound_result_reused' for e in records)
    assert built + reused == int(route == 'standard'), (sql, route, built, reused)
    if route == 'standard':
        assert not any(e.get('phase') == 'query.compile_projection' for e in records), sql
    if route == 'fragment':
        scans = [e for e in records if e.get('event') == 'source_partitions']
        if sealed_empty:
            assert not scans, (sql, scans)
            if join:
                assert sum(e.get('phase') == 'query.compile_projection' for e in records) == 1, sql
                if sql.startswith('EXPLAIN '):
                    assert 'input duckdb_projection' in result, result
            if sql.startswith('EXPLAIN '):
                assert list(task_counts('\n'.join(result)).values()) == [0], result
            return result
        if join:
            assert len(scans) == 2, (sql, scans)
            for scan in scans:
                assert scan['query_partitions'] == group_partitions and scan['scan_partitions'] > 0, scan
                assert scan['query_source_small_file_packing_enabled'] == 'on', scan
            assert sum(e.get('phase') == 'query.compile_projection' for e in records) == 1, sql
            if sql.startswith('EXPLAIN '):
                assert 'input duckdb_projection' in result, result
                check_join_graph(result, scans, join, group_partitions)
            return result
        assert len(scans) == 1, (sql, scans)
        scan, = scans
        if inspect_scan:
            inspect_scan(sql, result, records, scan)
        assert scan['query_source_row_group_splitting_enabled'] == 'on', scan
        if group_partitions is None:
            assert scan['query_source_small_file_packing_enabled'] == 'on', scan
        assert scan['query_source_partition_bytes'] == 128 << 20, scan
        assert scan['query_source_file_open_cost_bytes'] == 4 << 20, scan
        assert scan['single_source_partition'] == 'off' and scan['query_partitions'] > 0, scan
        assert 0 < scan['fixed_ranges'] <= scan['before_packing'], scan
        assert 0 < scan['scan_partitions'] <= scan['before_packing'], scan
        if group_partitions is not None:
            assert scan['query_partitions'] == group_partitions, scan
            assert scan['fixed_ranges'] > 1, scan
            assert (scan['scan_partitions'] == 1) == (group_partitions == 1), scan
        if sql.startswith('EXPLAIN '):
            text = '\n'.join(result)
            tasks = task_counts(text)
            if group_partitions is not None and scan['scan_partitions'] > 1:
                writer, = source_stages(text)
                assert tasks[writer] == scan['scan_partitions'], (tasks, scan)
                downstream = set(tasks) - {writer}
                assert all(tasks[s] == group_partitions for s in downstream), (tasks, scan)
                readers = {s for s in downstream if producer_stages(text, s) == {writer}}
                if shared_groups:
                    assert len(readers) == 2, text
                    final, = downstream - readers
                    assert producer_stages(text, final) == readers, text
                else:
                    assert len(readers) == 1 and downstream == readers, text
            else:
                assert list(tasks.values()) == [scan['scan_partitions']], scan
    return result


def run_read(instance, sql, route, *, sealed_empty=False, inspect_scan=None, group_partitions=None, join=None,
             shared_groups=False, early_decline=False):
    binary, root, _, _ = instance
    journals = root / 'warehouse/data/result-journals'
    assert journals.is_dir(), journals
    before = set(journals.glob('master-*/q-*.pb'))
    workers = set(journals.glob('worker-*/a-*.pb'))
    installed = len([e for e in history(root) if 'read_path' in e])
    if join == 'local':
        group_partitions = 1
    with frontend_pool(instance, partitions=group_partitions) as peers:
        explanation = submit_once(instance, peers, 'EXPLAIN ' + sql, route, sealed_empty, inspect_scan,
                                  group_partitions, join, shared_groups, early_decline)
        assert 'planning_path native' in explanation, explanation
        assert ('read_path fragment' in explanation) == (route == 'fragment'), explanation
        assert set(journals.glob('master-*/q-*.pb')) == before
        assert set(journals.glob('worker-*/a-*.pb')) == workers
        rows = submit_once(instance, peers, sql, route, sealed_empty, inspect_scan, group_partitions,
                           join, shared_groups, early_decline)

    record, = set(journals.glob('master-*/q-*.pb')) - before
    request = record.stem[2:]
    assert record.stat().st_size > 0
    archived = set(journals.glob('worker-*/a-*.pb')) - workers
    if sealed_empty:
        assert not archived
    else:
        assert archived

    def events_after_close():
        events = [event for event in history(root) if event.get('request_id') == request]
        if any(e.get('event') == 'result_consumer_detached' for e in events):
            return events

    events = wait_for(events_after_close)
    assert len([e for e in history(root) if 'read_path' in e]) == installed + 1
    selected, = [event for event in events if 'read_path' in event]
    assert selected['read_path'] == route and selected['query_id'], selected
    cursor = [e['event'] for e in events if e.get('event') in (
        'result_cursor_opened', 'result_cursor_closed', 'result_consumer_detached')]
    assert cursor == ['result_cursor_opened', 'result_cursor_closed', 'result_consumer_detached']
    return request, rows


@pytest.fixture
def master(e2e_command):
    with cluster(e2e_command) as (instance, _):
        yield instance


@pytest.mark.parametrize('planner', ['master', 'metadata'])
def test_authenticated_projection_prunes_identity_files_before_splitting(e2e_command, planner):
    with cluster(e2e_command, planner=planner) as (instance, _):
        # Each selected identity has exactly one input row. Other identities
        # include duplicates, so the full scan need not have one file per key.
        sql = 'SELECT amount AS a, amount AS b FROM slice_source'
        selected = 2 if planner == 'master' else 1
        counts = []

        def inspect_scan(statement, result, records, scan):
            filtered = ' WHERE ' in statement
            assert sum(e.get('phase') == 'query.compile_projection' for e in records) == 1, statement
            if statement.startswith('EXPLAIN '):
                assert 'input duckdb_projection' in result, result
            acquisition, = [e for e in records if e.get('event') == 'read_acquisition_shadow']
            assert acquisition['snapshot_only'] == int(planner == 'master'), acquisition
            assert acquisition['has_predicate'] == int(filtered and planner == 'metadata'), acquisition
            if planner == 'master':
                pruning, = [e for e in records if e.get('event') == 'iceberg_partition_pruning']
                assert pruning['applied'] == int(filtered), pruning
                assert pruning['files_selected'] == scan['fixed_ranges'], (pruning, scan)
            counts.append(scan['fixed_ranges'])

        _, full = run_read(instance, sql, 'fragment', inspect_scan=inspect_scan)
        assert len(full) == 11
        predicate = '2147483648 = user_id'
        expected = ['91\t91']
        if planner == 'master':
            predicate += ' OR user_id IS NULL'
            expected.append('7\t7')
        _, rows = run_read(instance, sql + ' WHERE ' + predicate, 'fragment', inspect_scan=inspect_scan)
        assert sorted(rows) == sorted(expected)
        assert len(counts) == 4 and counts[0] == counts[1] > selected, counts
        assert counts[2:] == [selected, selected], counts

        grouped = ('SELECT amount, COUNT(*) AS n FROM slice_source WHERE ' + predicate + ' GROUP BY amount')
        # Two selected identities need a Hash reader. A single selected
        # identity is complete locally and has no Exchange.
        _, groups = run_read(instance, grouped, 'fragment', inspect_scan=inspect_scan,
                             group_partitions=2 if planner == 'master' else None)
        assert sorted(groups) == sorted([row.split('\t')[0] + '\t1' for row in expected]), groups
        assert counts[4:] == [selected, selected], counts

        # The Binder inserts INTEGER -> BIGINT here. Both acquisition
        # modes must use the converted value before splitting.
        _, zero = run_read(instance, sql + ' WHERE 0 = user_id', 'fragment', inspect_scan=inspect_scan)
        assert zero == ['50\t50'], zero
        assert counts[6:] == [1, 1], counts


@pytest.mark.parametrize('partitions,pack_files', [
    pytest.param(1, True, id='packed-local'),
    pytest.param(3, False, id='unpacked-hash'),
])
def test_authenticated_group_combines_null_keys(e2e_command, partitions, pack_files):
    # The table is partitioned by user_id. The NULL amount group spans
    # identities 2 and 3, while amount 7 has only a NULL SUM argument.
    sql = ('SELECT COUNT(*) AS n, SUM(user_id) AS total, amount AS g, SUM(user_id) AS again '
           'FROM slice_source GROUP BY amount')
    expected = ['3\t8\t\\N\t8', '1\t\\N\t7\t\\N', '1\t1\t4\t1', '1\t1\t6\t1',
                '1\t2\t10\t2', '1\t4\t12\t4', '1\t4\t-1\t4', '1\t0\t50\t0',
                '1\t2147483648\t91\t2147483648']

    def inspect_group(statement, result, records, scan):
        assert scan['query_source_small_file_packing_enabled'] == ('on' if pack_files else 'off'), scan
        if pack_files:
            assert scan['before_packing'] > scan['scan_partitions'], scan
        else:
            # Separate Iceberg identities cannot share a scan task here.
            assert scan['before_packing'] == scan['scan_partitions'], scan
        assert sum(e.get('phase') == 'query.compile_projection' for e in records) == 1, statement
        if statement.startswith('EXPLAIN '):
            assert 'input duckdb_projection' in result, result
        acquisition, = [e for e in records if e.get('event') == 'read_acquisition_shadow']
        assert not acquisition['has_predicate'] and not acquisition['snapshot_only'], acquisition

    with cluster(e2e_command, planner='metadata', pack_files=pack_files) as (instance, _):
        _, rows = run_read(instance, sql, 'fragment', inspect_scan=inspect_group, group_partitions=partitions)
        assert sorted(rows) == sorted(expected), (partitions, rows)


def check_unpacked_projection(statement, result, records, scan):
    assert scan['query_source_small_file_packing_enabled'] == 'off', scan
    assert sum(e.get('phase') == 'query.compile_projection' for e in records) == 1, statement
    if statement.startswith('EXPLAIN '):
        assert 'input duckdb_projection' in result, result


@pytest.mark.parametrize('policy,route', [
    pytest.param(dict(join_strategy='shuffle'), 'fragment', id='one-writer-two-readers'),
    pytest.param(dict(join_strategy='broadcast-right'), 'standard', id='decline-forced-broadcast'),
    pytest.param(dict(optimizer_rule='join-order=off'), 'standard', id='decline-disabled-join-order'),
])
def test_shared_join_grant_preserves_single_table_admission(e2e_command, policy, route):
    sql = ('WITH q(x,y) AS (SELECT amount,user_id FROM slice_source) '
           'SELECT b.x AS r, a.y AS k, a.x AS l FROM q a JOIN q b ON b.y=a.y')
    # Each duplicate contributes on both sides. The NULL user never matches.
    groups = {0: ['50'], 1: ['4', '6'], 2: ['10', '\\N'], 3: ['\\N', '\\N'],
              4: ['12', '-1'], 2147483648: ['91']}
    expected = [f'{r}\t{k}\t{l}' for k, values in groups.items() for r in values for l in values]
    with cluster(e2e_command, planner='metadata', pack_files=False, **policy) as (instance, _):
        _, rows = run_read(instance, sql, route, group_partitions=3, inspect_scan=check_unpacked_projection)
        assert sorted(rows) == sorted(expected), rows
        # The same single-source policy must still grant grouped reads.
        _, counts = run_read(instance, 'SELECT user_id, COUNT(*) FROM slice_source GROUP BY user_id',
                             'fragment', group_partitions=3, inspect_scan=check_unpacked_projection)
        assert sorted(counts) == sorted([f'{k}\t{len(v)}' for k, v in groups.items()] + ['\\N\t1']), counts


def test_authenticated_shared_groups_use_one_scan_and_keep_union_duplicates(e2e_command):
    sql = ('WITH q(x,y) AS (SELECT amount,user_id FROM slice_source) '
           'SELECT a.x AS g, COUNT(a.y) AS n FROM q a GROUP BY a.x '
           'UNION ALL SELECT b.x, COUNT(*) FROM q b GROUP BY b.x')
    # Only amount 7 has a NULL user_id. Both readers must emit the same
    # NULL-amount group, even though it spans more than one source file.
    expected = [f'{amount}\t1' for amount in (4, 6, 10, 12, -1, 50, 91)] + ['\\N\t3']
    with cluster(e2e_command, planner='metadata', pack_files=False) as (instance, _):
        _, rows = run_read(instance, sql, 'fragment', group_partitions=3, shared_groups=True,
                           inspect_scan=check_unpacked_projection)
        assert sorted(rows) == sorted(expected * 2 + ['7\t0', '7\t1']), rows


def test_authenticated_group_key_only_combines_nulls_across_files(e2e_command):
    # The NULL amounts for users 2 and 3 belong to different source files.
    with cluster(e2e_command, planner='metadata', pack_files=False) as (instance, _):
        sql = 'SELECT amount AS g FROM slice_source WHERE user_id >= 1 AND user_id <= 4 GROUP BY amount'
        _, rows = run_read(instance, sql, 'fragment', group_partitions=3, inspect_scan=check_unpacked_projection)
        assert sorted(rows) == sorted(['4', '6', '10', '12', '-1', '\\N']), rows


def test_authenticated_group_counts_only_present_values(e2e_command):
    # Use the partitioned fixture to guarantee several distinct input files.
    with cluster(e2e_command, planner='metadata', pack_files=False) as (instance, _):
        sql = ('SELECT user_id, COUNT(*) AS n, COUNT(amount) AS present, MIN(amount) AS lo, MAX(amount) AS hi '
               'FROM slice_source WHERE user_id >= 1 AND user_id <= 4 GROUP BY user_id')

        _, rows = run_read(instance, sql, 'fragment', group_partitions=3, inspect_scan=check_unpacked_projection)
        assert sorted(rows) == sorted(['1\t2\t2\t4\t6', '2\t2\t1\t10\t10',
                                       '3\t2\t0\t\\N\t\\N', '4\t2\t2\t-1\t12']), rows


def test_default_repeated_projection_uses_fragments(master):
    first, rows = run_read(master, SQL, 'fragment')
    assert sorted(rows) == ROWS
    second, rows = run_read(master, SQL, 'fragment')
    assert second != first
    assert sorted(rows) == ROWS


def test_projection_shape_controls_explain_and_delivery(master):
    # Both requests reach the same pinned source. Only the second projection
    # needs arithmetic, so it skips the fragment connection entirely.
    source = ' FROM slice_source WHERE (user_id < amount OR user_id IS NULL) AND amount IS NOT NULL'
    _, direct = run_read(master, 'SELECT amount AS a, user_id AS k, amount AS b' + source, 'fragment')
    assert sorted(direct) == sorted(['4\t1\t4', '6\t1\t6', '10\t2\t10', '12\t4\t12', '7\t\\N\t7', '50\t0\t50'])
    _, computed = run_read(master, 'SELECT amount AS a, user_id AS k, amount + amount AS b' + source,
                           'standard', early_decline=True)
    assert sorted(computed) == sorted(['4\t1\t8', '6\t1\t12', '10\t2\t20', '12\t4\t24', '7\t\\N\t14', '50\t0\t100'])


def test_ordered_limit_keeps_standard_read(master):
    _, rows = run_read(master, SQL + ' ORDER BY user_id NULLS LAST, amount LIMIT 2', 'standard')
    assert rows == ['0\t50\t50', '1\t4\t4']


def test_group_without_projection_key_keeps_standard_read(master):
    _, rows = run_read(master, 'SELECT user_id, count(*) FROM slice_source GROUP BY user_id', 'standard')
    assert sorted(rows) == sorted(['1\t2', '2\t2', '3\t2', '4\t2', '\\N\t1', '0\t1'])


def test_authenticated_join_preserves_input_order_and_multiplicity(e2e_command):
    # The second table has one row per matching key. NULL keys on both
    # sides must not match, and swapped inputs have different amounts.
    sql = ('SELECT b.amount, a.user_id, a.amount FROM slice_source a '
           'JOIN "showdb.slice_source" b ON b.user_id = a.user_id')
    with cluster(e2e_command, authenticated=True) as (instance, _):
        _, rows = run_read(instance, sql, 'fragment', join='local')
        expected = ['4\t1\t4', '4\t1\t6', '10\t2\t10', '10\t2\t\\N',
                    '\\N\t3\t\\N', '\\N\t3\t\\N', '12\t4\t12', '12\t4\t-1']
        assert sorted(rows) == sorted(expected), rows


@pytest.mark.parametrize('field,shape,groups', [
    pytest.param('user_id', 'fused', ['1', '2', '3', '4'], id='reuse-right-join-key'),
    pytest.param('amount', 'regroup', ['4', '10', '\\N', '12'], id='repartition-right-amount'),
])
def test_authenticated_join_group_uses_post_join_rows(e2e_command, field, shape, groups):
    # Customer 3 has two matches, both with NULL amounts. Customer 4
    # contributes 12 and -1. A join on NULL would add an unwanted group.
    with cluster(e2e_command, authenticated=True, join_strategy='shuffle') as (instance, _):
        sql = (f'SELECT SUM(a.amount) AS total, b.{field} AS g, COUNT(*) AS n, SUM(a.amount) AS again '
               f'FROM slice_source a JOIN "showdb.slice_source" b ON b.user_id = a.user_id GROUP BY b.{field}')
        _, rows = run_read(instance, sql, 'fragment', join=shape, group_partitions=3)
        expected = [f'{total}\t{key}\t2\t{total}' for total, key in zip(['10', '10', '\\N', '11'], groups)]
        assert sorted(rows) == sorted(expected), (shape, rows)


@pytest.mark.parametrize('shape,select,group,expected', [
    pytest.param('fused', 'a.amount, b.amount', '',
                 ['4\t4', '6\t4', '10\t10', '12\t12', '-1\t12'], id='filter-both-sides'),
    pytest.param('regroup', 'b.amount, COUNT(*) AS n, SUM(a.amount) AS total', ' GROUP BY b.amount',
                 ['4\t2\t10', '10\t1\t10', '12\t2\t11'], id='regroup-surviving-pairs'),
])
def test_authenticated_filtered_join(e2e_command, shape, select, group, expected):
    with cluster(e2e_command, authenticated=True, join_strategy='shuffle') as (instance, _):
        source = ' FROM slice_source a JOIN "showdb.slice_source" b ON b.user_id = a.user_id'
        predicate = ' WHERE a.amount IS NOT NULL AND b.amount IS NOT NULL'
        _, rows = run_read(instance, 'SELECT ' + select + source + predicate + group,
                           'fragment', join=shape, group_partitions=3)
        assert sorted(rows) == sorted(expected), rows


@pytest.mark.parametrize('select,group', [
    pytest.param('a.amount', '', id='inner-join'),
    pytest.param('b.amount', ' GROUP BY b.amount', id='group-key-only'),
    pytest.param('COUNT(*) AS n', ' GROUP BY b.amount', id='hidden-group-key'),
])
def test_authenticated_contradiction_seals_join_without_worker_attempts(e2e_command, select, group):
    with cluster(e2e_command, authenticated=True, join_strategy='shuffle') as (instance, _):
        source = ' FROM slice_source a JOIN "showdb.slice_source" b ON b.user_id = a.user_id WHERE 1 = 0'
        _, rows = run_read(instance, 'SELECT ' + select + source + group,
                           'fragment', sealed_empty=True, join='empty', group_partitions=3)
        assert not rows, rows


def test_join_without_projection_key_keeps_standard_read(master):
    _, rows = run_read(master, 'SELECT a.user_id, b.amount FROM slice_source a '
                      'JOIN "showdb.slice_source" b ON a.user_id = b.user_id', 'standard')
    assert sorted(rows) == sorted(['1\t4', '2\t10', '3\t\\N', '4\t12'] * 2)


def test_cte_keeps_standard_read(master):
    _, rows = run_read(master, 'WITH q AS (' + SQL + ') SELECT * FROM q', 'standard')
    assert sorted(rows) == ROWS


def test_widened_integer_literal_uses_fragment(master):
    _, rows = run_read(master, 'SELECT user_id FROM slice_source WHERE amount = 4', 'fragment')
    assert rows == ['1']


def test_cast_on_column_keeps_standard_read(master):
    _, rows = run_read(master, 'SELECT user_id FROM slice_source WHERE CAST(amount AS INTEGER) = 4',
                       'standard', early_decline=True)
    assert rows == ['1']


def test_filtered_fragment_retains_empty_file(master):
    # Each column contains NULLs, but never on the same input row.
    _, rows = run_read(master, 'SELECT user_id FROM slice_source '
                       'WHERE amount IS NULL AND user_id IS NULL', 'fragment')
    assert rows == []


def test_optimized_empty_seals_fragment_without_scanning(master):
    _, rows = run_read(master, 'SELECT user_id FROM slice_source WHERE 1 = 0', 'fragment', sealed_empty=True)
    assert rows == []


def test_fragment_reopens_after_restart_with_pruning_disabled(e2e_command):
    with cluster(e2e_command) as (instance, children):
        binary, root, master, python = instance
        request, rows = run_read(instance, SQL, 'fragment')
        assert sorted(rows) == ROWS

        empty_request, rows = run_read(instance, SQL + ' AND 1 = 0', 'fragment', sealed_empty=True)
        assert rows == []

        # Restart the same instances with their advertised addresses and storage.
        # Catalog stays up. The query must reopen without a second submission.
        _, coordinator, *workers = children
        assert len(workers) == 2
        addresses = [next(line.split()[0].split('=', 1)[1] for line in
                          (root / f'worker-{i}.log').read_text().splitlines() if line.startswith('worker='))
                     for i in range(2, 4)]
        for process in [*workers, coordinator]:
            process.terminate()
            assert process.wait(timeout=15) == 0
        args = list(coordinator.args[1:])
        args[1] = master
        # Disabling a required optimizer rule makes new requests ineligible.
        # Previously committed results must remain readable across this change.
        args.extend(['--query-optimizer-rule', 'unused-columns=off'])
        with patch.dict(os.environ, LEMO_QUERY_TRACE_ENABLED='1'):
            assert start(binary, root, children, 'coordinator', *args) == master
        for worker, address in zip(workers, addresses):
            args = list(worker.args[1:])
            args[2] = address
            assert start(binary, root, children, 'worker', *args) == address
        wait_for(lambda: subprocess.run([binary, 'cluster-members', master], capture_output=True,
                                        check=True, text=True, timeout=10).stdout.count(' alive ') == 2)
        output = root / 'reopened.parquet'
        subprocess.run([binary, 'cluster-result', master, request, output], check=True, timeout=30)
        restored = subprocess.run([python, '-c',
            'import json, sys, duckdb; print(json.dumps(duckdb.read_parquet(sys.argv[1]).fetchall()))',
            output], check=True, text=True, capture_output=True, timeout=20)
        assert sorted('\t'.join('\\N' if v is None else str(v) for v in row)
                      for row in json.loads(restored.stdout)) == ROWS
        empty_output = root / 'empty.parquet'
        subprocess.run([binary, 'cluster-result', master, empty_request, empty_output], check=True, timeout=30)
        subprocess.run([python, '-c',
            'import sys, duckdb; r=duckdb.read_parquet(sys.argv[1]); '
            'assert r.columns == ["user_id", "a", "b"] and [str(t) for t in r.types] == ["BIGINT"]*3; '
            'assert r.fetchall() == []', empty_output], check=True, timeout=20)
        _, rows = run_read(instance, SQL, 'standard')
        assert sorted(rows) == ROWS
