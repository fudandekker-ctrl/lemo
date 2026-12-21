"""Opt-in PG request timing inside the existing resident optimizer fixture."""
from collections import Counter, defaultdict
import hashlib
import json
import os
import sys
from pathlib import Path
import time


def worker_activity_enabled():
    return os.environ.get('LEMO_WORKER_TASK_ACTIVITY_ENABLED') in ('1', 'true', 'on')


_PARAMETER_SQL = {
    'param_scan': 'SELECT id FROM business.items WHERE amount <= $1',
    'param_group': 'SELECT m.id,SUM(i.amount) FROM business.money m '
                   'JOIN business.items i ON m.id=i.id JOIN business.money n ON n.id=i.id '
                   'WHERE i.amount <= $1 GROUP BY m.id ORDER BY m.id',
}


def _parameter_round(name, number):
    statement, variant = name.rsplit('_', 1)
    # items.amount = 10 * id. Each pair selects identical rows, while every
    # fresh threshold is distinct and the two hot values are warmed separately.
    count = 1 + number % 2
    threshold = 10 * count + (1 + number // 2 if variant == 'fresh' else 0)
    expected = ([[str(i)] for i in range(count + 1)] if statement == 'param_scan'
                else [[str(i), str(i * 10)] for i in range(1, count + 1)])
    return f'EXECUTE {statement}({threshold})', expected


def _matches(name, rows, expected):
    if name in ('scan', 'plain_join', 'param_scan_hot', 'param_scan_fresh'):
        return sorted(rows) == sorted(expected)
    return rows == expected


def measure(query, output, binary, sources, *, reference_query=None, reference_metadata=None):
    cases = (
        ('join', 'SELECT m.id,i.amount FROM business.money m JOIN business.items i ON m.id=i.id ORDER BY m.id',
         [['1', '10'], ['2', '20'], ['3', '30']]),
        ('aggregate_join', 'SELECT COUNT(*),SUM(i.amount) FROM business.money m JOIN business.items i ON m.id=i.id',
         [['3', '60']]),
        ('nested_order', 'SELECT id FROM (SELECT id FROM business.money ORDER BY id) s ORDER BY id',
         [['1'], ['2'], ['3']]),
    )
    selected = os.environ.get('LEMO_ARCHITECTURE_TIMING_CASES')
    mode = {'parameter_generic': 'force_generic_plan', 'parameter_custom': 'force_custom_plan'}.get(selected)
    if mode:
        if reference_query is not None:
            raise ValueError('Prepared PG timing cannot use the fixed-SQL DuckDB reference path')
        cases = tuple((statement + '_' + variant, sql, None)
                      for statement, sql in _PARAMETER_SQL.items() for variant in ('hot', 'fresh'))
    elif selected is not None:
        # Extended probes are opt-in so the default workload stays comparable.
        cases += (
            ('scan', 'SELECT id FROM business.money', [['1'], ['2'], ['3']]),
            ('filter', 'SELECT id FROM business.money WHERE id = 2', [['2']]),
            ('aggregate', 'SELECT COUNT(*),SUM(id) FROM business.money', [['3', '6']]),
            ('plain_join', 'SELECT m.id,i.amount FROM business.money m JOIN business.items i ON m.id=i.id',
             [['1', '10'], ['2', '20'], ['3', '30']]),
            ('multi_join', 'SELECT COUNT(*),SUM(i.amount) FROM business.money m '
             'JOIN business.items i ON m.id=i.id JOIN business.money n ON i.id=n.id', [['3', '60']]),
        )
        names = selected.split(',')
        available = {case[0]: case for case in cases}
        if not names or len(names) != len(set(names)) or any(name not in available for name in names):
            raise ValueError('Unknown, empty or repeated architecture timing case selection')
        cases = tuple(available[name] for name in names)
    traced = os.environ.get('LEMO_ARCHITECTURE_TIMING_TRACE') == '1'
    activity_only = not traced and worker_activity_enabled()
    if (traced or activity_only) and reference_query is not None:
        raise ValueError('DuckDB path comparison requires untraced SQL requests')
    report = {
        'version': 2,
        'session_trace': traced,
        'worker_activity_only': activity_only,
        'scope': 'Small fixed-source SQL through PG; request through full row consumption; excludes fixture startup, oracle, result checks and shutdown',
        'binary_sha256': hashlib.sha256(Path(binary).read_bytes()).hexdigest(),
        'sources': {name: hashlib.sha256(Path(path).read_bytes()).hexdigest() for name, path in sources.items()},
        'warmup_rounds': 2, 'measured_rounds': 9,
        'cases': [{'name': name, 'sql': sql, 'expected': expected} for name, sql, expected in cases],
        'samples': [],
    }
    if reference_query is not None:
        report['reference'] = reference_metadata
        report['reference_samples'] = []
    failed = False
    previous_trace = None
    restore_trace = False
    cleanup = []
    try:
        # The control and reference paths may inherit a traced PG session too.
        previous_trace = query('SHOW trace')[0][0]
        restore_trace = True
        query('SET trace = on' if traced else 'SET trace = off')
        if mode:
            report['plan_cache_mode'] = mode
            report['master_reuse_env'] = os.environ.get('LEMO_MASTER_READ_PLAN_REUSE_ENABLED')
            report['scope'] = ('PG EXECUTE through full result consumption, including server planning. '
                               'Excludes PREPARE, settings, counters, result checks and teardown.')
            previous_mode = query('SHOW plan_cache_mode')[0][0]
            query('SET plan_cache_mode = ' + mode)
            cleanup.append('SET plan_cache_mode = ' + previous_mode)
            for statement, template in _PARAMETER_SQL.items():
                query(f'PREPARE {statement}(bigint) AS {template}')
                cleanup.append('DEALLOCATE ' + statement)
        for round_index in range(11):
            # Rotate query order without changing work or dropping slow samples.
            for offset in range(len(cases)):
                if mode:
                    # Alternate shape order, then reverse hot/fresh within each
                    # shape on the next occurrence of the same row count.
                    index = (2 * (round_index % 2) + offset) % len(cases)
                    if (round_index // 2) % 2:
                        index ^= 1
                else:
                    index = (round_index + offset) % len(cases)
                name, sql, expected = cases[index]
                if mode:
                    sql, expected = _parameter_round(name, round_index)
                # Alternate path order as well as SQL order. Setup and result
                # normalization stay outside both request timers.
                if reference_query is not None and round_index % 2 == 0:
                    _reference_sample(reference_query, report, name, sql, expected, round_index)
                sample = {'case': name, 'round': round_index, 'warmup': round_index < 2, 'status': 'running'}
                if mode:
                    sample.update(sql=sql, expected=expected)
                report['samples'].append(sample)
                sample['begin_unix_ns'] = time.time_ns()
                sample['begin_monotonic_ns'] = time.monotonic_ns()
                begin = time.perf_counter_ns()
                try:
                    rows = query(sql)
                except Exception:
                    sample.update(status='query-failed', elapsed_ns=time.perf_counter_ns() - begin,
                                  end_monotonic_ns=time.monotonic_ns(), end_unix_ns=time.time_ns())
                    raise
                sample['elapsed_ns'] = time.perf_counter_ns() - begin
                sample['end_monotonic_ns'] = time.monotonic_ns()
                sample['end_unix_ns'] = time.time_ns()
                sample['rows'] = rows
                if not _matches(name, rows, expected):
                    sample['status'] = 'result-mismatch'
                    raise AssertionError((name, rows, expected))
                sample['status'] = 'passed'
                if traced or activity_only:
                    # Read only after full consumption, outside the request timer.
                    identity = query('SHOW lemo.session_last_query_id')
                    sample['request_id'] = identity[0][0] if identity and identity[0] else None
                if reference_query is not None and round_index % 2:
                    _reference_sample(reference_query, report, name, sql, expected, round_index)
        if mode:
            counters = query("SELECT name,generic_plans,custom_plans FROM pg_catalog.pg_prepared_statements "
                             "WHERE name IN ('param_scan','param_group') ORDER BY name")
            report['prepared_counts'] = counters
            counts = ['22', '0'] if mode == 'force_generic_plan' else ['0', '22']
            if counters != [[name, *counts] for name in sorted(_PARAMETER_SQL)]:
                raise AssertionError(('unexpected prepared plan use', counters))
    except BaseException:
        failed = True
        raise
    finally:
        restore_error = None
        for command in reversed(cleanup):
            try:
                query(command)
            except BaseException as error:
                report.setdefault('cleanup_errors', []).append(str(error))
                if restore_error is None:
                    restore_error = error
        if restore_trace:
            try:
                query('SET trace = ' + previous_trace)
            except BaseException as error:
                report['trace_restore_error'] = str(error)
                if restore_error is None:
                    restore_error = error
        try:
            Path(output).write_text(json.dumps(report, indent=2) + '\n')
        except BaseException as error:
            if not failed and restore_error is None:
                raise
            # Report I/O must not mask the original query or restore failure.
            try:
                print('Architecture timing report write failed: ' + str(error), file=sys.stderr)
            except BaseException:
                pass
        if not failed and restore_error is not None:
            raise restore_error
    print('Architecture SQL timing: ' + str(output), flush=True)


def _reference_sample(query, report, name, sql, expected, round_index):
    sample = {'case': name, 'round': round_index, 'warmup': round_index < 2, 'status': 'running'}
    report['reference_samples'].append(sample)
    sample['begin_unix_ns'] = time.time_ns()
    sample['begin_monotonic_ns'] = time.monotonic_ns()
    begin = time.perf_counter_ns()
    try:
        rows = query(sql)
    except BaseException:
        sample.update(status='query-failed', elapsed_ns=time.perf_counter_ns() - begin,
                      end_monotonic_ns=time.monotonic_ns(), end_unix_ns=time.time_ns())
        raise
    sample.update(elapsed_ns=time.perf_counter_ns() - begin,
                  end_monotonic_ns=time.monotonic_ns(), end_unix_ns=time.time_ns())
    sample['rows'] = [[None if value is None else str(value) for value in row] for row in rows]
    if not _matches(name, sample['rows'], expected):
        sample['status'] = 'result-mismatch'
        raise AssertionError((name, sample['rows'], expected))
    sample['status'] = 'passed'


def _execution_window(elapsed_ns, intervals):
    """Measure wall coverage on one steady clock, including overlapping tasks."""
    covered = end = 0
    for start, stop in sorted(intervals):
        if not 0 < start < stop:
            raise ValueError('invalid execution interval')
        covered += max(0, stop - max(start, end))
        end = max(end, stop)
    if not 0 < covered <= elapsed_ns:
        raise ValueError('missing execution or inconsistent request duration')
    return {'execution_window_ns': covered, 'outside_execution_ns': elapsed_ns - covered}


def _records(path, events):
    with path.open(errors='replace') as log:
        for line in log:
            if line.startswith('{'):
                record = json.loads(line)
                if not isinstance(record, dict):
                    raise ValueError('invalid trace record')
                if record.get('event') in events:
                    yield record


def _attempt(row):
    return tuple(row[key] for key in ('query_id', 'stage_id', 'task_id', 'attempt_id'))


def _round(row):
    return row['query_id'], row['stage_id'], row['stage_round']


def _execution_id(row):
    return _attempt(row), row['stage_round'], row['worker_id'], row['incarnation']


def _fetch_window(elapsed, windows, fetches):
    # Per-attempt totals do not locate individual calls inside a window.
    # They are additive only when these enclosing intervals are disjoint.
    end = total = calls = 0
    for start, stop, parent in sorted(windows):
        if start < end:
            raise ValueError('overlapping post-Submit windows')
        end = stop
        records = fetches.get(parent, ())
        if len(records) != 1:
            raise ValueError('missing or duplicated Fetch summary')
        record = records[0]
        duration, count, batches = record['fetch_ns'], record['fetch_calls'], record['batches']
        if (any(type(n) is not int for n in (duration, count, batches))
                or not 0 <= duration <= stop - start or count != batches + 1 or batches < 0):
            raise ValueError('inconsistent Fetch summary')
        total += duration
        calls += count
    return dict(fetch_window_ns=total, outside_fetch_ns=elapsed - total, fetch_calls=calls)


def _duckdb_activity(elapsed, fragments):
    # Each fragment records a union across DuckDB threads. Without individual
    # intervals, overlapping envelopes cannot be combined across fragments.
    spans = []
    for start, stop, record in fragments:
        first, last, active, starts = (record.get('duckdb_task_' + key)
                                       for key in ('first_ns', 'last_ns', 'active_ns', 'starts'))
        if (any(type(n) is not int for n in (first, last, active, starts))
                or not start <= first < last <= stop or not 0 < active <= last - first or starts < 1):
            raise ValueError('missing or inconsistent DuckDB task activity')
        spans.append((first, last, active, starts))
    end = total = calls = 0
    for first, last, active, starts in sorted(spans):
        if first < end:
            raise ValueError('overlapping DuckDB task envelopes')
        end = last
        total += active
        calls += starts
    if not 0 < total <= elapsed:
        raise ValueError('invalid DuckDB task coverage')
    return dict(duckdb_task_active_ns=total, outside_duckdb_tasks_ns=elapsed - total, duckdb_task_starts=calls)


def _request_window(sample, history, tasks, fragments, submits, fetches, *, activity_only=False):
    selected = [r for r in history if r['event'] == 'attempt_state']
    stages = [r for r in history if r['event'] == 'stage_state']
    if (any(r['state'] != 'selected' for r in selected)
            or any(r['state'] not in ('running', 'completed') for r in stages)):
        raise ValueError('failed, invalidated or rescheduled work')
    running = Counter(_round(r) for r in stages if r['state'] == 'running')
    completed = [r for r in stages if r['state'] == 'completed']
    if running != Counter(map(_round, completed)) or any(n != 1 for n in running.values()):
        raise ValueError('incomplete or duplicated stage rounds')
    expected = Counter()
    for stage in completed:
        if stage['failed_attempts'] or stage['retried_attempts']:
            raise ValueError('failed or retried attempts')
        if stage['round_selected_tasks']:
            expected[_round(stage)] = stage['round_selected_tasks']
    if not selected or expected != Counter(map(_round, selected)) or len(set(map(_attempt, selected))) != len(selected):
        raise ValueError('incomplete or ambiguous selection')
    if Counter(map(_execution_id, tasks)) != Counter(map(_execution_id, selected)):
        raise ValueError('Worker tasks differ from selected attempts')
    if len({(r['worker_id'], r['incarnation']) for r in selected}) != 1:
        raise ValueError('multiple Worker clocks')
    queries = {r['query_id'] for r in stages}
    if {key for key in fragments if key[0] in queries} != set(map(_attempt, selected)):
        raise ValueError('fragment set differs from selected attempts')
    intervals = []
    post_submit = []
    activity = []
    parents = set()
    for task in selected:
        fragment, = fragments[_attempt(task)]
        begin, end = fragment['query_begin_steady_ns'], fragment['query_end_steady_ns']
        if activity_only:
            # No Submit trace in this mode. Only use the fragment's own
            # executor call to check containment, never as a compute estimate.
            duration = fragment['query_ns']
            if (any(type(n) is not int for n in (begin, end, duration))
                    or not 0 < begin < end or abs(end - begin - duration) > 1):
                raise ValueError('inconsistent fragment activity interval')
            activity.append((begin, end, fragment))
            continue
        parent = fragment['trace_parent']
        if not parent or parent in parents:
            raise ValueError('ambiguous submission trace')
        parents.add(parent)
        submit, = submits[parent]
        start = submit['begin_steady_ns']
        returned = start + submit['duration_ns']
        if not (submit['completed'] and begin <= start <= returned <= end
                and abs(end - begin - fragment['query_ns']) <= 1):
            raise ValueError('inconsistent Submit and fragment intervals')
        intervals.append((start, end))
        activity.append((start, end, fragment))
        post_submit.append((returned, end, parent))
    # A concurrent Submit can overlap another task's fetch. Subtracting
    # summed Submit durations from the original union would count it twice.
    elapsed = sample['elapsed_ns']
    if activity_only:
        return dict(attempts=len(activity), **_duckdb_activity(elapsed, activity))
    nonempty = [(start, end) for start, end, _ in post_submit if start < end]
    covered = _execution_window(elapsed, nonempty)['execution_window_ns'] if nonempty else 0
    result = dict(_execution_window(elapsed, intervals), attempts=len(intervals),
                  post_submit_window_ns=covered, outside_post_submit_ns=elapsed - covered)
    try:
        result.update(_fetch_window(elapsed, post_submit, fetches))
    except (KeyError, TypeError, ValueError) as error:
        result['fetch_unavailable'] = str(error)
    try:
        result.update(_duckdb_activity(elapsed, activity))
    except ValueError as error:
        result['duckdb_activity_unavailable'] = str(error)
    return result


def _trace_index(root, activity_only):
    history, tasks = defaultdict(list), defaultdict(list)
    for r in _records(root / 'master/logs/query-history.log', {'attempt_state', 'stage_state'}):
        history[r['request_id']].append(r)
    fragments, submits, fetches = defaultdict(list), defaultdict(list), defaultdict(list)
    if activity_only:
        task_event, fragment_event = 'candidate_output_published', 'worker_task_activity'
        events = {task_event, fragment_event}
    else:
        task_event, fragment_event = 'task_execution_timing', 'fragment_execution_timing'
        events = {task_event, fragment_event, 'startup_timing', 'native_fetch_timing'}
    for path in root.glob('worker*.log'):
        for r in _records(path, events):
            if r['event'] == task_event:
                tasks[r['request_id']].append(r)
            elif r['event'] == fragment_event:
                fragments[_attempt(r)].append(r)
            elif r['event'] == 'native_fetch_timing':
                fetches[r['trace_parent']].append(r)
            elif r['phase'] == 'native_plan.submit':
                submits[r['trace_parent']].append(r)
    return history, tasks, fragments, submits, fetches


def summarize_execution(root, timing):
    """Join flushed trace records by identity. Never infer a task from wall time."""
    report = json.loads(timing.read_text())
    samples = report['samples']
    activity_only = report.get('worker_activity_only', False)
    counts = Counter(s.get('request_id') for s in samples)
    failure = None
    try:
        history, tasks, fragments, submits, fetches = _trace_index(root, activity_only)
    except (KeyError, TypeError, ValueError, OSError) as error:
        # Damage without a reliable request ID can affect any window.
        failure = f'incomplete trace logs: {error}'
    results = []
    for sample in samples:
        request = sample.get('request_id')
        row = {k: sample[k] for k in ('case', 'round', 'warmup', 'elapsed_ns')}
        row['request_id'] = request
        if failure:
            row['unavailable'] = failure
        elif not request or counts[request] != 1:
            row['unavailable'] = 'missing or duplicated trace request ID'
        else:
            try:
                row.update(_request_window(sample, history[request], tasks[request], fragments, submits, fetches,
                                           activity_only=activity_only))
            except (KeyError, TypeError, ValueError) as error:
                row['unavailable'] = str(error)
        results.append(row)
    scope = ('Single Worker, activity only. ' if activity_only else
             'Single Worker, unions from Submit start and return through fragment query end; '
             'Fetch alone excludes consumer callbacks and requires disjoint post-Submit windows. ')
    timing.with_name('architecture-execution.json').write_text(json.dumps({
        'version': 1, 'scope': scope + 'DuckDB task activity excludes same-thread writer callbacks and requires '
                                       'disjoint fragment task envelopes',
        'worker_activity_only': activity_only,
        'samples': results}, indent=2) + '\n')
