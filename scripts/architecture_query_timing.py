"""Opt-in PG request timing inside the existing resident optimizer fixture."""
from collections import Counter, defaultdict
import hashlib
import json
import os
import sys
from pathlib import Path
import time


def _matches(name, rows, expected):
    if name in ('scan', 'plain_join'):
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
    if selected is not None:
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
    if traced and reference_query is not None:
        raise ValueError('DuckDB path comparison requires untraced SQL requests')
    report = {
        'version': 2,
        'session_trace': traced,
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
    try:
        if traced:
            previous_trace = query('SHOW trace')[0][0]
            restore_trace = True
            query('SET trace = on')
        for round_index in range(11):
            # Rotate query order without changing work or dropping slow samples.
            for offset in range(len(cases)):
                name, sql, expected = cases[(round_index + offset) % len(cases)]
                # Alternate path order as well as SQL order. Setup and result
                # normalization stay outside both request timers.
                if reference_query is not None and round_index % 2 == 0:
                    _reference_sample(reference_query, report, name, sql, expected, round_index)
                sample = {'case': name, 'round': round_index, 'warmup': round_index < 2, 'status': 'running'}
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
                if traced:
                    # Read only after full consumption, outside the request timer.
                    identity = query('SHOW lemo.session_last_query_id')
                    sample['request_id'] = identity[0][0] if identity and identity[0] else None
                if reference_query is not None and round_index % 2:
                    _reference_sample(reference_query, report, name, sql, expected, round_index)
    except BaseException:
        failed = True
        raise
    finally:
        restore_error = None
        if restore_trace:
            try:
                query('SET trace = ' + previous_trace)
            except BaseException as error:
                report['trace_restore_error'] = str(error)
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


def _request_window(sample, history, tasks, fragments, submits):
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
    parents = set()
    for task in selected:
        fragment, = fragments[_attempt(task)]
        parent = fragment['trace_parent']
        if not parent or parent in parents:
            raise ValueError('ambiguous submission trace')
        parents.add(parent)
        submit, = submits[parent]
        begin, end = fragment['query_begin_steady_ns'], fragment['query_end_steady_ns']
        start = submit['begin_steady_ns']
        if not (submit['completed'] and begin <= start <= start + submit['duration_ns'] <= end
                and abs(end - begin - fragment['query_ns']) <= 1):
            raise ValueError('inconsistent Submit and fragment intervals')
        intervals.append((start, end))
    return dict(_execution_window(sample['elapsed_ns'], intervals), attempts=len(intervals))


def _trace_index(root):
    history, tasks = defaultdict(list), defaultdict(list)
    for r in _records(root / 'master/logs/query-history.log', {'attempt_state', 'stage_state'}):
        history[r['request_id']].append(r)
    fragments, submits = defaultdict(list), defaultdict(list)
    for path in root.glob('worker*.log'):
        for r in _records(path, {'fragment_execution_timing', 'task_execution_timing', 'startup_timing'}):
            if r['event'] == 'task_execution_timing':
                tasks[r['request_id']].append(r)
            elif r['event'] == 'fragment_execution_timing':
                fragments[_attempt(r)].append(r)
            elif r['phase'] == 'native_plan.submit':
                submits[r['trace_parent']].append(r)
    return history, tasks, fragments, submits


def summarize_execution(root, timing):
    """Join flushed trace records by identity. Never infer a task from wall time."""
    samples = json.loads(timing.read_text())['samples']
    counts = Counter(s.get('request_id') for s in samples)
    failure = None
    try:
        history, tasks, fragments, submits = _trace_index(root)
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
                row.update(_request_window(sample, history[request], tasks[request], fragments, submits))
            except (KeyError, TypeError, ValueError) as error:
                row['unavailable'] = str(error)
        results.append(row)
    timing.with_name('architecture-execution.json').write_text(json.dumps({
        'version': 1, 'scope': 'Single Worker, union of Submit through fragment query end; includes fetch and output callbacks',
        'samples': results}, indent=2) + '\n')
