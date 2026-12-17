"""Opt-in PG request timing inside the existing resident optimizer fixture."""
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
