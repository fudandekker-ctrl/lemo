"""Opt-in PG request timing inside the existing resident optimizer fixture."""
import hashlib
import json
from pathlib import Path
import time


def measure(query, output, binary, sources):
    cases = (
        ('join', 'SELECT m.id,i.amount FROM business.money m JOIN business.items i ON m.id=i.id ORDER BY m.id',
         [['1', '10'], ['2', '20'], ['3', '30']]),
        ('aggregate_join', 'SELECT COUNT(*),SUM(i.amount) FROM business.money m JOIN business.items i ON m.id=i.id',
         [['3', '60']]),
        ('nested_order', 'SELECT id FROM (SELECT id FROM business.money ORDER BY id) s ORDER BY id',
         [['1'], ['2'], ['3']]),
    )
    report = {
        'version': 1,
        'scope': 'Small fixed-source SQL through PG; request through full row consumption; excludes fixture startup, oracle, result checks and shutdown',
        'binary_sha256': hashlib.sha256(Path(binary).read_bytes()).hexdigest(),
        'sources': {name: hashlib.sha256(Path(path).read_bytes()).hexdigest() for name, path in sources.items()},
        'warmup_rounds': 2, 'measured_rounds': 9,
        'cases': [{'name': name, 'sql': sql, 'expected': expected} for name, sql, expected in cases],
        'samples': [],
    }
    try:
        for round_index in range(11):
            # Rotate query order without changing work or dropping slow samples.
            for offset in range(len(cases)):
                name, sql, expected = cases[(round_index + offset) % len(cases)]
                sample = {'case': name, 'round': round_index, 'warmup': round_index < 2, 'status': 'running'}
                report['samples'].append(sample)
                begin = time.perf_counter_ns()
                try:
                    rows = query(sql)
                except Exception:
                    sample.update(status='query-failed', elapsed_ns=time.perf_counter_ns() - begin)
                    raise
                sample['elapsed_ns'] = time.perf_counter_ns() - begin
                sample['rows'] = rows
                if rows != expected:
                    sample['status'] = 'result-mismatch'
                    raise AssertionError((name, rows, expected))
                sample['status'] = 'passed'
    finally:
        Path(output).write_text(json.dumps(report, indent=2) + '\n')
    print('Architecture SQL timing: ' + str(output), flush=True)
