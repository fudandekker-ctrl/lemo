"""Development-only estimate/actual comparison through existing PG and CLI paths.

This consumes bounded human-readable explain output, not a stable public API.
Missing root mapping is recorded explicitly; it never substitutes a different node.
"""
import hashlib
import json
import re
import shlex
from collections import Counter


def calibrate(binary, root, cases, tables, query, db, run, literal):
    measurements = []
    for name, sql in cases:
        oracle = sql
        for table, path in tables:
            oracle = oracle.replace('business.' + table, 'read_parquet(' + literal(path) + ')')
        expected = [[None if value is None else str(value) for value in row]
                    for row in db.execute(oracle).fetchall()]
        actual = query(sql)
        assert Counter(map(tuple, actual)) == Counter(map(tuple, expected)), name
        bound = query('SELECT pg_catalog.cspark_compile(' + literal(sql) + ')')[0][0]
        (root / (name + '.bound')).write_text(bound)
        outputs = re.findall(r'output 0 (\d+) 1', bound)
        assert len(outputs) == 1, (name, outputs)
        root_id = int(outputs[0])
        for mode in ('footer', 'analyzed'):
            command = [binary, 'explain', '--bound-plan', root / (name + '.bound'),
                       '--partitions', '3', '--analyze-statistics', 'on' if mode == 'analyzed' else 'off',
                       '--optimizer-rule', 'remove-identity-project=off']
            for table, path in tables:
                command += ['--table', table + '=' + str(path)]
            text = run(command)
            (root / (name + '-' + mode + '.explain')).write_text(text)
            strategies = [shlex.split(line)[1] for line in text.splitlines() if line.startswith('strategy ')]
            assert len(strategies) == 1, name
            match = re.search(r'(?:^|; )n' + str(root_id) + r': .*?; statistics rows=(\d+):(exact|upper|estimated) row_upper=(\d+|unknown)', strategies[0])
            record = {'case': name, 'sql': sql, 'mode': mode, 'root_node': root_id,
                      'actual_rows': len(actual), 'bag_equal': True,
                      'estimate': None, 'kind': 'unknown', 'row_upper': None,
                      'diagnostic': 'root-mapping-or-statistics-unavailable'}
            if match:
                value, kind, upper = match.groups()
                value = int(value)
                record.update(estimate=value, kind=kind, row_upper=None if upper == 'unknown' else int(upper), diagnostic=None)
                if kind == 'exact':
                    assert value == len(actual), record
                if record['row_upper'] is not None:
                    assert len(actual) <= record['row_upper'], record
                if kind == 'estimated':
                    if value and actual:
                        record['q_error'] = max(value / len(actual), len(actual) / value)
                    else:
                        record['zero_comparison'] = 'both-zero' if value == len(actual) else 'zero-mismatch'
            measurements.append(record)
    assert len(measurements) == 2 * len(cases)
    summary = {kind: sum(r['kind'] == kind for r in measurements)
               for kind in ('exact', 'estimated', 'upper', 'unknown')}
    assert summary['exact'] and summary['estimated'], summary
    report = {'format': 1, 'binary_sha256': hashlib.sha256(binary.read_bytes()).hexdigest(),
              'query_count': len(cases),
              'sources': {table: {'path': str(path), 'sha256': hashlib.sha256(path.read_bytes()).hexdigest()} for table, path in tables},
              'scope': 'fixed synthetic queries; result cardinality only; no timing/bytes/intermediate-node claims',
              'options': 'default rules except remove-identity-project=off to preserve root identity; CBO/AQE defaults',
              'summary': summary, 'measurements': measurements}
    (root / 'optimizer-calibration.json').write_text(json.dumps(report, indent=2) + '\n')
    return report
