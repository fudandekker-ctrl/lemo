"""Explicit 99-query observation with an optional all-results-must-match gate."""
import json
import os
from pathlib import Path
import shutil
import subprocess
import tempfile

ROOT = Path(__file__).resolve().parents[1]


def test_duckdb_tpcds_99_observation(e2e_command, record_property):
    python, binary, metadata = e2e_command
    strict = os.environ.get('LEMO_TPCDS_REQUIRE_MATCH', '0')
    assert strict in ('0', '1')
    root = Path(tempfile.mkdtemp(prefix='tpcds-duckdb-', dir=ROOT / 'runs'))
    print('artifacts=' + str(root), flush=True)
    record_property('observation', str(root / 'report.json'))
    with tempfile.TemporaryDirectory(dir=root) as temp:
        work = Path(temp)
        dataset = os.environ.get('LEMO_TPCDS_DATASET', str(work / 'dataset'))
        command = [python, ROOT / 'scripts/tpcds_baseline.py', '--duckdb-frontend',
                   '--metadata-binary', metadata, '--binary', binary, '--dataset', dataset,
                   '--scale', '0.01', '--output', work / 'observation']
        if os.environ.get('LEMO_TPCDS_QUERIES'):
            command += ['--queries-dir', os.environ['LEMO_TPCDS_QUERIES']]
        try:
            subprocess.run(command, check=True)
        finally:
            for path in (work / 'observation').glob('*.log'):
                shutil.copyfile(path, root / path.name)
            report = work / 'observation/report.json'
            if report.is_file():
                shutil.copyfile(report, root / 'report.json')
        result = json.loads((root / 'report.json').read_text())
        record_property('temporary_bytes', sum(p.stat().st_size for p in work.rglob('*') if p.is_file()))
    assert result['status'] == 'completed' and result['frontend'] == 'duckdb'
    assert result['control']['stage'] == 'matched'
    assert [q['query'] for q in result['queries']] == list(range(1, 100))
    features = result['syntax_inventory']
    assert 'comma_join' in features['q96.sql'] and 'comma_join' not in features['q72.sql']
    assert 'between' in features['q09.sql'] and 'function:round' in features['q78.sql']
    record_property('stage_counts', json.dumps(result['stage_counts']))
    print('DuckDB Frontend observation:', result['stage_counts'], flush=True)
    assert all(q['oracle'] == 'succeeded' for q in result['queries'])
    assert 'unknown_submission' not in result['stage_counts']
    if strict == '1':
        assert result['stage_counts'] == {'matched': 99}
