"""Execute a saved PG bound plan after PG stops, using live master state."""
from collections import Counter
import shlex
import subprocess
from test_worker_resources import Worker


def check_bound_execution(binary, root, bound, source, db, expected,
                          prefix='cte-shared-execution', kind='bound'):
    worker = Worker(binary, root / ('worker-' + prefix), '512000000', '2').ready()
    try:
        job = root / (prefix + '-execution')
        saved = bound.read_bytes()
        tables = set()
        native = saved.startswith(b'CSPARK_NATIVE_QUERY ')
        composition = shlex.split(saved.decode())[2] if native else saved.decode()
        for line in composition.splitlines():
            if line.startswith('relation '):
                tables.add(shlex.split(line)[2])
        plan_option = '--bound-plan' if native else '--historical-bound-plan'
        command = [binary, 'sql', job, plan_option, bound,
                   '--worker', worker.endpoint, '--partitions', '3', '--join-strategy', 'shuffle']
        for table in sorted(tables):
            command += ['--table', table + '=' + str(source)]
        result = subprocess.run(list(map(str, command)), capture_output=True, text=True, timeout=30)
        (root / (prefix + '-execution.log')).write_text(result.stdout + result.stderr)
        assert result.returncode == 0, result.stderr
        assert bound.read_bytes() == saved, 'saved bound plan changed'
        actual = db.execute("SELECT * FROM read_parquet('" + str(job / 'result.parquet').replace("'", "''") + "')").fetchall()
        assert Counter(actual) == Counter(expected), (actual, expected)
        assert not any(p.suffix in ('.reservation', '.remote', '.selected') for p in (job / 'tasks').glob('*'))
        for name in ('execution.context', 'stage-rounds', 'coordinator.lock', 'result-coalescing.plan', 'adaptive-revisions'):
            assert not (job / name).exists(), name
        statistics = (job / 'stage-statistics.txt').read_text()
        assert 'validity published_query_only' in statistics and '\nselected ' in statistics, statistics
        return {'pg_stopped': True, 'saved_bound_unchanged': True,
                'rows': len(actual), 'source_less': not tables, 'fixture_kind': kind,
                'state': 'memory-only', 'job': str(job)}
    finally:
        worker.stop()
