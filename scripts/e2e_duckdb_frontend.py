"""The product DuckDB client talks only to frontend replicas, with no PG instance."""
from contextlib import ExitStack
import os
from pathlib import Path
import select
import subprocess
import tempfile
from unittest.mock import patch

import pytest

from e2e_spark_sql import oracle_rows
from hdfs_fixture import install_warehouse
from spark_sql_cluster_fixture import close_cluster, start, start_cluster, start_metastore, wait_for


@pytest.fixture(scope='session')
def cluster(e2e_command):
    python, executable, metadata = e2e_command
    binary = Path(executable).resolve()
    children = []
    with tempfile.TemporaryDirectory(prefix='duckdb-frontend-') as directory, ExitStack() as storage:
        root = Path(directory)
        install_warehouse(storage, root)
        subprocess.run([python, Path(__file__).with_name('spark_sql_cluster_fixture.py'), root], check=True, timeout=30)
        try:
            catalog = start_metastore(metadata, root, children)
            settings = start_cluster(binary, root, children, catalog=catalog)
            yield binary, root, settings['LEMO_SPARK_SQL_MASTER'], python
        finally:
            close_cluster(root, children)


@pytest.fixture
def replicas(cluster):
    binary, root, master, _ = cluster
    children = []
    peers = {}
    with tempfile.TemporaryDirectory(dir=root) as directory:
        try:
            for index in range(2):
                with patch.dict(os.environ, LEMO_QUERY_TRACE_ENABLED='1'):
                    endpoint = start(binary, Path(directory), children, 'duckdb-frontend', 'frontend',
                                     *(['duckdb'] if index else []), 'serve', '127.0.0.1:0',
                                     Path(directory) / str(index), '--frontend-duckdb-master-endpoint', master,
                                     '--frontend-duckdb-role', 'fixture', '--frontend-duckdb-source', 'slice_source')
                peers[endpoint] = (children[-1], Path(directory) / f'duckdb-frontend-{index}.log')
            yield peers
        finally:
            close_cluster(directory, children)


def execute(binary, peers, sql, *, explicit=False, error=None):
    result = subprocess.run([binary, 'frontend', *(['duckdb'] if explicit else []), '-e', sql],
                            env=dict(os.environ, LEMO_FRONTEND_DUCKDB_ENDPOINTS=','.join(peers)),
                            text=True, capture_output=True, timeout=40)
    if error is not None:
        assert result.returncode != 0 and error in result.stderr and not result.stdout, (sql, result)
    else:
        assert result.returncode == 0, (sql, result.stderr)
    return result.stdout.splitlines()


@pytest.mark.parametrize('sql', [
    'SELECT 42 AS answer, NULL::BIGINT AS missing',
    'SELECT 1 + 2 AS x, 7 / 2 AS y',
    'SELECT COUNT(*) FROM slice_source',
    'SELECT MIN(amount) AS lo, MAX(amount) AS hi, AVG(amount) AS mean FROM slice_source',
    'SELECT * FROM slice_source WHERE user_id > 100',
    'SELECT user_id, amount FROM slice_source WHERE amount IS NOT NULL AND user_id = 1 ORDER BY amount',
    'SELECT user_id FROM slice_source ORDER BY amount DESC NULLS FIRST, user_id LIMIT 3 OFFSET 1',
    'SELECT COUNT(*) AS n, SUM(amount) AS total FROM slice_source',
    'SELECT user_id, COUNT(*) AS n FROM slice_source GROUP BY user_id ORDER BY user_id LIMIT 5',
    'SELECT user_id, amount FROM slice_source WHERE amount > 0 ORDER BY amount DESC, user_id LIMIT 5',
    'SELECT user_id, count(*) AS n, sum(amount) AS total FROM slice_source GROUP BY user_id ORDER BY user_id',
    'SELECT count(*) AS n FROM slice_source WHERE user_id > 100',
    'SELECT amount FROM slice_source WHERE amount IS NULL ORDER BY amount',
])
def test_distributed_sql(cluster, replicas, sql):
    binary, root, _, python = cluster
    expected = oracle_rows(python, [root / f'part-{i}.parquet' for i in range(2)], sql)
    assert execute(binary, replicas, sql) == expected


def test_explain_authorization_and_unavailable_peer(cluster, replicas):
    binary = cluster[0]
    first, second = replicas
    sql = 'SELECT amount FROM slice_source WHERE user_id = 1 ORDER BY amount'
    for address in replicas:
        assert execute(binary, [address], sql, explicit=True) == ['4', '6']
    plan = execute(binary, replicas, 'EXPLAIN ' + sql)
    assert 'planning_path native' in plan and 'NativeFixedScan' in '\n'.join(plan), plan
    execute(binary, replicas, 'SELECT * FROM forbidden', error='not authorized')
    execute(binary, replicas, "SELECT * FROM read_parquet('secret')", error='registered base table')
    replicas[first][0].terminate()
    assert replicas[first][0].wait(timeout=10) == 0
    assert execute(binary, [first, second], sql) == ['4', '6']
    execute(binary, [first], sql, error='no available DuckDB frontend')


def test_pool_submits_once_per_client(cluster, replicas, record_property):
    requests = 16
    with patch.dict(os.environ, LEMO_QUERY_TRACE_ENABLED='1'):
        for i in range(requests):
            assert execute(cluster[0], replicas, f'SELECT {i} AS n') == [str(i)]

    def observations():
        counts = [log.read_text().count('DuckDBFrontend/Execute') for _, log in replicas.values()]
        return counts if sum(counts) >= requests else None

    counts = wait_for(observations)
    # Random starting points do not guarantee a fixed split for a small sample.
    record_property('requests_per_replica', str(counts))
    assert sum(counts) == requests


def test_lose_replica_after_first_batch(cluster, replicas, tmp_path):
    # More than one 1 MiB batch. Backpressure on stdout holds the client inside
    # the first batch until the serving process has exited.
    binary = cluster[0]
    value = 'a' * 14000
    columns = ', '.join(f"'{value}' AS col{i}" for i in range(9))
    query = tmp_path / 'input.sql'
    query.write_text(f'SELECT {columns} FROM slice_source')
    with subprocess.Popen([binary, 'frontend', '-f', query], stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                          env=dict(os.environ, LEMO_QUERY_TRACE_ENABLED='1',
                                   LEMO_FRONTEND_DUCKDB_ENDPOINTS=','.join(replicas))) as client:
        try:
            assert select.select([client.stdout], [], [], 40)[0], 'no result'
            prefix = os.read(client.stdout.fileno(), 1)
            assert prefix, client.stderr.read().decode()
            active = wait_for(lambda: [process for process, log in replicas.values()
                                       if 'DuckDBFrontend/FetchBatch' in log.read_text()])
            assert len(active) == 1, [log.read_text()[-2000:] for _, log in replicas.values()]
            active[0].kill()
            active[0].wait(timeout=10)
            output, err = client.communicate(timeout=40)
            assert client.returncode == 0, err
            assert prefix + output == (('\t'.join([value] * 9) + '\n') * 10).encode()
            wait_for(lambda: all('DuckDBFrontend/FetchBatch' in log.read_text() for _, log in replicas.values()))
            assert sum(log.read_text().count('DuckDBFrontend/Execute') for _, log in replicas.values()) == 1
        finally:
            if client.poll() is None:
                client.kill()
                client.wait(timeout=10)
