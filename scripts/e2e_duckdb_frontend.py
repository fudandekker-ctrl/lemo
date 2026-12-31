"""The product DuckDB client talks only to frontend replicas, with no PG instance."""
from contextlib import ExitStack
import os
from pathlib import Path
import select
import signal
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


@pytest.fixture
def web_console(cluster, replicas, tmp_path, request):
    """Exercise the public HTTP endpoint and generated gRPC client without PG."""
    import json
    from urllib.request import Request, urlopen
    binary, _, master, python = cluster
    ready = tmp_path / 'ready.json'
    server = Path(__file__).resolve().parents[1] / 'modules/application/console/server.py'
    env = dict(os.environ, LEMO_RPC_PYTHON_MODULE_DIRECTORY=str(binary.parent / 'generated'))
    with subprocess.Popen([python, server, '--console-master-endpoint', master, '--console-port', '0',
                           '--console-duckdb-endpoints', ','.join(replicas),
                           '--console-result-retention-ms', str(getattr(request, 'param', 60000)),
                           '--console-ready-file', ready, '--console-workspace-directory', tmp_path / 'web'],
                          env=env) as process:
        try:
            wait_for(lambda: ready.exists() or process.poll() is not None)
            url = json.loads(ready.read_text())['url']

            def api(path, **data):
                body = json.dumps(data).encode() if data else None
                with urlopen(Request(url + '/api/' + path, body, {'Content-Type': 'application/json'}), timeout=5) as response:
                    if path.endswith('/result'):
                        assert response.headers.get_content_type() == 'text/csv'
                        return response.read()
                    return json.load(response)

            def query(sql, mode='execute', **settings):
                job = api('queries', sql=sql, mode=mode, **settings)
                assert job['query_partitions'] == settings.get('query_partitions', 2)
                assert job['frontend'] == 'duckdb' and '_pool' not in job
                def finished():
                    detail = api('queries/' + job['id'])
                    return detail if detail['status'] in ('failed', 'succeeded') else None
                return wait_for(finished)

            wait_for(lambda: api('state')['frontend_ready'])
            yield api, query
        finally:
            process.terminate()
            process.wait(timeout=20)


def test_web_console_duckdb_without_pg(web_console, replicas):
    from urllib.error import HTTPError
    api, query = web_console
    state = api('state')
    assert not state['pg_available'] and not state['configuration']['postgresql']
    assert {s['endpoint'] for s in state['services'] if s.get('protocol') == 'DuckDB'} == set(replicas)
    sql = 'SELECT amount FROM slice_source WHERE user_id = 1 ORDER BY amount'
    for invalid in (0, 4097, True):
        with pytest.raises(HTTPError) as error:
            api('queries', sql=sql, query_partitions=invalid)
        assert error.value.code == 400
    before = {q['id'] for q in state['executions']}
    plan = query(sql, 'explain', query_partitions=3)
    assert not plan['execution_id'] and 'NativeFixedScan' in plan['plan'], plan
    # An EXPLAIN with pending range sampling describes the exchange rather
    # than the eventual stage layout. It must not run the sampling jobs.
    assert any('Exchange RangePartitioning' in line and '], 3, ENSURE_REQUIREMENTS' in line
               for line in plan['plan'].splitlines()), plan['plan']
    # The root result can have a single partition after merging. The hash
    # exchange, before adaptive reads, records the submitted shuffle count.
    first, second = replicas
    active, standby = replicas[first][0], replicas[second][0]
    # Isolate each half of the operation without depending on a random
    # starting replica or on RPC trace sampling in the Python client.
    standby.send_signal(signal.SIGSTOP)
    try:
        wait_for(lambda: second in api('state')['errors'])
        result = query('SELECT user_id, count(*) AS n FROM slice_source WHERE user_id IS NOT NULL '
                       'GROUP BY user_id', query_partitions=4)
        assert result['status'] == 'succeeded' and result['execution_id'], result
        assert any(line.startswith('exchange ') and ' kind 0 buckets 4 ' in line
                   for line in result['plan'].splitlines()), result['plan']
        expected = [[str(i), '2' if i else '1'] for i in range(5)]
        assert sorted(result['result']['rows']) == expected
        assert [c['name'] for c in result['result']['columns']] == ['user_id', 'n']
        active.kill()
        active.wait(timeout=10)
    finally:
        standby.send_signal(signal.SIGCONT)
    wait_for(lambda: first in api('state')['errors'] and api('state')['frontend_ready'])
    path = 'queries/' + result['id'] + '/result'
    csv = b'"user_id","n"\r\n' + b''.join(
        f'"{key}","{count}"\r\n'.encode() for key, count in result['result']['rows'])
    for _ in range(2):
        assert api(path) == csv
    # This endpoint refreshes the observation list from Master. Neither
    # plan preview nor either download should have created a second query.
    assert api('executions/' + result['execution_id'])['sql_query_id'] == result['id']
    assert {q['id'] for q in api('state')['executions']} - before == {result['execution_id']}
    failure = query('SELECT 1; SELECT 2')
    assert failure['status'] == 'failed' and not failure['execution_id'], failure


@pytest.mark.parametrize('web_console', [4000], indirect=True)
def test_duckdb_web_csv_complete_quoted_empty_and_expired(web_console):
    from urllib.error import HTTPError
    api, query = web_console
    nulls = query('SELECT amount FROM slice_source WHERE amount IS NULL')
    assert nulls['result']['rows'] == [[None]] * 3, nulls
    assert api('queries/' + nulls['id'] + '/result') == b'"amount"\r\n' + b'\\N\r\n' * 3
    empty = query('SELECT amount FROM slice_source WHERE amount > 500')
    assert empty['result']['rows'] == [] and empty['result']['row_count'] == '0', empty
    assert api('queries/' + empty['id'] + '/result') == b'"amount"\r\n'
    # Escaped JSON is larger than the preview byte budget. CSV still includes
    # every row with doubled quotes and the empty string distinct from NULL.
    value = '"' * 14000
    fields = ', '.join(f"'{value}' AS txt{i}" for i in range(4))
    large = query(f"SELECT {fields}, '' AS blank FROM slice_source")
    assert large['status'] == 'succeeded', large['error']
    assert large['result']['truncated'] and len(large['result']['rows']) < 10
    path = 'queries/' + large['id'] + '/result'
    header = b'"txt0","txt1","txt2","txt3","blank"\r\n'
    row = (b'"' + b'""' * len(value) + b'",') * 4 + b'""\r\n'
    assert api(path) == header + row * 10
    wait_for(lambda: not api('state')['queries'])
    with pytest.raises(HTTPError) as expired:
        api(path)
    assert expired.value.code == 404
