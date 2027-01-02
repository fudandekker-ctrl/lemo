"""The product DuckDB client talks only to frontend replicas, with no PG instance."""
from contextlib import ExitStack, contextmanager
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
            extra_sources = ('--master-internal-table', 'showdb.slice_source=local.default.slice_source_part0')
            settings = start_cluster(binary, root, children, extra_sources, catalog=catalog)
            yield binary, root, settings['LEMO_SPARK_SQL_MASTER'], python
        finally:
            close_cluster(root, children)


@contextmanager
def frontend_pool(cluster, *, partitions=None):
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
                                     '--frontend-duckdb-role', 'fixture', '--frontend-duckdb-source', 'slice_source',
                                     '--frontend-duckdb-source', 'showdb.slice_source',
                                     *(['--query_partitions', str(partitions)] if partitions is not None else []))
                peers[endpoint] = (children[-1], Path(directory) / f'duckdb-frontend-{index}.log')
            yield peers
        finally:
            close_cluster(directory, children)


@pytest.fixture
def replicas(cluster):
    with frontend_pool(cluster) as peers:
        yield peers


def execute(binary, peers, sql, *, explicit=False, error=None):
    result = subprocess.run([binary, 'frontend', *(['duckdb'] if explicit else []), '-e', sql],
                            env=dict(os.environ, LEMO_FRONTEND_DUCKDB_ENDPOINTS=','.join(peers)),
                            text=True, capture_output=True, timeout=40)
    if error is not None:
        assert result.returncode != 0 and error in result.stderr and not result.stdout, (sql, result)
    else:
        assert result.returncode == 0, (sql, result.stderr)
    return result.stdout.splitlines()


def test_nightly_cli_reports_types_for_an_empty_result(cluster, replicas):
    from nightly.duckdb_sql import execute as submit
    rows, errors, binding = submit(cluster[0], next(iter(replicas)),
                                   'SELECT CAST(user_id AS DOUBLE) FROM slice_source WHERE user_id > 100', 40)
    assert not rows and not errors
    assert binding['query_id'] and binding['types'] == ['DOUBLE']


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


@pytest.mark.parametrize('sql', [
    pytest.param('SELECT a.user_id, a.amount, b.amount FROM slice_source a '
                 'JOIN slice_source b ON a.user_id = b.user_id AND a.amount < b.amount '
                 'ORDER BY 1, 2, 3', id='self_join_residual'),
    pytest.param('SELECT a.user_id, a.amount, b.amount FROM slice_source a '
                 'LEFT JOIN slice_source b ON a.user_id = b.user_id AND b.amount > 5 '
                 'WHERE a.amount IS NOT NULL ORDER BY 1, 2, 3', id='left_on_and_where'),
    pytest.param('SELECT a.user_id, b.amount FROM slice_source a RIGHT JOIN slice_source b '
                 'ON a.amount = b.user_id ORDER BY 1, 2', id='right_reversed_columns'),
    pytest.param('SELECT a.amount, b.user_id FROM slice_source a FULL OUTER JOIN slice_source b '
                 'ON a.amount = b.user_id ORDER BY 1, 2', id='full_null_extension'),
    pytest.param('SELECT a.user_id, count(*) AS n FROM slice_source a '
                 'JOIN slice_source b ON a.user_id = b.user_id '
                 'JOIN slice_source c ON b.user_id = c.user_id GROUP BY a.user_id ORDER BY 1',
                 id='three_inputs_grouped'),
    pytest.param('SELECT a.user_id, a.amount, d.n FROM slice_source a LEFT JOIN '
                 '(SELECT user_id, count(*) AS n FROM slice_source GROUP BY user_id) d '
                 'ON a.user_id = d.user_id WHERE a.amount > 0 ORDER BY 1, 2, 3', id='join_grouped_derived'),
    pytest.param('SELECT user_id, amount FROM slice_source '
                 'WHERE amount = (SELECT max(amount) FROM slice_source) ORDER BY 1, 2', id='scalar_max'),
    pytest.param('SELECT (SELECT amount FROM slice_source WHERE user_id > 100) AS empty_value, '
                 '(SELECT max(amount) FROM slice_source) + 1 AS next_value', id='scalar_empty_and_arithmetic'),
    pytest.param('SELECT user_id FROM slice_source WHERE EXISTS '
                 '(SELECT amount FROM slice_source WHERE amount > 40) ORDER BY 1', id='uncorrelated_exists'),
    pytest.param('WITH seed(k, v) AS (SELECT user_id, amount FROM slice_source), '
                 'totals AS (SELECT k, max(v) AS m FROM seed GROUP BY k) '
                 'SELECT a.k, a.v FROM seed a JOIN totals t ON a.k = t.k AND a.v = t.m ORDER BY 1, 2',
                 id='cte_chain_and_reuse'),
    pytest.param('WITH slice_source AS (SELECT 42 AS k) '
                 'SELECT k, (WITH slice_source AS (SELECT 7 AS k) SELECT k FROM slice_source) AS nested '
                 'FROM slice_source', id='cte_shadowing'),
    pytest.param('SELECT user_id, amount FROM slice_source WHERE user_id IN '
                 '(SELECT user_id FROM slice_source WHERE amount > 5) ORDER BY 1, 2', id='in_duplicates_and_null'),
    pytest.param('SELECT user_id, amount FROM slice_source WHERE user_id NOT IN '
                 '(SELECT user_id FROM slice_source WHERE amount > 5) ORDER BY 1, 2', id='not_in_with_null'),
    pytest.param('SELECT user_id FROM slice_source WHERE user_id NOT IN '
                 '(SELECT user_id FROM slice_source WHERE amount > 100) ORDER BY 1', id='not_in_empty'),
    pytest.param('SELECT a.user_id, a.amount FROM slice_source a WHERE EXISTS '
                 '(SELECT 1 FROM slice_source b WHERE b.user_id = a.user_id AND b.amount > a.amount) '
                 'ORDER BY 1, 2', id='correlated_exists'),
    pytest.param('SELECT a.user_id, a.amount FROM slice_source a WHERE NOT EXISTS '
                 '(SELECT 1 FROM slice_source b WHERE b.user_id = a.user_id AND b.amount > 5) '
                 'ORDER BY 1, 2', id='correlated_not_exists'),
    pytest.param('SELECT a.user_id, (SELECT max(b.amount) FROM slice_source b '
                 'WHERE a.user_id = b.user_id) AS m FROM slice_source a ORDER BY 1, 2',
                 id='correlated_scalar'),
    pytest.param('SELECT a.user_id, a.amount FROM slice_source a WHERE a.amount IN '
                 '(SELECT b.amount FROM slice_source b WHERE b.user_id = a.user_id) ORDER BY 1, 2',
                 id='correlated_in'),
    pytest.param('SELECT a.user_id, a.amount FROM slice_source a WHERE a.amount NOT IN '
                 '(SELECT b.amount FROM slice_source b WHERE b.user_id = a.user_id AND b.amount > 5) '
                 'ORDER BY 1, 2', id='correlated_not_in'),
    pytest.param('SELECT t.x FROM (SELECT s.amount AS x FROM '
                 '(SELECT amount FROM slice_source WHERE amount IS NOT NULL ORDER BY amount DESC LIMIT 4) s '
                 'WHERE s.amount < 50) t ORDER BY t.x', id='nested_limit_before_filter'),
])
def test_join_and_subquery_sql(cluster, replicas, sql):
    binary, root, _, python = cluster
    expected = oracle_rows(python, [root / f'part-{i}.parquet' for i in range(2)], sql)
    assert execute(binary, replicas, sql) == expected


class TestAnalytics:
    # These cases use fresh clients over fixed, read-only data. Release the
    # shared services before the separate replica lifecycle/fault tests.
    @pytest.fixture(scope='class')
    def readers(self, cluster):
        with frontend_pool(cluster) as peers:
            yield peers

    @pytest.mark.parametrize('sql', [
        pytest.param('SELECT user_id, amount, grouping(amount, user_id) AS bits, count(*) AS n '
                     'FROM slice_source GROUP BY ROLLUP(user_id, amount) ORDER BY 3, 1, 2',
                     id='rollup_grouping_bit_order_and_real_nulls'),
        pytest.param('SELECT user_id, grouping(user_id) AS g, count(*) AS n FROM slice_source '
                     'GROUP BY GROUPING SETS ((user_id), (user_id), ()) ORDER BY 2, 1',
                     id='grouping_sets_keep_duplicate_groups'),
        pytest.param('SELECT user_id, count(*) AS n FROM slice_source WHERE amount > 100 '
                     'GROUP BY ROLLUP(user_id) ORDER BY 1', id='rollup_empty_grand_total'),
        pytest.param('SELECT user_id, amount, grouping(user_id) + grouping(amount) AS level_id, '
                     'rank() OVER (PARTITION BY grouping(user_id) + grouping(amount) '
                     'ORDER BY count(*) DESC) AS pos FROM slice_source '
                     'GROUP BY ROLLUP(user_id, amount) ORDER BY 3, 4, 1, 2', id='rollup_partitioned_rank'),
        pytest.param('SELECT user_id, amount, count(*) AS n FROM slice_source GROUP BY CUBE(user_id, amount) '
                     'HAVING grouping(user_id) = 1 ORDER BY 1, 2, 3', id='cube_grouping_having'),
        pytest.param('SELECT amount, amount::DECIMAL(7,2) + user_id::DECIMAL(9,2), '
                     'user_id::DECIMAL(9,2) - amount::DECIMAL(7,1), '
                     'amount::DECIMAL(7,0) * user_id::DECIMAL(19,2), amount * 1.000 '
                     'FROM slice_source ORDER BY 1, 2, 3, 4', id='decimal_sql_operands_not_kernel_widths'),
        pytest.param("SELECT NULL AS x, 'a' AS y UNION ALL SELECT NULL, NULL "
                     "UNION ALL SELECT 'z', NULL ORDER BY 1, 2", id='nested_text_and_untyped_nulls'),
        pytest.param("SELECT user_id::VARCHAR AS k, count(*) AS n FROM slice_source GROUP BY user_id "
                     "UNION SELECT NULL, count(*) FROM slice_source ORDER BY 1, 2",
                     id='aggregate_union_null_key'),
        pytest.param("SELECT NULL AS k UNION ALL SELECT NULL ORDER BY 1", id='all_null_set_default'),
        pytest.param('SELECT a.user_id, b.amount, c.amount FROM slice_source a, slice_source b, slice_source c '
                     'WHERE a.user_id = b.user_id AND b.user_id = c.user_id AND a.amount < b.amount '
                     'ORDER BY 1, 2, 3', id='comma_join_three_inputs'),
        pytest.param('SELECT a.amount, b.user_id FROM slice_source a CROSS JOIN slice_source b '
                     'WHERE a.amount = 4 ORDER BY 1, 2', id='cross_product_duplicates_and_nulls'),
        pytest.param('SELECT count(*) FROM slice_source a CROSS JOIN '
                     '(SELECT user_id FROM slice_source WHERE user_id > 100) b', id='cross_empty_input'),
        pytest.param('SELECT a.user_id, b.amount, c.amount FROM slice_source a, slice_source b '
                     'LEFT JOIN slice_source c ON b.user_id = c.user_id AND c.amount > 5 '
                     'WHERE a.user_id = b.user_id ORDER BY 1, 2, 3', id='comma_and_left_join'),
        pytest.param("SELECT amount, CASE WHEN amount BETWEEN 4 AND 5+1 THEN 'inside' "
                     "WHEN amount NOT BETWEEN 4 AND 6 THEN 'outside' ELSE 'unknown' END "
                     "FROM slice_source ORDER BY 1", id='between_inclusive_and_null'),
        pytest.param('SELECT amount FROM slice_source WHERE amount NOT BETWEEN NULL AND 6 ORDER BY 1',
                     id='not_between_null_lower'),
        pytest.param("SELECT user_id, CASE WHEN user_id IN (1, 1, 2, NULL) THEN 'yes' "
                     "WHEN user_id NOT IN (1, 1, 2, NULL) THEN 'no' ELSE 'unknown' END "
                     "FROM slice_source ORDER BY 1", id='in_list_duplicates_null'),
        pytest.param("SELECT amount FROM slice_source WHERE amount NOT IN (4, 6, 2+8) ORDER BY 1",
                     id='not_in_list_foldable'),
        pytest.param("SELECT user_id FROM slice_source WHERE CAST(user_id AS VARCHAR) IN ('1', '3') "
                     "AND amount IN (SELECT amount FROM slice_source WHERE amount > 4) ORDER BY 1",
                     id='in_list_and_in_query'),
        pytest.param("SELECT amount, abs(amount), round(amount::DECIMAL(12, 2) / 3, 2) "
                     "FROM slice_source ORDER BY 1", id='abs_and_round_division'),
        pytest.param("SELECT round(12.345, 2), round(-12.345, 2), round(123.4, -1)",
                     id='round_decimal_precision'),
        pytest.param("SELECT upper(substring('aβCd', 2, 2)) AS part, lower(substr('ABc', -2)), "
                     "concat(NULL, 'A', NULL, 'b'), concat(NULL, NULL)", id='text_scalars_and_nulls'),
        pytest.param("SELECT amount, concat('v', amount, NULL), substring(CAST(amount AS VARCHAR), 1, 1) "
                     "FROM slice_source ORDER BY 1", id='text_columns_and_casts'),
        pytest.param("SELECT user_id, round(stddev_samp(amount), 2) FROM slice_source "
                     "GROUP BY user_id ORDER BY 1", id='sample_deviation_null_and_singleton'),
        pytest.param(r"SELECT amount FROM slice_source WHERE concat('a\', amount) LIKE 'a\_%' "
                     r"AND CAST(amount AS VARCHAR) NOT LIKE '1%' ORDER BY 1", id='like_backslash_no_escape'),
        pytest.param('SELECT DISTINCT user_id FROM slice_source ORDER BY 1 NULLS FIRST', id='distinct'),
        pytest.param('SELECT DISTINCT ON (user_id) user_id, amount FROM slice_source '
                     'ORDER BY user_id NULLS FIRST, amount DESC NULLS LAST', id='distinct_on_best_per_user'),
        pytest.param('SELECT user_id, a.amount, b.v FROM slice_source a FULL OUTER JOIN '
                     '(SELECT user_id, amount AS v FROM slice_source WHERE amount > 5) b '
                     'USING (user_id) ORDER BY 1, 2, 3', id='full_using_merged_key'),
        pytest.param('SELECT * FROM slice_source a NATURAL JOIN '
                     '(SELECT user_id, amount AS v FROM slice_source WHERE amount > 0) b '
                     'ORDER BY 1, 2, 3', id='natural_join_star'),
        pytest.param('SELECT user_id, count(*) FILTER (WHERE amount > 5) AS n, '
                     'sum(amount) FILTER (WHERE amount < 10) AS small FROM slice_source '
                     'GROUP BY user_id ORDER BY 1', id='aggregate_filter'),
        pytest.param('SELECT user_id, amount, sum(amount) FILTER (WHERE amount > 5) OVER '
                     '(PARTITION BY user_id) AS total FROM slice_source ORDER BY 1, 2', id='window_filter'),
        pytest.param('SELECT user_id, amount, ntile(3) OVER (ORDER BY user_id, amount) AS bucket '
                     'FROM slice_source ORDER BY 1, 2, 3', id='ntile_uneven'),
        pytest.param('SELECT user_id, amount, ntile(10) OVER (PARTITION BY user_id ORDER BY amount) AS bucket '
                     'FROM slice_source ORDER BY 1, 2, 3', id='ntile_short_partitions'),
        pytest.param('SELECT user_id, ntile(NULL) OVER (ORDER BY user_id) AS bucket '
                     'FROM slice_source ORDER BY 1', id='ntile_null'),
        pytest.param('SELECT user_id, amount, count(*) OVER (ORDER BY user_id DESC NULLS FIRST '
                     'RANGE BETWEEN 1 PRECEDING AND 2 FOLLOWING) AS n FROM slice_source ORDER BY 1, 2',
                     id='range_desc_offset'),
        pytest.param('SELECT user_id, amount, sum(amount) OVER (ORDER BY user_id '
                     'GROUPS BETWEEN 1 PRECEDING AND CURRENT ROW EXCLUDE GROUP) AS total '
                     'FROM slice_source ORDER BY 1, 2', id='groups_exclude_group'),
        pytest.param('SELECT user_id, amount, count(*) OVER (ORDER BY user_id '
                     'RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW EXCLUDE TIES) AS n, '
                     'count(*) OVER (PARTITION BY user_id ROWS BETWEEN UNBOUNDED PRECEDING AND '
                     'UNBOUNDED FOLLOWING EXCLUDE CURRENT ROW) AS others FROM slice_source ORDER BY 1, 2',
                     id='exclude_ties_and_current'),
        pytest.param('SELECT user_id, amount, row_number() OVER (PARTITION BY user_id ORDER BY amount DESC) AS rn '
                     'FROM slice_source QUALIFY rn = 1 ORDER BY 1 NULLS FIRST LIMIT 3 OFFSET 1',
                     id='qualify_alias_slice'),
        pytest.param('SELECT user_id, amount FROM slice_source '
                     'QUALIFY rank() OVER (PARTITION BY user_id ORDER BY amount) = 1 ORDER BY 1, 2',
                     id='qualify_hidden_rank'),
        pytest.param('WITH ranked AS (SELECT user_id, count(*) AS n FROM slice_source WHERE amount IS NOT NULL '
                     'GROUP BY user_id HAVING count(*) > 0 QUALIFY row_number() OVER (ORDER BY count(*) DESC, user_id) '
                     '<= 3) SELECT user_id, n FROM ranked ORDER BY n DESC, user_id', id='qualify_grouped_cte'),
        pytest.param("SELECT CAST(CASE WHEN amount > 10 THEN '1' ELSE 'bad' END AS INTEGER) AS x "
                     'FROM slice_source QUALIFY row_number() OVER (ORDER BY amount DESC) = 1',
                     id='qualify_before_throwing_projection'),
        pytest.param('SELECT user_id, count(DISTINCT amount) AS n FROM slice_source WHERE user_id IS NOT NULL '
                     'GROUP BY user_id HAVING count(DISTINCT amount) > 1 ORDER BY 1', id='having_distinct'),
        pytest.param('SELECT user_id, sum(amount) AS total FROM slice_source '
                     'GROUP BY user_id HAVING total > 9 ORDER BY 1', id='having_sum_alias'),
        pytest.param("SELECT CASE WHEN amount IS NULL THEN 'empty' WHEN amount > 5 THEN 'high' ELSE 'low' END AS label, "
                     "coalesce(amount, 0) AS v FROM slice_source ORDER BY 1, 2", id='case_coalesce'),
        pytest.param('SELECT CASE WHEN user_id NOT IN (SELECT user_id FROM slice_source WHERE amount > 5) '
                     'THEN 1 WHEN user_id IN (SELECT user_id FROM slice_source WHERE amount > 5) THEN 2 '
                     'ELSE 3 END AS flag FROM slice_source ORDER BY 1', id='membership_unknown'),
        pytest.param('SELECT amount FROM slice_source WHERE amount IN (SELECT 4 UNION ALL SELECT 12) '
                     'ORDER BY 1', id='in_mixed_integer_types'),
        pytest.param('SELECT user_id, amount, row_number() OVER (PARTITION BY user_id ORDER BY amount DESC) AS rn, '
                     'rank() OVER (ORDER BY user_id) AS r, dense_rank() OVER (ORDER BY user_id) AS d '
                     'FROM slice_source ORDER BY 1, 2, 3', id='ranking_and_peers'),
        pytest.param('WITH totals AS (SELECT user_id, max(amount) AS largest FROM slice_source '
                     'GROUP BY user_id HAVING count(*) >= 2) '
                     'SELECT user_id, largest, dense_rank() OVER (ORDER BY largest DESC NULLS LAST) AS pos '
                     'FROM totals ORDER BY pos, user_id', id='guide_cte_having_rank'),
        pytest.param('SELECT user_id, CAST(percent_rank() OVER (ORDER BY user_id) * 100 AS INTEGER) AS p, '
                     'CAST(cume_dist() OVER (ORDER BY user_id) * 100 AS INTEGER) AS c '
                     'FROM slice_source ORDER BY 1', id='fractional_ranks'),
        pytest.param('SELECT amount, lag(amount, 2, 0) OVER (ORDER BY amount) AS prev, '
                     'nth_value(amount, 2) OVER (ORDER BY amount) AS second_value '
                     'FROM slice_source WHERE amount IS NOT NULL ORDER BY 1', id='explicit_positions'),
        pytest.param('SELECT user_id, amount, lag(amount) OVER (ORDER BY user_id, amount) AS prev, '
                     'lead(amount) OVER (ORDER BY user_id, amount) AS nxt '
                     'FROM slice_source WHERE amount IS NOT NULL ORDER BY 1, 2', id='lag_lead'),
        pytest.param('SELECT user_id, amount, sum(amount) OVER (PARTITION BY user_id ORDER BY amount '
                     'ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) AS rolling '
                     'FROM slice_source ORDER BY 1, 2', id='rolling_sum_rows'),
        pytest.param('SELECT user_id, amount, count(*) OVER (ORDER BY user_id) AS n, '
                     'max(amount) OVER (PARTITION BY user_id) AS m FROM slice_source ORDER BY 1, 2',
                     id='range_peers_and_partition'),
        pytest.param('SELECT user_id, first_value(amount) OVER (PARTITION BY user_id ORDER BY amount) AS lo, '
                     'last_value(amount) OVER (PARTITION BY user_id ORDER BY amount ROWS BETWEEN UNBOUNDED '
                     'PRECEDING AND UNBOUNDED FOLLOWING) AS hi FROM slice_source ORDER BY 1, 2, 3',
                     id='value_frames'),
        pytest.param('WITH q AS (SELECT user_id, amount FROM slice_source WHERE amount IS NOT NULL) '
                     'SELECT user_id FROM q UNION SELECT user_id FROM slice_source ORDER BY 1', id='cte_union'),
        pytest.param('(SELECT user_id FROM slice_source ORDER BY user_id LIMIT 3) UNION ALL '
                     'SELECT 7 UNION ALL SELECT NULL::BIGINT ORDER BY 1 NULLS FIRST LIMIT 4 OFFSET 1',
                     id='union_all_slices'),
        pytest.param('SELECT user_id FROM slice_source INTERSECT SELECT user_id FROM slice_source '
                     'WHERE amount > 5 ORDER BY 1', id='intersect'),
        pytest.param('SELECT user_id FROM slice_source INTERSECT ALL SELECT user_id FROM slice_source '
                     'WHERE amount > 3 ORDER BY 1', id='intersect_all'),
        pytest.param('SELECT user_id FROM slice_source EXCEPT SELECT user_id FROM slice_source '
                     'WHERE amount > 5 ORDER BY 1', id='except'),
        pytest.param('SELECT user_id FROM slice_source EXCEPT ALL SELECT user_id FROM slice_source '
                     'WHERE amount > 5 ORDER BY 1', id='except_all'),
    ])
    def test_analytics(self, cluster, readers, sql):
        binary, root, _, python = cluster
        expected = oracle_rows(python, [root / f'part-{i}.parquet' for i in range(2)], sql)
        assert execute(binary, readers, sql) == expected

    def test_unicode_implicit_alias_is_rejected_by_catalyst(self, cluster, readers):
        # The same data with an explicit ASCII alias is covered by text_scalars_and_nulls.
        execute(cluster[0], readers, "SELECT upper(substring('aβCd', 2, 2)), lower(substr('ABc', -2)), "
                "concat(NULL, 'A', NULL, 'b'), concat(NULL, NULL)",
                error='LCA Unicode ROOT alias case mapping')


def test_ntile_invalid_control_and_recovery(cluster, replicas):
    binary = cluster[0]
    execute(binary, replicas, 'SELECT ntile(0) OVER (ORDER BY user_id) FROM slice_source',
            error='Argument for ntile must be greater than zero')
    assert execute(binary, replicas, 'SELECT 1') == ['1']


def test_scalar_cardinality_and_recovery(cluster, replicas):
    binary = cluster[0]
    execute(binary, replicas, 'SELECT (SELECT user_id FROM slice_source)',
            error='21000: SCALAR_SUBQUERY_TOO_MANY_ROWS')
    assert execute(binary, replicas, 'SELECT (SELECT 1)') == ['1']


def test_distinct_snapshots_and_nested_authorization(cluster, replicas):
    binary = cluster[0]
    sql = ('SELECT a.user_id, a.amount, b.amount FROM slice_source a '
           'JOIN "showdb.slice_source" b ON a.user_id = b.user_id '
           'WHERE a.amount IS NOT NULL ORDER BY 1, 2, 3')
    assert 'planning_path native' in execute(binary, replicas, 'EXPLAIN ' + sql)
    # The second Catalog table contains only the even-indexed seed rows.
    assert execute(binary, replicas, sql) == ['1\t4\t4', '1\t6\t4', '2\t10\t10', '4\t-1\t12', '4\t12\t12']
    execute(binary, replicas, 'SELECT a.user_id FROM slice_source a JOIN '
            '(SELECT user_id FROM forbidden) d ON a.user_id = d.user_id', error='not authorized')
    execute(binary, replicas, 'WITH q AS (SELECT user_id FROM forbidden) '
            'SELECT * FROM slice_source WHERE user_id IN (SELECT user_id FROM q)', error='not authorized')
    execute(binary, replicas, "SELECT * FROM (SELECT * FROM read_parquet('secret')) d",
            error='registered base table')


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
