"""Independent Spark SQL grouping, sampling and aggregate cases."""

import math
import os
from pathlib import Path
import subprocess
import sys


def sum_numeric_types(binary, settings, db):
    numeric_sum = subprocess.run(
        [str(binary), 'frontend', 'spark-sql', '-e',
         "SELECT SUM(f), SUM(d), TYPEOF(SUM(f)), TYPEOF(SUM(d)) "
         "FROM VALUES (1.25F, 1.25BD), (2.00F, 2.00BD), (NULL, NULL) AS t(f,d); "
         "SELECT SUM(CAST(amount AS FLOAT)) OVER (PARTITION BY user_id), "
         "SUM(CAST(amount AS DECIMAL(4,2))) OVER (PARTITION BY user_id) "
         "FROM slice_source WHERE user_id = 1"],
        env=settings, capture_output=True, text=True, timeout=30)
    assert numeric_sum.returncode == 0 and numeric_sum.stdout.splitlines() == [
        '3.25\t3.25\tdouble\tdecimal(13,2)', '10.0\t10.00', '10.0\t10.00',
    ], (numeric_sum.stdout, numeric_sum.stderr)


def avg_numeric_types(binary, settings, db):
    numeric_average = subprocess.run(
        [str(binary), 'frontend', 'spark-sql', '-e',
         "SELECT AVG(f), AVG(s), TYPEOF(AVG(f)), TYPEOF(AVG(s)) "
         "FROM VALUES (1.5F, '1.0'), (2.5F, '3e0'), (NULL, NULL) AS t(f,s); "
         "SELECT AVG(CAST(amount AS DOUBLE)) OVER (PARTITION BY user_id) "
         "FROM slice_source WHERE user_id = 1"],
        env=settings, capture_output=True, text=True, timeout=30)
    assert numeric_average.returncode == 0 and numeric_average.stdout.splitlines() == [
        '2.0\t2.0\tdouble\tdouble', '5.0', '5.0',
    ], (numeric_average.stdout, numeric_average.stderr)


def deterministic_row_sample(binary, settings, db):
    sampled = subprocess.run(
        [str(binary), 'frontend', 'spark-sql', '-e',
         "SELECT COUNT(*) FROM slice_source TABLESAMPLE (2 + 1 ROWS); "
         "SELECT COUNT(*) FROM slice_source TABLESAMPLE (0 ROWS); "
         "SELECT v FROM (SELECT 7 AS x UNION ALL SELECT 7) TABLESAMPLE (1 ROWS) "
         "REPEATABLE (17) AS t(v) WHERE v = 7; "
         "WITH t AS (SELECT 5 AS n UNION ALL SELECT 5) "
         "SELECT t.n FROM t TABLESAMPLE (1 ROWS)"],
        env=settings, capture_output=True, text=True, timeout=30)
    assert sampled.returncode == 0 and sampled.stdout.splitlines() == [
        "3", "0", "7", "5",
    ], (sampled.stdout, sampled.stderr)


def count_if(binary, settings, db):
    conditional_counts = subprocess.run(
        [str(binary), 'frontend', 'spark-sql', '-e',
         "SELECT COUNT_IF(amount > 0), COUNT_IF(amount > 4) FILTER (WHERE user_id = 1), COUNT_IF(NULL) "
         "FROM slice_source WHERE user_id = 1; "
         "SELECT COUNT_IF(amount > 0) FROM slice_source WHERE user_id = 999; "
         "SELECT user_id, COUNT_IF(amount > 0) AS positives FROM slice_source "
         "WHERE user_id IN (3,4) GROUP BY user_id ORDER BY user_id; "
         "SELECT amount, COUNT_IF(amount > 5) OVER () AS n FROM slice_source WHERE user_id = 1 ORDER BY amount; "
         "DESCRIBE QUERY SELECT COUNT_IF(amount > 5) AS n FROM slice_source"],
        env=settings, capture_output=True, text=True, timeout=30)
    assert conditional_counts.returncode == 0 and conditional_counts.stdout.splitlines() == [
        '2\t1\t0', '0', '3\t0', '4\t1', '4\t1', '6\t1', 'n\tbigint\t' + r'\N',
    ], (conditional_counts.stdout, conditional_counts.stderr)


def count_if_boolean_required(binary, settings, db):
    bad_count_if = subprocess.run(
        [str(binary), 'frontend', 'spark-sql', '-e', "SELECT COUNT_IF(1)"],
        env=settings, capture_output=True, text=True, timeout=30)
    assert bad_count_if.returncode != 0 and "COUNT_IF requires a BOOLEAN operand" in bad_count_if.stderr, (
        bad_count_if.stdout, bad_count_if.stderr)


def boolean_aggregates(binary, settings, db):
    boolean_aggregates = subprocess.run(
        [str(binary), 'frontend', 'spark-sql', '-e',
         "SELECT EVERY(amount > 0), SOME(amount > 0), ANY(amount > 0), BOOL_AND(amount > 0), BOOL_OR(amount > 0) "
         "FROM slice_source WHERE user_id = 4; "
         "SELECT BOOL_AND(amount > 0), BOOL_OR(amount > 0) FROM slice_source WHERE user_id = 999; "
         "SELECT user_id, BOOL_AND(amount > 0), BOOL_OR(amount > 0) FILTER (WHERE amount < 0) "
         "FROM slice_source WHERE user_id IN (3,4) GROUP BY user_id ORDER BY user_id; "
         "SELECT amount, EVERY(amount > 0) OVER (), ANY(amount > 0) OVER () "
         "FROM slice_source WHERE user_id = 4 ORDER BY amount; "
         "DESCRIBE QUERY SELECT EVERY(amount > 0) FROM slice_source"],
        env=settings, capture_output=True, text=True, timeout=30)
    assert boolean_aggregates.returncode == 0 and boolean_aggregates.stdout.splitlines() == [
        'false\ttrue\ttrue\tfalse\ttrue', r'\N' + '\t' + r'\N',
        '3\t' + r'\N' + '\t' + r'\N', '4\tfalse\tfalse',
        '-1\tfalse\ttrue', '12\tfalse\ttrue', 'every(amount > 0)\tboolean\t' + r'\N',
    ], (boolean_aggregates.stdout, boolean_aggregates.stderr)


def dispersion_and_small_groups(binary, settings, db):
    moments = subprocess.run(
        [str(binary), 'frontend', 'spark-sql', '-e',
         "SELECT STD(amount), STDDEV(amount), STDDEV_SAMP(amount), STDDEV_POP(amount), "
         "VARIANCE(amount), VAR_SAMP(amount), VAR_POP(amount) FROM slice_source WHERE user_id = 1; "
         "SELECT user_id, STDDEV_SAMP(amount), STDDEV_POP(amount), VAR_SAMP(amount), VAR_POP(amount) "
         "FROM slice_source WHERE user_id IN (2,3) GROUP BY user_id ORDER BY user_id; "
         "SELECT VAR_SAMP(amount), VAR_POP(amount) FROM slice_source WHERE user_id = 999; "
         "SELECT VAR_POP(DISTINCT a), VAR_SAMP(a) FILTER (WHERE a <> '6') "
         "FROM VALUES ('4'), ('4'), ('6') AS t(a); "
         "SELECT amount, VAR_POP(amount) OVER () FROM slice_source WHERE user_id = 1 ORDER BY amount; "
         "DESCRIBE QUERY SELECT VARIANCE(amount) FROM slice_source"],
        env=settings, capture_output=True, text=True, timeout=30)
    assert moments.returncode == 0, (moments.stdout, moments.stderr)
    first, *boundaries = moments.stdout.splitlines()
    assert [float(value) for value in first.split('\t')] == [2 ** 0.5] * 3 + [1., 2., 2., 1.], first
    null = r'\N'
    assert boundaries == [
        f'2\t{null}\t0.0\t{null}\t0.0', f'3\t{null}\t{null}\t{null}\t{null}',
        f'{null}\t{null}', '1.0\t0.0', '4\t1.0', '6\t1.0', f'variance(amount)\tdouble\t{null}',
    ], (moments.stdout, moments.stderr)


def legacy_variance(binary, settings, db):
    null = r'\N'
    legacy_moments = subprocess.run(
        [str(binary), 'frontend', 'spark-sql', '-e',
         "SET spark.sql.legacy.statisticalAggregate; "
         "SET spark.sql.legacy.statisticalAggregate=true; "
         "SELECT STD(amount), VARIANCE(amount), STDDEV_POP(amount), VAR_POP(amount) "
         "FROM slice_source WHERE user_id = 2; "
         "SELECT STDDEV_SAMP(amount), VAR_SAMP(amount) FROM slice_source WHERE user_id = 999; "
         "SELECT STDDEV(amount) OVER (), VAR_SAMP(amount) OVER () "
         "FROM slice_source WHERE user_id = 2 AND amount IS NOT NULL; "
         "RESET spark.sql.legacy.statisticalAggregate; "
         "SELECT STD(amount), VARIANCE(amount) FROM slice_source WHERE user_id = 2"],
        env=settings, capture_output=True, text=True, timeout=30)
    assert legacy_moments.returncode == 0 and legacy_moments.stdout.splitlines() == [
        'spark.sql.legacy.statisticalAggregate\tfalse', 'spark.sql.legacy.statisticalAggregate\ttrue',
        'NaN\tNaN\t0.0\t0.0', f'{null}\t{null}', 'NaN\tNaN', f'{null}\t{null}',
    ], (legacy_moments.stdout, legacy_moments.stderr)


def paired_moments(binary, settings, db):
    null = r'\N'
    paired = subprocess.run(
        [str(binary), 'frontend', 'spark-sql', '-e',
         "SELECT CORR(amount, amount), COVAR_SAMP(amount, amount), COVAR_POP(amount, amount) "
         "FROM slice_source WHERE user_id = 1; "
         "SELECT CORR(DISTINCT x, y), COVAR_POP(DISTINCT x, y) "
         "FROM VALUES (1D,1D), (1D,1D), (3D,3D), (9D,NULL), (NULL,9D) AS t(x,y); "
         "SELECT COVAR_SAMP(x, y) FILTER (WHERE x <> '3') "
         "FROM VALUES ('1',1), ('1',1), ('3',3), ('9',NULL), (NULL,9) AS t(x,y); "
         "SELECT user_id, CORR(amount, amount), COVAR_SAMP(amount, amount), COVAR_POP(amount, amount) "
         "FROM slice_source WHERE user_id IN (2,3) GROUP BY user_id ORDER BY user_id; "
         "SET spark.sql.legacy.statisticalAggregate=true; "
         "SELECT CORR(amount, amount), COVAR_SAMP(amount, amount) FROM slice_source WHERE user_id = 2; "
         "SELECT CORR(amount, amount), COVAR_SAMP(amount, amount) FROM slice_source WHERE user_id = 999; "
         "SELECT CORR(amount, amount) OVER (), COVAR_SAMP(amount, amount) OVER () "
         "FROM slice_source WHERE user_id = 2 AND amount IS NOT NULL"],
        env=settings, capture_output=True, text=True, timeout=30)
    assert paired.returncode == 0 and paired.stdout.splitlines() == [
        '1.0	2.0	1.0', '1.0\t1.0', '0.0', f'2	{null}	{null}	0.0', f'3	{null}	{null}	{null}',
        'spark.sql.legacy.statisticalAggregate	true', 'NaN	NaN', f'{null}	{null}', 'NaN	NaN',
    ], (paired.stdout, paired.stderr)


def skewness_and_kurtosis(binary, settings, db):
    null = r'\N'
    higher_moments = subprocess.run(
        [str(binary), 'frontend', 'spark-sql', '-e',
         "SELECT SKEWNESS(x), KURTOSIS(x) FROM VALUES (-10), (-20), (100), (1000), (NULL) AS t(x); "
         "SELECT SKEWNESS(amount), KURTOSIS(amount) FROM slice_source WHERE user_id = 1; "
         "SELECT SKEWNESS(x), KURTOSIS(x) FROM VALUES ('4'), ('4'), (NULL) AS t(x); "
         "SELECT KURTOSIS(amount) OVER () FROM slice_source WHERE user_id = 1 ORDER BY amount; "
         "SET spark.sql.legacy.statisticalAggregate=true; "
         "SELECT SKEWNESS(x), KURTOSIS(x) FROM VALUES (4), (4), (NULL) AS t(x); "
         "SELECT SKEWNESS(amount), KURTOSIS(amount) FROM slice_source WHERE user_id = 999; "
         "RESET spark.sql.legacy.statisticalAggregate; "
         "DESCRIBE QUERY SELECT SKEWNESS(amount), KURTOSIS(amount) FROM slice_source"],
        env=settings, capture_output=True, text=True, timeout=30)
    assert higher_moments.returncode == 0, (higher_moments.stdout, higher_moments.stderr)
    upstream_example, *higher_boundaries = higher_moments.stdout.splitlines()
    assert all(abs(float(actual) - expected) < 1e-12 for actual, expected in
               zip(upstream_example.split('\t'), (1.1135657469022011, -0.7014368047529627), strict=True)), (
        higher_moments.stdout, higher_moments.stderr)
    assert higher_boundaries == [
        '0.0\t-2.0', f'{null}\t{null}', '-2.0', '-2.0',
        'spark.sql.legacy.statisticalAggregate\ttrue', 'NaN\tNaN', f'{null}\t{null}',
        f'skewness(amount)\tdouble\t{null}', f'kurtosis(amount)\tdouble\t{null}',
    ], (higher_moments.stdout, higher_moments.stderr)


def regression_aggregates(binary, settings, db):
    null = r'\N'
    regression = subprocess.run(
        [str(binary), 'frontend', 'spark-sql', '-e',
         "SELECT REGR_COUNT(y,x), REGR_AVGX(y,x), REGR_AVGY(y,x), REGR_SLOPE(y,x), "
         "REGR_INTERCEPT(y,x), REGR_R2(y,x), REGR_SXX(y,x), REGR_SYY(y,x), REGR_SXY(y,x) "
         "FROM VALUES (3,1), (7,3), (NULL,9), (9,NULL) AS t(y,x); "
         "SELECT REGR_COUNT(a,b), REGR_AVGX(a,b), REGR_SXX(a,b), REGR_R2(a,b) "
         "FROM VALUES (1,NULL), (NULL,2) AS t(a,b); "
         "SELECT REGR_R2(y,x), REGR_R2(x,y), REGR_SLOPE(x,y), REGR_INTERCEPT(x,y) FROM VALUES (4,1), (4,3) AS t(y,x); "
         "SELECT REGR_COUNT(DISTINCT y,x) FROM VALUES (9007199254740992L,1), (9007199254740993L,1) AS t(y,x); "
         "SELECT amount, REGR_COUNT(amount, amount) OVER (), REGR_SLOPE(amount + 1, amount) OVER () "
         "FROM slice_source WHERE user_id = 1 ORDER BY amount; "
         "SELECT amount, REGR_SLOPE(amount, user_id) OVER (), REGR_INTERCEPT(amount, user_id) OVER () "
         "FROM slice_source WHERE user_id = 1 ORDER BY amount; "
         "DESCRIBE QUERY SELECT REGR_COUNT(amount, user_id) FROM slice_source"],
        env=settings, capture_output=True, text=True, timeout=30)
    assert regression.returncode == 0 and regression.stdout.splitlines() == [
        '2\t2.0\t5.0\t2.0\t1.0\t1.0\t2.0\t8.0\t4.0',
        f'0\t{null}\t{null}\t{null}', f'{null}\t1.0\t{null}\t{null}', '2',
        '4\t2\t1.0', '6\t2\t1.0', f'4\t{null}\t{null}', f'6\t{null}\t{null}',
        f'regr_count(amount, user_id)\tbigint\t{null}',
    ], (regression.stdout, regression.stderr)


def integer_bit_aggregates(binary, settings, db):
    null = r'\N'
    bit_aggregates = subprocess.run(
        [str(binary), 'frontend', 'spark-sql', '-e',
         "SELECT BIT_AND(amount), BIT_OR(amount), BIT_XOR(amount) FROM slice_source WHERE user_id = 1; "
         "SELECT BIT_AND(x), BIT_OR(x), BIT_XOR(x), BIT_XOR(DISTINCT x) "
         "FROM VALUES (3), (5), (5), (NULL) AS t(x); "
         "SELECT BIT_AND(x) FILTER (WHERE x < 0), BIT_XOR(NULL) FROM VALUES (3), (5) AS t(x); "
         "SELECT BIT_AND(amount), BIT_OR(amount), BIT_XOR(amount) FROM slice_source WHERE user_id = 999; "
         "SELECT amount, BIT_XOR(amount) OVER (ORDER BY amount) "
         "FROM slice_source WHERE user_id = 1 ORDER BY amount; "
         "DESCRIBE QUERY SELECT BIT_AND(3Y) AS a, BIT_OR(5S) AS b, BIT_XOR(NULL) AS c, BIT_AND(3L) AS d"],
        env=settings, capture_output=True, text=True, timeout=30)
    assert bit_aggregates.returncode == 0 and bit_aggregates.stdout.splitlines() == [
        '4\t6\t2', '1\t7\t3\t6', f'{null}\t{null}', f'{null}\t{null}\t{null}', '4\t4', '6\t2',
        f'a\ttinyint\t{null}', f'b\tsmallint\t{null}', f'c\tint\t{null}', f'd\tbigint\t{null}',
    ], (bit_aggregates.stdout, bit_aggregates.stderr)


def first_last_any_value(binary, settings, db):
    null = r'\N'
    first_last = subprocess.run(
        [str(binary), 'frontend', 'spark-sql', '-e',
         "SELECT user_id, FIRST(amount IGNORE NULLS), LAST(amount IGNORE NULLS), ANY_VALUE(amount IGNORE NULLS) "
         "FROM slice_source WHERE user_id IN (2,3) GROUP BY user_id ORDER BY user_id; "
         "SELECT FIRST_VALUE(amount, true), LAST_VALUE(amount) FROM slice_source WHERE user_id = 999; "
         "SELECT amount, FIRST_VALUE(amount) OVER w, FIRST_VALUE(amount) IGNORE NULLS OVER w, "
         "LAST(amount IGNORE NULLS) OVER w, ANY_VALUE(amount, true) OVER w "
         "FROM slice_source WHERE user_id = 2 "
         "WINDOW w AS (ORDER BY amount NULLS FIRST ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) "
         "ORDER BY amount NULLS FIRST"],
        env=settings, capture_output=True, text=True, timeout=30)
    assert first_last.returncode == 0 and first_last.stdout.splitlines() == [
        '2\t10\t10\t10', f'3\t{null}\t{null}\t{null}', f'{null}\t{null}',
        f'{null}\t{null}\t{null}\t{null}\t{null}', f'10\t{null}\t10\t10\t10',
    ], (first_last.stdout, first_last.stderr)


def variance_rejects_boolean(binary, settings, db):
    bad_moment = subprocess.run(
        [str(binary), 'frontend', 'spark-sql', '-e', "SELECT VAR_POP(TRUE)"],
        env=settings, capture_output=True, text=True, timeout=30)
    assert bad_moment.returncode != 0 and "requires an operand coercible to DOUBLE" in bad_moment.stderr, (
        bad_moment.stdout, bad_moment.stderr)


def hidden_group_sort(binary, settings, db):
    hidden_group_sort = subprocess.run(
        [str(binary), 'frontend', 'spark-sql', '-e',
         "SELECT b FROM VALUES (2,'a'), (1,'z'), (2,'a') AS t(a,b) GROUP BY a,b ORDER BY a; "
         "SELECT COUNT(*) AS n FROM VALUES (2), (1), (2) AS t(a) GROUP BY ROLLUP(a) ORDER BY a NULLS FIRST; "
         "SELECT a FROM VALUES (2), (1), (2) AS t(a) GROUP BY a ORDER BY COUNT(*) DESC, a; "
         "SELECT a, COUNT(*) AS n FROM VALUES (2), (1), (2) AS t(a) GROUP BY a ORDER BY 0 - COUNT(*); "
         "SELECT a FROM VALUES (1,9), (2,1), (2,2) AS t(a,b) GROUP BY a ORDER BY SUM(b); "
         "SELECT COUNT(*) AS n FROM VALUES (2), (1), (2) AS t(a) "
         "GROUP BY ROLLUP(a) ORDER BY GROUPING(a), n DESC; "
         "SELECT COUNT(*) AS n FROM VALUES (2), (1), (2) AS t(a) "
         "GROUP BY ROLLUP(a) ORDER BY GROUPING_ID() DESC, n ASC"],
        env=settings, capture_output=True, text=True, timeout=30)
    assert hidden_group_sort.returncode == 0 and hidden_group_sort.stdout.splitlines() == [
        'z', 'a', '3', '1', '2', '2', '1', '2\t2', '1\t1', '2', '1', '2', '1', '3', '3', '1', '2',
    ], (hidden_group_sort.stdout, hidden_group_sort.stderr)


def rejects_invalid_sort_key(binary, settings, db):
    invalid_group_sort = subprocess.run(
        [str(binary), 'frontend', 'spark-sql', '-e',
         "SELECT COUNT(*) FROM VALUES (1,2) AS t(a,b) GROUP BY a ORDER BY b"],
        env=settings, capture_output=True, text=True, timeout=30)
    assert invalid_group_sort.returncode != 0 and "ORDER BY requires" in invalid_group_sort.stderr, (
        invalid_group_sort.stdout, invalid_group_sort.stderr)


def disabled_group_by_ordinal(binary, settings, db):
    sql = ("SET spark.sql.groupByOrdinal=false; "
           "SELECT COUNT(*) FROM slice_source GROUP BY GROUPING SETS ((1), ()); "
           "RESET spark.sql.groupByOrdinal; SET spark.sql.groupByOrdinal")
    spark = subprocess.run([str(binary), 'frontend', 'spark-sql', '-e', sql], env=settings,
                           capture_output=True, text=True, timeout=30)
    assert spark.returncode == 0 and spark.stdout.splitlines() == [
        "spark.sql.groupByOrdinal\tfalse", "10", "10", "spark.sql.groupByOrdinal\ttrue"], (
        sql, spark.stdout, spark.stderr)


def legacy_appended_grouping_id(binary, settings, db):
    key = "spark.sql.legacy.groupingIdWithAppendedUserGroupBy"
    query = ("SELECT GROUPING_ID() AS g, COUNT(*) AS n FROM slice_source "
             "GROUP BY user_id, amount GROUPING SETS ((amount), ())")
    sql = f"SET {key}=true; {query}; RESET {key}; SET {key}; {query}"
    spark = subprocess.run([str(binary), 'frontend', 'spark-sql', '-e', sql], env=settings,
                           capture_output=True, text=True, timeout=30)
    legacy_rows = sorted(f"{gid}\t{count}" for gid, count in db.execute(
        "SELECT GROUPING_ID(amount, user_id), COUNT(*) FROM slice_source "
        "GROUP BY GROUPING SETS ((amount), (user_id), ())").fetchall() if gid != 2)
    default_rows = sorted(f"{2 if gid == '1' else 3}\t{count}"
                          for gid, count in (row.split('\t') for row in legacy_rows))
    lines = spark.stdout.splitlines()
    assert spark.returncode == 0 and lines[:1] == [f"{key}\ttrue"], (sql, spark.stdout, spark.stderr)
    assert sorted(lines[1:1 + len(legacy_rows)]) == legacy_rows, (sql, lines, legacy_rows)
    assert lines[1 + len(legacy_rows)] == f"{key}\tfalse", (sql, lines)
    assert sorted(lines[2 + len(legacy_rows):]) == default_rows, (sql, lines, default_rows)


def legacy_integer_grouping_id(binary, settings, db):
    key = "spark.sql.legacy.integerGroupingId"
    query = ("SELECT GROUPING_ID() AS g, GROUPING(user_id) AS omitted "
             "FROM slice_source GROUP BY GROUPING SETS ((user_id), ())")
    describe = f"DESCRIBE QUERY {query}"
    sql = f"{describe}; SET {key}=true; {describe}; RESET {key}; {describe}"
    spark = subprocess.run([str(binary), 'frontend', 'spark-sql', '-e', sql], env=settings,
                           capture_output=True, text=True, timeout=30)
    default_schema = [r"g" + "\tbigint\t" + r"\N", "omitted\ttinyint\t" + r"\N"]
    legacy_schema = ["g\tint\t" + r"\N", default_schema[1]]
    assert spark.returncode == 0 and spark.stdout.splitlines() == [
        *default_schema, f"{key}\ttrue", *legacy_schema, *default_schema], (sql, spark.stdout, spark.stderr)


def aliases_and_source_column_precedence(binary, settings, db):
    key = "spark.sql.groupByAliases"
    query = ("SELECT user_id + 1 AS user_id, COUNT(*) AS n FROM slice_source "
             "GROUP BY user_id ORDER BY user_id NULLS LAST")
    alias_query = ("SELECT user_id + 1 AS k, COUNT(*) AS n FROM slice_source "
                   "GROUP BY k ORDER BY k NULLS LAST")
    sql = f"{query}; SET {key}=false; {query}; RESET {key}; SET {key}; {alias_query}"
    expected = ["\t".join((r"\N" if value is None else str(value), str(count)))
                for value, count in db.execute(query).fetchall()]
    spark = subprocess.run([str(binary), 'frontend', 'spark-sql', '-e', sql], env=settings,
                           capture_output=True, text=True, timeout=30)
    assert spark.returncode == 0 and spark.stdout.splitlines() == [
        *expected, f"{key}\tfalse", *expected, f"{key}\ttrue", *expected], (sql, spark.stdout, spark.stderr)


def constant_alias_in_group_key(binary, settings, db):
    query = "SELECT MAX(col1), 3 as abc FROM VALUES(1),(2),(3),(4) GROUP BY col1 % abc"
    spark = subprocess.run([str(binary), 'frontend', 'spark-sql', '-e', query], env=settings,
                           capture_output=True, text=True, timeout=30)
    assert spark.returncode == 0 and sorted(spark.stdout.splitlines()) == [
        "2\t3", "3\t3", "4\t3"], (query, spark.stdout, spark.stderr)


def constant_alias_in_grouping_sets(binary, settings, db):
    query = ("SELECT COUNT(*) AS n, 3 AS k FROM slice_source "
             "GROUP BY GROUPING SETS ((user_id % k), ())")
    expected = sorted(f"{count}\t{k}" for count, k in db.execute(
        query.replace("user_id % k", "user_id % 3")).fetchall())
    spark = subprocess.run([str(binary), 'frontend', 'spark-sql', '-e', query], env=settings,
                           capture_output=True, text=True, timeout=30)
    assert spark.returncode == 0 and sorted(spark.stdout.splitlines()) == expected, (
        query, expected, spark.stdout, spark.stderr)


def negative_row_count(binary, settings, db):
    (sample, diagnostic) = (("-1 ROWS", "42K0E: [INVALID_LIMIT_LIKE_EXPRESSION.IS_NEGATIVE]"))
    failed_sample = subprocess.run(
        [str(binary), 'frontend', 'spark-sql', '-e', f"SELECT * FROM slice_source TABLESAMPLE ({sample})"],
        env=settings, capture_output=True, text=True, timeout=30)
    assert failed_sample.returncode != 0 and not failed_sample.stdout and diagnostic in failed_sample.stderr, (
        sample, failed_sample.stdout, failed_sample.stderr)


def null_row_count(binary, settings, db):
    (sample, diagnostic) = (("CAST(NULL AS INT) ROWS", "42K0E: [INVALID_LIMIT_LIKE_EXPRESSION.IS_NULL]"))
    failed_sample = subprocess.run(
        [str(binary), 'frontend', 'spark-sql', '-e', f"SELECT * FROM slice_source TABLESAMPLE ({sample})"],
        env=settings, capture_output=True, text=True, timeout=30)
    assert failed_sample.returncode != 0 and not failed_sample.stdout and diagnostic in failed_sample.stderr, (
        sample, failed_sample.stdout, failed_sample.stderr)


def fractional_row_count(binary, settings, db):
    (sample, diagnostic) = (("1.5 ROWS", "42K0E: [INVALID_LIMIT_LIKE_EXPRESSION.DATA_TYPE]"))
    failed_sample = subprocess.run(
        [str(binary), 'frontend', 'spark-sql', '-e', f"SELECT * FROM slice_source TABLESAMPLE ({sample})"],
        env=settings, capture_output=True, text=True, timeout=30)
    assert failed_sample.returncode != 0 and not failed_sample.stdout and diagnostic in failed_sample.stderr, (
        sample, failed_sample.stdout, failed_sample.stderr)


def unsupported_percent(binary, settings, db):
    (sample, diagnostic) = (("10 PERCENT", "requires a row count followed by ROWS"))
    failed_sample = subprocess.run(
        [str(binary), 'frontend', 'spark-sql', '-e', f"SELECT * FROM slice_source TABLESAMPLE ({sample})"],
        env=settings, capture_output=True, text=True, timeout=30)
    assert failed_sample.returncode != 0 and not failed_sample.stdout and diagnostic in failed_sample.stderr, (
        sample, failed_sample.stdout, failed_sample.stderr)


def group_by_all_mixed_aggregate(binary, settings, db):
    (sql, diagnostic) = (("SELECT id + COUNT(*) FROM VALUES (1), (2) AS t(id) GROUP BY ALL",
             "42803: [UNRESOLVED_ALL_IN_GROUP_BY]"))
    unresolved_group = subprocess.run(
        [str(binary), 'frontend', 'spark-sql', '-e', sql],
        env=settings, capture_output=True, text=True, timeout=30)
    assert unresolved_group.returncode != 0 and not unresolved_group.stdout and diagnostic in unresolved_group.stderr, (
        sql, unresolved_group.stdout, unresolved_group.stderr)


def group_by_all_nested_expression(binary, settings, db):
    (sql, diagnostic) = (("SELECT (id + id) / 2 + COUNT(*) * 2 FROM VALUES (1), (2) AS t(id) GROUP BY ALL",
             "42803: [UNRESOLVED_ALL_IN_GROUP_BY]"))
    unresolved_group = subprocess.run(
        [str(binary), 'frontend', 'spark-sql', '-e', sql],
        env=settings, capture_output=True, text=True, timeout=30)
    assert unresolved_group.returncode != 0 and not unresolved_group.stdout and diagnostic in unresolved_group.stderr, (
        sql, unresolved_group.stdout, unresolved_group.stderr)


def group_by_all_missing_column(binary, settings, db):
    (sql, diagnostic) = (("SELECT id + COUNT(*), k FROM VALUES (1, 2) AS t(id,k) GROUP BY ALL",
             "projected column must appear in GROUP BY"))
    unresolved_group = subprocess.run(
        [str(binary), 'frontend', 'spark-sql', '-e', sql],
        env=settings, capture_output=True, text=True, timeout=30)
    assert unresolved_group.returncode != 0 and not unresolved_group.stdout and diagnostic in unresolved_group.stderr, (
        sql, unresolved_group.stdout, unresolved_group.stderr)


def group_by_all_unknown_column(binary, settings, db):
    (sql, diagnostic) = (("SELECT non_exist FROM VALUES (1) AS t(id) GROUP BY ALL", "unknown column: non_exist"))
    unresolved_group = subprocess.run(
        [str(binary), 'frontend', 'spark-sql', '-e', sql],
        env=settings, capture_output=True, text=True, timeout=30)
    assert unresolved_group.returncode != 0 and not unresolved_group.stdout and diagnostic in unresolved_group.stderr, (
        sql, unresolved_group.stdout, unresolved_group.stderr)


def bit_rejects_double(binary, settings, db):
    invalid_bit_input = ("1.5D")
    invalid_bit = subprocess.run(
        [str(binary), 'frontend', 'spark-sql', '-e', f"SELECT BIT_XOR({invalid_bit_input})"],
        env=settings, capture_output=True, text=True, timeout=30)
    assert invalid_bit.returncode != 0 and "bit aggregate requires an integral operand" in invalid_bit.stderr, (
        invalid_bit.stdout, invalid_bit.stderr)


def bit_rejects_string(binary, settings, db):
    invalid_bit_input = ("'3'")
    invalid_bit = subprocess.run(
        [str(binary), 'frontend', 'spark-sql', '-e', f"SELECT BIT_XOR({invalid_bit_input})"],
        env=settings, capture_output=True, text=True, timeout=30)
    assert invalid_bit.returncode != 0 and "bit aggregate requires an integral operand" in invalid_bit.stderr, (
        invalid_bit.stdout, invalid_bit.stderr)


def computed_key(binary, settings, db):
    (sql, oracle) = (("SELECT user_id + 1 AS k, COUNT(*) AS n FROM slice_source GROUP BY user_id + 1", None))
    expected = sorted('\t'.join(r'\N' if value is None else
                                str(value).lower() if isinstance(value, bool) else str(value) for value in row)
                      for row in db.execute(oracle or sql).fetchall())
    spark = subprocess.run([str(binary), 'frontend', 'spark-sql', '-e', sql], env=settings,
                           capture_output=True, text=True, timeout=30)
    assert spark.returncode == 0 and sorted(spark.stdout.splitlines()) == expected, (
        sql, expected, spark.stdout, spark.stderr)


def computed_having(binary, settings, db):
    (sql, oracle) = (("SELECT (user_id + 1) * 2 AS k, COUNT(*) AS n FROM slice_source "
                 "GROUP BY user_id + 1 HAVING user_id + 1 > 2", None))
    expected = sorted('\t'.join(r'\N' if value is None else
                                str(value).lower() if isinstance(value, bool) else str(value) for value in row)
                      for row in db.execute(oracle or sql).fetchall())
    spark = subprocess.run([str(binary), 'frontend', 'spark-sql', '-e', sql], env=settings,
                           capture_output=True, text=True, timeout=30)
    assert spark.returncode == 0 and sorted(spark.stdout.splitlines()) == expected, (
        sql, expected, spark.stdout, spark.stderr)


def projection_alias(binary, settings, db):
    (sql, oracle) = (("SELECT user_id + 1 AS k, COUNT(*) AS n FROM slice_source GROUP BY k", None))
    expected = sorted('\t'.join(r'\N' if value is None else
                                str(value).lower() if isinstance(value, bool) else str(value) for value in row)
                      for row in db.execute(oracle or sql).fetchall())
    spark = subprocess.run([str(binary), 'frontend', 'spark-sql', '-e', sql], env=settings,
                           capture_output=True, text=True, timeout=30)
    assert spark.returncode == 0 and sorted(spark.stdout.splitlines()) == expected, (
        sql, expected, spark.stdout, spark.stderr)


def boolean_key(binary, settings, db):
    (sql, oracle) = (("SELECT user_id > 2 AS k, COUNT(*) AS n FROM slice_source GROUP BY user_id > 2", None))
    expected = sorted('\t'.join(r'\N' if value is None else
                                str(value).lower() if isinstance(value, bool) else str(value) for value in row)
                      for row in db.execute(oracle or sql).fetchall())
    spark = subprocess.run([str(binary), 'frontend', 'spark-sql', '-e', sql], env=settings,
                           capture_output=True, text=True, timeout=30)
    assert spark.returncode == 0 and sorted(spark.stdout.splitlines()) == expected, (
        sql, expected, spark.stdout, spark.stderr)


def rollup_computed_key(binary, settings, db):
    (sql, oracle) = (("SELECT user_id + 1 AS k, GROUPING(user_id + 1) AS g, COUNT(*) AS n "
                 "FROM slice_source GROUP BY ROLLUP(user_id + 1)", None))
    expected = sorted('\t'.join(r'\N' if value is None else
                                str(value).lower() if isinstance(value, bool) else str(value) for value in row)
                      for row in db.execute(oracle or sql).fetchall())
    spark = subprocess.run([str(binary), 'frontend', 'spark-sql', '-e', sql], env=settings,
                           capture_output=True, text=True, timeout=30)
    assert spark.returncode == 0 and sorted(spark.stdout.splitlines()) == expected, (
        sql, expected, spark.stdout, spark.stderr)


def cube_coalesced_key(binary, settings, db):
    (sql, oracle) = (("SELECT COALESCE(user_id, 0L) AS k, GROUPING_ID() AS g, COUNT(*) AS n "
                 "FROM slice_source GROUP BY CUBE(k)",
                 "SELECT COALESCE(user_id, 0) AS k, GROUPING_ID(COALESCE(user_id, 0)) AS g, COUNT(*) AS n "
                 "FROM slice_source GROUP BY CUBE(COALESCE(user_id, 0))"))
    expected = sorted('\t'.join(r'\N' if value is None else
                                str(value).lower() if isinstance(value, bool) else str(value) for value in row)
                      for row in db.execute(oracle or sql).fetchall())
    spark = subprocess.run([str(binary), 'frontend', 'spark-sql', '-e', sql], env=settings,
                           capture_output=True, text=True, timeout=30)
    assert spark.returncode == 0 and sorted(spark.stdout.splitlines()) == expected, (
        sql, expected, spark.stdout, spark.stderr)


def grouped_computed_and_boolean_keys(binary, settings, db):
    (sql, oracle) = (("SELECT user_id + 1 AS k, amount > 0 AS positive, COUNT(*) AS n "
                 "FROM slice_source GROUP BY user_id + 1, GROUPING SETS ((amount > 0), ())", None))
    expected = sorted('\t'.join(r'\N' if value is None else
                                str(value).lower() if isinstance(value, bool) else str(value) for value in row)
                      for row in db.execute(oracle or sql).fetchall())
    spark = subprocess.run([str(binary), 'frontend', 'spark-sql', '-e', sql], env=settings,
                           capture_output=True, text=True, timeout=30)
    assert spark.returncode == 0 and sorted(spark.stdout.splitlines()) == expected, (
        sql, expected, spark.stdout, spark.stderr)


def rollup_ordinal(binary, settings, db):
    (sql, oracle) = (("SELECT user_id + 1 AS k, COUNT(*) AS n FROM slice_source GROUP BY ROLLUP(1)",
                 "SELECT user_id + 1 AS k, COUNT(*) AS n FROM slice_source GROUP BY ROLLUP(user_id + 1)"))
    expected = sorted('\t'.join(r'\N' if value is None else
                                str(value).lower() if isinstance(value, bool) else str(value) for value in row)
                      for row in db.execute(oracle or sql).fetchall())
    spark = subprocess.run([str(binary), 'frontend', 'spark-sql', '-e', sql], env=settings,
                           capture_output=True, text=True, timeout=30)
    assert spark.returncode == 0 and sorted(spark.stdout.splitlines()) == expected, (
        sql, expected, spark.stdout, spark.stderr)


def cube_ordinals(binary, settings, db):
    (sql, oracle) = (("SELECT user_id + 1 AS k, amount AS a, COUNT(*) AS n FROM slice_source GROUP BY 1, 2 WITH CUBE",
                 "SELECT user_id + 1 AS k, amount AS a, COUNT(*) AS n FROM slice_source GROUP BY CUBE(user_id + 1, amount)"))
    expected = sorted('\t'.join(r'\N' if value is None else
                                str(value).lower() if isinstance(value, bool) else str(value) for value in row)
                      for row in db.execute(oracle or sql).fetchall())
    spark = subprocess.run([str(binary), 'frontend', 'spark-sql', '-e', sql], env=settings,
                           capture_output=True, text=True, timeout=30)
    assert spark.returncode == 0 and sorted(spark.stdout.splitlines()) == expected, (
        sql, expected, spark.stdout, spark.stderr)


def with_rollup(binary, settings, db):
    (sql, oracle) = (("SELECT user_id, amount, COUNT(*) AS n FROM slice_source GROUP BY user_id, amount WITH ROLLUP",
                 "SELECT user_id, amount, COUNT(*) AS n FROM slice_source GROUP BY ROLLUP(user_id, amount)"))
    expected = sorted('\t'.join(r'\N' if value is None else
                                str(value).lower() if isinstance(value, bool) else str(value) for value in row)
                      for row in db.execute(oracle or sql).fetchall())
    spark = subprocess.run([str(binary), 'frontend', 'spark-sql', '-e', sql], env=settings,
                           capture_output=True, text=True, timeout=30)
    assert spark.returncode == 0 and sorted(spark.stdout.splitlines()) == expected, (
        sql, expected, spark.stdout, spark.stderr)


def ordinal_with_grouping_sets(binary, settings, db):
    (sql, oracle) = (("SELECT user_id + 1 AS k, amount AS a, COUNT(*) AS n FROM slice_source "
                 "GROUP BY 1, GROUPING SETS ((2), ())",
                 "SELECT user_id + 1 AS k, amount AS a, COUNT(*) AS n FROM slice_source "
                 "GROUP BY user_id + 1, GROUPING SETS ((amount), ())"))
    expected = sorted('\t'.join(r'\N' if value is None else
                                str(value).lower() if isinstance(value, bool) else str(value) for value in row)
                      for row in db.execute(oracle or sql).fetchall())
    spark = subprocess.run([str(binary), 'frontend', 'spark-sql', '-e', sql], env=settings,
                           capture_output=True, text=True, timeout=30)
    assert spark.returncode == 0 and sorted(spark.stdout.splitlines()) == expected, (
        sql, expected, spark.stdout, spark.stderr)


def appended_grouping_id(binary, settings, db):
    (sql, oracle) = (("SELECT user_id, amount, GROUPING_ID() AS g, COUNT(*) AS n FROM slice_source "
                 "GROUP BY user_id, amount GROUPING SETS ((amount), (user_id), ())",
                 "SELECT user_id, amount, GROUPING_ID(user_id, amount) AS g, COUNT(*) AS n FROM slice_source "
                 "GROUP BY GROUPING SETS ((user_id), (amount), ())"))
    expected = sorted('\t'.join(r'\N' if value is None else
                                str(value).lower() if isinstance(value, bool) else str(value) for value in row)
                      for row in db.execute(oracle or sql).fetchall())
    spark = subprocess.run([str(binary), 'frontend', 'spark-sql', '-e', sql], env=settings,
                           capture_output=True, text=True, timeout=30)
    assert spark.returncode == 0 and sorted(spark.stdout.splitlines()) == expected, (
        sql, expected, spark.stdout, spark.stderr)


def alias_appended_grouping_id(binary, settings, db):
    (sql, oracle) = (("SELECT user_id + 1 AS k, amount, GROUPING_ID() AS g, COUNT(*) AS n FROM slice_source "
                 "GROUP BY k, amount GROUPING SETS ((k), (k))",
                 "SELECT user_id + 1 AS k, CAST(NULL AS BIGINT) AS amount, 1 AS g, COUNT(*) AS n FROM slice_source "
                 "GROUP BY GROUPING SETS ((user_id + 1), (user_id + 1))"))
    expected = sorted('\t'.join(r'\N' if value is None else
                                str(value).lower() if isinstance(value, bool) else str(value) for value in row)
                      for row in db.execute(oracle or sql).fetchall())
    spark = subprocess.run([str(binary), 'frontend', 'spark-sql', '-e', sql], env=settings,
                           capture_output=True, text=True, timeout=30)
    assert spark.returncode == 0 and sorted(spark.stdout.splitlines()) == expected, (
        sql, expected, spark.stdout, spark.stderr)


def nested_rollup_sets(binary, settings, db):
    (sql, oracle) = (("SELECT user_id, amount, COUNT(*) AS n FROM slice_source "
                 "GROUP BY GROUPING SETS (ROLLUP(user_id), (amount), ())",
                 "SELECT user_id, amount, COUNT(*) AS n FROM slice_source "
                 "GROUP BY GROUPING SETS ((user_id), (), (amount), ())"))
    expected = sorted('\t'.join(r'\N' if value is None else
                                str(value).lower() if isinstance(value, bool) else str(value) for value in row)
                      for row in db.execute(oracle or sql).fetchall())
    spark = subprocess.run([str(binary), 'frontend', 'spark-sql', '-e', sql], env=settings,
                           capture_output=True, text=True, timeout=30)
    assert spark.returncode == 0 and sorted(spark.stdout.splitlines()) == expected, (
        sql, expected, spark.stdout, spark.stderr)


def cube_reversed_grouping_id(binary, settings, db):
    (sql, oracle) = (("SELECT user_id, amount, GROUPING_ID(amount, user_id) AS gid, COUNT(*) AS n "
                 "FROM slice_source GROUP BY CUBE(amount), user_id",
                 "SELECT user_id, amount, GROUPING_ID(amount, user_id) AS gid, COUNT(*) AS n "
                 "FROM slice_source GROUP BY GROUPING SETS ((amount, user_id), (user_id))"))
    expected = sorted('\t'.join(r'\N' if value is None else
                                str(value).lower() if isinstance(value, bool) else str(value) for value in row)
                      for row in db.execute(oracle or sql).fetchall())
    spark = subprocess.run([str(binary), 'frontend', 'spark-sql', '-e', sql], env=settings,
                           capture_output=True, text=True, timeout=30)
    assert spark.returncode == 0 and sorted(spark.stdout.splitlines()) == expected, (
        sql, expected, spark.stdout, spark.stderr)


def rollup_combined_sets(binary, settings, db):
    (sql, oracle) = (("SELECT user_id, amount, COUNT(*) AS n FROM slice_source "
                 "GROUP BY ROLLUP(user_id), GROUPING SETS ((amount), (), ())",
                 "SELECT user_id, amount, COUNT(*) AS n FROM slice_source "
                 "GROUP BY GROUPING SETS ((user_id, amount), (user_id), (user_id), (amount), (), ())"))
    expected = sorted('\t'.join(r'\N' if value is None else
                                str(value).lower() if isinstance(value, bool) else str(value) for value in row)
                      for row in db.execute(oracle or sql).fetchall())
    spark = subprocess.run([str(binary), 'frontend', 'spark-sql', '-e', sql], env=settings,
                           capture_output=True, text=True, timeout=30)
    assert spark.returncode == 0 and sorted(spark.stdout.splitlines()) == expected, (
        sql, expected, spark.stdout, spark.stderr)


def duplicate_grouping_sets(binary, settings, db):
    (sql, oracle) = (("SELECT user_id, amount, COUNT(*) AS n FROM slice_source GROUP BY GROUPING SETS ((user_id), (amount), (), ())", None))
    expected = sorted('\t'.join(r'\N' if value is None else
                                str(value).lower() if isinstance(value, bool) else str(value) for value in row)
                      for row in db.execute(oracle or sql).fetchall())
    spark = subprocess.run([str(binary), 'frontend', 'spark-sql', '-e', sql], env=settings,
                           capture_output=True, text=True, timeout=30)
    assert spark.returncode == 0 and sorted(spark.stdout.splitlines()) == expected, (
        sql, expected, spark.stdout, spark.stderr)


def two_key_rollup(binary, settings, db):
    (sql, oracle) = (("SELECT user_id, amount, COUNT(*) AS n FROM slice_source GROUP BY ROLLUP(user_id, amount)", None))
    expected = sorted('\t'.join(r'\N' if value is None else
                                str(value).lower() if isinstance(value, bool) else str(value) for value in row)
                      for row in db.execute(oracle or sql).fetchall())
    spark = subprocess.run([str(binary), 'frontend', 'spark-sql', '-e', sql], env=settings,
                           capture_output=True, text=True, timeout=30)
    assert spark.returncode == 0 and sorted(spark.stdout.splitlines()) == expected, (
        sql, expected, spark.stdout, spark.stderr)


def two_key_cube(binary, settings, db):
    (sql, oracle) = (("SELECT user_id, amount, COUNT(*) AS n FROM slice_source GROUP BY CUBE(user_id, amount)", None))
    expected = sorted('\t'.join(r'\N' if value is None else
                                str(value).lower() if isinstance(value, bool) else str(value) for value in row)
                      for row in db.execute(oracle or sql).fetchall())
    spark = subprocess.run([str(binary), 'frontend', 'spark-sql', '-e', sql], env=settings,
                           capture_output=True, text=True, timeout=30)
    assert spark.returncode == 0 and sorted(spark.stdout.splitlines()) == expected, (
        sql, expected, spark.stdout, spark.stderr)


def grouping_key_and_id(binary, settings, db):
    (sql, oracle) = (("SELECT user_id, amount, GROUPING(user_id) AS g, GROUPING_ID() AS gid, COUNT(*) AS n "
                 "FROM slice_source GROUP BY CUBE(user_id, amount)",
                 "SELECT user_id, amount, GROUPING(user_id) AS g, GROUPING_ID(user_id, amount) AS gid, COUNT(*) AS n "
                 "FROM slice_source GROUP BY CUBE(user_id, amount)"))
    expected = sorted('\t'.join(r'\N' if value is None else
                                str(value).lower() if isinstance(value, bool) else str(value) for value in row)
                      for row in db.execute(oracle or sql).fetchall())
    spark = subprocess.run([str(binary), 'frontend', 'spark-sql', '-e', sql], env=settings,
                           capture_output=True, text=True, timeout=30)
    assert spark.returncode == 0 and sorted(spark.stdout.splitlines()) == expected, (
        sql, expected, spark.stdout, spark.stderr)


def grouping_id_in_having(binary, settings, db):
    (sql, oracle) = (("SELECT user_id, GROUPING_ID(user_id) AS gid, COUNT(*) AS n FROM slice_source "
                 "GROUP BY ROLLUP(user_id) HAVING GROUPING(user_id) = 1", None))
    expected = sorted('\t'.join(r'\N' if value is None else
                                str(value).lower() if isinstance(value, bool) else str(value) for value in row)
                      for row in db.execute(oracle or sql).fetchall())
    spark = subprocess.run([str(binary), 'frontend', 'spark-sql', '-e', sql], env=settings,
                           capture_output=True, text=True, timeout=30)
    assert spark.returncode == 0 and sorted(spark.stdout.splitlines()) == expected, (
        sql, expected, spark.stdout, spark.stderr)


def ungrouped_projection(binary, settings, db):
    (sql, error) = (("SELECT user_id, COUNT(*) FROM slice_source GROUP BY user_id + 1",
                 "projected column must appear in GROUP BY"))
    spark = subprocess.run([str(binary), 'frontend', 'spark-sql', '-e', sql], env=settings,
                           capture_output=True, text=True, timeout=30)
    assert spark.returncode != 0 and error in spark.stderr, (sql, spark.stdout, spark.stderr)


def aggregate_in_key(binary, settings, db):
    (sql, error) = (("SELECT COUNT(*) FROM slice_source GROUP BY COUNT(*) + 1",
                 "GROUP BY cannot reference an aggregate"))
    spark = subprocess.run([str(binary), 'frontend', 'spark-sql', '-e', sql], env=settings,
                           capture_output=True, text=True, timeout=30)
    assert spark.returncode != 0 and error in spark.stderr, (sql, spark.stdout, spark.stderr)


def aggregate_ordinal(binary, settings, db):
    (sql, error) = (("SELECT user_id, COUNT(*) FROM slice_source GROUP BY CUBE(2)", "GROUP BY cannot reference an aggregate"))
    spark = subprocess.run([str(binary), 'frontend', 'spark-sql', '-e', sql], env=settings,
                           capture_output=True, text=True, timeout=30)
    assert spark.returncode != 0 and error in spark.stderr, (sql, spark.stdout, spark.stderr)


def ordinal_out_of_bounds(binary, settings, db):
    (sql, error) = (("SELECT user_id FROM slice_source GROUP BY GROUPING SETS ((2), ())",
                 "GROUP BY ordinal exceeds SELECT list"))
    spark = subprocess.run([str(binary), 'frontend', 'spark-sql', '-e', sql], env=settings,
                           capture_output=True, text=True, timeout=30)
    assert spark.returncode != 0 and error in spark.stderr, (sql, spark.stdout, spark.stderr)


def empty_rollup_element(binary, settings, db):
    (sql, error) = (("SELECT COUNT(*) FROM slice_source GROUP BY ROLLUP(user_id, ())", "require nonempty grouping elements"))
    spark = subprocess.run([str(binary), 'frontend', 'spark-sql', '-e', sql], env=settings,
                           capture_output=True, text=True, timeout=30)
    assert spark.returncode != 0 and error in spark.stderr, (sql, spark.stdout, spark.stderr)


def grouping_without_sets(binary, settings, db):
    (sql, error) = (("SELECT GROUPING(user_id) FROM slice_source GROUP BY user_id", "require grouping sets"))
    spark = subprocess.run([str(binary), 'frontend', 'spark-sql', '-e', sql], env=settings,
                           capture_output=True, text=True, timeout=30)
    assert spark.returncode != 0 and error in spark.stderr, (sql, spark.stdout, spark.stderr)


def grouping_missing_key(binary, settings, db):
    (sql, error) = (("SELECT GROUPING(amount) FROM slice_source GROUP BY ROLLUP(user_id)", "must be a grouping key"))
    spark = subprocess.run([str(binary), 'frontend', 'spark-sql', '-e', sql], env=settings,
                           capture_output=True, text=True, timeout=30)
    assert spark.returncode != 0 and error in spark.stderr, (sql, spark.stdout, spark.stderr)


def grouping_id_key_order(binary, settings, db):
    (sql, error) = (("SELECT GROUPING_ID(amount, user_id) FROM slice_source GROUP BY CUBE(user_id, amount)",
                 "must match all grouping keys in order"))
    spark = subprocess.run([str(binary), 'frontend', 'spark-sql', '-e', sql], env=settings,
                           capture_output=True, text=True, timeout=30)
    assert spark.returncode != 0 and error in spark.stderr, (sql, spark.stdout, spark.stderr)


def grouping_id_64_key_limit(binary, settings, db):
    key = "spark.sql.legacy.integerGroupingId"
    (limit, legacy) = ((64, False))
    keys = ", ".join(f"user_id + {i}" for i in range(limit + 1))
    query = f"SELECT COUNT(*) FROM slice_source GROUP BY {keys} GROUPING SETS ((user_id + 0), ())"
    sql = f"SET {key}=true; {query}" if legacy else query
    spark = subprocess.run([str(binary), 'frontend', 'spark-sql', '-e', sql], env=settings,
                           capture_output=True, text=True, timeout=30)
    assert spark.returncode != 0 and f"grouping sets support up to {limit} keys" in spark.stderr, (
        sql, spark.stdout, spark.stderr)


def grouping_id_32_key_limit(binary, settings, db):
    key = "spark.sql.legacy.integerGroupingId"
    (limit, legacy) = ((32, True))
    keys = ", ".join(f"user_id + {i}" for i in range(limit + 1))
    query = f"SELECT COUNT(*) FROM slice_source GROUP BY {keys} GROUPING SETS ((user_id + 0), ())"
    sql = f"SET {key}=true; {query}" if legacy else query
    spark = subprocess.run([str(binary), 'frontend', 'spark-sql', '-e', sql], env=settings,
                           capture_output=True, text=True, timeout=30)
    assert spark.returncode != 0 and f"grouping sets support up to {limit} keys" in spark.stderr, (
        sql, spark.stdout, spark.stderr)


def disabled_alias(binary, settings, db):
    key = "spark.sql.groupByAliases"
    grouping = ("k")
    query = f"SELECT user_id + 1 AS k, COUNT(*) FROM slice_source GROUP BY {grouping}"
    sql = f"SET {key}=false; {query}"
    spark = subprocess.run([str(binary), 'frontend', 'spark-sql', '-e', sql], env=settings,
                           capture_output=True, text=True, timeout=30)
    assert spark.returncode != 0 and "unknown GROUP BY column: k" in spark.stderr, (
        sql, spark.stdout, spark.stderr)


def disabled_rollup_alias(binary, settings, db):
    key = "spark.sql.groupByAliases"
    grouping = ("ROLLUP(k)")
    query = f"SELECT user_id + 1 AS k, COUNT(*) FROM slice_source GROUP BY {grouping}"
    sql = f"SET {key}=false; {query}"
    spark = subprocess.run([str(binary), 'frontend', 'spark-sql', '-e', sql], env=settings,
                           capture_output=True, text=True, timeout=30)
    assert spark.returncode != 0 and "unknown GROUP BY column: k" in spark.stderr, (
        sql, spark.stdout, spark.stderr)


def disabled_computed_alias(binary, settings, db):
    key = "spark.sql.groupByAliases"
    grouping = ("k + 1")
    query = f"SELECT user_id + 1 AS k, COUNT(*) FROM slice_source GROUP BY {grouping}"
    sql = f"SET {key}=false; {query}"
    spark = subprocess.run([str(binary), 'frontend', 'spark-sql', '-e', sql], env=settings,
                           capture_output=True, text=True, timeout=30)
    assert spark.returncode != 0 and "unknown GROUP BY column: k" in spark.stderr, (
        sql, spark.stdout, spark.stderr)


def disabled_rollup_computed_alias(binary, settings, db):
    key = "spark.sql.groupByAliases"
    grouping = ("ROLLUP(k + 1)")
    query = f"SELECT user_id + 1 AS k, COUNT(*) FROM slice_source GROUP BY {grouping}"
    sql = f"SET {key}=false; {query}"
    spark = subprocess.run([str(binary), 'frontend', 'spark-sql', '-e', sql], env=settings,
                           capture_output=True, text=True, timeout=30)
    assert spark.returncode != 0 and "unknown GROUP BY column: k" in spark.stderr, (
        sql, spark.stdout, spark.stderr)


def filtered_global_aggregates(binary, settings, db):
    sql = ("SELECT COUNT(*) FILTER (WHERE amount > 0), COUNT(*) FILTER (WHERE amount < 0), "
                "COUNT(*) FILTER (WHERE amount > 0), COUNT(*), COUNT(*) FILTER (WHERE CAST(NULL AS BOOLEAN)), "
                "SUM(amount) FILTER (WHERE FALSE) FROM slice_source")
    expected = sorted("\t".join(r"\N" if value is None else str(value) for value in row)
                      for row in db.execute(sql).fetchall())
    spark = subprocess.run([str(binary), 'frontend', 'spark-sql', '-e', sql], env=settings,
                           capture_output=True, text=True, timeout=30)
    assert spark.returncode == 0 and sorted(spark.stdout.splitlines()) == expected, (
        sql, expected, spark.stdout, spark.stderr)


def distinct_having_filters(binary, settings, db):
    sql = ("SELECT user_id, COUNT(DISTINCT amount) FILTER (WHERE amount > 0), "
                "COUNT(DISTINCT amount), AVG(amount) FILTER (WHERE amount < 0) FROM slice_source "
                "GROUP BY user_id HAVING COUNT(*) FILTER (WHERE amount IS NOT NULL) > 0")
    expected = sorted("\t".join(r"\N" if value is None else str(value) for value in row)
                      for row in db.execute(sql).fetchall())
    spark = subprocess.run([str(binary), 'frontend', 'spark-sql', '-e', sql], env=settings,
                           capture_output=True, text=True, timeout=30)
    assert spark.returncode == 0 and sorted(spark.stdout.splitlines()) == expected, (
        sql, expected, spark.stdout, spark.stderr)


def filtered_grouping_sets(binary, settings, db):
    sql = ("SELECT user_id, COUNT(*) FILTER (WHERE amount > 0) FROM slice_source "
                "GROUP BY GROUPING SETS ((user_id), ())")
    expected = sorted("\t".join(r"\N" if value is None else str(value) for value in row)
                      for row in db.execute(sql).fetchall())
    spark = subprocess.run([str(binary), 'frontend', 'spark-sql', '-e', sql], env=settings,
                           capture_output=True, text=True, timeout=30)
    assert spark.returncode == 0 and sorted(spark.stdout.splitlines()) == expected, (
        sql, expected, spark.stdout, spark.stderr)


def rejects_numeric_predicate(binary, settings, db):
    (condition, error) = (("amount", "predicate must be BOOLEAN"))
    sql = f"SELECT COUNT(*) FILTER (WHERE {condition}) FROM slice_source"
    spark = subprocess.run([str(binary), 'frontend', 'spark-sql', '-e', sql], env=settings,
                           capture_output=True, text=True, timeout=30)
    assert spark.returncode != 0 and error in spark.stderr, (sql, spark.stdout, spark.stderr)


def rejects_untyped_null(binary, settings, db):
    (condition, error) = (("NULL", "aggregate FILTER must be BOOLEAN"))
    sql = f"SELECT COUNT(*) FILTER (WHERE {condition}) FROM slice_source"
    spark = subprocess.run([str(binary), 'frontend', 'spark-sql', '-e', sql], env=settings,
                           capture_output=True, text=True, timeout=30)
    assert spark.returncode != 0 and error in spark.stderr, (sql, spark.stdout, spark.stderr)


def rejects_nested_aggregate(binary, settings, db):
    (condition, error) = (("MAX(amount) > 0", "aggregate requires SELECT or HAVING"))
    sql = f"SELECT COUNT(*) FILTER (WHERE {condition}) FROM slice_source"
    spark = subprocess.run([str(binary), 'frontend', 'spark-sql', '-e', sql], env=settings,
                           capture_output=True, text=True, timeout=30)
    assert spark.returncode != 0 and error in spark.stderr, (sql, spark.stdout, spark.stderr)


GROUPING_ENTRY_CASES = {
    'spark_sql_aggregate_functions': (
        sum_numeric_types,
        avg_numeric_types,
        count_if,
        count_if_boolean_required,
        boolean_aggregates,
        integer_bit_aggregates,
        first_last_any_value,
        bit_rejects_double,
        bit_rejects_string,
    ),
    'spark_sql_sampling': (
        deterministic_row_sample,
        negative_row_count,
        null_row_count,
        fractional_row_count,
        unsupported_percent,
    ),
    'spark_sql_statistical_aggregates': (
        dispersion_and_small_groups,
        legacy_variance,
        paired_moments,
        skewness_and_kurtosis,
        regression_aggregates,
        variance_rejects_boolean,
    ),
    'spark_sql_grouping': (
        hidden_group_sort,
        rejects_invalid_sort_key,
        disabled_group_by_ordinal,
        legacy_appended_grouping_id,
        legacy_integer_grouping_id,
        aliases_and_source_column_precedence,
        constant_alias_in_group_key,
        constant_alias_in_grouping_sets,
        group_by_all_mixed_aggregate,
        group_by_all_nested_expression,
        group_by_all_missing_column,
        group_by_all_unknown_column,
        computed_key,
        computed_having,
        projection_alias,
        boolean_key,
        rollup_computed_key,
        cube_coalesced_key,
        grouped_computed_and_boolean_keys,
        rollup_ordinal,
        cube_ordinals,
        with_rollup,
        ordinal_with_grouping_sets,
        appended_grouping_id,
        alias_appended_grouping_id,
        nested_rollup_sets,
        cube_reversed_grouping_id,
        rollup_combined_sets,
        duplicate_grouping_sets,
        two_key_rollup,
        two_key_cube,
        grouping_key_and_id,
        grouping_id_in_having,
        ungrouped_projection,
        aggregate_in_key,
        aggregate_ordinal,
        ordinal_out_of_bounds,
        empty_rollup_element,
        grouping_without_sets,
        grouping_missing_key,
        grouping_id_key_order,
        grouping_id_64_key_limit,
        grouping_id_32_key_limit,
        disabled_alias,
        disabled_rollup_alias,
        disabled_computed_alias,
        disabled_rollup_computed_alias,
    ),
    'spark_sql_aggregate_filters': (
        filtered_global_aggregates,
        distinct_having_filters,
        filtered_grouping_sets,
        rejects_numeric_predicate,
        rejects_untyped_null,
        rejects_nested_aggregate,
    ),
}

GROUPING_CASES = {case.__name__: case for cases in GROUPING_ENTRY_CASES.values() for case in cases}


def main():
    import duckdb

    from spark_sql_cluster_fixture import load_facts
    from spark_sql_regression import check_regression

    case_id, executable, directory = sys.argv[1:]
    binary, root = Path(executable), Path(directory)
    if case_id == 'upstream_sql_replay':
        check_regression(binary, root)
        return
    with duckdb.connect() as db:
        load_facts(db)
        GROUPING_CASES[case_id](binary, os.environ, db)


if __name__ == '__main__':
    main()
