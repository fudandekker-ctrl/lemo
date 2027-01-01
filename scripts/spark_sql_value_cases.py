"""Independent Spark SQL VALUES, window and expression cases."""

import math
import os
from pathlib import Path
import subprocess
import sys

from spark_sql_cli_assertions import verify_cli_batches
from spark_sql_session_cases import check_cli_failure


def date_timestamp_common_type(binary, settings, db):
    verify_cli_batches(binary, (("SELECT d, TYPEOF(d) FROM VALUES (DATE '1969-12-31'), "
             "(TIMESTAMP_NTZ '1970-01-01 00:00:00.000001'), (TIMESTAMP_LTZ '1970-01-01T01:00:00+01:00'), "
             "(NULL) AS t(d) ORDER BY d",
             [r'\N' + '\ttimestamp', '1969-12-31 00:00:00\ttimestamp',
              '1970-01-01 00:00:00\ttimestamp', '1970-01-01 00:00:00.000001\ttimestamp']),), settings, timeout=15)


def temporal_case_values(binary, settings, db):
    verify_cli_batches(binary, (("SELECT d, TYPEOF(d), c, TYPEOF(c) FROM (SELECT "
             "CASE WHEN TRUE THEN DATE '1969-12-31' ELSE CAST('bad' AS TIMESTAMP_LTZ) END AS d, "
             "COALESCE(CAST(NULL AS DATE), TIMESTAMP_NTZ '1970-01-01 00:00:00.000001', "
             "CAST('bad' AS TIMESTAMP_LTZ)) AS c) AS q",
             ['1969-12-31 00:00:00\ttimestamp\t1970-01-01 00:00:00.000001\ttimestamp']),), settings, timeout=15)


def extended_timestamp_conversion(binary, settings, db):
    verify_cli_batches(binary, (("SELECT CAST(DATE '-0001' AS TIMESTAMP_LTZ), "
             "CAST(TIMESTAMP_NTZ '-0001-03-18 16:00:00.123456' AS TIMESTAMP_LTZ), "
             "CAST(CAST(NULL AS TIMESTAMP_NTZ) AS TIMESTAMP_LTZ)",
             ['-0001-01-01 00:00:00\t-0001-03-18 16:00:00.123456\t' + r'\N']),), settings, timeout=15)


def date_timestamp_union(binary, settings, db):
    verify_cli_batches(binary, (("SELECT d, TYPEOF(d) FROM (SELECT DATE '1969-12-31' AS d UNION ALL "
             "SELECT TIMESTAMP_LTZ '1970-01-01T01:00:00+01:00' UNION ALL "
             "SELECT TIMESTAMP_NTZ '1970-01-01 00:00:00.123456') AS t ORDER BY d",
             ['1969-12-31 00:00:00\ttimestamp', '1970-01-01 00:00:00\ttimestamp',
              '1970-01-01 00:00:00.123456\ttimestamp']),), settings, timeout=15)


def string_integer_union(binary, settings, db):
    verify_cli_batches(binary, (("SELECT n, TYPEOF(n) FROM (SELECT '2' AS n UNION ALL SELECT 1) AS t ORDER BY n",
             ['1\tbigint', '2\tbigint']),), settings, timeout=15)


def string_decimal_intersection(binary, settings, db):
    verify_cli_batches(binary, (("SELECT '1.25' AS n INTERSECT SELECT 1.25BD",
             ['1.25']),), settings, timeout=15)


def date_string_except(binary, settings, db):
    verify_cli_batches(binary, (("SELECT DATE '2024-02-29' AS d EXCEPT SELECT '2024-2-28'",
             ['2024-02-29']),), settings, timeout=15)


def string_boolean_union(binary, settings, db):
    verify_cli_batches(binary, (("SELECT b, TYPEOF(b) FROM (SELECT 'yes' AS b UNION SELECT FALSE) AS t ORDER BY b",
             ['false\tboolean', 'true\tboolean']),), settings, timeout=15)


def try_aggregate_overflow(binary, settings, db):
    verify_cli_batches(binary, (("SELECT TRY_SUM(n), TRY_AVG(n) > 0, TYPEOF(TRY_SUM(n)) FROM VALUES "
             "(9223372036854775807L), (1L), (NULL) AS t(n)",
             [r'\N' + '\ttrue\tbigint']),), settings, timeout=15)


def functions_in_values(binary, settings, db):
    verify_cli_batches(binary, (("SELECT * FROM VALUES (ABS(-3), LOWER('SPARK')), (2 + 3, CONCAT('s', 'ql')) "
             "AS t(n, s) ORDER BY n", ['3\tspark', '5\tsql']),), settings, timeout=15)


def try_divide_values(binary, settings, db):
    verify_cli_batches(binary, (("SELECT * FROM VALUES (TRY_DIVIDE(5, 2), TRY_DIVIDE(5, 0), "
              "10 + TRY_DIVIDE(5, 0), TRY_MOD(5D, 2D), TRY_MOD(5D, -0.0D), TRY_DIVIDE(1D, -0.0D))",
             ['\t'.join(['2.5', r'\N', r'\N', '1.0', r'\N', r'\N'])]),), settings, timeout=15)


def try_divide_rows(binary, settings, db):
    verify_cli_batches(binary, (("SELECT TRY_DIVIDE(5, d) FROM VALUES (1, 2), (2, 0), (3, NULL) AS t(k,d) ORDER BY k",
             ['2.5', r'\N', r'\N']),), settings, timeout=15)


def try_mod_values(binary, settings, db):
    verify_cli_batches(binary, (("SELECT TRY_MOD(-5, 3), TRY_MOD(5.5D, 2D), TRY_MOD(5, 0), TRY_MOD(5D, -0.0D), "
             "TRY_MOD(NULL, 2L), TYPEOF(TRY_MOD(5Y, 2S))",
             ['\t'.join(['-2', '1.5', *([r'\N'] * 3), 'smallint'])]),), settings, timeout=15)


def try_mod_rows(binary, settings, db):
    verify_cli_batches(binary, (("SELECT TRY_MOD(5, d) FROM VALUES (1, 2), (2, 0), (3, NULL) AS t(k,d) ORDER BY k",
             ['1', r'\N', r'\N']),), settings, timeout=15)


def positive_modulo(binary, settings, db):
    verify_cli_batches(binary, (("SELECT PMOD(-5, 3), PMOD(-5, -3), PMOD(-5.5D, 2D), PMOD(-127Y, -128Y), "
             "PMOD(-1, -2147483648), PMOD(-1L, -9223372036854775808L), PMOD(NULL, 3)",
             ['1\t-2\t0.5\t-127\t2147483647\t9223372036854775807\t' + r'\N']),), settings, timeout=15)


def decimal_modulo(binary, settings, db):
    verify_cli_batches(binary, (("SELECT MOD(123.456BD, 1.2BD), TRY_MOD(123.456BD, 0.00BD), PMOD(-5.5BD, 2.0BD), "
             "TYPEOF(MOD(123.456BD, 1.2BD)), 5 % 2.00BD",
             ['1.056\t' + r'\N' + '\t0.5\tdecimal(4,3)\t1.00']),), settings, timeout=15)


def try_add_integers(binary, settings, db):
    verify_cli_batches(binary, (("SELECT TRY_ADD(5, 2), TRY_ADD(127Y, 1Y), TRY_ADD(-32768S, -1S), "
             "TRY_ADD(2147483647, 1), TRY_ADD(9223372036854775807L, 1L), TRY_ADD(NULL, 1L), "
             "TYPEOF(TRY_ADD(1Y, 1S))",
             ['\t'.join(['7', *([r'\N'] * 5), 'smallint'])]),), settings, timeout=15)


def try_add_rows(binary, settings, db):
    verify_cli_batches(binary, (("SELECT TRY_ADD(n, 1) FROM VALUES (1, 2), (2, 2147483647), (3, NULL) AS t(k,n) ORDER BY k",
             ['3', r'\N', r'\N']),), settings, timeout=15)


def try_subtract_multiply_integers(binary, settings, db):
    verify_cli_batches(binary, (("SELECT TRY_SUBTRACT(5Y, 2S), TRY_MULTIPLY(-3, 2L), TRY_SUBTRACT(-9223372036854775808L, 1L), "
             "TRY_MULTIPLY(-9223372036854775808L, -1L), TRY_MULTIPLY(9223372036854775807L, 9223372036854775807L), "
             "TRY_MULTIPLY(NULL, 2), TYPEOF(TRY_SUBTRACT(5Y, 2S))",
             ['\t'.join(['3', '-6', *([r'\N'] * 4), 'smallint'])]),), settings, timeout=15)


def try_floating_arithmetic(binary, settings, db):
    verify_cli_batches(binary, (("SELECT TRY_ADD(1.5F, 2.0F), TRY_SUBTRACT(3, 1.5F), TRY_MULTIPLY(1e308D, 10D), "
             "TRY_SUBTRACT(CAST('Infinity' AS DOUBLE), CAST('Infinity' AS DOUBLE)), "
             "TRY_ADD(NULL, 1.0D), TYPEOF(TRY_ADD(1.0F, 1.0F)), TYPEOF(TRY_ADD(1, 1.0F))",
             ['3.5\t1.5\tInfinity\tNaN\t' + r'\N' + '\tfloat\tdouble']),), settings, timeout=15)


def try_decimal_arithmetic(binary, settings, db):
    verify_cli_batches(binary, (("SELECT TRY_ADD(12.30BD, 0.123BD), TRY_SUBTRACT(12.30BD, 2), TRY_MULTIPLY(1.25BD, 2.0BD), "
             "TYPEOF(TRY_ADD(12.30BD, 0.123BD)), TYPEOF(TRY_MULTIPLY(1.25BD, 2.0BD)), "
             "TRY_ADD(CAST(NULL AS DECIMAL(5,2)), 0.12BD)",
             ['12.423\t10.30\t2.500\tdecimal(6,3)\tdecimal(6,3)\t' + r'\N']),), settings, timeout=15)


def bigint_text(binary, settings, db):
    verify_cli_batches(binary, (("SELECT TRY_CAST(s AS BIGINT) FROM VALUES (1, '+00000000000000000000042'), "
             "(2, '9223372036854775808'), (3, '-9223372036854775808'), (4, '3.2'), (5, NULL) AS t(k,s) ORDER BY k",
             ['42', r'\N', '-9223372036854775808', r'\N', r'\N']),), settings, timeout=15)


def tinyint_boolean(binary, settings, db):
    verify_cli_batches(binary, (("SELECT TRY_CAST(128 AS TINYINT), TRY_CAST(127 AS TINYINT), "
             "TRY_CAST('bad' AS BOOLEAN), TRY_CAST(' YeS ' AS BOOLEAN)",
             [r'\N' + '\t127\t' + r'\N' + '\ttrue']),), settings, timeout=15)


def floating_to_integer(binary, settings, db):
    verify_cli_batches(binary, (("SELECT TRY_CAST(3.9D AS INT), TRY_CAST(-3.9D AS INT), TRY_CAST(2147483648D AS INT), "
             "TRY_CAST(CAST('NaN' AS DOUBLE) AS BIGINT), TRY_CAST(CAST('Infinity' AS DOUBLE) AS SMALLINT), "
             "TRY_CAST(CAST('-2147483648' AS FLOAT) AS INT)",
             ['\t'.join(['3', '-3', *([r'\N'] * 3), '-2147483648'])]),), settings, timeout=15)


def decimal_to_integer(binary, settings, db):
    verify_cli_batches(binary, (("SELECT TRY_CAST(127.9BD AS TINYINT), TRY_CAST(-128.9BD AS TINYINT), "
             "TRY_CAST(128.0BD AS TINYINT), TRY_CAST(9223372036854775807.99BD AS BIGINT), "
             "TRY_CAST(-9223372036854775808.99BD AS BIGINT), TRY_CAST(9223372036854775808.00BD AS BIGINT)",
             ['\t'.join(['127', '-128', r'\N', '9223372036854775807', '-9223372036854775808', r'\N'])]),), settings, timeout=15)


def double_text(binary, settings, db):
    verify_cli_batches(binary, (("SELECT TRY_CAST(s AS DOUBLE) FROM VALUES (1, ' 1e2 '), (2, 'NaN'), (3, 'Infinity'), "
             "(4, '3e'), (5, 'bad'), (6, NULL) AS t(k,s) ORDER BY k",
             ['100.0', 'NaN', 'Infinity', r'\N', r'\N', r'\N']),), settings, timeout=15)


def scalar_conversion(binary, settings, db):
    verify_cli_batches(binary, (("SELECT TRY_CAST(TRUE AS INT), TRY_CAST(12 AS FLOAT), TRY_CAST('1.5' AS FLOAT), "
             "TRY_CAST('bad' AS FLOAT), HEX(TRY_CAST('ok' AS BINARY))",
             ['1\t12.0\t1.5\t' + r'\N' + '\t6F6B']),), settings, timeout=15)


def try_date_arithmetic(binary, settings, db):
    verify_cli_batches(binary, (("SELECT TRY_ADD(DATE '2024-02-28', 1Y), TRY_ADD(2S, DATE '2024-02-28'), "
             "TRY_SUBTRACT(DATE '2024-03-01', 1), TRY_ADD(DATE '2024-02-28', NULL)",
             ['2024-02-29\t2024-03-01\t2024-02-29\t' + r'\N']),), settings, timeout=15)


def all_null_columns(binary, settings, db):
    all_null_values = 'select * from values ("one", null), ("two", null) as data(a, b)'
    upstream = subprocess.run(
        [str(binary), 'frontend', 'spark-sql', '-e', all_null_values], env=settings,
        capture_output=True, text=True, timeout=30)
    assert upstream.returncode == 0 and sorted(upstream.stdout.splitlines()) == [
        "one\t" + r"\N", "two\t" + r"\N"], (upstream.stdout, upstream.stderr)


def all_null_column_types(binary, settings, db):
    all_null_values = 'select * from values ("one", null), ("two", null) as data(a, b)'
    verify_cli_batches(binary, ((f"DESC QUERY {all_null_values}", ["a\tstring\t" + r"\N", "b\tvoid\t" + r"\N"]),), settings, timeout=30)


def void_value_metadata(binary, settings, db):
    all_null_values = 'select * from values ("one", null), ("two", null) as data(a, b)'
    verify_cli_batches(binary, (("VALUES (NULL), (NULL); DESC QUERY VALUES (NULL), (NULL); "
                 "DESC QUERY VALUES (CAST(NULL AS BOOLEAN)), (NULL)",
                 [r"\N", r"\N", "col1\tvoid\t" + r"\N", "col1\tboolean\t" + r"\N"]),), settings, timeout=30)


def void_union_widening(binary, settings, db):
    all_null_values = 'select * from values ("one", null), ("two", null) as data(a, b)'
    verify_cli_batches(binary, (("VALUES (NULL) AS t(k) UNION ALL VALUES (3) ORDER BY k NULLS FIRST; "
                 "DESC QUERY VALUES (NULL) AS t(k) UNION ALL VALUES (3)",
                 [r"\N", "3", "k\tint\t" + r"\N"]),), settings, timeout=30)


def computed_rows(binary, settings, db):
    all_null_values = 'select * from values ("one", null), ("two", null) as data(a, b)'
    verify_cli_batches(binary, (('select * from values ("one", 1 + 0), ("two", 1 + 3L) as data(a, b)',
                 ["one\t1", "two\t4"]),), settings, timeout=30)


def integer_precedence(binary, settings, db):
    all_null_values = 'select * from values ("one", null), ("two", null) as data(a, b)'
    verify_cli_batches(binary, (("SELECT 2 + 3 * 4 AS a, (2 + 3) * 4 AS b, 8 - 3 - 2 AS c",
                 ["14\t20\t3"]),), settings, timeout=30)


def distributed_integer_filter(binary, settings, db):
    all_null_values = 'select * from values ("one", null), ("two", null) as data(a, b)'
    verify_cli_batches(binary, (("SELECT user_id * 2 - 1 AS k FROM slice_source "
                 "WHERE (user_id + 1) * 2 = 6 ORDER BY k", ["3", "3"]),), settings, timeout=30)


def integer_promotion_type(binary, settings, db):
    all_null_values = 'select * from values ("one", null), ("two", null) as data(a, b)'
    verify_cli_batches(binary, (("DESC QUERY SELECT 1Y + 2L AS n", ["n\tbigint\t" + r"\N"]),), settings, timeout=30)


def modulo_precedence(binary, settings, db):
    all_null_values = 'select * from values ("one", null), ("two", null) as data(a, b)'
    verify_cli_batches(binary, (("select 5 % 3; DESC QUERY select 5 % 3; "
                 "SELECT MOD(-7, 3) AS a, 7 % -3L AS b, 3 + 7 % 4 * 2 AS c, MOD(7, NULL) AS d",
                 ["2", "(5 % 3)\tint\t" + r"\N", "-1\t1\t9\t" + r"\N"]),), settings, timeout=30)


def modulo_values(binary, settings, db):
    all_null_values = 'select * from values ("one", null), ("two", null) as data(a, b)'
    verify_cli_batches(binary, (("VALUES (MOD(7, 2)), (10 % 3) ORDER BY 1; "
                 "DESC QUERY SELECT MOD(7Y, 3L) AS k",
                 ["1", "1", "k\tbigint\t" + r"\N"]),), settings, timeout=30)


def integer_division(binary, settings, db):
    all_null_values = 'select * from values ("one", null), ("two", null) as data(a, b)'
    verify_cli_batches(binary, (("select 5 div 2; DESC QUERY select 5 div 2",
                 ["2", "(5 div 2)\tbigint\t" + r"\N"]),), settings, timeout=30)


def null_integer_division(binary, settings, db):
    all_null_values = 'select * from values ("one", null), ("two", null) as data(a, b)'
    verify_cli_batches(binary, (("select 5 div null; DESC QUERY select 5 div null; "
                 "select null div 5; DESC QUERY select null div 5",
                 [r"\N", "(5 div NULL)\tbigint\t" + r"\N",
                  r"\N", "(NULL div 5)\tbigint\t" + r"\N"]),), settings, timeout=30)


def null_division_columns(binary, settings, db):
    all_null_values = 'select * from values ("one", null), ("two", null) as data(a, b)'
    verify_cli_batches(binary, (("SELECT amount DIV NULL AS a, NULL DIV user_id AS b FROM slice_source WHERE user_id = 0; "
                 "VALUES (NULL DIV 5), (5 DIV NULL); "
                 "SELECT CAST(NULL DIV 5 AS INT), CASE WHEN TRUE THEN NULL DIV 5 ELSE 2L END",
                 [r"\N" + "\t" + r"\N", r"\N", r"\N", r"\N" + "\t" + r"\N"]),), settings, timeout=30)


def signed_integer_division(binary, settings, db):
    all_null_values = 'select * from values ("one", null), ("two", null) as data(a, b)'
    verify_cli_batches(binary, (("SELECT -7 DIV 2 AS a, 7 DIV -2 AS b, 3 + 10 DIV 3 * 2 AS c, "
                 "CAST(NULL AS INT) DIV 5 AS d", ["-3\t-3\t9\t" + r"\N"]),), settings, timeout=30)


def order_values_alias(binary, settings, db):
    all_null_values = 'select * from values ("one", null), ("two", null) as data(a, b)'
    verify_cli_batches(binary, (("VALUES (2, 'b'), (1, 'a') AS t(k, label) ORDER BY k", ["1\ta", "2\tb"]),), settings, timeout=30)


def describe_values_alias(binary, settings, db):
    all_null_values = 'select * from values ("one", null), ("two", null) as data(a, b)'
    verify_cli_batches(binary, (("DESC QUERY VALUES (1.00BD, 'hello') t(amount, greeting)",
                 ["amount\tdecimal(3,2)\t" + r"\N", "greeting\tstring\t" + r"\N"]),), settings, timeout=30)


def void_cte(binary, settings, db):
    all_null_values = 'select * from values ("one", null), ("two", null) as data(a, b)'
    verify_cli_batches(binary, (("WITH t(x) AS (SELECT NULL) SELECT * FROM t; "
                 "DESC QUERY WITH t(x) AS (SELECT NULL) SELECT * FROM t; "
                 "SELECT CAST(t.x AS BIGINT) AS n, t.x = 1 AS missing FROM (SELECT NULL AS x) t",
                 [r"\N", "x\tvoid\t" + r"\N", r"\N" + "\t" + r"\N"]),), settings, timeout=30)


def null_union_type(binary, settings, db):
    all_null_values = 'select * from values ("one", null), ("two", null) as data(a, b)'
    verify_cli_batches(binary, (("SELECT NULL AS k UNION ALL SELECT 1 ORDER BY k NULLS FIRST; "
                 "DESC QUERY SELECT NULL AS k UNION ALL SELECT 1; "
                 "DESC QUERY SELECT NULL AS k UNION ALL SELECT NULL",
                 [r"\N", "1", "k\tint\t" + r"\N", "k\tvoid\t" + r"\N"]),), settings, timeout=30)


def void_scalar_subquery(binary, settings, db):
    all_null_values = 'select * from values ("one", null), ("two", null) as data(a, b)'
    verify_cli_batches(binary, (("DESC QUERY SELECT (SELECT NULL) AS k", ["k\tvoid\t" + r"\N"]),), settings, timeout=30)


def values_union_order(binary, settings, db):
    all_null_values = 'select * from values ("one", null), ("two", null) as data(a, b)'
    verify_cli_batches(binary, (("VALUES 2 AS t(k) UNION ALL SELECT 1 ORDER BY k", ["1", "2"]),), settings, timeout=30)


def decimal_literals(binary, settings, db):
    verify_cli_batches(binary, (("SELECT .0120 AS a, -2. AS b, 3BD AS c, 9223372036854775808 AS d",
                 ["0.0120\t-2\t3\t9223372036854775808"]),), settings, timeout=30)


def decimal_bigint_union(binary, settings, db):
    verify_cli_batches(binary, (("SELECT 1.25 AS k UNION ALL SELECT 9223372036854775807L ORDER BY k",
                 ["1.25", "9223372036854775807.00"]),), settings, timeout=30)


def decimal_distinct_union(binary, settings, db):
    verify_cli_batches(binary, (("WITH t AS (SELECT 1 AS k UNION SELECT 1.00) SELECT (SELECT k FROM t) AS result",
                 ["1.00"]),), settings, timeout=30)


def decimal_intersect(binary, settings, db):
    verify_cli_batches(binary, (("SELECT 1 AS k INTERSECT SELECT 1.00 ORDER BY k", ["1.00"]),), settings, timeout=30)


def decimal_except(binary, settings, db):
    verify_cli_batches(binary, (("SELECT 2 AS k EXCEPT SELECT 3.00 ORDER BY k", ["2.00"]),), settings, timeout=30)


def decimal_bigint_values(binary, settings, db):
    verify_cli_batches(binary, (("VALUES (1.20), (9223372036854775807L), (NULL) ORDER BY 1 NULLS LAST",
                 ["1.20", "9223372036854775807.00", r"\N"]),), settings, timeout=30)


def decimal_cast_and_null(binary, settings, db):
    verify_cli_batches(binary, (("SELECT CAST(7 AS DECIMAL(5, 2)) AS k, CAST(NULL AS DECIMAL) AS missing",
                 ["7.00\t" + r"\N"]),), settings, timeout=30)


def decimal_cast_scale(binary, settings, db):
    verify_cli_batches(binary, (("SELECT CAST(12.3 AS DECIMAL(5, 3)) AS v", ["12.300"]),), settings, timeout=30)


def decimal_values_scale(binary, settings, db):
    verify_cli_batches(binary, (("VALUES (1.20), (12.345) ORDER BY 1", ["1.200", "12.345"]),), settings, timeout=30)


def bigint_string_cast(binary, settings, db):
    verify_cli_batches(binary, (("SELECT CAST(7 AS BIGINT) AS k, CAST(NULL AS STRING) AS missing", ["7\t" + r"\N"]),), settings, timeout=30)


def smallint_column_cast(binary, settings, db):
    verify_cli_batches(binary, (("SELECT CAST(col1 AS SMALLINT) AS k FROM VALUES (127), (128) ORDER BY k", ["127", "128"]),), settings, timeout=30)


def typed_null_values(binary, settings, db):
    verify_cli_batches(binary, (("VALUES (CAST(NULL AS BIGINT)), (NULL) ORDER BY 1", [r"\N", r"\N"]),), settings, timeout=30)


def implicit_column_name(binary, settings, db):
    verify_cli_batches(binary, (("VALUES (2, 'b'), (1, 'a') ORDER BY col1", ["1\ta", "2\tb"]),), settings, timeout=30)


def aliased_mixed_integers(binary, settings, db):
    verify_cli_batches(binary, (("SELECT t.n, t.label FROM VALUES (1Y, 'a'), (2147483648L, 'b'), (NULL, 'c') "
                 "AS t(n, label) ORDER BY n NULLS LAST", ["1\ta", "2147483648\tb", r"\N" + "\tc"]),), settings, timeout=30)


def duplicate_values_cte(binary, settings, db):
    verify_cli_batches(binary, (("WITH q AS (VALUES 1, 2, 2) SELECT COUNT(*) FROM q", ["3"]),), settings, timeout=30)


def select_union_values(binary, settings, db):
    verify_cli_batches(binary, (("SELECT 3 UNION ALL VALUES (1), (2) ORDER BY 1", ["1", "2", "3"]),), settings, timeout=30)


def float_integer_values(binary, settings, db):
    verify_cli_batches(binary, (("VALUES (1F), (16777217), (NULL) ORDER BY 1 NULLS LAST",
                 ["1.0", "16777217.0", r"\N"]),), settings, timeout=30)


def float_value_types(binary, settings, db):
    verify_cli_batches(binary, (("DESC QUERY VALUES (1F), (2F); DESC QUERY VALUES (1F), (2Y); "
                 "DESC QUERY VALUES (1F), (2.5BD)",
                 ["col1\tfloat\t" + r"\N", "col1\tdouble\t" + r"\N", "col1\tdouble\t" + r"\N"]),), settings, timeout=30)


def float_integer_union(binary, settings, db):
    verify_cli_batches(binary, (("SELECT 1F AS v UNION ALL SELECT 16777217L ORDER BY v", ["1.0", "16777217.0"]),), settings, timeout=30)


def float_decimal_union(binary, settings, db):
    verify_cli_batches(binary, (("SELECT 1F AS v UNION SELECT 1.0BD", ["1.0"]),), settings, timeout=30)


def float_integer_case(binary, settings, db):
    verify_cli_batches(binary, (("SELECT CASE WHEN FALSE THEN 1F ELSE 16777217 END AS v", ["16777217.0"]),), settings, timeout=30)


def rank_peers(binary, settings, db):
    verify_cli_batches(binary, (("SELECT user_id, RANK() OVER (ORDER BY user_id) AS r, DENSE_RANK() OVER (ORDER BY user_id) AS d "
                 "FROM slice_source WHERE user_id <= 2",
                 ["0\t1\t1", "1\t2\t2", "1\t2\t2", "2\t4\t3", "2\t4\t3"]),), settings, timeout=30, unordered=True)


def partitioned_row_number(binary, settings, db):
    verify_cli_batches(binary, (("SELECT user_id, amount, ROW_NUMBER() OVER (PARTITION BY user_id ORDER BY amount DESC NULLS LAST "
                 "ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS n FROM slice_source WHERE user_id = 1",
                 ["1\t6\t1", "1\t4\t2"]),), settings, timeout=30, unordered=True)


def ntile_foldable(binary, settings, db):
    verify_cli_batches(binary, (("SELECT user_id, NTILE(1 + 1) OVER (ORDER BY user_id, amount) AS tile "
                 "FROM slice_source WHERE user_id <= 2 ORDER BY user_id",
                 ["0\t1", "1\t1", "1\t1", "2\t2", "2\t2"]),), settings, timeout=30)


def ntile_default(binary, settings, db):
    verify_cli_batches(binary, (("SELECT amount, NTILE(5) OVER w AS tile, NTILE() OVER w AS one "
                 "FROM slice_source WHERE user_id = 1 WINDOW w AS (PARTITION BY user_id ORDER BY amount DESC) "
                 "ORDER BY amount DESC", ["6\t1\t1", "4\t2\t1"]),), settings, timeout=30)


def ntile_type(binary, settings, db):
    verify_cli_batches(binary, (("DESCRIBE QUERY SELECT NTILE(2) OVER (ORDER BY user_id) AS tile FROM slice_source",
                 ["tile\tint\t" + r"\N"]),), settings, timeout=30)


def percent_rank(binary, settings, db):
    (window, fractions) = (("PERCENT_RANK() OVER (ORDER BY user_id)", [0.0, 0.5, 0.5]))
    sql = (f"SELECT user_id, {window} AS w FROM slice_source WHERE user_id <= 1")
    spark = subprocess.run([str(binary), 'frontend', 'spark-sql', '-e', sql], env=settings,
                           capture_output=True, text=True, timeout=30)
    assert spark.returncode == 0, (sql, spark.stdout, spark.stderr)
    actual = sorted((int(row[0]), float(row[1])) for row in
                    (line.split('\t') for line in spark.stdout.splitlines()))
    assert len(actual) == 3 and [row[0] for row in actual] == [0, 1, 1] and all(
        abs(row[1] - expected) < 1e-12 for row, expected in zip(actual, fractions)), actual


def cume_dist(binary, settings, db):
    (window, fractions) = (("CUME_DIST() OVER (ORDER BY user_id RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)",
                 [1/3, 1.0, 1.0]))
    sql = (f"SELECT user_id, {window} AS w FROM slice_source WHERE user_id <= 1")
    spark = subprocess.run([str(binary), 'frontend', 'spark-sql', '-e', sql], env=settings,
                           capture_output=True, text=True, timeout=30)
    assert spark.returncode == 0, (sql, spark.stdout, spark.stderr)
    actual = sorted((int(row[0]), float(row[1])) for row in
                    (line.split('\t') for line in spark.stdout.splitlines()))
    assert len(actual) == 3 and [row[0] for row in actual] == [0, 1, 1] and all(
        abs(row[1] - expected) < 1e-12 for row, expected in zip(actual, fractions)), actual


def window_alias(binary, settings, db):
    verify_cli_batches(binary, (("SELECT user_id, COUNT(*) OVER (w) AS n, RANK() OVER alias_w AS r "
                 "FROM slice_source WHERE user_id <= 2 "
                 "WINDOW alias_w AS w, w AS (ORDER BY user_id) ORDER BY user_id",
                 ["0\t1\t1", "1\t3\t2", "1\t3\t2", "2\t5\t4", "2\t5\t4"]),), settings, timeout=30)


def empty_window_spec(binary, settings, db):
    verify_cli_batches(binary, (("SELECT COUNT(*) OVER w AS n FROM slice_source WHERE user_id = 1 "
                 "ORDER BY n WINDOW w AS () LIMIT 1", ["2"]),), settings, timeout=30)


def cte_window_scope(binary, settings, db):
    verify_cli_batches(binary, (("WITH q AS (SELECT COUNT(*) OVER w AS n FROM slice_source WHERE user_id = 1 "
                 "WINDOW w AS ()) SELECT MAX(n) OVER w AS m FROM q WINDOW w AS (ORDER BY n)",
                 ["2", "2"]),), settings, timeout=30)


def first_last_nulls(binary, settings, db):
    verify_cli_batches(binary, (("SELECT user_id, amount, FIRST_VALUE(amount) RESPECT NULLS OVER w AS first_amount, "
                 "LAST_VALUE(amount, false) OVER w AS last_amount FROM slice_source WHERE user_id = 2 "
                 "WINDOW w AS (PARTITION BY user_id ORDER BY amount NULLS FIRST "
                 "ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) ORDER BY amount NULLS FIRST",
                 ["\t".join(("2", r"\N", r"\N", "10")), "\t".join(("2", "10", r"\N", "10"))]),), settings, timeout=30)


def lead_lag_nulls(binary, settings, db):
    verify_cli_batches(binary, (("SELECT amount, LEAD(amount) OVER w, LAG(amount, -1, 99) RESPECT NULLS OVER w, "
                 "LAG(amount, 0) OVER w FROM slice_source WHERE user_id = 2 "
                 "WINDOW w AS (PARTITION BY user_id ORDER BY amount NULLS LAST) ORDER BY amount NULLS LAST",
                 ["\t".join(("10", r"\N", r"\N", "10")), "\t".join((r"\N", r"\N", "99", r"\N"))]),), settings, timeout=30)


def lead_lag_offsets(binary, settings, db):
    verify_cli_batches(binary, (("SELECT amount, LEAD(amount, 1 + 1, 99) OVER (ORDER BY amount), "
                 "LAG(amount, 1, 0) OVER (ORDER BY amount) FROM slice_source "
                 "WHERE user_id = 1 ORDER BY amount", ["4\t99\t0", "6\t99\t4"]),), settings, timeout=30)


def nth_value_nulls(binary, settings, db):
    verify_cli_batches(binary, (("SELECT amount, NTH_VALUE(amount, 1 + 1) RESPECT NULLS OVER w, "
                 "NTH_VALUE(amount, 3, false) OVER w FROM slice_source WHERE user_id = 1 "
                 "WINDOW w AS (ORDER BY amount) ORDER BY amount",
                 ["\t".join(("4", r"\N", r"\N")), "\t".join(("6", "6", r"\N"))]),), settings, timeout=30)


def nth_value_sliding_frame(binary, settings, db):
    verify_cli_batches(binary, (("SELECT amount, NTH_VALUE(amount, 1) OVER (ORDER BY amount NULLS FIRST "
                 "ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) FROM slice_source "
                 "WHERE user_id = 2 ORDER BY amount NULLS FIRST",
                 ["\t".join((r"\N", r"\N")), "10\t" + r"\N"]),), settings, timeout=30)


def first_last_sliding_frame(binary, settings, db):
    verify_cli_batches(binary, (("SELECT amount, FIRST_VALUE(amount) OVER (ORDER BY amount ROWS BETWEEN 1 PRECEDING AND CURRENT ROW), "
                 "LAST_VALUE(amount) OVER (ORDER BY amount) FROM slice_source "
                 "WHERE user_id = 1 ORDER BY amount", ["4\t4\t4", "6\t4\t6"]),), settings, timeout=30)


def distribute_by_sort_by(binary, settings, db):
    (sql, equivalent) = (("SELECT user_id, RANK() OVER (DISTRIBUTE BY user_id % 2 SORT BY amount NULLS LAST) "
                 "FROM slice_source", ("DISTRIBUTE BY", "PARTITION BY", "SORT BY", "ORDER BY")))
    oracle = sql
    for old, new in zip(equivalent[::2], equivalent[1::2]):
        oracle = oracle.replace(old, new)
    expected = sorted("\t".join(r"\N" if value is None else str(value) for value in row)
                      for row in db.execute(oracle).fetchall())
    spark = subprocess.run([str(binary), 'frontend', 'spark-sql', '-e', sql], env=settings,
                           capture_output=True, text=True, timeout=30)
    assert spark.returncode == 0 and sorted(spark.stdout.splitlines()) == expected, (
        sql, expected, spark.stdout, spark.stderr)


def cluster_by(binary, settings, db):
    (sql, equivalent) = (("SELECT user_id, COUNT(*) OVER w FROM slice_source WINDOW w AS (CLUSTER BY amount > 0)",
                 ("CLUSTER BY", "PARTITION BY")))
    oracle = sql
    for old, new in zip(equivalent[::2], equivalent[1::2]):
        oracle = oracle.replace(old, new)
    expected = sorted("\t".join(r"\N" if value is None else str(value) for value in row)
                      for row in db.execute(oracle).fetchall())
    spark = subprocess.run([str(binary), 'frontend', 'spark-sql', '-e', sql], env=settings,
                           capture_output=True, text=True, timeout=30)
    assert spark.returncode == 0 and sorted(spark.stdout.splitlines()) == expected, (
        sql, expected, spark.stdout, spark.stderr)


def folded_range_offsets(binary, settings, db):
    (sql, equivalent) = (("SELECT user_id, COUNT(*) OVER (ORDER BY user_id NULLS FIRST "
                 "RANGE BETWEEN (1 + 1) PRECEDING AND (2 - 1) FOLLOWING) FROM slice_source",
                 ("(1 + 1) PRECEDING", "2 PRECEDING", "(2 - 1) FOLLOWING", "1 FOLLOWING")))
    oracle = sql
    for old, new in zip(equivalent[::2], equivalent[1::2]):
        oracle = oracle.replace(old, new)
    expected = sorted("\t".join(r"\N" if value is None else str(value) for value in row)
                      for row in db.execute(oracle).fetchall())
    spark = subprocess.run([str(binary), 'frontend', 'spark-sql', '-e', sql], env=settings,
                           capture_output=True, text=True, timeout=30)
    assert spark.returncode == 0 and sorted(spark.stdout.splitlines()) == expected, (
        sql, expected, spark.stdout, spark.stderr)


def negative_following_offset(binary, settings, db):
    (sql, equivalent) = (("SELECT amount, COUNT(*) OVER (SORT BY amount ROWS BETWEEN (-1 + 0) FOLLOWING AND 0 FOLLOWING) "
                 "FROM slice_source WHERE user_id = 1",
                 ("SORT BY", "ORDER BY", "(-1 + 0) FOLLOWING", "1 PRECEDING", "0 FOLLOWING", "CURRENT ROW")))
    oracle = sql
    for old, new in zip(equivalent[::2], equivalent[1::2]):
        oracle = oracle.replace(old, new)
    expected = sorted("\t".join(r"\N" if value is None else str(value) for value in row)
                      for row in db.execute(oracle).fetchall())
    spark = subprocess.run([str(binary), 'frontend', 'spark-sql', '-e', sql], env=settings,
                           capture_output=True, text=True, timeout=30)
    assert spark.returncode == 0 and sorted(spark.stdout.splitlines()) == expected, (
        sql, expected, spark.stdout, spark.stderr)


def window_expression(binary, settings, db):
    sql = ("SELECT user_id, COUNT(*) OVER w + 1 AS n, "
                 "CAST(RANK() OVER w AS BIGINT) + COUNT(*) OVER w AS combined "
                 "FROM slice_source WINDOW w AS (ORDER BY user_id NULLS FIRST)")
    expected = sorted("\t".join(r"\N" if value is None else str(value) for value in row)
                      for row in db.execute(sql).fetchall())
    spark = subprocess.run([str(binary), 'frontend', 'spark-sql', '-e', sql], env=settings,
                           capture_output=True, text=True, timeout=30)
    actual = sorted(spark.stdout.splitlines())
    assert spark.returncode == 0 and actual == expected, (sql, expected, actual, spark.stderr)


def computed_order_keys(binary, settings, db):
    sql = ("SELECT user_id, RANK() OVER w FROM slice_source "
                 "WINDOW w AS (PARTITION BY user_id % 2 ORDER BY user_id + 1 DESC NULLS LAST)")
    expected = sorted("\t".join(r"\N" if value is None else str(value) for value in row)
                      for row in db.execute(sql).fetchall())
    spark = subprocess.run([str(binary), 'frontend', 'spark-sql', '-e', sql], env=settings,
                           capture_output=True, text=True, timeout=30)
    actual = sorted(spark.stdout.splitlines())
    assert spark.returncode == 0 and actual == expected, (sql, expected, actual, spark.stderr)


def boolean_partition(binary, settings, db):
    sql = ("SELECT user_id, COUNT(*) OVER (PARTITION BY amount > 0) FROM slice_source")
    expected = sorted("\t".join(r"\N" if value is None else str(value) for value in row)
                      for row in db.execute(sql).fetchall())
    spark = subprocess.run([str(binary), 'frontend', 'spark-sql', '-e', sql], env=settings,
                           capture_output=True, text=True, timeout=30)
    actual = sorted(spark.stdout.splitlines())
    assert spark.returncode == 0 and actual == expected, (sql, expected, actual, spark.stderr)


def aggregate_plus_window(binary, settings, db):
    sql = ("SELECT user_id, COUNT(*) + RANK() OVER (ORDER BY user_id + 1 NULLS FIRST) "
                 "FROM slice_source GROUP BY user_id")
    expected = sorted("\t".join(r"\N" if value is None else str(value) for value in row)
                      for row in db.execute(sql).fetchall())
    spark = subprocess.run([str(binary), 'frontend', 'spark-sql', '-e', sql], env=settings,
                           capture_output=True, text=True, timeout=30)
    actual = sorted(spark.stdout.splitlines())
    assert spark.returncode == 0 and actual == expected, (sql, expected, actual, spark.stderr)


def coalesce_window_value(binary, settings, db):
    sql = ("SELECT user_id, COALESCE(MAX(amount) OVER (PARTITION BY user_id), CAST(0 AS BIGINT)) AS most "
                 "FROM slice_source")
    expected = sorted("\t".join(r"\N" if value is None else str(value) for value in row)
                      for row in db.execute(sql).fetchall())
    spark = subprocess.run([str(binary), 'frontend', 'spark-sql', '-e', sql], env=settings,
                           capture_output=True, text=True, timeout=30)
    actual = sorted(spark.stdout.splitlines())
    assert spark.returncode == 0 and actual == expected, (sql, expected, actual, spark.stderr)


def grouped_rank(binary, settings, db):
    sql = ("SELECT user_id, COUNT(*) + RANK() OVER (ORDER BY user_id NULLS FIRST) AS score "
                 "FROM slice_source GROUP BY user_id")
    expected = sorted("\t".join(r"\N" if value is None else str(value) for value in row)
                      for row in db.execute(sql).fetchall())
    spark = subprocess.run([str(binary), 'frontend', 'spark-sql', '-e', sql], env=settings,
                           capture_output=True, text=True, timeout=30)
    actual = sorted(spark.stdout.splitlines())
    assert spark.returncode == 0 and actual == expected, (sql, expected, actual, spark.stderr)


def global_and_partitioned_aggregates(binary, settings, db):
    sql = ("SELECT user_id, COUNT(*) OVER (), COUNT(amount) OVER (PARTITION BY user_id), "
                 "MIN(amount) OVER (PARTITION BY user_id), MAX(amount) OVER (PARTITION BY user_id) "
                 "FROM slice_source")
    expected = sorted("\t".join(r"\N" if value is None else str(value) for value in row)
                      for row in db.execute(sql).fetchall())
    spark = subprocess.run([str(binary), 'frontend', 'spark-sql', '-e', sql], env=settings,
                           capture_output=True, text=True, timeout=30)
    actual = sorted(spark.stdout.splitlines())
    assert spark.returncode == 0 and actual == expected, (sql, expected, actual, spark.stderr)


def default_ordered_frame(binary, settings, db):
    sql = ("SELECT user_id, COUNT(*) OVER (ORDER BY user_id NULLS FIRST) FROM slice_source")
    expected = sorted("\t".join(r"\N" if value is None else str(value) for value in row)
                      for row in db.execute(sql).fetchall())
    spark = subprocess.run([str(binary), 'frontend', 'spark-sql', '-e', sql], env=settings,
                           capture_output=True, text=True, timeout=30)
    actual = sorted(spark.stdout.splitlines())
    assert spark.returncode == 0 and actual == expected, (sql, expected, actual, spark.stderr)


def cumulative_range(binary, settings, db):
    sql = ("SELECT user_id, SUM(amount) OVER (ORDER BY user_id NULLS FIRST "
                 "RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) FROM slice_source")
    expected = sorted("\t".join(r"\N" if value is None else str(value) for value in row)
                      for row in db.execute(sql).fetchall())
    spark = subprocess.run([str(binary), 'frontend', 'spark-sql', '-e', sql], env=settings,
                           capture_output=True, text=True, timeout=30)
    actual = sorted(spark.stdout.splitlines())
    assert spark.returncode == 0 and actual == expected, (sql, expected, actual, spark.stderr)


def sliding_rows(binary, settings, db):
    sql = ("SELECT user_id, amount, AVG(amount) OVER (PARTITION BY user_id ORDER BY amount NULLS LAST "
                 "ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) FROM slice_source")
    expected = sorted("\t".join(r"\N" if value is None else str(value) for value in row)
                      for row in db.execute(sql).fetchall())
    spark = subprocess.run([str(binary), 'frontend', 'spark-sql', '-e', sql], env=settings,
                           capture_output=True, text=True, timeout=30)
    actual = sorted(spark.stdout.splitlines())
    assert spark.returncode == 0 and actual == expected, (sql, expected, actual, spark.stderr)


def unbounded_following(binary, settings, db):
    sql = ("SELECT user_id, COUNT(*) OVER (ORDER BY user_id NULLS FIRST "
                 "ROWS BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING) FROM slice_source GROUP BY user_id")
    expected = sorted("\t".join(r"\N" if value is None else str(value) for value in row)
                      for row in db.execute(sql).fetchall())
    spark = subprocess.run([str(binary), 'frontend', 'spark-sql', '-e', sql], env=settings,
                           capture_output=True, text=True, timeout=30)
    actual = sorted(spark.stdout.splitlines())
    assert spark.returncode == 0 and actual == expected, (sql, expected, actual, spark.stderr)


def range_shorthand(binary, settings, db):
    sql = ("SELECT user_id, COUNT(*) OVER (ORDER BY user_id ASC NULLS FIRST RANGE 1 PRECEDING), "
                 "SUM(amount) OVER (ORDER BY user_id DESC NULLS LAST RANGE BETWEEN CURRENT ROW AND 1 FOLLOWING) "
                 "FROM slice_source")
    expected = sorted("\t".join(r"\N" if value is None else str(value) for value in row)
                      for row in db.execute(sql).fetchall())
    spark = subprocess.run([str(binary), 'frontend', 'spark-sql', '-e', sql], env=settings,
                           capture_output=True, text=True, timeout=30)
    actual = sorted(spark.stdout.splitlines())
    assert spark.returncode == 0 and actual == expected, (sql, expected, actual, spark.stderr)


def named_range_frame(binary, settings, db):
    sql = ("SELECT user_id, MAX(amount) OVER w FROM slice_source "
                 "WINDOW w AS (ORDER BY user_id NULLS FIRST RANGE BETWEEN 1 PRECEDING AND 2147483648 FOLLOWING)")
    expected = sorted("\t".join(r"\N" if value is None else str(value) for value in row)
                      for row in db.execute(sql).fetchall())
    spark = subprocess.run([str(binary), 'frontend', 'spark-sql', '-e', sql], env=settings,
                           capture_output=True, text=True, timeout=30)
    actual = sorted(spark.stdout.splitlines())
    assert spark.returncode == 0 and actual == expected, (sql, expected, actual, spark.stderr)


def peer_range_boundaries(binary, settings, db):
    sql = ("SELECT user_id, COUNT(*) OVER (ORDER BY user_id NULLS FIRST RANGE BETWEEN 0 PRECEDING AND "
                 "0 FOLLOWING) FROM slice_source")
    expected = sorted("\t".join(r"\N" if value is None else str(value) for value in row)
                      for row in db.execute(sql).fetchall())
    spark = subprocess.run([str(binary), 'frontend', 'spark-sql', '-e', sql], env=settings,
                           capture_output=True, text=True, timeout=30)
    actual = sorted(spark.stdout.splitlines())
    assert spark.returncode == 0 and actual == expected, (sql, expected, actual, spark.stderr)


def decimal_descending_range(binary, settings, db):
    sql = ("SELECT user_id, COUNT(*) OVER (ORDER BY CAST(user_id AS DECIMAL(8, 2)) DESC NULLS FIRST "
                 "RANGE BETWEEN .50 PRECEDING AND 1.25 FOLLOWING) FROM slice_source")
    expected = sorted("\t".join(r"\N" if value is None else str(value) for value in row)
                      for row in db.execute(sql).fetchall())
    spark = subprocess.run([str(binary), 'frontend', 'spark-sql', '-e', sql], env=settings,
                           capture_output=True, text=True, timeout=30)
    actual = sorted(spark.stdout.splitlines())
    assert spark.returncode == 0 and actual == expected, (sql, expected, actual, spark.stderr)


def decimal_named_range(binary, settings, db):
    sql = ("SELECT user_id, COUNT(*) OVER w FROM slice_source WINDOW w AS "
                 "(ORDER BY CAST(user_id AS DECIMAL(8, 2)) NULLS FIRST RANGE 1.25 PRECEDING)")
    expected = sorted("\t".join(r"\N" if value is None else str(value) for value in row)
                      for row in db.execute(sql).fetchall())
    spark = subprocess.run([str(binary), 'frontend', 'spark-sql', '-e', sql], env=settings,
                           capture_output=True, text=True, timeout=30)
    actual = sorted(spark.stdout.splitlines())
    assert spark.returncode == 0 and actual == expected, (sql, expected, actual, spark.stderr)


def cume_dist_rejects_rows(binary, settings, db):
    (sql, error) = (("SELECT CUME_DIST() OVER (ORDER BY user_id ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) "
                 "FROM slice_source", "window frame must match"))
    spark = subprocess.run([str(binary), 'frontend', 'spark-sql', '-e', sql], env=settings,
                           capture_output=True, text=True, timeout=30)
    assert spark.returncode != 0 and error in spark.stderr, (sql, spark.stdout, spark.stderr)


def rank_requires_order(binary, settings, db):
    (sql, error) = (("SELECT ROW_NUMBER() OVER ()", "ranking window requires ORDER BY"))
    spark = subprocess.run([str(binary), 'frontend', 'spark-sql', '-e', sql], env=settings,
                           capture_output=True, text=True, timeout=30)
    assert spark.returncode != 0 and error in spark.stderr, (sql, spark.stdout, spark.stderr)


def double_literal_overflow(binary, settings, db):
    (sql, error) = (("SELECT 1E309", "DOUBLE literal out of range"))
    spark = subprocess.run([str(binary), 'frontend', 'spark-sql', '-e', sql], env=settings,
                           capture_output=True, text=True, timeout=30)
    assert spark.returncode != 0 and error in spark.stderr, (sql, spark.stdout, spark.stderr)


def float_literal_overflow(binary, settings, db):
    (sql, error) = (("SELECT -3.4028235E39f", "FLOAT literal out of range"))
    spark = subprocess.run([str(binary), 'frontend', 'spark-sql', '-e', sql], env=settings,
                           capture_output=True, text=True, timeout=30)
    assert spark.returncode != 0 and error in spark.stderr, (sql, spark.stdout, spark.stderr)


def missing_exponent_digits(binary, settings, db):
    (sql, error) = (("SELECT 1e+", "expected digits in numeric exponent"))
    spark = subprocess.run([str(binary), 'frontend', 'spark-sql', '-e', sql], env=settings,
                           capture_output=True, text=True, timeout=30)
    assert spark.returncode != 0 and error in spark.stderr, (sql, spark.stdout, spark.stderr)


def decimal_fraction_precision_overflow(binary, settings, db):
    (sql, error) = (("SELECT 1.20E-38BD", "DECIMAL literal precision exceeds 38"))
    spark = subprocess.run([str(binary), 'frontend', 'spark-sql', '-e', sql], env=settings,
                           capture_output=True, text=True, timeout=30)
    assert spark.returncode != 0 and error in spark.stderr, (sql, spark.stdout, spark.stderr)


def decimal_integer_precision_overflow(binary, settings, db):
    (sql, error) = (("SELECT 1E38BD", "DECIMAL literal precision exceeds 38"))
    spark = subprocess.run([str(binary), 'frontend', 'spark-sql', '-e', sql], env=settings,
                           capture_output=True, text=True, timeout=30)
    assert spark.returncode != 0 and error in spark.stderr, (sql, spark.stdout, spark.stderr)


def decimal_exponent_overflow(binary, settings, db):
    (sql, error) = (("SELECT 1E2147483648BD", "DECIMAL exponent out of range"))
    spark = subprocess.run([str(binary), 'frontend', 'spark-sql', '-e', sql], env=settings,
                           capture_output=True, text=True, timeout=30)
    assert spark.returncode != 0 and error in spark.stderr, (sql, spark.stdout, spark.stderr)


def cluster_cannot_have_order(binary, settings, db):
    (sql, error) = (("SELECT COUNT(*) OVER (CLUSTER BY user_id ORDER BY amount) FROM slice_source",
                 "expected closing window parenthesis"))
    spark = subprocess.run([str(binary), 'frontend', 'spark-sql', '-e', sql], env=settings,
                           capture_output=True, text=True, timeout=30)
    assert spark.returncode != 0 and error in spark.stderr, (sql, spark.stdout, spark.stderr)


def rows_requires_constant_offset(binary, settings, db):
    (sql, error) = (("SELECT COUNT(*) OVER (ORDER BY amount ROWS user_id PRECEDING) FROM slice_source",
                 "ROWS frame offset requires a constant INT"))
    spark = subprocess.run([str(binary), 'frontend', 'spark-sql', '-e', sql], env=settings,
                           capture_output=True, text=True, timeout=30)
    assert spark.returncode != 0 and error in spark.stderr, (sql, spark.stdout, spark.stderr)


def ungrouped_order_key(binary, settings, db):
    (sql, error) = (("SELECT COUNT(*), RANK() OVER (ORDER BY amount + 1) FROM slice_source GROUP BY user_id",
                 "window key must appear in GROUP BY"))
    spark = subprocess.run([str(binary), 'frontend', 'spark-sql', '-e', sql], env=settings,
                           capture_output=True, text=True, timeout=30)
    assert spark.returncode != 0 and error in spark.stderr, (sql, spark.stdout, spark.stderr)


def lead_requires_constant_offset(binary, settings, db):
    (sql, error) = (("SELECT LEAD(amount, user_id) OVER (ORDER BY amount) FROM slice_source", "constant INT offset"))
    spark = subprocess.run([str(binary), 'frontend', 'spark-sql', '-e', sql], env=settings,
                           capture_output=True, text=True, timeout=30)
    assert spark.returncode != 0 and error in spark.stderr, (sql, spark.stdout, spark.stderr)


def lag_requires_order(binary, settings, db):
    (sql, error) = (("SELECT LAG(amount) OVER () FROM slice_source", "LEAD and LAG require ORDER BY"))
    spark = subprocess.run([str(binary), 'frontend', 'spark-sql', '-e', sql], env=settings,
                           capture_output=True, text=True, timeout=30)
    assert spark.returncode != 0 and error in spark.stderr, (sql, spark.stdout, spark.stderr)


def nth_requires_positive_index(binary, settings, db):
    (sql, error) = (("SELECT NTH_VALUE(amount, 0) OVER (ORDER BY user_id) FROM slice_source",
                 "NTH_VALUE requires a positive constant INT position"))
    spark = subprocess.run([str(binary), 'frontend', 'spark-sql', '-e', sql], env=settings,
                           capture_output=True, text=True, timeout=30)
    assert spark.returncode != 0 and error in spark.stderr, (sql, spark.stdout, spark.stderr)


def nth_requires_order(binary, settings, db):
    (sql, error) = (("SELECT NTH_VALUE(amount, 1) OVER () FROM slice_source", "NTH_VALUE requires ORDER BY"))
    spark = subprocess.run([str(binary), 'frontend', 'spark-sql', '-e', sql], env=settings,
                           capture_output=True, text=True, timeout=30)
    assert spark.returncode != 0 and error in spark.stderr, (sql, spark.stdout, spark.stderr)


def lead_rejects_frame(binary, settings, db):
    (sql, error) = (("SELECT LEAD(amount) OVER (ORDER BY amount ROWS CURRENT ROW) FROM slice_source",
                 "LEAD and LAG do not accept a window frame"))
    spark = subprocess.run([str(binary), 'frontend', 'spark-sql', '-e', sql], env=settings,
                           capture_output=True, text=True, timeout=30)
    assert spark.returncode != 0 and error in spark.stderr, (sql, spark.stdout, spark.stderr)


def nonconstant_null_policy(binary, settings, db):
    (sql, error) = (("SELECT LAST_VALUE(amount, amount > 0) OVER (ORDER BY user_id) FROM slice_source",
                 "first/last null policy must be a BOOLEAN literal"))
    spark = subprocess.run([str(binary), 'frontend', 'spark-sql', '-e', sql], env=settings,
                           capture_output=True, text=True, timeout=30)
    assert spark.returncode != 0 and error in spark.stderr, (sql, spark.stdout, spark.stderr)


def ntile_requires_positive_buckets(binary, settings, db):
    (sql, error) = (("SELECT NTILE(0) OVER (ORDER BY user_id) FROM slice_source", "positive constant INT"))
    spark = subprocess.run([str(binary), 'frontend', 'spark-sql', '-e', sql], env=settings,
                           capture_output=True, text=True, timeout=30)
    assert spark.returncode != 0 and error in spark.stderr, (sql, spark.stdout, spark.stderr)


def ntile_requires_constant_buckets(binary, settings, db):
    (sql, error) = (("SELECT NTILE(user_id) OVER (ORDER BY amount) FROM slice_source", "positive constant INT"))
    spark = subprocess.run([str(binary), 'frontend', 'spark-sql', '-e', sql], env=settings,
                           capture_output=True, text=True, timeout=30)
    assert spark.returncode != 0 and error in spark.stderr, (sql, spark.stdout, spark.stderr)


def ntile_requires_order(binary, settings, db):
    (sql, error) = (("SELECT NTILE(2) OVER () FROM slice_source", "ranking window requires ORDER BY"))
    spark = subprocess.run([str(binary), 'frontend', 'spark-sql', '-e', sql], env=settings,
                           capture_output=True, text=True, timeout=30)
    assert spark.returncode != 0 and error in spark.stderr, (sql, spark.stdout, spark.stderr)


def ntile_rejects_range(binary, settings, db):
    (sql, error) = (("SELECT NTILE(2) OVER (ORDER BY user_id RANGE UNBOUNDED PRECEDING) FROM slice_source",
                 "window frame must match"))
    spark = subprocess.run([str(binary), 'frontend', 'spark-sql', '-e', sql], env=settings,
                           capture_output=True, text=True, timeout=30)
    assert spark.returncode != 0 and error in spark.stderr, (sql, spark.stdout, spark.stderr)


def window_in_where(binary, settings, db):
    (sql, error) = (("SELECT user_id FROM slice_source WHERE COUNT(*) OVER () > 0", "aggregate requires SELECT or HAVING"))
    spark = subprocess.run([str(binary), 'frontend', 'spark-sql', '-e', sql], env=settings,
                           capture_output=True, text=True, timeout=30)
    assert spark.returncode != 0 and error in spark.stderr, (sql, spark.stdout, spark.stderr)


def window_in_having(binary, settings, db):
    (sql, error) = (("SELECT COUNT(*) FROM slice_source HAVING RANK() OVER (ORDER BY user_id) > 0",
                 "HAVING does not support window functions"))
    spark = subprocess.run([str(binary), 'frontend', 'spark-sql', '-e', sql], env=settings,
                           capture_output=True, text=True, timeout=30)
    assert spark.returncode != 0 and error in spark.stderr, (sql, spark.stdout, spark.stderr)


def unknown_window(binary, settings, db):
    (sql, error) = (("SELECT COUNT(*) OVER missing FROM slice_source", "unknown WINDOW reference"))
    spark = subprocess.run([str(binary), 'frontend', 'spark-sql', '-e', sql], env=settings,
                           capture_output=True, text=True, timeout=30)
    assert spark.returncode != 0 and error in spark.stderr, (sql, spark.stdout, spark.stderr)


def duplicate_window(binary, settings, db):
    (sql, error) = (("SELECT COUNT(*) OVER w FROM slice_source WINDOW w AS (), w AS ()", "duplicate WINDOW definition"))
    spark = subprocess.run([str(binary), 'frontend', 'spark-sql', '-e', sql], env=settings,
                           capture_output=True, text=True, timeout=30)
    assert spark.returncode != 0 and error in spark.stderr, (sql, spark.stdout, spark.stderr)


def unknown_window_definition(binary, settings, db):
    (sql, error) = (("SELECT COUNT(*) OVER w FROM slice_source WINDOW w AS missing", "unknown WINDOW definition"))
    spark = subprocess.run([str(binary), 'frontend', 'spark-sql', '-e', sql], env=settings,
                           capture_output=True, text=True, timeout=30)
    assert spark.returncode != 0 and error in spark.stderr, (sql, spark.stdout, spark.stderr)


def indirect_window_reference(binary, settings, db):
    (sql, error) = (("SELECT COUNT(*) OVER w FROM slice_source WINDOW w AS b, b AS c, c AS ()",
                 "WINDOW definition must reference an inline specification"))
    spark = subprocess.run([str(binary), 'frontend', 'spark-sql', '-e', sql], env=settings,
                           capture_output=True, text=True, timeout=30)
    assert spark.returncode != 0 and error in spark.stderr, (sql, spark.stdout, spark.stderr)


def window_name_cannot_escape_cte(binary, settings, db):
    (sql, error) = (("WITH q AS (SELECT COUNT(*) OVER w AS n FROM slice_source WINDOW w AS ()) "
                 "SELECT MAX(n) OVER w FROM q", "unknown WINDOW reference"))
    spark = subprocess.run([str(binary), 'frontend', 'spark-sql', '-e', sql], env=settings,
                           capture_output=True, text=True, timeout=30)
    assert spark.returncode != 0 and error in spark.stderr, (sql, spark.stdout, spark.stderr)


def window_filter_unsupported(binary, settings, db):
    (sql, error) = (("SELECT COUNT(amount) FILTER (WHERE amount > 1) OVER (PARTITION BY user_id) FROM slice_source",
                 "aggregate window functions do not support FILTER"))
    spark = subprocess.run([str(binary), 'frontend', 'spark-sql', '-e', sql], env=settings,
                           capture_output=True, text=True, timeout=30)
    assert spark.returncode != 0 and error in spark.stderr, (sql, spark.stdout, spark.stderr)


def window_distinct_unsupported(binary, settings, db):
    (sql, error) = (("SELECT COUNT(DISTINCT amount) OVER (PARTITION BY user_id) FROM slice_source",
                 "aggregate window functions do not support DISTINCT"))
    spark = subprocess.run([str(binary), 'frontend', 'spark-sql', '-e', sql], env=settings,
                           capture_output=True, text=True, timeout=30)
    assert spark.returncode != 0 and error in spark.stderr, (sql, spark.stdout, spark.stderr)


def inverted_rows_bounds(binary, settings, db):
    (sql, error) = (("SELECT COUNT(*) OVER (ORDER BY user_id ROWS BETWEEN 1 PRECEDING AND 2 PRECEDING) "
                 "FROM slice_source", "invalid window frame boundary order"))
    spark = subprocess.run([str(binary), 'frontend', 'spark-sql', '-e', sql], env=settings,
                           capture_output=True, text=True, timeout=30)
    assert spark.returncode != 0 and error in spark.stderr, (sql, spark.stdout, spark.stderr)


def range_needs_order(binary, settings, db):
    (sql, error) = (("SELECT COUNT(*) OVER (RANGE 1 PRECEDING) FROM slice_source",
                 "RANGE offsets require exactly one ORDER BY column"))
    spark = subprocess.run([str(binary), 'frontend', 'spark-sql', '-e', sql], env=settings,
                           capture_output=True, text=True, timeout=30)
    assert spark.returncode != 0 and error in spark.stderr, (sql, spark.stdout, spark.stderr)


def range_rejects_multiple_order_columns(binary, settings, db):
    (sql, error) = (("SELECT COUNT(*) OVER (ORDER BY user_id, amount RANGE 1 PRECEDING) FROM slice_source",
                 "RANGE offsets require exactly one ORDER BY column"))
    spark = subprocess.run([str(binary), 'frontend', 'spark-sql', '-e', sql], env=settings,
                           capture_output=True, text=True, timeout=30)
    assert spark.returncode != 0 and error in spark.stderr, (sql, spark.stdout, spark.stderr)


def inverted_range_bounds(binary, settings, db):
    (sql, error) = (("SELECT COUNT(*) OVER (ORDER BY user_id RANGE BETWEEN 1 PRECEDING AND 2 PRECEDING) "
                 "FROM slice_source", "invalid window frame boundary order"))
    spark = subprocess.run([str(binary), 'frontend', 'spark-sql', '-e', sql], env=settings,
                           capture_output=True, text=True, timeout=30)
    assert spark.returncode != 0 and error in spark.stderr, (sql, spark.stdout, spark.stderr)


def folded_inverted_range_bounds(binary, settings, db):
    (sql, error) = (("SELECT COUNT(*) OVER (ORDER BY user_id RANGE BETWEEN (3 - 2) PRECEDING AND (1 + 1) PRECEDING) "
                 "FROM slice_source", "invalid window frame boundary order"))
    spark = subprocess.run([str(binary), 'frontend', 'spark-sql', '-e', sql], env=settings,
                           capture_output=True, text=True, timeout=30)
    assert spark.returncode != 0 and error in spark.stderr, (sql, spark.stdout, spark.stderr)


def range_offset_overflow(binary, settings, db):
    (sql, error) = (("SELECT COUNT(*) OVER (ORDER BY user_id RANGE (2147483647 + 1) PRECEDING) FROM slice_source",
                 "RANGE requires a representable constant integer offset"))
    spark = subprocess.run([str(binary), 'frontend', 'spark-sql', '-e', sql], env=settings,
                           capture_output=True, text=True, timeout=30)
    assert spark.returncode != 0 and error in spark.stderr, (sql, spark.stdout, spark.stderr)


def inverted_decimal_bounds(binary, settings, db):
    (sql, error) = (("SELECT COUNT(*) OVER (ORDER BY CAST(user_id AS DECIMAL(8, 2)) "
                 "RANGE BETWEEN .55 PRECEDING AND 1.1 PRECEDING) FROM slice_source",
                 "invalid window frame boundary order"))
    spark = subprocess.run([str(binary), 'frontend', 'spark-sql', '-e', sql], env=settings,
                           capture_output=True, text=True, timeout=30)
    assert spark.returncode != 0 and error in spark.stderr, (sql, spark.stdout, spark.stderr)


def range_requires_exact_decimal_scale(binary, settings, db):
    (sql, error) = (("SELECT COUNT(*) OVER (ORDER BY CAST(user_id AS DECIMAL(8, 2)) "
                 "RANGE .125 PRECEDING) FROM slice_source", "RANGE offset exceeds the exact DECIMAL sort-key type"))
    spark = subprocess.run([str(binary), 'frontend', 'spark-sql', '-e', sql], env=settings,
                           capture_output=True, text=True, timeout=30)
    assert spark.returncode != 0 and error in spark.stderr, (sql, spark.stdout, spark.stderr)


def integer_division_by_zero(binary, settings, db):
    (sql, error) = (("select 5 div 0", "zero"))
    spark = subprocess.run([str(binary), 'frontend', 'spark-sql', '-e', sql], env=settings,
                           capture_output=True, text=True, timeout=30)
    assert spark.returncode != 0 and error in spark.stderr, (sql, spark.stdout, spark.stderr)


def modulo_by_zero(binary, settings, db):
    (sql, error) = (("select 5 % 0", "zero"))
    spark = subprocess.run([str(binary), 'frontend', 'spark-sql', '-e', sql], env=settings,
                           capture_output=True, text=True, timeout=30)
    assert spark.returncode != 0 and error in spark.stderr, (sql, spark.stdout, spark.stderr)


def mod_by_zero(binary, settings, db):
    (sql, error) = (("select mod(7, 0)", "zero"))
    spark = subprocess.run([str(binary), 'frontend', 'spark-sql', '-e', sql], env=settings,
                           capture_output=True, text=True, timeout=30)
    assert spark.returncode != 0 and error in spark.stderr, (sql, spark.stdout, spark.stderr)


def large_integer_literal(binary, settings, db):
    (sql, error) = (("SELECT 123456789012345678901234567890123456789", "DECIMAL literal precision exceeds 38"))
    spark = subprocess.run([str(binary), 'frontend', 'spark-sql', '-e', sql], env=settings,
                           capture_output=True, text=True, timeout=30)
    assert spark.returncode != 0 and error in spark.stderr, (sql, spark.stdout, spark.stderr)


def inconsistent_row_width(binary, settings, db):
    (sql, error) = (("VALUES (1, 2), (3)", "same width"))
    spark = subprocess.run([str(binary), 'frontend', 'spark-sql', '-e', sql], env=settings,
                           capture_output=True, text=True, timeout=30)
    assert spark.returncode != 0 and error in spark.stderr, (sql, spark.stdout, spark.stderr)


def wrong_alias_count(binary, settings, db):
    (sql, error) = (("VALUES (1, 2) AS t(k)", "column alias count must match query output"))
    spark = subprocess.run([str(binary), 'frontend', 'spark-sql', '-e', sql], env=settings,
                           capture_output=True, text=True, timeout=30)
    assert spark.returncode != 0 and error in spark.stderr, (sql, spark.stdout, spark.stderr)


def incompatible_types(binary, settings, db):
    (sql, error) = (("VALUES (1), (TRUE)", "types are incompatible"))
    spark = subprocess.run([str(binary), 'frontend', 'spark-sql', '-e', sql], env=settings,
                           capture_output=True, text=True, timeout=30)
    assert spark.returncode != 0 and error in spark.stderr, (sql, spark.stdout, spark.stderr)


def invalid_decimal_scale(binary, settings, db):
    (sql, error) = (("SELECT CAST(1 AS DECIMAL(2, 3))", "invalid DECIMAL precision or scale"))
    spark = subprocess.run([str(binary), 'frontend', 'spark-sql', '-e', sql], env=settings,
                           capture_output=True, text=True, timeout=30)
    assert spark.returncode != 0 and error in spark.stderr, (sql, spark.stdout, spark.stderr)


def tinyint_cast_overflow(binary, settings, db):
    (sql, error) = (("SELECT CAST(128 AS TINYINT)", "out of range"))
    spark = subprocess.run([str(binary), 'frontend', 'spark-sql', '-e', sql], env=settings,
                           capture_output=True, text=True, timeout=30)
    assert spark.returncode != 0 and error in spark.stderr, (sql, spark.stdout, spark.stderr)


def clock_session_consistency(binary, settings, db):
    clock = subprocess.run(
        [str(binary), 'frontend', 'spark-sql', '-e',
         'SELECT CURRENT_TIMESTAMP = NOW(), TYPEOF(NOW()), '
         'TYPEOF(LOCALTIMESTAMP()), TYPEOF(CURRENT_DATE), CURRENT_DATE = CURDATE(); '
         'CREATE TEMPORARY VIEW statement_clock AS SELECT NOW() AS instant; '
         'SELECT instant = CURRENT_TIMESTAMP() FROM statement_clock; '
         'SELECT CURRENT_TIMESTAMP FROM VALUES (42) t(current_timestamp); '
         'SELECT count(*) FROM VALUES (1), (2) t(n) GROUP BY CURRENT_DATE '
         'HAVING CURRENT_DATE = CURDATE() ORDER BY CURRENT_TIMESTAMP; '
         'SELECT NOW(); SELECT NOW()'],
        env=settings, capture_output=True, text=True, timeout=30)
    assert clock.returncode == 0 and clock.stdout.splitlines()[:4] == [
        'true\ttimestamp\ttimestamp_ntz\tdate\ttrue', 'true', '42', '2',
    ], (clock.stdout, clock.stderr)
    instants = clock.stdout.splitlines()[4:]
    assert len(instants) == 2 and instants[0] != instants[1], clock.stdout


def count_struct(binary, settings, db):
    count_struct = subprocess.run(
        [str(binary), 'frontend', 'spark-sql', '-e',
         'SELECT COUNT(STRUCT(a AS x, STRUCT(b))), COUNT(STRUCT(t.*)), COUNT(a, b) '
         'FROM VALUES (1, NULL), (NULL, 2), (1, 2) t(a,b); '
         'SELECT COUNT(STRUCT(a, b)) FROM VALUES (1, 2) t(a,b) WHERE FALSE'],
        env=settings, capture_output=True, text=True, timeout=30)
    assert count_struct.returncode == 0 and count_struct.stdout.splitlines() == [
        '3\t3\t1', '0',
    ], (count_struct.stdout, count_struct.stderr)


def positive(binary, settings, db):
    positive = subprocess.run(
        [str(binary), 'frontend', 'spark-sql', '-e',
         "SELECT POSITIVE(-5), POSITIVE(' 2.5 '), POSITIVE(NULL), "
         "TYPEOF(POSITIVE(CAST(1 AS TINYINT))), TYPEOF(POSITIVE(1.23BD)), TYPEOF(POSITIVE(NULL)); "
         "SELECT POSITIVE(n) FROM VALUES (-3), (0), (NULL) AS t(n) ORDER BY n NULLS LAST"],
        env=settings, capture_output=True, text=True, timeout=30)
    assert positive.returncode == 0 and positive.stdout.splitlines() == [
        "-5\t2.5\t" + r"\N" + "\ttinyint\tdecimal(3,2)\tdouble",
        "-3", "0", r"\N",
    ], (positive.stdout, positive.stderr)


def negative(binary, settings, db):
    negative = subprocess.run(
        [str(binary), 'frontend', 'spark-sql', '-e',
         "SELECT NEGATIVE(5), NEGATIVE(' -2.5 '), NEGATIVE(NULL), "
         "TYPEOF(NEGATIVE(1Y)), TYPEOF(NEGATIVE(1.23BD)), TYPEOF(NEGATIVE(1F)), "
         "NEGATIVE(0.0D), NEGATIVE('-0.0'); "
         "SELECT NEGATIVE(n), NEGATIVE(d) FROM VALUES "
         "(-3, 1.23BD), (0, -0.50BD), (NULL, NULL) AS t(n,d) ORDER BY n NULLS LAST"],
        env=settings, capture_output=True, text=True, timeout=30)
    assert negative.returncode == 0 and negative.stdout.splitlines() == [
        "-5\t2.5\t" + r"\N" + "\ttinyint\tdecimal(3,2)\tfloat\t-0.0\t0.0",
        "3\t-1.23", "0\t0.50", r"\N" + "\t" + r"\N",
    ], (negative.stdout, negative.stderr)


def prefix_signs(binary, settings, db):
    prefix = subprocess.run(
        [str(binary), 'frontend', 'spark-sql', '-e',
         "SELECT +n, -n * 2 + 1, -(n + 1), -(-n), 5 - -n, "
         "TYPEOF(-n::SMALLINT), -9223372036854775808L "
         "FROM VALUES (3), (NULL) AS t(n) ORDER BY n NULLS LAST"],
        env=settings, capture_output=True, text=True, timeout=30)
    assert prefix.returncode == 0 and prefix.stdout.splitlines() == [
        "3\t-5\t-4\t3\t8\tsmallint\t-9223372036854775808",
        "\t".join([r"\N"] * 5 + ["smallint", "-9223372036854775808"]),
    ], (prefix.stdout, prefix.stderr)


def negative_overflow(binary, settings, db):
    negative_overflow = subprocess.run(
        [str(binary), 'frontend', 'spark-sql', '-e', "SELECT NEGATIVE(-9223372036854775808L)"],
        env=settings, capture_output=True, text=True, timeout=30)
    assert negative_overflow.returncode != 0 and not negative_overflow.stdout and (
        "overflow" in negative_overflow.stderr.lower()
    ), (negative_overflow.stdout, negative_overflow.stderr)


def factorial(binary, settings, db):
    factorial = subprocess.run(
        [str(binary), 'frontend', 'spark-sql', '-e',
         "SELECT FACTORIAL(0), FACTORIAL(' 5 '), FACTORIAL(20L), FACTORIAL(21L), FACTORIAL(NULL); "
         "SELECT FACTORIAL(n) FROM VALUES (-1), (0), (6), (20), (21), (NULL) AS t(n) ORDER BY n NULLS LAST; "
         "DESCRIBE QUERY SELECT FACTORIAL(5) AS f"],
        env=settings, capture_output=True, text=True, timeout=30)
    assert factorial.returncode == 0 and factorial.stdout.splitlines() == [
        "1\t120\t2432902008176640000\t" + r"\N" + "\t" + r"\N",
        r"\N", "1", "720", "2432902008176640000", r"\N", r"\N", "f\tbigint\t" + r"\N",
    ], (factorial.stdout, factorial.stderr)


def factorial_overflow(binary, settings, db):
    factorial_overflow = subprocess.run(
        [str(binary), 'frontend', 'spark-sql', '-e', "SELECT FACTORIAL(2147483648L)"],
        env=settings, capture_output=True, text=True, timeout=30)
    assert factorial_overflow.returncode != 0 and not factorial_overflow.stdout and (
        "out of range for the destination type INT32" in factorial_overflow.stderr
    ), (factorial_overflow.stdout, factorial_overflow.stderr)


def nearest_even(binary, settings, db):
    nearest_even = subprocess.run(
        [str(binary), 'frontend', 'spark-sql', '-e',
         "SELECT RINT(1.5D), RINT(2.5D), RINT(-1.5D), RINT(-2.5D), RINT('-0.0'), "
         "RINT(-0.5D), RINT('-0.5000000000000001'), RINT('NaN'), RINT('Infinity'), RINT(NULL); "
         "SELECT RINT(n) = target FROM VALUES "
         "(1, 4503599627370495.5D, 4503599627370496.0D), "
         "(2, 4503599627370497.0D, 4503599627370497.0D), "
         "(3, 0.5000000000000001D, 1.0D) AS t(k,n,target) ORDER BY k; "
         "DESCRIBE QUERY SELECT RINT(1) AS r"],
        env=settings, capture_output=True, text=True, timeout=30)
    assert nearest_even.returncode == 0 and nearest_even.stdout.splitlines() == [
        "2.0\t2.0\t-2.0\t-2.0\t-0.0\t-0.0\t-1.0\tNaN\tInfinity\t" + r"\N",
        "true", "true", "true", "r\tdouble\t" + r"\N",
    ], (nearest_even.stdout, nearest_even.stderr)


def angle_conversion(binary, settings, db):
    angles = subprocess.run(
        [str(binary), 'frontend', 'spark-sql', '-e',
         "SELECT RADIANS('180') = PI(), DEGREES(PI()) = 180.0D, "
         "RADIANS('-0.0'), DEGREES('NaN'), DEGREES('-Infinity'), RADIANS(NULL); "
         "SELECT RADIANS(n) = PI() FROM VALUES (180S), (NULL) AS t(n) ORDER BY n NULLS LAST; "
         "DESCRIBE QUERY SELECT DEGREES(0) AS d, RADIANS(0) AS r"],
        env=settings, capture_output=True, text=True, timeout=30)
    assert angles.returncode == 0 and angles.stdout.splitlines() == [
        "true\ttrue\t-0.0\tNaN\t-Infinity\t" + r"\N", "true", r"\N",
        "d\tdouble\t" + r"\N", "r\tdouble\t" + r"\N",
    ], (angles.stdout, angles.stderr)


def cast_to_text(binary, settings, db):
    binary_cast = subprocess.run(
        [str(binary), 'frontend', 'spark-sql', '-e',
         "SELECT CAST(X'C3A9F09F9880' AS STRING), STRING(X'41'), "
         "CAST(CAST(NULL AS BINARY) AS STRING); "
         "SELECT STRING(b) FROM VALUES (1, X'57'), (2, X'C3A9'), (3, NULL) AS t(k,b) ORDER BY k; "
         "DESCRIBE QUERY SELECT STRING(X'57') AS s"],
        env=settings, capture_output=True, text=True, timeout=30)
    assert binary_cast.returncode == 0 and binary_cast.stdout.splitlines() == [
        "é😀\tA\t" + r"\N", "W", "é", r"\N", "s\tstring\t" + r"\N",
    ], (binary_cast.stdout, binary_cast.stderr)


def concatenation(binary, settings, db):
    binary_concat = subprocess.run(
        [str(binary), 'frontend', 'spark-sql', '-e',
         "SELECT X'C3A9' || 'x' || X'57', CONCAT('x', X'C3A9', 2), "
         "CONCAT_WS(X'7C', X'C3A9', NULL, 'z'), HEX(X'FF' || X'80'), "
         "TYPEOF(CONCAT(X'FF', X'80')), CONCAT('x', CAST(NULL AS BINARY)); "
         "SELECT HEX(X'C3A9' || X'57'), TYPEOF(CONCAT(X'C3A9', X'57')), TYPEOF(X'C3A9' || X'57')"],
        env=settings, capture_output=True, text=True, timeout=30)
    assert binary_concat.returncode == 0 and binary_concat.stdout.splitlines() == [
        "éxW\txé2\té|z\tFF80\tbinary\t" + r"\N",
        "C3A957\tbinary\tbinary",
    ], (binary_concat.stdout, binary_concat.stderr)
    key = "spark.sql.function.concatBinaryAsString"
    for statement in (f"SET {key}", f"SET {key}=true", f"SET {key}=false", f"RESET {key}"):
        check_cli_failure(binary, settings, statement, [], "unsupported Spark SQL session setting")


def padding(binary, settings, db):
    binary_padding = subprocess.run(
        [str(binary), 'frontend', 'spark-sql', '-e',
         "SELECT HEX(LPAD(UNHEX('aabb'), 5)), HEX(RPAD(UNHEX('aabb'), 5)), "
         "HEX(LPAD(UNHEX('aa'), 6, UNHEX('1f2e'))), HEX(RPAD(UNHEX('aa'), 6, UNHEX('1f2e'))), "
         "HEX(LPAD(X'AABBCC', 2, X'FF')), HEX(RPAD(X'AABBCC', 6, UNHEX(''))), "
         "TYPEOF(LPAD(X'FF', 2)), HEX(RPAD(X'FF', -2147483648)), HEX(RPAD(X'FF', NULL)); "
         "SELECT HEX(LPAD(b, n, p)) FROM VALUES "
         "(1, X'AABB', 3, X'FF'), (2, X'AABB', 1, UNHEX('')), "
         "(3, X'AABB', 4, CAST(NULL AS BINARY)) AS t(k,b,n,p) ORDER BY k; "
         "SELECT LPAD('abc', 5, X'57'), LPAD(X'57', 5, 'abc'), "
         "RPAD('abc', 5, X'57'), RPAD(X'57', 5, 'abc'); "
         "SELECT HEX(LPAD(X'57', 3)), HEX(RPAD(X'C3A9', 2)), "
         "TYPEOF(LPAD(X'57', 3)), TYPEOF(RPAD(X'C3A9', 2))"],
        env=settings, capture_output=True, text=True, timeout=30)
    assert binary_padding.returncode == 0 and binary_padding.stdout.splitlines() == [
        "000000AABB\tAABB000000\t1F2E1F2E1FAA\tAA1F2E1F2E1F\tAABB\tAABBCC\tbinary\t\t" + r"\N",
        "FFAABB", "AA", r"\N", "WWabc\tabcaW\tabcWW\tWabca",
        "000057\tC3A9\tbinary\tbinary",
    ], (binary_padding.stdout, binary_padding.stderr)
    key = "spark.sql.legacy.lpadRpadAlwaysReturnString"
    for statement in (f"SET {key}", f"SET {key}=true", f"SET {key}=false", f"RESET {key}"):
        check_cli_failure(binary, settings, statement, [], "unsupported Spark SQL session setting")


def substring(binary, settings, db):
    binary_substring = subprocess.run(
        [str(binary), 'frontend', 'spark-sql', '-e',
         "SELECT HEX(SUBSTRING(X'00FF80', 0, 2)), HEX(SUBSTR(X'00FF80' FROM -5 FOR 3)), "
         "HEX(SUBSTRING(X'00FF80', -2147483648, 1)), HEX(SUBSTRING(X'00FF80', 2, -1)), "
         "HEX(SUBSTRING(X'00FF80', 2)), TYPEOF(SUBSTRING(X'00FF80', 2)), "
         "HEX(SUBSTRING(X'00FF80', -2147483648, NULL)); "
         "SELECT HEX(SUBSTRING(b, p, n)) FROM VALUES "
         "(1, X'00FF80', -2, 1), (2, X'00FF80', 4, 1), (3, NULL, 1, 1), "
         "(4, X'00FF80', NULL, 1) AS t(k,b,p,n) ORDER BY k"],
        env=settings, capture_output=True, text=True, timeout=30)
    assert binary_substring.returncode == 0 and binary_substring.stdout.splitlines() == [
        "00FF\t00\t00FF80\t\tFF80\tbinary\t" + r"\N", "FF", "", r"\N", r"\N",
    ], (binary_substring.stdout, binary_substring.stderr)


def null_predicates(binary, settings, db):
    null_predicates = subprocess.run(
        [str(binary), 'frontend', 'spark-sql', '-e',
         "SELECT ISNULL(NULL), ISNOTNULL(NULL), ISNULL(1), ISNOTNULL(''), "
         "ISNULL(NULL = 1), ISNOTNULL(1 = 2), ISNULL(ISNOTNULL(NULL)); "
         "SELECT k FROM VALUES (1, NULL), (2, 0) AS t(k,v) WHERE ISNULL(v); "
         "SELECT k FROM VALUES (1, NULL), (2, 0) AS t(k,v) "
         "GROUP BY k HAVING ISNOTNULL(MAX(v)); "
         "DESCRIBE QUERY SELECT ISNULL(1) AS missing, ISNOTNULL(1) AS present"],
        env=settings, capture_output=True, text=True, timeout=30)
    assert null_predicates.returncode == 0 and null_predicates.stdout.splitlines() == [
        "true\tfalse\tfalse\ttrue\ttrue\ttrue\tfalse", "1", "2",
        "missing\tboolean\t" + r"\N", "present\tboolean\t" + r"\N",
    ], (null_predicates.stdout, null_predicates.stderr)


def nan_functions(binary, settings, db):
    nan_functions = subprocess.run(
        [str(binary), 'frontend', 'spark-sql', '-e',
         "SELECT ISNAN(NULL), ISNAN('NaN'), ISNAN(0), ISNAN('Infinity'), "
         "NANVL(1-0,1/0), NANVL(CAST(NULL AS DOUBLE),1/0), NANVL('NaN',2.5D); "
         "SELECT n, ISNAN(x), NANVL(x, y) FROM VALUES "
         "(1, CAST('NaN' AS FLOAT), CAST(1.25 AS FLOAT)), (2, NULL, CAST(2 AS FLOAT)), "
         "(3, CAST(0 AS FLOAT), CAST(3 AS FLOAT)) AS t(n,x,y) ORDER BY n; "
         "DESCRIBE QUERY SELECT NANVL(CAST('NaN' AS FLOAT), NULL) AS small, "
         "NANVL(CAST('NaN' AS FLOAT), 2D) AS wide"],
        env=settings, capture_output=True, text=True, timeout=30)
    assert nan_functions.returncode == 0 and nan_functions.stdout.splitlines() == [
        "false\ttrue\tfalse\tfalse\t1.0\t" + r"\N" + "\t2.5",
        "1\ttrue\t1.25", "2\tfalse\t" + r"\N", "3\tfalse\t0.0",
        "small\tfloat\t" + r"\N", "wide\tdouble\t" + r"\N",
    ], (nan_functions.stdout, nan_functions.stderr)


def nan_lazy_failure(binary, settings, db):
    nan_failure = subprocess.run(
        [str(binary), 'frontend', 'spark-sql', '-e', "SELECT NANVL('NaN', 1/0)"],
        env=settings, capture_output=True, text=True, timeout=30)
    assert nan_failure.returncode != 0 and not nan_failure.stdout and "zero" in nan_failure.stderr.lower(), (
        nan_failure.stdout, nan_failure.stderr)


def zero_functions(binary, settings, db):
    zero_functions = subprocess.run(
        [str(binary), 'frontend', 'spark-sql', '-e',
         "SELECT NULLIFZERO(0), NULLIFZERO(CAST(0 AS TINYINT)), NULLIFZERO(CAST(0 AS BIGINT)), "
         "NULLIFZERO('0'), NULLIFZERO(0.0), NULLIFZERO(1), NULLIFZERO(NULL); "
         "SELECT ZEROIFNULL(NULL), ZEROIFNULL(1), ZEROIFNULL(CAST(1 AS TINYINT)), "
         "ZEROIFNULL(CAST(1 AS BIGINT)), ZEROIFNULL('0002'), NULLIFZERO('0002'); "
         "SELECT k, NULLIFZERO(n), ZEROIFNULL(n) FROM VALUES (1, 0), (2, NULL), (3, 3) AS t(k,n) ORDER BY k; "
         "DESCRIBE QUERY SELECT NULLIFZERO(CAST(0 AS TINYINT)) AS preserved, "
         "ZEROIFNULL(CAST(NULL AS TINYINT)) AS promoted, NULLIFZERO(NULL) AS untyped"],
        env=settings, capture_output=True, text=True, timeout=30)
    assert zero_functions.returncode == 0 and zero_functions.stdout.splitlines() == [
        "\t".join([r"\N"] * 5 + ["1", r"\N"]), "0\t1\t1\t1\t2\t0002",
        "1\t" + r"\N" + "\t0", "2\t" + r"\N" + "\t0", "3\t3\t3",
        "preserved\ttinyint\t" + r"\N", "promoted\tint\t" + r"\N", "untyped\tvoid\t" + r"\N",
    ], (zero_functions.stdout, zero_functions.stderr)


def decode_mapping(binary, settings, db):
    decode_mapping = subprocess.run(
        [str(binary), 'frontend', 'spark-sql', '-e',
         "SELECT DECODE(1,1,'Southlake'), DECODE(2,1,'Southlake'), "
         "DECODE(2,1,'Southlake',2,'San Francisco',3,'New Jersey',4,'Seattle','Non domestic'), "
         "DECODE(6,1,'Southlake',2,'San Francisco',3,'New Jersey',4,'Seattle','Non domestic'); "
         "SELECT DECODE(NULL,6,'Spark',NULL,'SQL',4,'rocks'), "
         "DECODE(NULL,6,'Spark',NULL,'SQL',4,'rocks',NULL,'.'); "
         "SELECT DECODE(k, 1, 7, 1, CAST('bad' AS INT), NULL, 8, 9) "
         "FROM VALUES (1), (2), (NULL) AS t(k) ORDER BY k NULLS LAST; "
         "DESCRIBE QUERY SELECT DECODE('2', 2S, 5, 3000000000L) AS n"],
        env=settings, capture_output=True, text=True, timeout=30)
    assert decode_mapping.returncode == 0 and decode_mapping.stdout.splitlines() == [
        "Southlake\t" + r"\N" + "\tSan Francisco\tNon domestic", "SQL\tSQL",
        "7", "9", "8", "n\tbigint\t" + r"\N",
    ], (decode_mapping.stdout, decode_mapping.stderr)


def utf8_decode(binary, settings, db):
    decoded = subprocess.run(
        [str(binary), 'frontend', 'spark-sql', '-e',
         "SELECT DECODE(ENCODE('abc', 'utf-8'), 'utf-8'), DECODE(X'C3A9F09F9880', 'UTF-8'), "
         "DECODE(X'', 'utf-8'), DECODE(NULL, 'utf-8'), DECODE(X'FF', NULL); "
         "SELECT HEX(ENCODE(DECODE(X'0061', 'UTF-8'), 'UTF-8')); "
         "SELECT DECODE(b, 'UTF-8') FROM VALUES (X'6162'), (NULL) AS t(b); "
         "DESCRIBE QUERY SELECT DECODE(X'FF', 'utf-8') AS decoded"],
        env=settings, capture_output=True, text=True, timeout=30)
    assert decoded.returncode == 0 and decoded.stdout.splitlines() == [
        "abc\té😀\t\t" + r"\N" + "\t" + r"\N", "0061", "ab", r"\N",
        "decoded\tstring\t" + r"\N",
    ], (decoded.stdout, decoded.stderr)


def malformed_utf8(binary, settings, db):
    malformed_utf8 = subprocess.run(
        [str(binary), 'frontend', 'spark-sql', '-e', "SELECT DECODE(X'C080', 'UTF-8')"],
        env=settings, capture_output=True, text=True, timeout=30)
    assert malformed_utf8.returncode != 0 and not malformed_utf8.stdout and "invalid UTF8" in malformed_utf8.stderr, (
        malformed_utf8.stdout, malformed_utf8.stderr)


def utf8_encode(binary, settings, db):
    encoded = subprocess.run(
        [str(binary), 'frontend', 'spark-sql', '-e',
         "SELECT HEX(ENCODE('é😀', 'UTF-8')), HEX(ENCODE('', 'utf-8')), "
         "HEX(ENCODE(NULL, 'utf-8')), HEX(ENCODE('x', CAST(NULL AS STRING))); "
         "SELECT HEX(ENCODE(s, 'utf-8') || X'00FF') FROM VALUES ('é'), (NULL) AS t(s); "
         "DESCRIBE QUERY SELECT ENCODE('x', 'utf-8') AS bytes, ENCODE('x', NULL) AS missing"],
        env=settings, capture_output=True, text=True, timeout=30)
    assert encoded.returncode == 0 and encoded.stdout.splitlines() == [
        "C3A9F09F9880\t\t" + r"\N" + "\t" + r"\N", "C3A900FF", r"\N",
        "bytes\tbinary\t" + r"\N", "missing\tbinary\t" + r"\N",
    ], (encoded.stdout, encoded.stderr)


def invalid_charset(binary, settings, db):
    invalid_charset = subprocess.run(
        [str(binary), 'frontend', 'spark-sql', '-e', "SELECT ENCODE('a', 'UTF-16')"],
        env=settings, capture_output=True, text=True, timeout=30)
    assert invalid_charset.returncode != 0 and "requires a UTF-8 charset literal" in invalid_charset.stderr, (
        invalid_charset.stdout, invalid_charset.stderr)


def string_overlay(binary, settings, db):
    overlay = subprocess.run(
        [str(binary), 'frontend', 'spark-sql', '-e',
         "SELECT OVERLAY('abcdef' PLACING '45' FROM 4), OVERLAY('yabadoo' PLACING 'daba' FROM 5), "
         "OVERLAY('yabadoo' PLACING 'daba' FROM 5 FOR 0), OVERLAY('babosa' PLACING 'ubb' FROM 2 FOR 4); "
         "SELECT OVERLAY('a😀c','é',2), OVERLAY('abc','x',2,-1), OVERLAY('abc','x',2,NULL), "
         "OVERLAY('abc','x',9), OVERLAY(NULL,'x',1); "
         "SELECT OVERLAY(s,'x',n,1) FROM VALUES ('abc',2), ('abc',NULL) AS t(s,n)"],
        env=settings, capture_output=True, text=True, timeout=30)
    assert overlay.returncode == 0 and overlay.stdout.splitlines() == [
        "abc45f\tyabadaba\tyabadabadoo\tbubba",
        "aéc\taxc\t" + r"\N" + "\tabcx\t" + r"\N", "axc", r"\N",
    ], (overlay.stdout, overlay.stderr)


def equal_null(binary, settings, db):
    equal_null = subprocess.run(
        [str(binary), 'frontend', 'spark-sql', '-e',
         "SELECT b, c, equal_null(b,c), equal_null(c,b) "
         "FROM VALUES (0,0), (0,1), (1,0), (1,1), (NULL,0), (NULL,1), (NULL,NULL) AS t(b,c) "
         "ORDER BY b NULLS LAST, c NULLS LAST; "
         "SELECT equal_null('1', 1S), equal_null(TRUE, 'yes'), equal_null(DATE '2024-01-01', NULL); "
         "SELECT k FROM VALUES (1, NULL), (2, 0) AS t(k,v) WHERE equal_null(v, NULL); "
         "DESCRIBE QUERY SELECT equal_null(NULL,NULL)"],
        env=settings, capture_output=True, text=True, timeout=30)
    assert equal_null.returncode == 0 and equal_null.stdout.splitlines() == [
        "0\t0\ttrue\ttrue", "0\t1\tfalse\tfalse", "1\t0\tfalse\tfalse", "1\t1\ttrue\ttrue",
        r"\N" + "\t0\tfalse\tfalse", r"\N" + "\t1\tfalse\tfalse",
        r"\N" + "\t" + r"\N" + "\ttrue\ttrue", "true\ttrue\tfalse", "1",
        "equal_null(NULL, NULL)\tboolean\t" + r"\N",
    ], (equal_null.stdout, equal_null.stderr)


def isnull_missing_argument(binary, settings, db):
    sql = ("SELECT ISNULL()")
    invalid_predicate_arity = subprocess.run(
        [str(binary), 'frontend', 'spark-sql', '-e', sql],
        env=settings, capture_output=True, text=True, timeout=30)
    assert invalid_predicate_arity.returncode != 0 and "requires exactly one argument" in invalid_predicate_arity.stderr, (
        invalid_predicate_arity.stdout, invalid_predicate_arity.stderr)


def isnotnull_extra_argument(binary, settings, db):
    sql = ("SELECT ISNOTNULL(1, 2)")
    invalid_predicate_arity = subprocess.run(
        [str(binary), 'frontend', 'spark-sql', '-e', sql],
        env=settings, capture_output=True, text=True, timeout=30)
    assert invalid_predicate_arity.returncode != 0 and "requires exactly one argument" in invalid_predicate_arity.stderr, (
        invalid_predicate_arity.stdout, invalid_predicate_arity.stderr)


def nullifzero_bad_input(binary, settings, db):
    sql = ("SELECT NULLIFZERO('abc')")
    invalid_zero_function = subprocess.run(
        [str(binary), 'frontend', 'spark-sql', '-e', sql],
        env=settings, capture_output=True, text=True, timeout=30)
    assert invalid_zero_function.returncode != 0 and not invalid_zero_function.stdout, (
        invalid_zero_function.stdout, invalid_zero_function.stderr)


def zeroifnull_bad_input(binary, settings, db):
    sql = ("SELECT ZEROIFNULL('abc')")
    invalid_zero_function = subprocess.run(
        [str(binary), 'frontend', 'spark-sql', '-e', sql],
        env=settings, capture_output=True, text=True, timeout=30)
    assert invalid_zero_function.returncode != 0 and not invalid_zero_function.stdout, (
        invalid_zero_function.stdout, invalid_zero_function.stderr)


def equal_null_missing_argument(binary, settings, db):
    arguments = ("1")
    invalid_equal_null = subprocess.run(
        [str(binary), 'frontend', 'spark-sql', '-e', f"SELECT EQUAL_NULL({arguments})"],
        env=settings, capture_output=True, text=True, timeout=30)
    assert invalid_equal_null.returncode != 0 and "requires exactly two arguments" in invalid_equal_null.stderr, (
        invalid_equal_null.stdout, invalid_equal_null.stderr)


def equal_null_extra_argument(binary, settings, db):
    arguments = ("1, 2, 3")
    invalid_equal_null = subprocess.run(
        [str(binary), 'frontend', 'spark-sql', '-e', f"SELECT EQUAL_NULL({arguments})"],
        env=settings, capture_output=True, text=True, timeout=30)
    assert invalid_equal_null.returncode != 0 and "requires exactly two arguments" in invalid_equal_null.stderr, (
        invalid_equal_null.stdout, invalid_equal_null.stderr)


def case_functions(binary, settings, db):
    verify_cli_batches(binary, (("SELECT HEX('abc' :: binary); "
                 "SELECT LOWER('Spark SQL'), UPPER('Spark SQL'), LOWER(NULL), UPPER(123), "
                 "LCASE('Élan'), UCASE('élan'), UCASE(NULL); "
                 "SELECT k, LOWER(s), UPPER(s) FROM VALUES (1,'É😀'), (2,NULL), (3,'') AS t(k,s) ORDER BY k; "
                 "SELECT REVERSE('é界'), REVERSE('😀ab'), REVERSE(''), REVERSE(NULL); "
                 "SELECT k, REVERSE(s) FROM VALUES (1,'é界'), (2,NULL), (3,''), (4,'😀ab') AS t(k,s) "
                 "WHERE REVERSE(s) <> 'ba😀' OR s IS NULL ORDER BY k; "
                 "SELECT REVERSE(CAST(amount AS STRING)) FROM slice_source WHERE user_id = 2 ORDER BY 1 NULLS FIRST; "
                 "SELECT REVERSE(CAST(amount AS STRING)) FROM slice_source WHERE user_id IS NULL; "
                 "SELECT amount FROM slice_source WHERE REVERSE('abc') = 'cba' AND user_id IS NULL; "
                 "DESC QUERY select position('bar' in 'foobarbar'), position(null, 'foobarbar'), position('aaads', null); "
                 "SELECT BOOLEAN('yes'), TINYINT('1'), SMALLINT('2'), INT('3'), BIGINT('4'), FLOAT('5'), "
                 "DOUBLE('6'), DECIMAL('7'), HEX(BINARY('8')), STRING(9)",
                 ["616263", "spark sql\tSPARK SQL\t" + r"\N" + "\t123\télan\tÉLAN\t" + r"\N",
                  "1\té😀\tÉ😀", "2\t" + r"\N" + "\t" + r"\N", "3\t\t",
                  "界́e\tba😀\t\t" + r"\N", "1\t界́e", "2\t" + r"\N", "3\t", r"\N", "01", "7", "7",
                  "locate(bar, foobarbar, 1)\tint\t" + r"\N",
                  "position(NULL, foobarbar, 1)\tint\t" + r"\N",
                  "position(aaads, NULL, 1)\tint\t" + r"\N", "true\t1\t2\t3\t4\t5.0\t6.0\t7\t38\t9"]),), settings, timeout=30)


def float_precision_limits(binary, settings, db):
    verify_cli_batches(binary, (("SELECT CAST(16777217D AS FLOAT) = 16777216F, "
                 "CAST(16777219D AS FLOAT) = 16777220F, "
                 "CAST(3.4028235677973362e38D AS FLOAT) = CAST('3.4028234663852886e38' AS FLOAT), "
                 "CAST(3.4028235677973366e38D AS FLOAT) = CAST('Infinity' AS FLOAT), "
                 "CAST(-3.4028235677973366e38D AS FLOAT) = CAST('-Infinity' AS FLOAT), "
                 "CAST(1e-50D AS FLOAT) = 0F, "
                 "CAST(CAST('NaN' AS DOUBLE) AS FLOAT) = CAST('NaN' AS FLOAT)",
                 ["true\ttrue\ttrue\ttrue\ttrue\ttrue\ttrue"]),), settings, timeout=30)


def float_column(binary, settings, db):
    verify_cli_batches(binary, (("SELECT k, CAST(d AS FLOAT) AS f FROM VALUES (1, 1.25D), (2, NULL) AS t(k,d) ORDER BY k",
                 ["1\t1.25", "2\t" + r"\N"]),), settings, timeout=30)


def double_to_integral(binary, settings, db):
    verify_cli_batches(binary, (("SELECT CAST(-1.9F AS INT), CAST(127.99D AS TINYINT), "
                 "CAST(-32768.99D AS SMALLINT), CAST(2147483647.9D AS INT), "
                 "CAST(9223372036854775808D AS BIGINT), CAST(9223372036854775808F AS BIGINT), "
                 "CAST(-9223372036854775808D AS BIGINT)",
                 ["-1\t127\t-32768\t2147483647\t9223372036854775807\t9223372036854775807\t-9223372036854775808"]),), settings, timeout=30)


def bigint_column(binary, settings, db):
    verify_cli_batches(binary, (("SELECT k, CAST(f AS BIGINT) FROM VALUES (1, -1.9D), (2, NULL), "
                 "(3, 1.9D) AS t(k,f) ORDER BY k", ["1\t-1", "2\t" + r"\N", "3\t1"]),), settings, timeout=30)


def floating_text(binary, settings, db):
    verify_cli_batches(binary, (("select cast(' 1' as float), cast(' 1 ' as DOUBLE), "
                 "CAST('-.125e1' AS FLOAT), CAST('+2.e-2' AS DOUBLE), CAST(13L AS FLOAT)",
                 ["1.0\t1.0\t-1.25\t0.02\t13.0"]),), settings, timeout=30)


def text_float_overflow(binary, settings, db):
    verify_cli_batches(binary, (("SELECT CAST('1e309' AS DOUBLE) = CAST('INF' AS DOUBLE), "
                 "CAST('-1e39' AS FLOAT) = CAST('-Infinity' AS FLOAT), "
                 "CAST('NaN' AS DOUBLE) = CAST('nAn' AS DOUBLE), "
                 "CAST('1e-999' AS DOUBLE) = 0D", ["true\ttrue\ttrue\ttrue"]),), settings, timeout=30)


def double_text_column(binary, settings, db):
    verify_cli_batches(binary, (("SELECT k, CAST(s AS DOUBLE) FROM VALUES (1,'3e1'), (2,NULL), "
                 "(3,' -2.5 ') AS t(k,s) ORDER BY k", ["1\t30.0", "2\t" + r"\N", "3\t-2.5"]),), settings, timeout=30)


def integer_text(binary, settings, db):
    verify_cli_batches(binary, ((r"SELECT CAST(' 1\t' AS TINYINT), CAST(' +32767 ' AS SMALLINT), "
                 r"'-2147483648' :: int, CAST('-9223372036854775808' AS BIGINT), BIN('13')",
                 ["1\t32767\t-2147483648\t-9223372036854775808\t1101"]),), settings, timeout=30)


def integer_text_column(binary, settings, db):
    verify_cli_batches(binary, (("SELECT k, s::INT FROM VALUES (1, '-003'), (2, NULL), (3, '+2') AS t(k,s) ORDER BY k",
                 ["1\t-3", "2\t" + r"\N", "3\t2"]),), settings, timeout=30)


def decimal_text(binary, settings, db):
    verify_cli_batches(binary, (("select cast('23.45' as decimal(4, 2)), cast('1.0 ' as DEC), "
                 "CAST('-.125' AS DECIMAL(4,2)), CAST(' +2. ' AS DECIMAL(4,2)), "
                 "CAST('99999999999999999999999999999999999.99' AS DECIMAL(38,2))",
                 ["23.45\t1\t-0.13\t2.00\t99999999999999999999999999999999999.99"]),), settings, timeout=30)


def rounded_decimal_text(binary, settings, db):
    verify_cli_batches(binary, (("SELECT k, CAST(s AS DECIMAL(5,2)) FROM VALUES (1, '1.235'), (2, NULL), "
                 "(3, '-1.235') AS t(k,s) ORDER BY k",
                 ["1\t1.24", "2\t" + r"\N", "3\t-1.24"]),), settings, timeout=30)


def bin_integer(binary, settings, db):
    verify_cli_batches(binary, (("SELECT BIN(13), BIN(-13), BIN(0Y), BIN(-9223372036854775808L), BIN(NULL)",
                 ["1101\t" + "1" * 60 + "0011\t0\t1" + "0" * 63 + "\t" + r"\N"]),), settings, timeout=30)


def bin_column(binary, settings, db):
    verify_cli_batches(binary, (("SELECT BIN(amount) AS bits FROM slice_source WHERE user_id = 2 ORDER BY bits NULLS FIRST",
                 [r"\N", "1010"]),), settings, timeout=30)


def find_in_set(binary, settings, db):
    verify_cli_batches(binary, (("SELECT find_in_set('ab','abc,b,ab,c,def')", ["3"]),), settings, timeout=30)


def find_in_set_boundaries(binary, settings, db):
    verify_cli_batches(binary, (("SELECT FIND_IN_SET('b','b,a,b'), FIND_IN_SET('a,b','a,b'), FIND_IN_SET('', ''), "
                 "FIND_IN_SET('', 'a,'), FIND_IN_SET('É','é,É'), FIND_IN_SET(2,'a,2'), "
                 "FIND_IN_SET(NULL, CAST('on' AS BOOLEAN)), FIND_IN_SET('a',NULL)",
                 ["1\t0\t1\t2\t2\t2\t" + r"\N" + "\t" + r"\N"]),), settings, timeout=30)


def find_in_set_column(binary, settings, db):
    verify_cli_batches(binary, (("SELECT k, FIND_IN_SET(word, csv) FROM VALUES (1, 'b', 'a,b'), "
                 "(2, 'b', 'a'), (3, 'b', NULL) AS t(k, word, csv) ORDER BY k",
                 ["1\t2", "2\t0", "3\t" + r"\N"]),), settings, timeout=30)


def unhex_values(binary, settings, db):
    verify_cli_batches(binary, (("SELECT HEX(UNHEX('123')), HEX(UNHEX('aB00')), HEX(UNHEX('')), "
                 "HEX(UNHEX('0x01')), HEX(UNHEX('é')), HEX(UNHEX(NULL)), HEX(UNHEX(123))",
                 ["0123\tAB00\t\t" + "\t".join([r"\N"] * 3) + "\t0123"]),), settings, timeout=30)


def unhex_column(binary, settings, db):
    verify_cli_batches(binary, (("SELECT k, HEX(UNHEX(s)) FROM VALUES (1, 'f'), (2, 'AA '), (3, NULL), "
                 "(4, '002B') AS t(k, s) ORDER BY k",
                 ["1\t0F", "2\t" + r"\N", "3\t" + r"\N", "4\t002B"]),), settings, timeout=30)


def hex_values(binary, settings, db):
    verify_cli_batches(binary, (("SELECT HEX(17), HEX(-1Y), HEX(-9223372036854775808L), HEX(0), "
                 "HEX('é😀'), HEX(X'00FF'), HEX(NULL), HEX('')",
                 ["11\tFFFFFFFFFFFFFFFF\t8000000000000000\t0\tC3A9F09F9880\t00FF\t" + r"\N" + "\t"]),), settings, timeout=30)


def hex_column(binary, settings, db):
    verify_cli_batches(binary, (("SELECT HEX(amount) AS h FROM slice_source WHERE user_id = 2 ORDER BY h NULLS FIRST",
                 [r"\N", "A"]),), settings, timeout=30)


def typed_null(binary, settings, db):
    verify_cli_batches(binary, (("SELECT NULL :: int", [r"\N"]),), settings, timeout=30)


def boolean_suffix(binary, settings, db):
    verify_cli_batches(binary, ((r"select '\t\t true \n\r ' :: boolean", ["true"]),), settings, timeout=30)


def chained_cast_precedence(binary, settings, db):
    verify_cli_batches(binary, (("SELECT 1 + 1::STRING::BOOLEAN::INT * 3, (1 + 2)::STRING", ["4\t3"]),), settings, timeout=30)


def distributed_cast_predicate(binary, settings, db):
    verify_cli_batches(binary, (("SELECT user_id::BIGINT AS id FROM slice_source "
                 "WHERE (amount + 1)::BIGINT = 11", ["2"]),), settings, timeout=30)


def boolean_whitespace(binary, settings, db):
    verify_cli_batches(binary, ((r"select cast('\t\t true \n\r ' as boolean), cast('\t\n false \t\r' as boolean)",
                 ["true\tfalse"]),), settings, timeout=30)


def boolean_text_labels(binary, settings, db):
    verify_cli_batches(binary, (("SELECT s AS token, CAST(s AS BOOLEAN) AS flag "
                 "FROM VALUES ('Y'), ('no'), ('1'), ('0'), (NULL) AS t(s) ORDER BY token NULLS FIRST",
                 [r"\N" + "\t" + r"\N", "0\tfalse", "1\ttrue", "Y\ttrue", "no\tfalse"]),), settings, timeout=30)


def boolean_text_column(binary, settings, db):
    verify_cli_batches(binary, (("SELECT CAST(s AS BOOLEAN) FROM VALUES ('Y'), ('no'), ('1'), ('0'), (NULL) AS t(s) "
                 "ORDER BY s NULLS FIRST", [r"\N", "false", "false", "true", "true"]),), settings, timeout=30)


def describe_cast_types(binary, settings, db):
    verify_cli_batches(binary, (("DESC QUERY SELECT CAST(NULL AS int), CAST(NULL AS long), CAST(1 AS STRING), "
                 "CAST(s AS BOOLEAN) FROM VALUES ('yes') AS t(s)",
                 [name + "\t" + kind + "\t" + r"\N" for name, kind in (
                     ("CAST(NULL AS INT)", "int"), ("CAST(NULL AS BIGINT)", "bigint"),
                     ("CAST(1 AS STRING)", "string"), ("s", "boolean"))]),), settings, timeout=30)


def lazy_boolean_cast(binary, settings, db):
    verify_cli_batches(binary, (("SELECT CASE WHEN FALSE THEN CAST('xyz' AS BOOLEAN) ELSE TRUE END", ["true"]),), settings, timeout=30)


def boolean_to_numeric(binary, settings, db):
    verify_cli_batches(binary, (("SELECT CAST(TRUE AS TINYINT), CAST(FALSE AS BIGINT), "
                 "CAST(TRUE AS FLOAT), CAST(FALSE AS DOUBLE), CAST(TRUE AS DECIMAL(5,2))",
                 ["1\t0\t1.0\t0.0\t1.00"]),), settings, timeout=30)


def numeric_to_boolean(binary, settings, db):
    verify_cli_batches(binary, (("SELECT CAST(0 AS BOOLEAN), CAST(-2L AS BOOLEAN), CAST(-0.0D AS BOOLEAN), "
                 "CAST(0.00000000000000000001BD AS BOOLEAN), "
                 "CAST(CAST(NULL AS DECIMAL(38,20)) AS BOOLEAN)",
                 ["false\ttrue\tfalse\ttrue\t" + r"\N"]),), settings, timeout=30)


def decimal_to_integral(binary, settings, db):
    verify_cli_batches(binary, (("SELECT CAST(127.99BD AS TINYINT), CAST(-128.99BD AS TINYINT), "
                 "CAST(-32768.9BD AS SMALLINT), CAST(-1.9BD AS INT), "
                 "CAST(9223372036854775807.9BD AS BIGINT), CAST(-9223372036854775808.9BD AS BIGINT)",
                 ["127\t-128\t-32768\t-1\t9223372036854775807\t-9223372036854775808"]),), settings, timeout=30)


def decimal_product_truncation(binary, settings, db):
    verify_cli_batches(binary, (("SELECT CAST(CAST(amount AS DECIMAL(8,2)) * .125BD AS INT) AS truncated "
                 "FROM slice_source WHERE user_id = 4 ORDER BY truncated", ["0", "1"]),), settings, timeout=30)


def decimal_column_truncation(binary, settings, db):
    verify_cli_batches(binary, (("SELECT CAST(CAST(amount AS DECIMAL(8,2)) AS INT) AS truncated "
                 "FROM slice_source WHERE user_id = 2 ORDER BY truncated NULLS FIRST", [r"\N", "10"]),), settings, timeout=30)


def decimal_rounding(binary, settings, db):
    verify_cli_batches(binary, (("SELECT CAST(1.235BD AS DECIMAL(4,2)), CAST(-1.235BD AS DECIMAL(4,2)), "
                 "CAST(1.234BD AS DECIMAL(4,2)), CAST(NULL AS DECIMAL(38,7))",
                 ["1.24\t-1.24\t1.23\t" + r"\N"]),), settings, timeout=30)


def decimal_product_rounding(binary, settings, db):
    verify_cli_batches(binary, (("SELECT CAST(CAST(amount AS DECIMAL(8,2)) * .125BD AS DECIMAL(4,2)) AS rounded "
                 "FROM slice_source WHERE user_id = 4 ORDER BY rounded", ["-0.13", "1.50"]),), settings, timeout=30)


def float_arithmetic(binary, settings, db):
    verify_cli_batches(binary, (("SELECT 1.5F + .5F AS a, 16777217 - 16777216F AS b, 1.2BD * 2.5D AS c, NULL + 1D AS d",
                 ["2.0\t1.0\t3.0\t" + r"\N"]),), settings, timeout=30)


def floating_modulo(binary, settings, db):
    verify_cli_batches(binary, (("SELECT -5.5F % 2F, MOD(5.5D, -2D), 16777217 % 16777216F, MOD(5.5BD, 2D), NULL % 2D",
                 ["-1.5\t1.5\t1.0\t1.5\t" + r"\N"]),), settings, timeout=30)


def lazy_modulo(binary, settings, db):
    verify_cli_batches(binary, (("SELECT MOD(CAST(NULL AS DOUBLE), 0D), CASE WHEN FALSE THEN MOD(1D, 0D) ELSE 2D END",
                 [r"\N" + "\t2.0"]),), settings, timeout=30)


def modulo_types(binary, settings, db):
    verify_cli_batches(binary, (("DESC QUERY SELECT 5.5F % 2F AS f, MOD(5.5F, 2) AS d",
                 ["f\tfloat\t" + r"\N", "d\tdouble\t" + r"\N"]),), settings, timeout=30)


def float_arithmetic_types(binary, settings, db):
    verify_cli_batches(binary, (("DESC QUERY SELECT 1F + 2F AS f, 1F - 2Y AS d",
                 ["f\tfloat\t" + r"\N", "d\tdouble\t" + r"\N"]),), settings, timeout=30)


def decimal_arithmetic(binary, settings, db):
    verify_cli_batches(binary, (("SELECT 1.20BD + 0.003BD AS a, 9.0BD - 0.25BD AS b, 1.20BD * 2.50BD AS c, "
                 "NULL * 1.20BD AS d", ["1.203\t8.75\t3.0000\t" + r"\N"]),), settings, timeout=30)


def decimal_arithmetic_types(binary, settings, db):
    verify_cli_batches(binary, (("DESC QUERY SELECT 1.20BD + 0.003BD AS a, 9.0BD - 0.25BD AS b, 1.20BD * 2.50BD AS c",
                 ["a\tdecimal(5,3)\t" + r"\N", "b\tdecimal(4,2)\t" + r"\N", "c\tdecimal(7,4)\t" + r"\N"]),), settings, timeout=30)


def decimal_column_product(binary, settings, db):
    verify_cli_batches(binary, (("SELECT CAST(amount AS DECIMAL(8, 2)) * 0.50BD AS half FROM slice_source "
                 "WHERE user_id = 2 ORDER BY half NULLS FIRST", [r"\N", "5.0000"]),), settings, timeout=30)


def mixed_decimal_integer(binary, settings, db):
    verify_cli_batches(binary, (("SELECT 1.20BD * 2 AS a, -12 + 1.20BD AS b, 1L - 0.25BD AS c",
                 ["2.40\t-10.80\t0.75"]),), settings, timeout=30)


def mixed_decimal_types(binary, settings, db):
    verify_cli_batches(binary, (("DESC QUERY SELECT 1.20BD * 2 AS a, -12 + 1.20BD AS b, amount * .50BD AS c FROM slice_source",
                 ["a\tdecimal(5,2)\t" + r"\N", "b\tdecimal(5,2)\t" + r"\N", "c\tdecimal(23,2)\t" + r"\N"]),), settings, timeout=30)


def decimal_left_product(binary, settings, db):
    verify_cli_batches(binary, (("SELECT .50BD * amount AS half FROM slice_source WHERE user_id = 2 ORDER BY half NULLS FIRST",
                 [r"\N", "5.00"]),), settings, timeout=30)


def wide_decimal_arithmetic(binary, settings, db):
    verify_cli_batches(binary, (("SELECT CAST(1.200000BD AS DECIMAL(38, 6)) + .000001BD AS a, "
                 "CAST(1.20BD AS DECIMAL(38, 2)) * 2 AS b", ["1.200001\t2.40"]),), settings, timeout=30)


def wide_decimal_types(binary, settings, db):
    verify_cli_batches(binary, (("DESC QUERY SELECT CAST(1.200000BD AS DECIMAL(38, 6)) + .000001BD AS a, "
                 "CAST(1.20BD AS DECIMAL(38, 2)) * 2 AS b",
                 ["a\tdecimal(38,6)\t" + r"\N", "b\tdecimal(38,2)\t" + r"\N"]),), settings, timeout=30)


def decimal_half_rounding(binary, settings, db):
    verify_cli_batches(binary, (("SELECT CAST(.00000005BD AS DECIMAL(18,8)) * CAST(1 AS DECIMAL(20,0)), "
                 "CAST(-.00000005BD AS DECIMAL(18,8)) * CAST(1 AS DECIMAL(20,0))",
                 ["0.0000001\t-0.0000001"]),), settings, timeout=30)


def decimal_half_rounding_type(binary, settings, db):
    verify_cli_batches(binary, (("DESC QUERY SELECT CAST(.00000005BD AS DECIMAL(18,8)) * "
                 "CAST(1 AS DECIMAL(20,0)) AS rounded", ["rounded\tdecimal(38,7)\t" + r"\N"]),), settings, timeout=30)


def float_column_product(binary, settings, db):
    verify_cli_batches(binary, (("SELECT amount * .5F AS half FROM slice_source WHERE user_id = 2 ORDER BY half NULLS FIRST",
                 [r"\N", "5.0"]),), settings, timeout=30)


def nested_comments(binary, settings, db):
    (sql, oracle) = (("-- leading comment;\nSELECT/* outer /* nested */ end */ 7; ; -- trailing",
                 "SELECT 7"))
    expected = ['\t'.join(r'\N' if value is None else str(value) for value in row)
                for row in db.execute(oracle).fetchall()]
    spark = subprocess.run([str(binary), 'frontend', 'spark-sql', '-e', sql], env=settings,
                           capture_output=True, text=True, timeout=30)
    assert spark.returncode == 0 and spark.stdout.splitlines() == expected, (
        sql, expected, spark.stdout, spark.stderr)


def comment_continuation(binary, settings, db):
    (sql, oracle) = (("SELECT 7 -- line continuation " + "\\" + "\nignored;\n;", "SELECT 7"))
    expected = ['\t'.join(r'\N' if value is None else str(value) for value in row)
                for row in db.execute(oracle).fetchall()]
    spark = subprocess.run([str(binary), 'frontend', 'spark-sql', '-e', sql], env=settings,
                           capture_output=True, text=True, timeout=30)
    assert spark.returncode == 0 and spark.stdout.splitlines() == expected, (
        sql, expected, spark.stdout, spark.stderr)


def quoted_alias_comment(binary, settings, db):
    (sql, oracle) = (("SELECT 7 AS `/* alias -- */`;", "SELECT 7"))
    expected = ['\t'.join(r'\N' if value is None else str(value) for value in row)
                for row in db.execute(oracle).fetchall()]
    spark = subprocess.run([str(binary), 'frontend', 'spark-sql', '-e', sql], env=settings,
                           capture_output=True, text=True, timeout=30)
    assert spark.returncode == 0 and spark.stdout.splitlines() == expected, (
        sql, expected, spark.stdout, spark.stderr)


def integer_suffixes(binary, settings, db):
    (sql, oracle) = (("SELECT -128y, 127Y, -32768s, 32767S, 1l, 9223372036854775807L",
                 "SELECT -128, 127, -32768, 32767, 1, 9223372036854775807"))
    expected = ['\t'.join(r'\N' if value is None else str(value) for value in row)
                for row in db.execute(oracle).fetchall()]
    spark = subprocess.run([str(binary), 'frontend', 'spark-sql', '-e', sql], env=settings,
                           capture_output=True, text=True, timeout=30)
    assert spark.returncode == 0 and spark.stdout.splitlines() == expected, (
        sql, expected, spark.stdout, spark.stderr)


def integer_suffix_union(binary, settings, db):
    (sql, oracle) = (("SELECT 1Y AS k UNION ALL SELECT 32767S UNION ALL SELECT 2147483648L ORDER BY 1",
                 "SELECT 1 AS k UNION ALL SELECT 32767 UNION ALL SELECT 2147483648 ORDER BY 1"))
    expected = ['\t'.join(r'\N' if value is None else str(value) for value in row)
                for row in db.execute(oracle).fetchall()]
    spark = subprocess.run([str(binary), 'frontend', 'spark-sql', '-e', sql], env=settings,
                           capture_output=True, text=True, timeout=30)
    assert spark.returncode == 0 and spark.stdout.splitlines() == expected, (
        sql, expected, spark.stdout, spark.stderr)


def scalar_subquery(binary, settings, db):
    (sql, oracle) = (("SELECT (SELECT 7) AS k, (SELECT 8 WHERE FALSE) AS missing",
                 "SELECT 7, NULL"))
    expected = ['\t'.join(r'\N' if value is None else str(value) for value in row)
                for row in db.execute(oracle).fetchall()]
    spark = subprocess.run([str(binary), 'frontend', 'spark-sql', '-e', sql], env=settings,
                           capture_output=True, text=True, timeout=30)
    assert spark.returncode == 0 and spark.stdout.splitlines() == expected, (
        sql, expected, spark.stdout, spark.stderr)


def scalar_filter(binary, settings, db):
    (sql, oracle) = (("SELECT user_id FROM slice_source WHERE user_id = (SELECT 2) ORDER BY 1",
                 "SELECT user_id FROM slice_source WHERE user_id = 2 ORDER BY 1"))
    expected = ['\t'.join(r'\N' if value is None else str(value) for value in row)
                for row in db.execute(oracle).fetchall()]
    spark = subprocess.run([str(binary), 'frontend', 'spark-sql', '-e', sql], env=settings,
                           capture_output=True, text=True, timeout=30)
    assert spark.returncode == 0 and spark.stdout.splitlines() == expected, (
        sql, expected, spark.stdout, spark.stderr)


def exists_filter(binary, settings, db):
    (sql, oracle) = (("SELECT 7 WHERE EXISTS (SELECT 1) AND NOT EXISTS (SELECT 2 WHERE FALSE)",
                 "SELECT 7"))
    expected = ['\t'.join(r'\N' if value is None else str(value) for value in row)
                for row in db.execute(oracle).fetchall()]
    spark = subprocess.run([str(binary), 'frontend', 'spark-sql', '-e', sql], env=settings,
                           capture_output=True, text=True, timeout=30)
    assert spark.returncode == 0 and spark.stdout.splitlines() == expected, (
        sql, expected, spark.stdout, spark.stderr)


def cte_column_aliases(binary, settings, db):
    (sql, oracle) = (("WITH t(x, y) AS (SELECT 7 AS a, 8 AS b) SELECT y, x FROM t",
                 "SELECT 8, 7"))
    expected = ['\t'.join(r'\N' if value is None else str(value) for value in row)
                for row in db.execute(oracle).fetchall()]
    spark = subprocess.run([str(binary), 'frontend', 'spark-sql', '-e', sql], env=settings,
                           capture_output=True, text=True, timeout=30)
    assert spark.returncode == 0 and spark.stdout.splitlines() == expected, (
        sql, expected, spark.stdout, spark.stderr)


def parenthesized_cte(binary, settings, db):
    (sql, oracle) = (("WITH t ( /* nested */ (SELECT 7 AS k)) SELECT k FROM t", "SELECT 7"))
    expected = ['\t'.join(r'\N' if value is None else str(value) for value in row)
                for row in db.execute(oracle).fetchall()]
    spark = subprocess.run([str(binary), 'frontend', 'spark-sql', '-e', sql], env=settings,
                           capture_output=True, text=True, timeout=30)
    assert spark.returncode == 0 and spark.stdout.splitlines() == expected, (
        sql, expected, spark.stdout, spark.stderr)


def derived_alias(binary, settings, db):
    (sql, oracle) = (("SELECT t.x FROM (SELECT 7 AS a UNION ALL SELECT 8) AS t(x) ORDER BY x DESC",
                 "SELECT 8 UNION ALL SELECT 7 ORDER BY 1 DESC"))
    expected = ['\t'.join(r'\N' if value is None else str(value) for value in row)
                for row in db.execute(oracle).fetchall()]
    spark = subprocess.run([str(binary), 'frontend', 'spark-sql', '-e', sql], env=settings,
                           capture_output=True, text=True, timeout=30)
    assert spark.returncode == 0 and spark.stdout.splitlines() == expected, (
        sql, expected, spark.stdout, spark.stderr)


def casefolded_cte(binary, settings, db):
    (sql, oracle) = (("WITH t AS (SELECT user_id AS k FROM slice_source), "
                 "u AS (SELECT k FROM T WHERE k > 1) SELECT k FROM u ORDER BY 1",
                 "SELECT user_id FROM slice_source WHERE user_id > 1 ORDER BY 1"))
    expected = ['\t'.join(r'\N' if value is None else str(value) for value in row)
                for row in db.execute(oracle).fetchall()]
    spark = subprocess.run([str(binary), 'frontend', 'spark-sql', '-e', sql], env=settings,
                           capture_output=True, text=True, timeout=30)
    assert spark.returncode == 0 and spark.stdout.splitlines() == expected, (
        sql, expected, spark.stdout, spark.stderr)


def shadowed_cte(binary, settings, db):
    (sql, oracle) = (("WITH t AS (SELECT 1 AS k) SELECT k FROM (WITH t AS (SELECT 2 AS k) SELECT k FROM t)",
                 "SELECT 2"))
    expected = ['\t'.join(r'\N' if value is None else str(value) for value in row)
                for row in db.execute(oracle).fetchall()]
    spark = subprocess.run([str(binary), 'frontend', 'spark-sql', '-e', sql], env=settings,
                           capture_output=True, text=True, timeout=30)
    assert spark.returncode == 0 and spark.stdout.splitlines() == expected, (
        sql, expected, spark.stdout, spark.stderr)


def cte_self_join(binary, settings, db):
    (sql, oracle) = (("WITH t AS (SELECT 7 AS k UNION ALL SELECT 8) "
                 "SELECT a.k FROM t AS a JOIN t AS b ON a.k = b.k ORDER BY 1",
                 "SELECT 7 UNION ALL SELECT 8 ORDER BY 1"))
    expected = ['\t'.join(r'\N' if value is None else str(value) for value in row)
                for row in db.execute(oracle).fetchall()]
    spark = subprocess.run([str(binary), 'frontend', 'spark-sql', '-e', sql], env=settings,
                           capture_output=True, text=True, timeout=30)
    assert spark.returncode == 0 and spark.stdout.splitlines() == expected, (
        sql, expected, spark.stdout, spark.stderr)


def unused_cte(binary, settings, db):
    (sql, oracle) = (("WITH t AS (SELECT 1 AS k) SELECT 8",
                 "SELECT 8"))
    expected = ['\t'.join(r'\N' if value is None else str(value) for value in row)
                for row in db.execute(oracle).fetchall()]
    spark = subprocess.run([str(binary), 'frontend', 'spark-sql', '-e', sql], env=settings,
                           capture_output=True, text=True, timeout=30)
    assert spark.returncode == 0 and spark.stdout.splitlines() == expected, (
        sql, expected, spark.stdout, spark.stderr)


def derived_filter(binary, settings, db):
    (sql, oracle) = (("SELECT t.k FROM (SELECT user_id AS k FROM slice_source WHERE user_id > 1) AS t ORDER BY 1",
                 "SELECT user_id FROM slice_source WHERE user_id > 1 ORDER BY 1"))
    expected = ['\t'.join(r'\N' if value is None else str(value) for value in row)
                for row in db.execute(oracle).fetchall()]
    spark = subprocess.run([str(binary), 'frontend', 'spark-sql', '-e', sql], env=settings,
                           capture_output=True, text=True, timeout=30)
    assert spark.returncode == 0 and spark.stdout.splitlines() == expected, (
        sql, expected, spark.stdout, spark.stderr)


def anonymous_nested_query(binary, settings, db):
    (sql, oracle) = (("SELECT k FROM (SELECT k FROM (SELECT 7 AS k))",
                 "SELECT 7"))
    expected = ['\t'.join(r'\N' if value is None else str(value) for value in row)
                for row in db.execute(oracle).fetchall()]
    spark = subprocess.run([str(binary), 'frontend', 'spark-sql', '-e', sql], env=settings,
                           capture_output=True, text=True, timeout=30)
    assert spark.returncode == 0 and spark.stdout.splitlines() == expected, (
        sql, expected, spark.stdout, spark.stderr)


def derived_join(binary, settings, db):
    (sql, oracle) = (("SELECT a.k FROM (SELECT 7 AS k UNION ALL SELECT 8) a "
                 "JOIN (SELECT 8 AS k) b ON a.k = b.k",
                 "SELECT 8"))
    expected = ['\t'.join(r'\N' if value is None else str(value) for value in row)
                for row in db.execute(oracle).fetchall()]
    spark = subprocess.run([str(binary), 'frontend', 'spark-sql', '-e', sql], env=settings,
                           capture_output=True, text=True, timeout=30)
    assert spark.returncode == 0 and spark.stdout.splitlines() == expected, (
        sql, expected, spark.stdout, spark.stderr)


def constant_aggregates(binary, settings, db):
    (sql, oracle) = (("SELECT COUNT(1), COUNT(DISTINCT 2), MIN(2), MIN(3)",
                 "SELECT COUNT(1), COUNT(DISTINCT 2), MIN(2), MIN(3)"))
    expected = ['\t'.join(r'\N' if value is None else str(value) for value in row)
                for row in db.execute(oracle).fetchall()]
    spark = subprocess.run([str(binary), 'frontend', 'spark-sql', '-e', sql], env=settings,
                           capture_output=True, text=True, timeout=30)
    assert spark.returncode == 0 and spark.stdout.splitlines() == expected, (
        sql, expected, spark.stdout, spark.stderr)


def empty_constant_aggregates(binary, settings, db):
    (sql, oracle) = (("SELECT COUNT(1), COUNT(DISTINCT 2) WHERE FALSE",
                 "SELECT COUNT(1), COUNT(DISTINCT 2) WHERE FALSE"))
    expected = ['\t'.join(r'\N' if value is None else str(value) for value in row)
                for row in db.execute(oracle).fetchall()]
    spark = subprocess.run([str(binary), 'frontend', 'spark-sql', '-e', sql], env=settings,
                           capture_output=True, text=True, timeout=30)
    assert spark.returncode == 0 and spark.stdout.splitlines() == expected, (
        sql, expected, spark.stdout, spark.stderr)


def multi_argument_distinct(binary, settings, db):
    (sql, oracle) = (("SELECT COUNT(DISTINCT 3, 2)", "SELECT COUNT(DISTINCT (3, 2))"))
    expected = ['\t'.join(r'\N' if value is None else str(value) for value in row)
                for row in db.execute(oracle).fetchall()]
    spark = subprocess.run([str(binary), 'frontend', 'spark-sql', '-e', sql], env=settings,
                           capture_output=True, text=True, timeout=30)
    assert spark.returncode == 0 and spark.stdout.splitlines() == expected, (
        sql, expected, spark.stdout, spark.stderr)


def implicit_row_count(binary, settings, db):
    (sql, oracle) = (("SELECT COUNT(*)", "SELECT COUNT(*)"))
    expected = ['\t'.join(r'\N' if value is None else str(value) for value in row)
                for row in db.execute(oracle).fetchall()]
    spark = subprocess.run([str(binary), 'frontend', 'spark-sql', '-e', sql], env=settings,
                           capture_output=True, text=True, timeout=30)
    assert spark.returncode == 0 and spark.stdout.splitlines() == expected, (
        sql, expected, spark.stdout, spark.stderr)


def implicit_empty_row_count(binary, settings, db):
    (sql, oracle) = (("SELECT COUNT(*) WHERE FALSE", "SELECT COUNT(*) WHERE FALSE"))
    expected = ['\t'.join(r'\N' if value is None else str(value) for value in row)
                for row in db.execute(oracle).fetchall()]
    spark = subprocess.run([str(binary), 'frontend', 'spark-sql', '-e', sql], env=settings,
                           capture_output=True, text=True, timeout=30)
    assert spark.returncode == 0 and spark.stdout.splitlines() == expected, (
        sql, expected, spark.stdout, spark.stderr)


def constant_grouping(binary, settings, db):
    (sql, oracle) = (("SELECT 7 AS k, COUNT(*) AS n GROUP BY 1", "SELECT 7 AS k, COUNT(*) AS n GROUP BY 1"))
    expected = ['\t'.join(r'\N' if value is None else str(value) for value in row)
                for row in db.execute(oracle).fetchall()]
    spark = subprocess.run([str(binary), 'frontend', 'spark-sql', '-e', sql], env=settings,
                           capture_output=True, text=True, timeout=30)
    assert spark.returncode == 0 and spark.stdout.splitlines() == expected, (
        sql, expected, spark.stdout, spark.stderr)


def empty_constant_grouping(binary, settings, db):
    (sql, oracle) = (("SELECT 7 AS k, COUNT(*) AS n WHERE FALSE GROUP BY 1",
                 "SELECT 7 AS k, COUNT(*) AS n WHERE FALSE GROUP BY 1"))
    expected = ['\t'.join(r'\N' if value is None else str(value) for value in row)
                for row in db.execute(oracle).fetchall()]
    spark = subprocess.run([str(binary), 'frontend', 'spark-sql', '-e', sql], env=settings,
                           capture_output=True, text=True, timeout=30)
    assert spark.returncode == 0 and spark.stdout.splitlines() == expected, (
        sql, expected, spark.stdout, spark.stderr)


def false_filter(binary, settings, db):
    (sql, oracle) = (("SELECT 7 WHERE FALSE", "SELECT 7 WHERE FALSE"))
    expected = ['\t'.join(r'\N' if value is None else str(value) for value in row)
                for row in db.execute(oracle).fetchall()]
    spark = subprocess.run([str(binary), 'frontend', 'spark-sql', '-e', sql], env=settings,
                           capture_output=True, text=True, timeout=30)
    assert spark.returncode == 0 and spark.stdout.splitlines() == expected, (
        sql, expected, spark.stdout, spark.stderr)


def filtered_union(binary, settings, db):
    (sql, oracle) = (("SELECT 7 AS k WHERE TRUE UNION ALL SELECT 8 WHERE FALSE ORDER BY 1",
                 "SELECT 7 AS k WHERE TRUE UNION ALL SELECT 8 WHERE FALSE ORDER BY 1"))
    expected = ['\t'.join(r'\N' if value is None else str(value) for value in row)
                for row in db.execute(oracle).fetchall()]
    spark = subprocess.run([str(binary), 'frontend', 'spark-sql', '-e', sql], env=settings,
                           capture_output=True, text=True, timeout=30)
    assert spark.returncode == 0 and spark.stdout.splitlines() == expected, (
        sql, expected, spark.stdout, spark.stderr)


def boolean_literals(binary, settings, db):
    (sql, oracle) = (("SELECT TRUE, false", "SELECT CAST(true AS VARCHAR), CAST(false AS VARCHAR)"))
    expected = ['\t'.join(r'\N' if value is None else str(value) for value in row)
                for row in db.execute(oracle).fetchall()]
    spark = subprocess.run([str(binary), 'frontend', 'spark-sql', '-e', sql], env=settings,
                           capture_output=True, text=True, timeout=30)
    assert spark.returncode == 0 and spark.stdout.splitlines() == expected, (
        sql, expected, spark.stdout, spark.stderr)


def boolean_predicate(binary, settings, db):
    (sql, oracle) = (("SELECT user_id FROM slice_source WHERE TrUe AND NOT false ORDER BY 1 NULLS FIRST",
                 "SELECT user_id FROM slice_source ORDER BY 1 NULLS FIRST"))
    expected = ['\t'.join(r'\N' if value is None else str(value) for value in row)
                for row in db.execute(oracle).fetchall()]
    spark = subprocess.run([str(binary), 'frontend', 'spark-sql', '-e', sql], env=settings,
                           capture_output=True, text=True, timeout=30)
    assert spark.returncode == 0 and spark.stdout.splitlines() == expected, (
        sql, expected, spark.stdout, spark.stderr)


def false_column_filter(binary, settings, db):
    (sql, oracle) = (("SELECT user_id FROM slice_source WHERE false", "SELECT user_id FROM slice_source WHERE false"))
    expected = ['\t'.join(r'\N' if value is None else str(value) for value in row)
                for row in db.execute(oracle).fetchall()]
    spark = subprocess.run([str(binary), 'frontend', 'spark-sql', '-e', sql], env=settings,
                           capture_output=True, text=True, timeout=30)
    assert spark.returncode == 0 and spark.stdout.splitlines() == expected, (
        sql, expected, spark.stdout, spark.stderr)


def null_safe_filter(binary, settings, db):
    (sql, oracle) = (("SELECT user_id, amount FROM slice_source WHERE user_id <=> amount "
                 "ORDER BY 1 NULLS FIRST, 2 NULLS FIRST",
                 "SELECT user_id, amount FROM slice_source WHERE user_id IS NOT DISTINCT FROM amount "
                 "ORDER BY 1 NULLS FIRST, 2 NULLS FIRST"))
    expected = ['\t'.join(r'\N' if value is None else str(value) for value in row)
                for row in db.execute(oracle).fetchall()]
    spark = subprocess.run([str(binary), 'frontend', 'spark-sql', '-e', sql], env=settings,
                           capture_output=True, text=True, timeout=30)
    assert spark.returncode == 0 and spark.stdout.splitlines() == expected, (
        sql, expected, spark.stdout, spark.stderr)


def null_safe_nulls(binary, settings, db):
    (sql, oracle) = (("SELECT user_id FROM slice_source WHERE amount IS NULL AND amount <=> amount "
                 "ORDER BY 1",
                 "SELECT user_id FROM slice_source WHERE amount IS NULL ORDER BY 1"))
    expected = ['\t'.join(r'\N' if value is None else str(value) for value in row)
                for row in db.execute(oracle).fetchall()]
    spark = subprocess.run([str(binary), 'frontend', 'spark-sql', '-e', sql], env=settings,
                           capture_output=True, text=True, timeout=30)
    assert spark.returncode == 0 and spark.stdout.splitlines() == expected, (
        sql, expected, spark.stdout, spark.stderr)


def negated_null_safe_predicate(binary, settings, db):
    (sql, oracle) = (("SELECT user_id, amount FROM slice_source WHERE NOT (amount <=> 2) "
                 "ORDER BY 1 NULLS FIRST, 2 NULLS FIRST",
                 "SELECT user_id, amount FROM slice_source WHERE amount IS DISTINCT FROM 2 "
                 "ORDER BY 1 NULLS FIRST, 2 NULLS FIRST"))
    expected = ['\t'.join(r'\N' if value is None else str(value) for value in row)
                for row in db.execute(oracle).fetchall()]
    spark = subprocess.run([str(binary), 'frontend', 'spark-sql', '-e', sql], env=settings,
                           capture_output=True, text=True, timeout=30)
    assert spark.returncode == 0 and spark.stdout.splitlines() == expected, (
        sql, expected, spark.stdout, spark.stderr)


def comparison_aliases(binary, settings, db):
    (sql, oracle) = (("SELECT user_id FROM slice_source WHERE user_id !> 3 AND user_id !< 1 "
                 "AND user_id == 2 ORDER BY 1",
                 "SELECT user_id FROM slice_source WHERE user_id <= 3 AND user_id >= 1 "
                 "AND user_id = 2 ORDER BY 1"))
    expected = ['\t'.join(r'\N' if value is None else str(value) for value in row)
                for row in db.execute(oracle).fetchall()]
    spark = subprocess.run([str(binary), 'frontend', 'spark-sql', '-e', sql], env=settings,
                           capture_output=True, text=True, timeout=30)
    assert spark.returncode == 0 and spark.stdout.splitlines() == expected, (
        sql, expected, spark.stdout, spark.stderr)


def double_equal_join(binary, settings, db):
    (sql, oracle) = (("SELECT a.user_id FROM slice_source AS a JOIN slice_source AS b "
                 "ON a.user_id == b.user_id WHERE a.user_id = 2 ORDER BY 1",
                 "SELECT a.user_id FROM slice_source AS a JOIN slice_source AS b "
                 "ON a.user_id = b.user_id WHERE a.user_id = 2 ORDER BY 1"))
    expected = ['\t'.join(r'\N' if value is None else str(value) for value in row)
                for row in db.execute(oracle).fetchall()]
    spark = subprocess.run([str(binary), 'frontend', 'spark-sql', '-e', sql], env=settings,
                           capture_output=True, text=True, timeout=30)
    assert spark.returncode == 0 and spark.stdout.splitlines() == expected, (
        sql, expected, spark.stdout, spark.stderr)


def quoted_all_alias(binary, settings, db):
    (sql, oracle) = (("SELECT user_id AS `all`, COUNT(*) AS n FROM slice_source GROUP BY `all` ORDER BY 1 DESC",
                 "SELECT user_id, COUNT(*) FROM slice_source GROUP BY user_id ORDER BY user_id DESC"))
    expected = ['\t'.join(r'\N' if value is None else str(value) for value in row)
                for row in db.execute(oracle).fetchall()]
    spark = subprocess.run([str(binary), 'frontend', 'spark-sql', '-e', sql], env=settings,
                           capture_output=True, text=True, timeout=30)
    assert spark.returncode == 0 and spark.stdout.splitlines() == expected, (
        sql, expected, spark.stdout, spark.stderr)


def group_by_all_constant_empty(binary, settings, db):
    (sql, oracle) = (("SELECT 7 AS k, COUNT(*) AS n FROM slice_source WHERE user_id > 100 GROUP BY ALL",
                 "SELECT 7 AS k, COUNT(*) AS n FROM slice_source WHERE user_id > 100 GROUP BY 1"))
    expected = ['\t'.join(r'\N' if value is None else str(value) for value in row)
                for row in db.execute(oracle).fetchall()]
    spark = subprocess.run([str(binary), 'frontend', 'spark-sql', '-e', sql], env=settings,
                           capture_output=True, text=True, timeout=30)
    assert spark.returncode == 0 and spark.stdout.splitlines() == expected, (
        sql, expected, spark.stdout, spark.stderr)


def literal_escapes(binary, settings, db):
    (sql, expected) = ((r"""SELECT 'a' /* join tokens */ "b", r'\n', '\141', '\u3042' AS kana, '\U0001F44D' AS emoji""",
                 [r"ab" + "\t" + r"\\n" + "\ta\tあ\t👍"]))
    spark = subprocess.run([str(binary), 'frontend', 'spark-sql', '-e', sql], env=settings,
                           capture_output=True, text=True, timeout=30)
    assert spark.returncode == 0 and spark.stdout.splitlines() == expected, (
        sql, expected, spark.stdout, spark.stderr)


def embedded_newline(binary, settings, db):
    (sql, expected) = ((r"""SELECT 'line\nnext', 'it\'s', ''""",
                 [r"line\nnext" + "\tit's\t"]))
    spark = subprocess.run([str(binary), 'frontend', 'spark-sql', '-e', sql], env=settings,
                           capture_output=True, text=True, timeout=30)
    assert spark.returncode == 0 and spark.stdout.splitlines() == expected, (
        sql, expected, spark.stdout, spark.stderr)


def string_comparison(binary, settings, db):
    (sql, expected) = (("SELECT 'kept' WHERE 'x' = 'x'", ["kept"]))
    spark = subprocess.run([str(binary), 'frontend', 'spark-sql', '-e', sql], env=settings,
                           capture_output=True, text=True, timeout=30)
    assert spark.returncode == 0 and spark.stdout.splitlines() == expected, (
        sql, expected, spark.stdout, spark.stderr)


VALUE_ENTRY_CASES = {
    'spark_sql_values': (
        date_timestamp_common_type,
        temporal_case_values,
        extended_timestamp_conversion,
        date_timestamp_union,
        string_integer_union,
        string_decimal_intersection,
        date_string_except,
        string_boolean_union,
        functions_in_values,
        all_null_columns,
        all_null_column_types,
        void_value_metadata,
        void_union_widening,
        computed_rows,
        order_values_alias,
        describe_values_alias,
        void_cte,
        null_union_type,
        void_scalar_subquery,
        values_union_order,
        typed_null_values,
        implicit_column_name,
        aliased_mixed_integers,
        duplicate_values_cte,
        select_union_values,
        inconsistent_row_width,
        wrong_alias_count,
        incompatible_types,
    ),
    'spark_sql_try_arithmetic': (
        try_aggregate_overflow,
        try_divide_values,
        try_divide_rows,
        try_mod_values,
        try_mod_rows,
        try_add_integers,
        try_add_rows,
        try_subtract_multiply_integers,
        try_floating_arithmetic,
        try_decimal_arithmetic,
        try_date_arithmetic,
    ),
    'spark_sql_arithmetic': (
        positive_modulo,
        decimal_modulo,
        integer_precedence,
        distributed_integer_filter,
        integer_promotion_type,
        modulo_precedence,
        modulo_values,
        integer_division,
        null_integer_division,
        null_division_columns,
        signed_integer_division,
        integer_division_by_zero,
        modulo_by_zero,
        mod_by_zero,
    ),
    'spark_sql_try_cast': (
        bigint_text,
        tinyint_boolean,
        floating_to_integer,
        decimal_to_integer,
        double_text,
        scalar_conversion,
    ),
    'spark_sql_value_types': (
        decimal_literals,
        decimal_bigint_union,
        decimal_distinct_union,
        decimal_intersect,
        decimal_except,
        decimal_bigint_values,
        decimal_cast_and_null,
        decimal_cast_scale,
        decimal_values_scale,
        bigint_string_cast,
        smallint_column_cast,
        float_integer_values,
        float_value_types,
        float_integer_union,
        float_decimal_union,
        float_integer_case,
        double_literal_overflow,
        float_literal_overflow,
        missing_exponent_digits,
        decimal_fraction_precision_overflow,
        decimal_integer_precision_overflow,
        decimal_exponent_overflow,
        large_integer_literal,
        invalid_decimal_scale,
        tinyint_cast_overflow,
    ),
    'spark_sql_window_ranking': (
        rank_peers,
        partitioned_row_number,
        ntile_foldable,
        ntile_default,
        ntile_type,
        percent_rank,
        cume_dist,
        cume_dist_rejects_rows,
        rank_requires_order,
        ntile_requires_positive_buckets,
        ntile_requires_constant_buckets,
        ntile_requires_order,
        ntile_rejects_range,
    ),
    'spark_sql_window_values': (
        window_alias,
        empty_window_spec,
        cte_window_scope,
        first_last_nulls,
        lead_lag_nulls,
        lead_lag_offsets,
        nth_value_nulls,
        nth_value_sliding_frame,
        first_last_sliding_frame,
        distribute_by_sort_by,
        cluster_by,
        folded_range_offsets,
        negative_following_offset,
        window_expression,
        computed_order_keys,
        boolean_partition,
        aggregate_plus_window,
        coalesce_window_value,
        grouped_rank,
        global_and_partitioned_aggregates,
        default_ordered_frame,
        cumulative_range,
        sliding_rows,
        unbounded_following,
        range_shorthand,
        named_range_frame,
        peer_range_boundaries,
        decimal_descending_range,
        decimal_named_range,
        cluster_cannot_have_order,
        rows_requires_constant_offset,
        ungrouped_order_key,
        lead_requires_constant_offset,
        lag_requires_order,
        nth_requires_positive_index,
        nth_requires_order,
        lead_rejects_frame,
        nonconstant_null_policy,
        window_in_where,
        window_in_having,
        unknown_window,
        duplicate_window,
        unknown_window_definition,
        indirect_window_reference,
        window_name_cannot_escape_cte,
        window_filter_unsupported,
        window_distinct_unsupported,
        inverted_rows_bounds,
        range_needs_order,
        range_rejects_multiple_order_columns,
        inverted_range_bounds,
        folded_inverted_range_bounds,
        range_offset_overflow,
        inverted_decimal_bounds,
        range_requires_exact_decimal_scale,
    ),
    'spark_sql_expressions': (
        clock_session_consistency,
        decode_mapping,
        false_filter,
        filtered_union,
        boolean_literals,
        boolean_predicate,
        false_column_filter,
        comparison_aliases,
        double_equal_join,
    ),
    'spark_sql_expression_aggregates': (
        count_struct,
        constant_aggregates,
        empty_constant_aggregates,
        multi_argument_distinct,
        implicit_row_count,
        implicit_empty_row_count,
        constant_grouping,
        empty_constant_grouping,
        quoted_all_alias,
        group_by_all_constant_empty,
    ),
    'spark_sql_numeric_expressions': (
        positive,
        negative,
        prefix_signs,
        negative_overflow,
        factorial,
        factorial_overflow,
        nearest_even,
        angle_conversion,
        float_arithmetic,
        floating_modulo,
        lazy_modulo,
        modulo_types,
        float_arithmetic_types,
        decimal_arithmetic,
        decimal_arithmetic_types,
        decimal_column_product,
        mixed_decimal_integer,
        mixed_decimal_types,
        decimal_left_product,
        wide_decimal_arithmetic,
        wide_decimal_types,
        decimal_half_rounding,
        decimal_half_rounding_type,
        float_column_product,
    ),
    'spark_sql_binary_expressions': (
        cast_to_text,
        concatenation,
        padding,
        substring,
        utf8_decode,
        malformed_utf8,
        utf8_encode,
        invalid_charset,
        bin_integer,
        bin_column,
        unhex_values,
        unhex_column,
        hex_values,
        hex_column,
    ),
    'spark_sql_null_expressions': (
        null_predicates,
        nan_functions,
        nan_lazy_failure,
        zero_functions,
        equal_null,
        isnull_missing_argument,
        isnotnull_extra_argument,
        nullifzero_bad_input,
        zeroifnull_bad_input,
        equal_null_missing_argument,
        equal_null_extra_argument,
        null_safe_filter,
        null_safe_nulls,
        negated_null_safe_predicate,
    ),
    'spark_sql_text_expressions': (
        string_overlay,
        case_functions,
        find_in_set,
        find_in_set_boundaries,
        find_in_set_column,
    ),
    'spark_sql_numeric_casts': (
        float_precision_limits,
        float_column,
        double_to_integral,
        bigint_column,
        floating_text,
        text_float_overflow,
        double_text_column,
        integer_text,
        integer_text_column,
        decimal_text,
        rounded_decimal_text,
        decimal_to_integral,
        decimal_product_truncation,
        decimal_column_truncation,
        decimal_rounding,
        decimal_product_rounding,
    ),
    'spark_sql_scalar_casts': (
        typed_null,
        boolean_suffix,
        chained_cast_precedence,
        distributed_cast_predicate,
        boolean_whitespace,
        boolean_text_labels,
        boolean_text_column,
        describe_cast_types,
        lazy_boolean_cast,
        boolean_to_numeric,
        numeric_to_boolean,
    ),
    'spark_sql_parse_expressions': (
        nested_comments,
        comment_continuation,
        quoted_alias_comment,
        integer_suffixes,
        integer_suffix_union,
        literal_escapes,
        embedded_newline,
        string_comparison,
    ),
    'spark_sql_subquery_expressions': (
        scalar_subquery,
        scalar_filter,
        exists_filter,
        cte_column_aliases,
        parenthesized_cte,
        derived_alias,
        casefolded_cte,
        shadowed_cte,
        cte_self_join,
        unused_cte,
        derived_filter,
        anonymous_nested_query,
        derived_join,
    ),
}

VALUES_ENTRIES = ('spark_sql_values', 'spark_sql_try_arithmetic', 'spark_sql_arithmetic', 'spark_sql_try_cast', 'spark_sql_value_types', 'spark_sql_window_ranking', 'spark_sql_window_values')

VALUE_CASES = {case.__name__: case for cases in VALUE_ENTRY_CASES.values() for case in cases}


def main():
    import duckdb

    from spark_sql_cluster_fixture import load_facts

    case_id, executable = sys.argv[1:]
    with duckdb.connect() as db:
        load_facts(db)
        VALUE_CASES[case_id](Path(executable), os.environ, db)


if __name__ == '__main__':
    main()
