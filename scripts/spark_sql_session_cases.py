"""Independent Spark SQL CLI session and metadata contracts."""

import subprocess

from plan_description import input_summaries, stage_sections, task_count


def run_metadata_sql(binary, settings, sql, **overrides):
    return subprocess.run(
        [str(binary), 'frontend', 'spark-sql', '-e', sql],
        env=dict(settings, **overrides), capture_output=True, text=True, timeout=30)


def check_cli_success(binary, settings, sql, expected):
    spark = run_metadata_sql(binary, settings, sql)
    assert spark.returncode == 0 and spark.stdout.splitlines() == expected, (
        sql, expected, spark.stdout, spark.stderr)

def check_cli_failure(binary, settings, sql, expected, error):
    spark = run_metadata_sql(binary, settings, sql)
    assert spark.returncode != 0 and spark.stdout.splitlines() == expected and error in spark.stderr, (
        sql, expected, spark.stdout, spark.stderr)

def execute_sql_file(binary, root, settings):
    sql_file = root / 'successful session script.sql'
    sql_file.write_text(
        "-- Semicolons in comments and literals are part of the input.\n"
        "USE showdb;\n"
        "CREATE TEMP VIEW from_file AS SELECT COUNT(*) AS n FROM slice_source;\n"
        "SELECT n, 'part;two' FROM from_file",
        encoding="utf-8",
    )
    file_query = subprocess.run([str(binary), "frontend", "spark-sql", "-f", str(sql_file)],
                                env=settings, capture_output=True, text=True, timeout=30)
    sql_file.unlink()
    assert file_query.returncode == 0 and file_query.stdout == "5\tpart;two\n", (
        file_query.stdout, file_query.stderr)


def stop_file_at_error(binary, root, settings):
    sql_file = root / 'failing session script.sql'
    sql_file.write_text("SELECT 1; SELECT * FROM private_source; SELECT 9;", encoding="utf-8")
    file_error = subprocess.run([str(binary), "frontend", "spark-sql", "-f", str(sql_file)],
                                env=settings, capture_output=True, text=True, timeout=30)
    sql_file.unlink()
    assert file_error.returncode != 0 and file_error.stdout == "1\n" and (
        "source is not authorized" in file_error.stderr), (file_error.stdout, file_error.stderr)


def missing_sql_file(binary, root, settings):
    sql_file = root / 'missing session script.sql'
    missing_file = subprocess.run([str(binary), "frontend", "spark-sql", "-f", str(sql_file)],
                                  env=settings, capture_output=True, text=True, timeout=30)
    assert missing_file.returncode != 0 and not missing_file.stdout and (
        "could not open Spark SQL file" in missing_file.stderr), (missing_file.stdout, missing_file.stderr)


def list_tables_with_shadowing(binary, root, settings):
    table_listing = run_metadata_sql(
        binary, settings,
        "CREATE TEMP VIEW slice_source AS SELECT 1 AS n; "
        "SHOW TABLES; SHOW TABLES IN showdb LIKE 'SLICE*'; "
        "SHOW TABLES FROM showdb 'other'; SHOW TABLES LIKE 'absent'")
    assert table_listing.returncode == 0 and table_listing.stdout.splitlines() == [
        "default\tslice_source\tfalse", "\tslice_source\ttrue",
        "showdb\tslice_source\tfalse", "\tslice_source\ttrue",
    ], (table_listing.stdout, table_listing.stderr)


def list_qualified_sources(binary, root, settings):
    table_listing = run_metadata_sql(binary, settings, "SHOW TABLES", LEMO_SPARK_SQL_READ_SOURCES="showdb.slice_source")
    assert table_listing.returncode == 0 and not table_listing.stdout, table_listing.stderr


def list_global_temp(binary, root, settings):
    global_listing = run_metadata_sql(
        binary, settings,
        "SHOW TABLES IN global_temp; "
        "CREATE TEMP VIEW scratch AS SELECT 1 AS n; "
        "SHOW TABLES IN spark_catalog.GLOBAL_TEMP LIKE 'SCR*'; "
        "SHOW TABLES FROM global_temp LIKE 'absent'; "
        "SHOW VIEWS IN GLOBAL_TEMP LIKE 'scr*'; "
        "DROP VIEW scratch; SHOW TABLES IN global_temp",
        LEMO_SPARK_SQL_READ_SOURCES="global_temp.unregistered")
    assert global_listing.returncode == 0 and global_listing.stdout.splitlines() == [
        "\tscratch\ttrue", "\tscratch\ttrue",
    ], (global_listing.stdout, global_listing.stderr)


def list_namespaces(binary, root, settings):
    namespace_listing = run_metadata_sql(
        binary, settings,
        "SHOW DATABASES; SHOW SCHEMAS LIKE 'SHOW*'; SHOW NAMESPACES IN spark_catalog 'def*'; "
        "SHOW NAMESPACES FROM showdb; SHOW CURRENT SCHEMA; "
        "USE showdb; SHOW CURRENT NAMESPACE; SHOW DATABASES LIKE 'none'")
    assert namespace_listing.returncode == 0 and namespace_listing.stdout.splitlines() == [
        "default", "showdb", "showdb", "default", "spark_catalog\tdefault", "spark_catalog\tshowdb",
    ], (namespace_listing.stdout, namespace_listing.stderr)


def column_comments(binary, root, settings):
    view_comments = run_metadata_sql(
        binary, settings,
        "CREATE TEMP VIEW annotated (a COMMENT 'first', b, c COMMENT \"\") AS SELECT 1, 2, 3; "
        "DESCRIBE annotated; DESCRIBE annotated a; SHOW COLUMNS IN annotated; "
        "ALTER VIEW annotated RENAME TO renamed; DESCRIBE renamed a; "
        "CREATE OR REPLACE TEMP VIEW renamed (a COMMENT 'updated') AS SELECT 4; DESCRIBE renamed; "
        "ALTER VIEW renamed AS SELECT 5 AS a; DESCRIBE renamed")
    assert view_comments.returncode == 0 and view_comments.stdout.splitlines() == [
        "a\tint\tfirst", "b\tint\t" + r"\N", "c\tint\t",
        "col_name\ta", "data_type\tint", "comment\tfirst", "a", "b", "c",
        "col_name\ta", "data_type\tint", "comment\tfirst", "a\tint\tupdated", "a\tint\t" + r"\N",
    ], (view_comments.stdout, view_comments.stderr)


def invalid_column_comment(binary, root, settings):
    invalid_view_comment = run_metadata_sql(binary, settings, "CREATE TEMP VIEW annotated (a COMMENT 1) AS SELECT 1")
    assert invalid_view_comment.returncode != 0 and "COMMENT requires a string literal" in invalid_view_comment.stderr, (
        invalid_view_comment.stdout, invalid_view_comment.stderr)


def rename_temporary_view(binary, root, settings):
    renamed_views = run_metadata_sql(
        binary, settings,
        "CREATE TEMP VIEW original (value) AS SELECT 17; "
        "ALTER VIEW original RENAME TO replacement; "
        "SELECT value FROM replacement; DESCRIBE replacement; SHOW VIEWS LIKE 'orig*'; "
        "ALTER TABLE replacement RENAME TO final_name; SHOW VIEWS; SELECT value FROM final_name")
    assert renamed_views.returncode == 0 and renamed_views.stdout.splitlines() == [
        "17", "value\tint\t" + r"\N", "\tfinal_name\ttrue", "17",
    ], (renamed_views.stdout, renamed_views.stderr)


def schema_scoped_views(binary, root, settings):
    scoped_views = run_metadata_sql(
        binary, settings,
        "CREATE TEMP VIEW slice_source AS SELECT 99 AS n; "
        "SHOW VIEWS FROM showdb LIKE 'SLICE*'; SHOW VIEWS IN spark_catalog.showdb; "
        "SHOW VIEWS IN global_temp; USE showdb; SHOW VIEWS; "
        "SHOW TABLES IN spark_catalog.showdb LIKE 'SLICE*'; "
        "SHOW COLUMNS IN spark_catalog.showdb.slice_source IN spark_catalog.showdb; "
        "SELECT n FROM slice_source; SELECT COUNT(*) FROM spark_catalog.showdb.slice_source")
    assert scoped_views.returncode == 0 and scoped_views.stdout.splitlines() == [
        *["\tslice_source\ttrue"] * 4, "showdb\tslice_source\tfalse", "\tslice_source\ttrue",
        "user_id", "amount", "99", "5",
    ], (scoped_views.stdout, scoped_views.stderr)


def missing_view_namespace(binary, root, settings):
    missing_view_namespace = run_metadata_sql(binary, settings, "SHOW VIEWS IN wrongdb LIKE 'view_*'")
    assert missing_view_namespace.returncode != 0 and not missing_view_namespace.stdout and (
        "42704: [SCHEMA_NOT_FOUND] The schema `spark_catalog`.`wrongdb`" in missing_view_namespace.stderr
    ), (missing_view_namespace.stdout, missing_view_namespace.stderr)


def alter_temporary_view(binary, root, settings):
    altered_view = run_metadata_sql(
        binary, settings,
        "CREATE TEMP VIEW changed AS SELECT 1 AS n; "
        "ALTER VIEW changed AS SELECT 2 AS n; SELECT n FROM changed; "
        "ALTER VIEW changed SELECT 3 AS n; SELECT n FROM changed")
    assert altered_view.returncode == 0 and altered_view.stdout.splitlines() == ["2", "3"], (
        altered_view.stdout, altered_view.stderr)


def alter_requires_as(binary, root, settings):
    missing_view_as = run_metadata_sql(binary, settings, "CREATE TEMP VIEW changed SELECT 1")
    assert missing_view_as.returncode != 0 and not missing_view_as.stdout and (
        "expected AS before temporary view query" in missing_view_as.stderr
    ), (missing_view_as.stdout, missing_view_as.stderr)


def switch_namespace(binary, root, settings):
    namespace_switch = run_metadata_sql(
        binary, settings,
        "CREATE TEMP VIEW original_scope AS SELECT COUNT(*) AS n FROM slice_source; "
        "USE SCHEMA spark_catalog.showdb; SELECT current_database(), current_schema(); "
        "SHOW TABLES LIKE 'slice_*'; SHOW COLUMNS IN slice_source; SELECT COUNT(*) FROM slice_source; "
        "SELECT n FROM original_scope; RESET; SELECT current_schema(); "
        "USE default; SELECT COUNT(*) FROM slice_source")
    assert namespace_switch.returncode == 0 and namespace_switch.stdout.splitlines() == [
        "showdb\tshowdb", "showdb\tslice_source\tfalse", "user_id", "amount", "5", "10", "showdb", "10",
    ], (namespace_switch.stdout, namespace_switch.stderr)


def unknown_namespace(binary, root, settings):
    unknown_namespace = run_metadata_sql(binary, settings, "USE missing; SELECT current_schema()")
    assert unknown_namespace.returncode != 0 and not unknown_namespace.stdout and (
        "42704: [SCHEMA_NOT_FOUND] The schema `spark_catalog`.`missing`" in unknown_namespace.stderr
    ), (
        unknown_namespace.stdout, unknown_namespace.stderr)


def set_catalog(binary, root, settings):
    set_catalog = run_metadata_sql(
        binary, settings,
        "USE showdb; SET CATALOG spark_catalog; "
        "SET CATALOG IDENTIFIER('spark_' || 'catalog'); SELECT current_schema(), current_catalog(); "
        "SET CATALOG 'SPARK_CATALOG'; SELECT current_schema(), current_catalog()")
    assert set_catalog.returncode == 0 and set_catalog.stdout.splitlines() == [
        "showdb\tspark_catalog", "default\tspark_catalog",
    ], (
        set_catalog.stdout, set_catalog.stderr)


def missing_catalog(binary, root, settings):
    missing_catalog = run_metadata_sql(binary, settings, "SET CATALOG missing; SELECT current_schema()")
    assert missing_catalog.returncode != 0 and not missing_catalog.stdout and (
        "42P08: [CATALOG_NOT_FOUND]" in missing_catalog.stderr), (missing_catalog.stdout, missing_catalog.stderr)


def show_catalogs(binary, root, settings):
    show_catalogs = subprocess.run(
        [str(binary), 'frontend', 'spark-sql', '-e',
         "SHOW CATALOGS; SHOW CATALOGS LIKE 'other|SPARK*'; SHOW CATALOGS 'spark_catalog'; "
         "SHOW CATALOGS LIKE 'no_match'; SHOW CATALOGS '['"],
        env=settings, capture_output=True, text=True, timeout=30)
    assert show_catalogs.returncode == 0 and show_catalogs.stdout.splitlines() == [
        "spark_catalog", "spark_catalog", "spark_catalog",
    ], (show_catalogs.stdout, show_catalogs.stderr)


def show_function_scopes(binary, root, settings):
    check_cli_success(binary, settings,
                      "SHOW SYSTEM FUNCTIONS LIKE ' SUM|coUNT*|SUM|[ '; "
                      "SHOW USER FUNCTIONS; SHOW ALL FUNCTIONS IN spark_catalog.default 'abs|RaNgE'; "
                      "SHOW FUNCTIONS LIKE default.lower; SHOW FUNCTIONS 'no_such_function'",
                      ["count", "count_if", "sum", "abs", "range", "lower"])


def show_function_inventory(binary, root, settings):
    listed = run_metadata_sql(binary, settings, "SHOW FUNCTIONS")
    names = listed.stdout.splitlines()
    assert listed.returncode == 0 and names == sorted(set(names)), (names, listed.stderr)
    assert {"<>", "||", "abs", "avg", "count", "int", "range", "row_number", "try_add"} <= set(names)
    check_cli_success(binary, settings, "SHOW ALL FUNCTIONS", names)
    check_cli_success(binary, settings, "SHOW SYSTEM FUNCTIONS", names)
    check_cli_success(binary, settings, "SHOW SYSTEM FUNCTIONS LIKE '!<|!>'", ["!<", "!>"])


def show_function_namespace(binary, root, settings):
    check_cli_success(binary, settings, "USE showdb; SHOW FUNCTIONS FROM showdb LIKE 'sUm'; "
                      "SHOW FUNCTIONS LIKE spark_catalog.showdb.abs", ["sum", "abs"])
    check_cli_failure(binary, settings, "SHOW USER FUNCTIONS IN missing", [], "SCHEMA_NOT_FOUND")


def invalid_function_pattern(binary, root, settings):
    check_cli_failure(binary, settings, "SHOW FUNCTIONS LIKE", [], "requires a pattern")
    check_cli_failure(binary, settings, "SHOW FUNCTIONS IN default LIKE abs", [], "string literal")
    check_cli_failure(binary, settings, "SHOW OTHER FUNCTIONS", [], "unsupported SHOW statement")


def invalid_catalog_pattern(binary, root, settings):
    invalid_catalog_pattern = subprocess.run(
        [str(binary), 'frontend', 'spark-sql', '-e', "SHOW CATALOGS LIKE"],
        env=settings, capture_output=True, text=True, timeout=30)
    assert invalid_catalog_pattern.returncode != 0 and "requires a string literal" in invalid_catalog_pattern.stderr, (
        invalid_catalog_pattern.stdout, invalid_catalog_pattern.stderr)


def current_catalog(binary, root, settings):
    current_catalog = subprocess.run(
        [str(binary), 'frontend', 'spark-sql', '-e',
         "SELECT current_database(), current_schema(), current_catalog(); "
         "DESCRIBE QUERY SELECT current_database(), current_catalog(); "
         "SELECT IDENTIFIER('current_schema')()"],
        env=settings, capture_output=True, text=True, timeout=30)
    assert current_catalog.returncode == 0 and current_catalog.stdout.splitlines() == [
        "default\tdefault\tspark_catalog", "current_schema()\tstring\t" + r"\N",
        "current_catalog()\tstring\t" + r"\N", "default",
    ], (current_catalog.stdout, current_catalog.stderr)


def current_catalog_arity(binary, root, settings):
    invalid_catalog_arity = subprocess.run(
        [str(binary), 'frontend', 'spark-sql', '-e', "SELECT current_catalog(1)"],
        env=settings, capture_output=True, text=True, timeout=30)
    assert invalid_catalog_arity.returncode != 0 and "take no arguments" in invalid_catalog_arity.stderr, (
        invalid_catalog_arity.stdout, invalid_catalog_arity.stderr)


def dynamic_identifiers(binary, root, settings):
    identifier_queries = subprocess.run(
        [str(binary), 'frontend', 'spark-sql', '-e',
         "SET hivevar:colname='c'; SELECT IDENTIFIER(${colname} || '_1') FROM VALUES (1) AS t(c_1); "
         "SELECT IDENTIFIER('t.c1'), IDENTIFIER('`t`.c1'), IDENTIFIER('`c 1`'), "
         "IDENTIFIER(CONCAT('c','1')) FROM VALUES (2,3) AS t(c1,`c 1`); "
         "SELECT COUNT(*) > 0 FROM IDENTIFIER('slice' || '_source'); "
         "SHOW COLUMNS FROM IDENTIFIER('`slice_source`'); "
         "SELECT IDENTIFIER('COAL' || 'ESCE')(NULL, 1), IDENTIFIER('length')('abc') + 1; "
         "SELECT IDENTIFIER('count')(*) FROM VALUES (1), (2) AS t(a); "
         "SELECT IDENTIFIER('abs')(c1) FROM VALUES (-1) AS t(c1); "
         "SELECT ABS(-2Y), ABS(-3L), ABS(-1.25BD), ABS('-2.5'), ABS(CAST(NULL AS INT)); "
         "DESCRIBE QUERY SELECT ABS(-2Y) AS small, ABS(-1.25BD) AS exact"],
        env=settings, capture_output=True, text=True, timeout=30)
    assert identifier_queries.returncode == 0 and identifier_queries.stdout.splitlines() == [
        "hivevar:colname\t'c'", '1', '2\t2\t3\t2', 'true', 'user_id', 'amount', '1\t4', '2',
        '1', '2\t3\t1.25\t2.5\t' + r'\N', 'small\ttinyint\t' + r'\N', 'exact\tdecimal(3,2)\t' + r'\N',
    ], (identifier_queries.stdout, identifier_queries.stderr)


def abs_overflow(binary, root, settings):
    abs_overflow = subprocess.run(
        [str(binary), 'frontend', 'spark-sql', '-e', "SELECT ABS(-2147483648)"],
        env=settings, capture_output=True, text=True, timeout=30)
    assert abs_overflow.returncode != 0 and not abs_overflow.stdout and 'overflow' in abs_overflow.stderr.lower(), (
        abs_overflow.stdout, abs_overflow.stderr)


def sign_functions(binary, root, settings):
    numeric_sign = subprocess.run(
        [str(binary), 'frontend', 'spark-sql', '-e',
         "SELECT SIGN(-3), SIGNUM(2.5BD), SIGN(0), SIGN(NULL), SIGN('-0.0'), SIGN('NaN'), SIGN('-Infinity'); "
         "DESCRIBE QUERY SELECT SIGN(2) AS s; "
         "SELECT k, SIGN(v) FROM VALUES (1,-2D), (2,NULL), (3,5D) AS t(k,v) ORDER BY k; "
         "SELECT CAST('Infinity' AS DOUBLE), CAST('-Infinity' AS FLOAT), 'nan'"],
        env=settings, capture_output=True, text=True, timeout=30)
    assert numeric_sign.returncode == 0 and numeric_sign.stdout.splitlines() == [
        '-1.0\t1.0\t0.0\t' + r'\N' + '\t-0.0\tNaN\t-1.0',
        's\tdouble\t' + r'\N', '1\t-1.0', '2\t' + r'\N', '3\t1.0',
        'Infinity\t-Infinity\tnan',
    ], (numeric_sign.stdout, numeric_sign.stderr)


def roots(binary, root, settings):
    roots = subprocess.run(
        [str(binary), 'frontend', 'spark-sql', '-e',
         "SELECT SQRT('64'), CBRT(-27), SQRT(-1), SQRT('-Infinity'), CBRT('-Infinity'), "
         "SQRT('-0.0'), CBRT('-0.0'), SQRT('NaN'), CBRT(NULL); "
         "SELECT k, SQRT(v) FROM VALUES (1,9), (2,-4), (3,NULL) AS t(k,v) ORDER BY k; "
         "DESCRIBE QUERY SELECT SQRT(9) AS s, CBRT(8) AS c"],
        env=settings, capture_output=True, text=True, timeout=30)
    assert roots.returncode == 0 and roots.stdout.splitlines() == [
        '8.0\t-3.0\tNaN\tNaN\t-Infinity\t-0.0\t-0.0\tNaN\t' + r'\N',
        '1\t3.0', '2\tNaN', '3\t' + r'\N', 's\tdouble\t' + r'\N', 'c\tdouble\t' + r'\N',
    ], (roots.stdout, roots.stderr)


def logarithms(binary, root, settings):
    logarithms = subprocess.run(
        [str(binary), 'frontend', 'spark-sql', '-e',
         "SELECT EXP(0), EXP('Infinity'), EXP('-Infinity'), EXP(1000), LN(1), LOG(1), LOG10('1000'); "
         "SELECT LN(0), LOG(-1), LOG10('-0.0'), LN('NaN'), LOG10('Infinity'), EXP(NULL); "
         "SELECT k, LOG10(v) FROM VALUES (1,100), (2,0), (3,NULL) AS t(k,v) ORDER BY k; "
         "DESCRIBE QUERY SELECT EXP(0) AS e, LOG10(1) AS l; "
         "SELECT LOG(10,100), LOG(0.5,4), LOG(1,2), LOG(1,0.5), LOG(1,1), LOG(1,'NaN'); "
         "SELECT LOG(NULL,'bad'), LOG(-1,2), LOG(2,0), LOG(2,NULL); "
         "SELECT k, LOG(b,v) FROM VALUES (1,10,100), (2,1,2), (3,0,1) AS t(k,b,v) ORDER BY k; "
         "SELECT LOG2(4), LOG2(0), LOG2('Infinity'), PI(), E(); "
         "DESCRIBE QUERY SELECT LOG2(4) AS l, PI() AS p, E() AS e"],
        env=settings, capture_output=True, text=True, timeout=30)
    assert logarithms.returncode == 0 and logarithms.stdout.splitlines() == [
        '1.0\tInfinity\t0.0\tInfinity\t0.0\t0.0\t3.0',
        '\t'.join([r'\N', r'\N', r'\N', 'NaN', 'Infinity', r'\N']),
        '1\t2.0', '2\t' + r'\N', '3\t' + r'\N', 'e\tdouble\t' + r'\N', 'l\tdouble\t' + r'\N',
        '2.0\t-2.0\tInfinity\t-Infinity\tNaN\tNaN',
        '\t'.join([r'\N'] * 4), '1\t2.0', '2\tInfinity', '3\t' + r'\N',
        '2.0\t' + r'\N' + '\tInfinity\t3.141592653589793\t2.718281828459045',
        'l\tdouble\t' + r'\N', 'p\tdouble\t' + r'\N', 'e\tdouble\t' + r'\N',
    ], (logarithms.stdout, logarithms.stderr)


def powers(binary, root, settings):
    powers = subprocess.run(
        [str(binary), 'frontend', 'spark-sql', '-e',
         "SELECT POW(2,3), POWER('-2',3), POW(-2,0.5), POW(1,'Infinity'), POW(-1,'-Infinity'), "
         "POW(1,'NaN'), POW('NaN',0), POW('-0.0',-3), POW(NULL,'bad'), POW(2,NULL); "
         "SELECT k, POWER(b,e) FROM VALUES (1,2,4), (2,-2,3), (3,NULL,2) AS t(k,b,e) ORDER BY k; "
         "DESCRIBE QUERY SELECT POWER(2,3) AS p"],
        env=settings, capture_output=True, text=True, timeout=30)
    assert powers.returncode == 0 and powers.stdout.splitlines() == [
        '8.0\t-8.0\tNaN\tNaN\tNaN\tNaN\t1.0\t-Infinity\t' + r'\N' + '\t' + r'\N',
        '1\t16.0', '2\t-8.0', '3\t' + r'\N', 'p\tdouble\t' + r'\N',
    ], (powers.stdout, powers.stderr)


def rounding(binary, root, settings):
    rounding = subprocess.run(
        [str(binary), 'frontend', 'spark-sql', '-e',
         "SELECT FLOOR(-1.25D), CEIL(-1.25D), CEILING('1.25'), FLOOR(9223372036854775807L), "
         "FLOOR('NaN'), CEIL('Infinity'), FLOOR('-Infinity'), CEIL(NULL); "
         "SELECT FLOOR(-99.99BD), CEIL(99.99BD), FLOOR(CAST(12 AS DECIMAL(7,0))); "
         "DESCRIBE QUERY SELECT FLOOR(1) AS i, CEILING(CAST(1 AS FLOAT)) AS f, "
         "FLOOR(-99.99BD) AS d, CEIL(CAST(12 AS DECIMAL(7,0))) AS whole; "
         "SELECT CEIL(2.5,0), CEIL(-0.35,1), CEIL(-35,-1), FLOOR(-35,-1), CEIL(3.14115,-3), "
         "FLOOR(1.250,1+1), FLOOR(CAST(NULL AS DECIMAL(4,2)),1); "
         "SELECT k, CEIL(v,1), FLOOR(v,1) FROM VALUES (1,1.25), (2,-1.25), (3,NULL) AS t(k,v) ORDER BY k; "
         "DESCRIBE QUERY SELECT CEIL(-35,-1) AS negative_scale, FLOOR(-0.35,1) AS fractional; "
         "SELECT CEIL(-2.25F,1), FLOOR(2.25D,1), CEIL('1.234',2), FLOOR(NULL,2), CEIL(-1,-38), FLOOR(1,-100); "
         "DESCRIBE QUERY SELECT CEIL(-2.25F,1) AS f, FLOOR(2.25D,1) AS d, CEIL('1.234',2) AS s, FLOOR(NULL,2) AS n; "
         "DESCRIBE QUERY SELECT CAST('bad' AS INT) AS i, CAST('1e2' AS DOUBLE) AS x"],
        env=settings, capture_output=True, text=True, timeout=30)
    assert rounding.returncode == 0 and rounding.stdout.splitlines() == [
        '-2\t-1\t2\t9223372036854775807\t0\t9223372036854775807\t-9223372036854775808\t' + r'\N',
        '-100\t100\t12', 'i\tbigint\t' + r'\N', 'f\tbigint\t' + r'\N',
        'd\tdecimal(3,0)\t' + r'\N', 'whole\tdecimal(7,0)\t' + r'\N',
        '3\t-0.3\t-30\t-40\t1000\t1.25\t' + r'\N', '1\t1.3\t1.2', '2\t-1.2\t-1.3',
        '3\t' + r'\N' + '\t' + r'\N', 'negative_scale\tdecimal(11,0)\t' + r'\N',
        'fractional\tdecimal(2,1)\t' + r'\N',
        '-2.2\t2.2\t1.24\t' + r'\N' + '\t0\t0',
        'f\tdecimal(9,1)\t' + r'\N', 'd\tdecimal(17,1)\t' + r'\N',
        's\tdecimal(23,2)\t' + r'\N', 'n\tdecimal(23,2)\t' + r'\N',
        'i\tint\t' + r'\N', 'x\tdouble\t' + r'\N',
    ], (rounding.stdout, rounding.stderr)


def extreme_rounding(binary, root, settings):
    extreme_rounding = subprocess.run(
        [str(binary), 'frontend', 'spark-sql', '-e', "SELECT CEIL(1,-38)"],
        env=settings, capture_output=True, text=True, timeout=30)
    assert extreme_rounding.returncode != 0 and not extreme_rounding.stdout, (
        extreme_rounding.stdout, extreme_rounding.stderr)


def variable_substitution(binary, root, settings):
    substitutions = subprocess.run(
        [str(binary), 'frontend', 'spark-sql', '-e',
         "SET spark.sql.variable.substitute=false; SET app.forward=${app.value}; "
         "SET app.value=42; RESET spark.sql.variable.substitute; SELECT ${app.forward}; "
         "SELECT 'x;${app.missing}', '${spark.sql.orderByOrdinal}'; "
         "SET hivevar:colname=4; SELECT ${hivevar:colname}, ${hiveconf:app.value}, ${sparkconf:app.value}; "
         "SET app.token=placeholder; SELECT '${spark:app.token}'; "
         "SET spark.sql.variable.substitute=false; SELECT '${app.value}'; "
         "RESET spark.sql.variable.substitute; SELECT ${app.value}; "
         "SET app.source=slice_source; SELECT COUNT(*) > 0 FROM ${app.source}"],
        env=settings, capture_output=True, text=True, timeout=30)
    assert substitutions.returncode == 0 and substitutions.stdout.splitlines() == [
        'spark.sql.variable.substitute\tfalse', 'app.forward\t${app.value}', 'app.value\t42',
        '42', 'x;\ttrue', 'hivevar:colname\t4', '4\t42\t42', 'app.token\tplaceholder', '*********(redacted)',
        'spark.sql.variable.substitute\tfalse', '${app.value}', '42', 'app.source\tslice_source', 'true',
    ], (substitutions.stdout, substitutions.stderr)


def quoted_identifiers(binary, root, settings):
    quoted_names = subprocess.run(
        [str(binary), 'frontend', 'spark-sql', '-e',
         'SELECT "hello"; SET spark.sql.ansi.doubleQuotedIdentifiers=true; '
         'WITH "v"("a") AS (SELECT 1) SELECT "t"."b" AS "out" FROM "v" "t"("b"); '
         'SELECT r"raw", \'single\'; RESET spark.sql.ansi.doubleQuotedIdentifiers; SELECT "hello"'],
        env=settings, capture_output=True, text=True, timeout=30)
    assert quoted_names.returncode == 0 and quoted_names.stdout.splitlines() == [
        'hello', 'spark.sql.ansi.doubleQuotedIdentifiers\ttrue', '1', 'raw\tsingle', 'hello',
    ], (quoted_names.stdout, quoted_names.stderr)


def temporary_view_lifecycle(binary, root, settings):
    temp_views = subprocess.run(
        [str(binary), 'frontend', 'spark-sql', '-e',
         "CREATE TEMPORARY VIEW v(n) AS SELECT amount FROM slice_source WHERE user_id = 1; "
         "CREATE TEMP VIEW w AS SELECT n + 1 AS n FROM v; "
         "WITH v AS (SELECT 99 AS n) SELECT n FROM w ORDER BY n; "
         "SELECT n FROM V ORDER BY n; "
         "CREATE OR REPLACE TEMP VIEW v(n) AS SELECT 9L; "
         "RESET; SELECT n FROM w; "
         "DROP VIEW w; DROP VIEW v; DROP VIEW IF EXISTS v; "
         "CREATE TEMP VIEW IDENTIFIER('tem' || 'p')(old_column) AS SELECT 1; "
         "ALTER VIEW IDENTIFIER('temp') AS SELECT 11L AS new_column; "
         "SHOW COLUMNS IN temp; SELECT new_column FROM temp; DROP VIEW IDENTIFIER('temp'); "
         "CREATE OR REPLACE TEMPORARY VIEW testRegression AS SELECT * FROM VALUES "
         "(1, 10, null), (2, 10, 11), (2, 20, 22), (2, 25, null), (2, 30, 35), (2, null, 40) "
         "AS testRegression(k, y, x); "
         "SELECT regr_count(y, x) FROM testRegression"],
        env=settings, capture_output=True, text=True, timeout=30)
    assert temp_views.returncode == 0 and temp_views.stdout.splitlines() == ['5', '7', '4', '6', '10', 'new_column', '11', '3'], (
        temp_views.stdout, temp_views.stderr)


def view_metadata(binary, root, settings):
    view_metadata = subprocess.run(
        [str(binary), 'frontend', 'spark-sql', '-e',
         "CREATE TEMP VIEW xyz_alpha AS SELECT user_id AS id, amount FROM slice_source; "
         "CREATE TEMP VIEW xyz_beta AS SELECT 1 AS n; "
         "SHOW VIEWS; SHOW VIEWS FROM default LIKE 'XYZ_A*|no_match'; "
         "SHOW VIEWS IN default 'xyz_b*'; "
         "SHOW COLUMNS IN xyz_alpha; DESCRIBE xyz_alpha; DESCRIBE EXTENDED xyz_alpha ID; "
         "DROP VIEW xyz_beta; SHOW VIEWS 'xyz_*'"],
        env=settings, capture_output=True, text=True, timeout=30)
    assert view_metadata.returncode == 0 and view_metadata.stdout.splitlines() == [
        '\txyz_alpha\ttrue', '\txyz_beta\ttrue', '\txyz_alpha\ttrue', '\txyz_beta\ttrue',
        'id', 'amount', 'id\tbigint\t' + r'\N', 'amount\tbigint\t' + r'\N',
        'col_name\tid', 'data_type\tbigint', 'comment\tNULL', '\txyz_alpha\ttrue',
    ], (view_metadata.stdout, view_metadata.stderr)


def cte_shadowing(binary, root, settings):
    result = subprocess.run(
        [str(binary), 'frontend', 'spark-sql', '-e',
         'WITH t AS (SELECT 1), u AS (WITH t AS (SELECT 2) SELECT * FROM t) SELECT * FROM u; '
         'WITH t AS (SELECT 1) SELECT * FROM ((WITH t AS (SELECT 2) SELECT * FROM t)) q; '
         'WITH t AS (SELECT 1) SELECT (WITH t AS (SELECT 2) SELECT * FROM t)'],
        env=settings, capture_output=True, text=True, timeout=30)
    assert result.returncode == 0 and result.stdout.splitlines() == ['2', '2', '2'], (
        result.stdout, result.stderr)
    for key in ('spark.sql.legacy.ctePrecedencePolicy', 'spark.sql.legacy.inlineCTEInCommands'):
        for statement in (f'SET {key}', f'SET {key}=true', f'RESET {key}'):
            check_cli_failure(binary, settings, statement, [], 'unsupported Spark SQL session setting')


def rtrim_session_policy(binary, root, settings):
    key = 'lemo.sql.rtrim.enabled'
    # Comparison settings must not change the value of the scalar RTRIM call.
    probe = ("SELECT 'a' = 'a  ', ' a' = 'a', 'a' = 'A ', 'a  ' IN ('b','a'), LENGTH('a  '), "
             "LENGTH(RTRIM('a\u2003  '))")
    normal = 'false\tfalse\tfalse\tfalse\t3\t2'
    trimmed = 'true\tfalse\tfalse\ttrue\t3\t2'
    check_cli_success(binary, settings,
        f"SET {key}; {probe}; SET {key}=true; {probe}; SET {key}=false; {probe}; "
        f"SET {key}=true; SET spark.sql.ansi.enabled=false; SELECT ' ' = '', 7 / 0; RESET {key}; {probe}",
        [key + '\tfalse', normal, key + '\ttrue', trimmed, key + '\tfalse', normal, key + '\ttrue',
         'spark.sql.ansi.enabled\tfalse', 'true\t' + r'\N', normal])
    check_cli_failure(binary, settings, f"SET {key}=maybe", [], 'true or false')


def rtrim_like(binary, root, settings):
    check_cli_success(binary, settings,
        "SET lemo.sql.rtrim.enabled=true; "
        "SELECT k='a', k LIKE 'a', k LIKE p, k LIKE ANY ('a','z%') "
        "FROM VALUES (1,'a ','a'),(2,'a','a'),(3,'z ','a') AS t(id,k,p) ORDER BY id",
        ['lemo.sql.rtrim.enabled\ttrue', 'true\tfalse\tfalse\tfalse', 'true\ttrue\ttrue\ttrue',
         'false\tfalse\tfalse\ttrue'])


def rtrim_ordering(binary, root, settings):
    # A trailing space would put id 1 after id 2 in binary order.
    source = "FROM VALUES (1,'a '),(2,'a'),(3,' a'),(4,NULL),(5,'A') AS t(id,k)"
    check_cli_success(binary, settings,
        f"SET lemo.sql.rtrim.enabled=true; SELECT id,LENGTH(k) {source} ORDER BY k NULLS LAST,id; "
        f"SELECT id {source} ORDER BY k DESC NULLS FIRST,id LIMIT 4",
        ['lemo.sql.rtrim.enabled\ttrue', '3\t2', '5\t1', '1\t2', '2\t1', '4\t' + r'\N', '4', '1', '2', '5'])


def rtrim_grouping(binary, root, settings):
    source = "FROM VALUES ('a '),('a'),(' a'),('A'),(NULL),(NULL),(''),('  ') AS t(k)"
    check_cli_success(binary, settings,
        f"SET lemo.sql.rtrim.enabled=true; SELECT COUNT(*) {source} GROUP BY k ORDER BY 1; "
        f"SELECT COUNT(*) FROM (SELECT DISTINCT k {source}) AS grouped; "
        "SELECT LENGTH(k),COUNT(*) FROM VALUES ('a '),('a ') AS t(k) GROUP BY k",
        ['lemo.sql.rtrim.enabled\ttrue', '1', '1', '2', '2', '2', '5', '2\t2'])


def rtrim_distinct_count(binary, root, settings):
    # A global COUNT cannot group by the business column. Its two-bucket
    # exchange must therefore carry the DISTINCT key across both inputs.
    source = ("FROM (SELECT * FROM VALUES (1,'a  '),(1,' a'),(2,NULL),(3,''),(4,'x\t') AS x(g,k) "
              "UNION ALL SELECT * FROM VALUES (1,'a'),(1,'a  '),(2,NULL),(3,'  '),(4,'x') AS y(g,k)) AS t")
    count = f"SELECT COUNT(DISTINCT k) {source}"
    grouped = f"SELECT g,COUNT(DISTINCT k),COUNT(k) {source} GROUP BY g ORDER BY g"
    key = "lemo.sql.rtrim.enabled"
    check_cli_success(binary, settings,
        f"SET {key}=true; {count}; {grouped}; RESET {key}; {count}; {grouped}",
        [f"{key}\ttrue", "5", "1\t2\t4", "2\t0\t0", "3\t1\t2", "4\t2\t2",
         "7", "1\t3\t4", "2\t0\t0", "3\t2\t2", "4\t2\t2"])
    result = run_metadata_sql(binary, settings, f"SET {key}=true; EXPLAIN {count}")
    assert result.returncode == 0, (result.stdout, result.stderr)
    plan = result.stdout
    assert 'udf_policy dialect=spark_4_0_1_rtrim_v1 ' in plan, plan
    assert_two_bucket_hash_input(plan)


def rtrim_having(binary, root, settings):
    # Both spellings form a single group. Regardless of its representative,
    # a filter on the original spelling cannot turn the count into one.
    check_cli_success(binary, settings,
        "SET lemo.sql.rtrim.enabled=true; "
        "SELECT k, COUNT(*) FROM VALUES ('a'),('a ') AS t(k) GROUP BY k "
        "HAVING LENGTH(k)=1 AND COUNT(*)=1",
        ['lemo.sql.rtrim.enabled\ttrue'])


def rtrim_window_ranking(binary, root, settings):
    # The first two rows are peers only if both the partition key and
    # the order key use RTRIM. Keep the original lengths in the result.
    sql = ("SELECT id,LENGTH(p),LENGTH(k),RANK() OVER w,DENSE_RANK() OVER w "
           "FROM VALUES (1,'p','a '),(2,'p ','a'),(3,'p ','b'),(4,' p','a'),"
           "(5,'p',NULL),(6,'p ',NULL) AS t(id,p,k) "
           "WINDOW w AS (PARTITION BY p ORDER BY k NULLS LAST) ORDER BY id")
    check_cli_success(binary, settings,
        f"SET lemo.sql.rtrim.enabled=true; {sql}; RESET lemo.sql.rtrim.enabled; {sql}",
        ['lemo.sql.rtrim.enabled\ttrue',
         '1\t1\t2\t1\t1', '2\t2\t1\t1\t1', '3\t2\t1\t3\t2', '4\t2\t1\t1\t1',
         '5\t1\t' + r'\N' + '\t4\t3', '6\t2\t' + r'\N' + '\t4\t3',
         '1\t1\t2\t1\t1', '2\t2\t1\t1\t1', '3\t2\t1\t2\t2', '4\t2\t1\t1\t1',
         '5\t1\t' + r'\N' + '\t2\t2', '6\t2\t' + r'\N' + '\t3\t3'])


def rtrim_window_order_tuple(binary, root, settings):
    # Peers must agree on the full tuple, even in a global window.
    check_cli_success(binary, settings,
        "SET lemo.sql.rtrim.enabled=true; "
        "SELECT id,RANK() OVER w,DENSE_RANK() OVER w FROM VALUES "
        "(1,'a ',2),(2,'a',1),(3,'a  ',1),(4,'b',1),(5,NULL,1) AS t(id,k,n) "
        "WINDOW w AS (ORDER BY k DESC NULLS FIRST,n) ORDER BY id",
        ['lemo.sql.rtrim.enabled\ttrue', '1\t5\t4', '2\t3\t3', '3\t3\t3', '4\t2\t2', '5\t1\t1'])


def rtrim_window_partition_filter(binary, root, settings):
    # Applying the raw spelling filter below Window would change both counts.
    check_cli_success(binary, settings,
        "SET lemo.sql.rtrim.enabled=true; "
        "SELECT id,n FROM (SELECT id,p,COUNT(*) OVER (PARTITION BY p) AS n "
        "FROM VALUES (1,'a '),(2,'a'),(3,''),(4,' ') AS t(id,p)) AS w "
        "WHERE LENGTH(p)=1 ORDER BY id",
        ['lemo.sql.rtrim.enabled\ttrue', '2\t2', '4\t2'])


def check_comparison_domain(binary, settings, enabled, groups):
    # Split peers between two inputs. The oracle is a hand-written sequence
    # of equivalence classes in ascending order, NULLS LAST, then id.
    source = ("(SELECT * FROM VALUES (1,'a  '),(3,'a '),(5,'A'),(7,''),(9,'a\t'),(11,'a'),(12,NULL) AS x(id,k) "
              "UNION ALL SELECT * FROM VALUES (2,'a'),(4,' a'),(6,NULL),(8,'  '),(10,'a\u00a0') AS y(id,k))")
    ids = [i for group in groups for i in group]
    assert sorted(ids) == list(range(1, 13))
    group_of = {i: group for group in groups for i in group}
    nulls = (6, 12)
    setting = 'lemo.sql.rtrim.enabled'
    mode = 'true' if enabled else 'false'

    def run(sql):
        result = run_metadata_sql(binary, settings, f"SET {setting}={mode}; {sql}")
        rows = result.stdout.splitlines()
        assert result.returncode == 0 and rows[:1] == [f'{setting}\t{mode}'], (
            mode, sql, result.stdout, result.stderr)
        return rows[1:]

    # Project every comparison, including UNKNOWN. A JOIN alone would not
    # distinguish UNKNOWN from a false result on a NULL operand.
    pairs = f"{source} AS l CROSS JOIN {source} AS r"
    comparisons = run(f"SELECT l.id,r.id,l.k=r.k FROM {pairs}")
    expected = []
    matches = []
    for i in ids:
        for j in ids:
            equal = r'\N' if i in nulls or j in nulls else 'true' if j in group_of[i] else 'false'
            expected.append(f'{i}\t{j}\t{equal}')
            if equal == 'true':
                matches.append(f'{i}\t{j}')
    assert sorted(comparisons) == sorted(expected), (mode, comparisons)
    joined = run(f"SELECT l.id,r.id FROM {source} AS l JOIN {source} AS r ON l.k=r.k")
    assert sorted(joined) == sorted(matches), (mode, joined)

    # A representative may be any original spelling. Read back the CLI's
    # escaped text and require exactly one occurrence per class.
    spellings = ('a  ', 'a', 'a ', ' a', 'A', r'\N', '', '  ', r'a\t', 'a\u00a0', 'a', r'\N')
    classes = {value: group_of[i] for i, value in enumerate(spellings, 1)}
    grouped = run(f"SELECT k,COUNT(*),MIN(id) FROM {source} AS t GROUP BY k")
    actual = [(classes[k], int(count), int(first)) for k, count, first in (row.split('\t') for row in grouped)]
    assert sorted(actual) == sorted((g, len(g), min(g)) for g in groups), (mode, grouped)
    distinct = run(f"SELECT DISTINCT k FROM {source} AS t")
    assert sorted(classes[k] for k in distinct) == sorted(groups), (mode, distinct)

    ordered = run(f"SELECT id,k FROM {source} AS t ORDER BY k NULLS LAST,id")
    assert ordered == [f'{i}\t{spellings[i - 1]}' for i in ids], (mode, ordered)
    # Force a strict ordering reversal across inputs. The binary order is
    # TAB < SPACE, the RTRIM order is the shorter prefix < prefix + TAB.
    extrema_source = ("(SELECT * FROM VALUES (1,'a '),(2,NULL) AS x(g,k) UNION ALL "
                      "SELECT * FROM VALUES (1,'a\t'),(1,NULL),(2,NULL) AS y(g,k)) AS t")
    endpoints = ['a ', r'a\t'] if enabled else [r'a\t', 'a ']
    assert run(f"SELECT k FROM {extrema_source} WHERE k IS NOT NULL ORDER BY k") == endpoints
    expected = '\t'.join(endpoints)
    empty = r'\N' + '\t' + r'\N'
    extrema = f"SELECT g,MIN(k),MAX(k) FROM {extrema_source} GROUP BY g"
    assert sorted(run(extrema)) == ['1\t' + expected, '2\t' + empty]
    extrema_plan = '\n'.join(run(f"EXPLAIN {extrema}"))
    for op in ('min', 'max'):
        binding = f'udf logical={op.upper()} physical=main.arg_{op}_null kernel=Aggregate inputs=VARCHAR'
        assert (binding in extrema_plan) == enabled, extrema_plan
    window_extrema = (f"SELECT g,MIN(k) OVER w,MAX(k) OVER w FROM {extrema_source} "
                      "WINDOW w AS (PARTITION BY g)")
    assert sorted(run(window_extrema)) == ['1\t' + expected] * 3 + ['2\t' + empty] * 2

    ranks = run(f"SELECT id,RANK() OVER w,DENSE_RANK() OVER w FROM {source} AS t "
                "WINDOW w AS (ORDER BY k NULLS LAST)")
    assert sorted(ranks) == sorted(f'{i}\t{ids.index(g[0]) + 1}\t{dense}'
                                   for dense, g in enumerate(groups, 1) for i in g), (mode, ranks)

    window = (f"SELECT id,MIN(id) OVER w,COUNT(*) OVER w FROM {source} AS t "
              "WINDOW w AS (PARTITION BY k)")
    plan = '\n'.join(run(f"EXPLAIN {window}"))
    dialect = 'spark_4_0_1_rtrim_v1' if enabled else 'spark_4_0_1_v1'
    assert f'udf_policy dialect={dialect} ' in plan, plan
    key = 'rtrim_space' if enabled else 'native_collation'
    assert (f'comparison_policy plain_varchar equality={key} ordering={key} hash={key} '
            'default_null_order=low') in plan, plan
    assert_two_bucket_hash_input(plan, 'region_window ')
    partitions = run(window)
    assert sorted(partitions) == sorted(f'{i}\t{min(g)}\t{len(g)}' for g in groups for i in g), (mode, partitions)


def assert_two_bucket_hash_input(plan, consumer=''):
    # Match the exact producer and exchange feeding the two tasks.
    hashes = {(stage.split()[0], line.split()[1]) for stage in stage_sections(plan)
              for line in stage.splitlines() if line.startswith('exchange ') and ' kind 0 buckets 2 ' in line}
    assert any((read['producer_stage_id'], read['exchange']) in hashes
               for stage in stage_sections(plan) if consumer in stage and task_count(stage) == 2
               for read in input_summaries(stage)), plan


def binary_comparison_domain(binary, root, settings):
    check_comparison_domain(binary, settings, False,
        [(7,), (8,), (4,), (5,), (2, 11), (9,), (3,), (1,), (10,), (6, 12)])


def rtrim_comparison_domain(binary, root, settings):
    check_comparison_domain(binary, settings, True,
        [(7, 8), (4,), (5,), (1, 2, 3, 11), (9,), (10,), (6, 12)])


def rtrim_join(binary, root, settings):
    sql = ("SELECT l.id,r.id,LENGTH(l.k) FROM VALUES (1,'a '),(2,'a'),(3,' a'),(4,NULL) AS l(id,k) "
           "JOIN VALUES (5,'a'),(6,'a  '),(7,NULL) AS r(id,k) ON l.k=r.k ORDER BY l.id,r.id")
    check_cli_success(binary, settings, f"SET lemo.sql.rtrim.enabled=true; {sql}; RESET lemo.sql.rtrim.enabled; {sql}",
        ['lemo.sql.rtrim.enabled\ttrue', '1\t5\t2', '1\t6\t2', '2\t5\t1', '2\t6\t1', '2\t5\t1'])


def arithmetic_policy(binary, root, settings):
    key = 'spark.sql.ansi.enabled'
    null = r'\N'
    check_cli_success(binary, settings,
        f"SET {key}; SET {key}=false; "
        "SELECT 7 / d, 7 DIV d, 7 % d, MOD(7D, d) FROM VALUES (1, 0), (2, 2), (3, NULL) AS t(k,d) ORDER BY k; "
        "SELECT 7 / -0.0D, MOD(1.2BD, 0.0BD), TRY_DIVIDE(7, 0), POW(-2, 0.5); "
        f"SET {key}=true; SELECT TRY_DIVIDE(7, 0), TRY_MOD(7, 0); RESET {key}; SET {key}",
        [key + '\ttrue', key + '\tfalse', '\t'.join([null] * 4), '3.5\t3\t1\t1.0', '\t'.join([null] * 4),
         '\t'.join([null] * 3 + ['NaN']), key + '\ttrue', '\t'.join([null] * 2), key + '\ttrue'])
    check_cli_failure(binary, settings, f"SET {key}=false; SELECT 3 / 0; RESET {key}; SELECT 3 / 0",
                      [key + '\tfalse', null], 'zero')
    check_cli_failure(binary, settings, "SELECT MOD(7D, -0.0D)", [], 'zero')
    check_cli_failure(binary, settings, f"SET {key}=maybe", [], 'true or false')
    # Identical column expressions on a fixed input, including the only zero
    # divisor row. A repeat can reuse a plan, a policy change must not.
    column = "SELECT amount / user_id FROM slice_source WHERE user_id < 1"
    check_cli_failure(binary, settings,
        f"SET {key}=false; {column}; {column}; SET {key}=true; {column}",
        [key + '\tfalse', null, null, key + '\ttrue'], 'zero')


def explain_arithmetic_policy(binary, root, settings):
    key = 'spark.sql.ansi.enabled'
    sql = 'EXPLAIN SELECT user_id / 2, user_id % 2 FROM slice_source'
    trim = 'lemo.sql.rtrim.enabled'
    result = run_metadata_sql(binary, settings,
        f"SET {key}=false; {sql}; SET {trim}=true; {sql}; SET {key}=true; {sql}; "
        f"RESET {trim}; {sql}; RESET {key}; {sql}")
    assert result.returncode == 0, (result.stdout, result.stderr)
    plans = result.stdout.split('planning_path native\n')[1:]
    expected = [(False, key, 'null'), (True, key, 'null'), (True, key, 'error'),
                (False, key, 'error'), (False, 'dialect', 'error')]
    assert len(plans) == len(expected), result.stdout
    for text, (trimmed, source, mode) in zip(plans, expected):
        dialect = 'spark_4_0_1_rtrim_v1' if trimmed else 'spark_4_0_1_v1'
        comparison = 'rtrim_space' if trimmed else 'native_collation'
        suffix = mode.capitalize()
        assert f'udf_policy dialect={dialect} source={source} division={mode}' in text, text
        assert (f'comparison_policy plain_varchar equality={comparison} ordering={comparison} '
                f'hash={comparison} default_null_order=low') in text, text
        assert f'udf logical=DIVIDE physical=main./ kernel=GuardedFloating{suffix} inputs=DOUBLE,DOUBLE' in text, text
        assert f'udf logical=REMAINDER physical=main.% kernel=Integral{suffix}' in text, text


def explain_window_argument(binary, root, settings):
    result = run_metadata_sql(binary, settings,
        "EXPLAIN SELECT FIRST_VALUE(user_id / 2) OVER (ORDER BY user_id) AS ratio FROM slice_source")
    assert result.returncode == 0, (result.stdout, result.stderr)
    assert 'udf logical=DIVIDE physical=main./ kernel=GuardedFloatingError' in result.stdout, result.stdout
    for window in ("", " OVER ()"):
        result = run_metadata_sql(binary, settings,
            f"EXPLAIN SELECT CORR(CAST(amount AS DOUBLE), CAST(amount AS DOUBLE)){window}, "
            f"SKEWNESS(CAST(amount AS DOUBLE)){window}, KURTOSIS(CAST(amount AS DOUBLE)){window} FROM slice_source")
        assert result.returncode == 0, (result.stdout, result.stderr)
        expected = 'udf logical=CORR physical=main.corr_null kernel=Aggregate inputs=DOUBLE,DOUBLE'
        assert result.stdout.count(expected) == 1, result.stdout
        for logical in ("SKEWNESS", "KURTOSIS"):
            expected = f"udf logical={logical} physical=main.{logical.lower()}_pop kernel=Aggregate inputs=DOUBLE"
            assert result.stdout.count(expected) == 1, result.stdout


def list_reset_config(binary, root, settings):
    conf_list = subprocess.run(
        [str(binary), 'frontend', 'spark-sql', '-e',
         "SET spark.sql.orderByOrdinal=false; SET spark.sql.groupByOrdinal=true; "
         "SET spark.sql.chunkBase64String.enabled=false; SET; "
         "RESET spark.sql.groupByOrdinal; SET; RESET; SET; SELECT 42; "
         "SET `spark.sql.orderByOrdinal`=`false`; SELECT 7 ORDER BY 2; RESET `spark.sql.orderByOrdinal`; "
         "SET `spark.sql.orderByOrdinal`; SET `spark.sql.binaryOutputStyle`=`UTF-8`; "
         "RESET `spark.sql.binaryOutputStyle`; SET `spark.sql.binaryOutputStyle`; "
         "SET unset_example; RESET unset_example; RESET unset_example; SET unset_example; "
         "SET sample= one two ; SET sample; SET sample=`three;four`; SET empty=; SET; "
         "RESET sample; SET sample; RESET; SET; "
         "SET app.mode=preview; SET app.token=placeholder; SET app.mode; SET app.token; SET; "
         "RESET app.mode; SET app.mode"],
        env=settings, capture_output=True, text=True, timeout=30)
    assert conf_list.returncode == 0 and conf_list.stdout.splitlines() == [
        'spark.sql.orderByOrdinal\tfalse', 'spark.sql.groupByOrdinal\ttrue',
        'spark.sql.chunkBase64String.enabled\tfalse',
        'spark.sql.chunkBase64String.enabled\tfalse', 'spark.sql.groupByOrdinal\ttrue',
        'spark.sql.orderByOrdinal\tfalse',
        'spark.sql.chunkBase64String.enabled\tfalse', 'spark.sql.orderByOrdinal\tfalse',
        '42', 'spark.sql.orderByOrdinal\tfalse', '7', 'spark.sql.orderByOrdinal\ttrue',
        'spark.sql.binaryOutputStyle\tUTF-8', 'spark.sql.binaryOutputStyle\t<undefined>',
        'unset_example\t<undefined>', 'unset_example\t<undefined>',
        'sample\tone two', 'sample\tone two', 'sample\tthree;four', 'empty\t',
        'empty\t', 'sample\tthree;four', 'sample\t<undefined>',
        'app.mode\tpreview', 'app.token\tplaceholder', 'app.mode\tpreview',
        'app.token\t*********(redacted)', 'app.mode\tpreview', 'app.token\t*********(redacted)',
        'app.mode\t<undefined>',
    ], (conf_list.stdout, conf_list.stderr)


def ordinal_ordering(binary, root, settings):
    ordinal_input = "VALUES (1,1), (1,2), (2,1), (2,2), (3,1), (3,2) AS data(a,b)"
    ordinal_queries = [f"SELECT * FROM {ordinal_input} ORDER BY 1 DESC, {second} DESC"
                       for second in ("b", "2")]
    ordinal_result = subprocess.run(
        [str(binary), 'frontend', 'spark-sql', '-e', '; '.join(ordinal_queries)],
        env=settings, capture_output=True, text=True, timeout=30)
    assert ordinal_result.returncode == 0 and ordinal_result.stdout.splitlines() == [
        '3\t2', '3\t1', '2\t2', '2\t1', '1\t2', '1\t1',
    ] * 2, (ordinal_result.stdout, ordinal_result.stderr)


def set_result_ordering(binary, root, settings):
    set_sort = subprocess.run(
        [str(binary), 'frontend', 'spark-sql', '-e',
         "SELECT 1 AS a UNION ALL SELECT 3 AS b UNION ALL SELECT 2 ORDER BY 0 - a; "
         "SELECT 3 AS a INTERSECT SELECT 3 AS b ORDER BY 0 - a; "
         "VALUES (1), (3), (2) ORDER BY 0 - col1; "
         "(SELECT a FROM VALUES (1), (2) AS t(a) ORDER BY a) ORDER BY 0 - a"],
        env=settings, capture_output=True, text=True, timeout=30)
    assert set_sort.returncode == 0 and set_sort.stdout.splitlines() == [
        '3', '2', '1', '3', '3', '2', '1', '2', '1',
    ], (set_sort.stdout, set_sort.stderr)


def hidden_sort_columns(binary, root, settings):
    hidden_sort = subprocess.run(
        [str(binary), 'frontend', 'spark-sql', '-e',
         "SELECT b FROM VALUES (3,'z'), (2,'a'), (1,'n') AS t(a,b) WHERE a > 1 ORDER BY a; "
         "SELECT b AS a FROM VALUES (1,'z'), (2,'a') AS t(a,b) ORDER BY a; "
         "SELECT x FROM VALUES (1,2), (2,1) AS t(x,`all`) ORDER BY ALL; "
         "SELECT x FROM VALUES (1,2), (2,1) AS t(x,`AlL`) ORDER BY aLl; "
         "SELECT b FROM VALUES (2,'a'), (NULL,'n'), (1,'b') AS t(a,b) ORDER BY a DESC NULLS FIRST; "
         "SELECT b AS a FROM VALUES (1,'z'), (2,'a') AS t(a,b) ORDER BY t.a; "
         "SELECT DISTINCT t.a AS x FROM VALUES (2), (1), (2) AS t(a) ORDER BY t.a; "
         "SELECT b FROM VALUES (2,'a'), (NULL,'n'), (1,'b') AS t(a,b) ORDER BY a DESC NULLS FIRST LIMIT 2; "
         "SELECT b FROM VALUES (0,'z'), (1,'x'), (2,'b'), (3,'a') AS t(a,b) "
         "WHERE a > 1 ORDER BY a DESC LIMIT 1 OFFSET 1; "
         "SELECT a FROM VALUES (1), (3), (2) AS t(a) ORDER BY 1 + 0 DESC, a; "
         "SELECT a AS x FROM VALUES (1), (3), (2) AS t(a) ORDER BY 0 - x; "
         "SELECT b FROM VALUES (1,'z'), (3,'a'), (2,'b') AS t(a,b) ORDER BY t.a + 1; "
         "SELECT b FROM VALUES (2,'b'), (NULL,'n'), (0,'a'), (3,'c') AS t(a,b) "
         "ORDER BY a > 1 DESC NULLS LAST, b; "
         "SELECT b FROM VALUES (2,'b'), (NULL,'n'), (0,'a') AS t(a,b) ORDER BY a IS NULL, b"],
        env=settings, capture_output=True, text=True, timeout=30)
    assert hidden_sort.returncode == 0 and hidden_sort.stdout.splitlines() == [
        'a', 'z', 'a', 'z', '2', '1', '2', '1', 'n', 'a', 'b', 'z', 'a', '1', '2', 'n', 'a', 'b',
        '1', '2', '3', '3', '2', '1', 'z', 'b', 'a',
        'b', 'c', 'a', 'n', 'a', 'b', 'n',
    ], (hidden_sort.stdout, hidden_sort.stderr)


def missing_table_namespace(binary, root, settings):
    (sql, overrides, message) = ("SHOW TABLES IN missing", {}, "42704: [SCHEMA_NOT_FOUND] The schema `spark_catalog`.`missing`")
    failed_listing = run_metadata_sql(binary, settings, sql, **overrides)
    assert failed_listing.returncode != 0 and not failed_listing.stdout and message in failed_listing.stderr, (
        failed_listing.stdout, failed_listing.stderr)


def missing_table_pattern(binary, root, settings):
    (sql, overrides, message) = ("SHOW TABLES LIKE", {}, "requires a string literal")
    failed_listing = run_metadata_sql(binary, settings, sql, **overrides)
    assert failed_listing.returncode != 0 and not failed_listing.stdout and message in failed_listing.stderr, (
        failed_listing.stdout, failed_listing.stderr)


def unauthorized_show_tables(binary, root, settings):
    (sql, overrides, message) = ("SHOW TABLES", {"LEMO_SPARK_SQL_ROLE": "invalid_role"}, "frontend role not authorized")
    failed_listing = run_metadata_sql(binary, settings, sql, **overrides)
    assert failed_listing.returncode != 0 and not failed_listing.stdout and message in failed_listing.stderr, (
        failed_listing.stdout, failed_listing.stderr)


def unregistered_show_tables_source(binary, root, settings):
    (sql, overrides, message) = ("SHOW TABLES", {"LEMO_SPARK_SQL_READ_SOURCES": "slice_source\nzzz_missing"}, "unregistered source")
    failed_listing = run_metadata_sql(binary, settings, sql, **overrides)
    assert failed_listing.returncode != 0 and not failed_listing.stdout and message in failed_listing.stderr, (
        failed_listing.stdout, failed_listing.stderr)


def missing_namespace_listing(binary, root, settings):
    (sql, overrides, message) = ("SHOW NAMESPACES FROM missing", {}, "42704: [SCHEMA_NOT_FOUND] The schema `spark_catalog`.`missing`")
    failed_namespaces = run_metadata_sql(binary, settings, sql, **overrides)
    assert failed_namespaces.returncode != 0 and not failed_namespaces.stdout and message in failed_namespaces.stderr, (
        failed_namespaces.stdout, failed_namespaces.stderr)


def missing_namespace_pattern(binary, root, settings):
    (sql, overrides, message) = ("SHOW NAMESPACES LIKE", {}, "requires a string literal")
    failed_namespaces = run_metadata_sql(binary, settings, sql, **overrides)
    assert failed_namespaces.returncode != 0 and not failed_namespaces.stdout and message in failed_namespaces.stderr, (
        failed_namespaces.stdout, failed_namespaces.stderr)


def unauthorized_show_databases(binary, root, settings):
    (sql, overrides, message) = ("SHOW DATABASES", {"LEMO_SPARK_SQL_ROLE": "invalid_role"}, "frontend role not authorized")
    failed_namespaces = run_metadata_sql(binary, settings, sql, **overrides)
    assert failed_namespaces.returncode != 0 and not failed_namespaces.stdout and message in failed_namespaces.stderr, (
        failed_namespaces.stdout, failed_namespaces.stderr)


def rename_existing_target(binary, root, settings):
    (sql, message) = ("ALTER VIEW original RENAME TO taken", "rename target already exists")
    rejected_rename = run_metadata_sql(
        binary, settings,
        "CREATE TEMP VIEW original AS SELECT 1 AS n; CREATE TEMP VIEW taken AS SELECT 2 AS n; "
        "CREATE TEMP VIEW dependent AS SELECT n FROM original; " + sql)
    assert rejected_rename.returncode != 0 and not rejected_rename.stdout and message in rejected_rename.stderr, (
        rejected_rename.stdout, rejected_rename.stderr)


def rename_qualified_target(binary, root, settings):
    (sql, message) = ("ALTER VIEW original RENAME TO default.replacement", "requires a single-part name")
    rejected_rename = run_metadata_sql(
        binary, settings,
        "CREATE TEMP VIEW original AS SELECT 1 AS n; CREATE TEMP VIEW taken AS SELECT 2 AS n; "
        "CREATE TEMP VIEW dependent AS SELECT n FROM original; " + sql)
    assert rejected_rename.returncode != 0 and not rejected_rename.stdout and message in rejected_rename.stderr, (
        rejected_rename.stdout, rejected_rename.stderr)


def rename_missing_view(binary, root, settings):
    (sql, message) = ("ALTER VIEW missing RENAME TO replacement", "temporary view does not exist")
    rejected_rename = run_metadata_sql(
        binary, settings,
        "CREATE TEMP VIEW original AS SELECT 1 AS n; CREATE TEMP VIEW taken AS SELECT 2 AS n; "
        "CREATE TEMP VIEW dependent AS SELECT n FROM original; " + sql)
    assert rejected_rename.returncode != 0 and not rejected_rename.stdout and message in rejected_rename.stderr, (
        rejected_rename.stdout, rejected_rename.stderr)


def rename_referenced_view(binary, root, settings):
    (sql, message) = ("ALTER VIEW original RENAME TO replacement; SELECT * FROM dependent",
             "referenced temporary view no longer exists")
    rejected_rename = run_metadata_sql(
        binary, settings,
        "CREATE TEMP VIEW original AS SELECT 1 AS n; CREATE TEMP VIEW taken AS SELECT 2 AS n; "
        "CREATE TEMP VIEW dependent AS SELECT n FROM original; " + sql)
    assert rejected_rename.returncode != 0 and not rejected_rename.stdout and message in rejected_rename.stderr, (
        rejected_rename.stdout, rejected_rename.stderr)


def create_view_if_not_exists(binary, root, settings):
    (sql, condition) = ("CREATE TEMP VIEW IF NOT EXISTS fresh AS SELECT 1", "_LEGACY_ERROR_TEMP_0053")
    rejected_create = run_metadata_sql(binary, settings, "CREATE TEMP VIEW taken AS SELECT 1; " + sql + "; SELECT 3")
    assert rejected_create.returncode != 0 and not rejected_create.stdout and (
        f"[{condition}]" in rejected_create.stderr
    ), (rejected_create.stdout, rejected_create.stderr)


def replace_view_if_not_exists(binary, root, settings):
    (sql, condition) = ("CREATE OR REPLACE TEMP VIEW IF NOT EXISTS taken AS SELECT 2", "_LEGACY_ERROR_TEMP_0052")
    rejected_create = run_metadata_sql(binary, settings, "CREATE TEMP VIEW taken AS SELECT 1; " + sql + "; SELECT 3")
    assert rejected_create.returncode != 0 and not rejected_create.stdout and (
        f"[{condition}]" in rejected_create.stderr
    ), (rejected_create.stdout, rejected_create.stderr)


def cyclic_substitution(binary, root, settings):
    (sql, diagnostic) = ("SET spark.sql.variable.substitute=false; SET app.loop=${app.loop}; "
                 "RESET spark.sql.variable.substitute; SELECT ${app.loop}", "cyclic or excessively nested")
    invalid_substitution = subprocess.run(
        [str(binary), 'frontend', 'spark-sql', '-e', sql],
        env=settings, capture_output=True, text=True, timeout=30)
    assert invalid_substitution.returncode != 0 and diagnostic in invalid_substitution.stderr, (
        sql, invalid_substitution.stdout, invalid_substitution.stderr)


def unauthorized_substitution(binary, root, settings):
    (sql, diagnostic) = ("SET app.source=private_source; SELECT * FROM ${app.source}", "source is not authorized")
    invalid_substitution = subprocess.run(
        [str(binary), 'frontend', 'spark-sql', '-e', sql],
        env=settings, capture_output=True, text=True, timeout=30)
    assert invalid_substitution.returncode != 0 and diagnostic in invalid_substitution.stderr, (
        sql, invalid_substitution.stdout, invalid_substitution.stderr)


def trailing_substitution(binary, root, settings):
    (sql, diagnostic) = ("SET app.tail=`1; SELECT 2`; SELECT ${app.tail}", "substitution produced trailing SQL")
    invalid_substitution = subprocess.run(
        [str(binary), 'frontend', 'spark-sql', '-e', sql],
        env=settings, capture_output=True, text=True, timeout=30)
    assert invalid_substitution.returncode != 0 and diagnostic in invalid_substitution.stderr, (
        sql, invalid_substitution.stdout, invalid_substitution.stderr)


def private_source_view(binary, root, settings):
    (sql, diagnostic) = ("CREATE TEMP VIEW v AS SELECT * FROM private_source", "source is not authorized")
    invalid_view = subprocess.run([str(binary), 'frontend', 'spark-sql', '-e', sql],
                                  env=settings, capture_output=True, text=True, timeout=15)
    assert invalid_view.returncode != 0 and not invalid_view.stdout and diagnostic in invalid_view.stderr, (
        sql, invalid_view.stdout, invalid_view.stderr)


def missing_view_column(binary, root, settings):
    (sql, diagnostic) = ("CREATE TEMP VIEW v AS SELECT absent FROM slice_source", "unknown column")
    invalid_view = subprocess.run([str(binary), 'frontend', 'spark-sql', '-e', sql],
                                  env=settings, capture_output=True, text=True, timeout=15)
    assert invalid_view.returncode != 0 and not invalid_view.stdout and diagnostic in invalid_view.stderr, (
        sql, invalid_view.stdout, invalid_view.stderr)


def alter_missing_view(binary, root, settings):
    (sql, diagnostic) = ("ALTER VIEW absent AS SELECT 1", "temporary view does not exist")
    invalid_view = subprocess.run([str(binary), 'frontend', 'spark-sql', '-e', sql],
                                  env=settings, capture_output=True, text=True, timeout=15)
    assert invalid_view.returncode != 0 and not invalid_view.stdout and diagnostic in invalid_view.stderr, (
        sql, invalid_view.stdout, invalid_view.stderr)


def alter_view_private_source(binary, root, settings):
    (sql, diagnostic) = ("CREATE TEMP VIEW v AS SELECT 1; ALTER VIEW v AS SELECT * FROM private_source",
                 "source is not authorized")
    invalid_view = subprocess.run([str(binary), 'frontend', 'spark-sql', '-e', sql],
                                  env=settings, capture_output=True, text=True, timeout=15)
    assert invalid_view.returncode != 0 and not invalid_view.stdout and diagnostic in invalid_view.stderr, (
        sql, invalid_view.stdout, invalid_view.stderr)


def cyclic_view(binary, root, settings):
    (sql, diagnostic) = ("CREATE TEMP VIEW v AS SELECT 1; ALTER VIEW v AS SELECT * FROM v",
                 "cyclic temporary view reference")
    invalid_view = subprocess.run([str(binary), 'frontend', 'spark-sql', '-e', sql],
                                  env=settings, capture_output=True, text=True, timeout=15)
    assert invalid_view.returncode != 0 and not invalid_view.stdout and diagnostic in invalid_view.stderr, (
        sql, invalid_view.stdout, invalid_view.stderr)


def duplicate_casefolded_view(binary, root, settings):
    (sql, diagnostic) = ("CREATE TEMP VIEW v AS SELECT 1 AS n; CREATE TEMP VIEW V AS SELECT n FROM v; SELECT 9",
                 "42P07: [TEMP_TABLE_OR_VIEW_ALREADY_EXISTS] Cannot create the temporary view `V`")
    invalid_view = subprocess.run([str(binary), 'frontend', 'spark-sql', '-e', sql],
                                  env=settings, capture_output=True, text=True, timeout=15)
    assert invalid_view.returncode != 0 and not invalid_view.stdout and diagnostic in invalid_view.stderr, (
        sql, invalid_view.stdout, invalid_view.stderr)


def duplicate_view_with_private_source(binary, root, settings):
    (sql, diagnostic) = ("CREATE TEMP VIEW v AS SELECT 1; CREATE TEMP VIEW v AS SELECT * FROM private_source; SELECT 9",
                 "source is not authorized")
    invalid_view = subprocess.run([str(binary), 'frontend', 'spark-sql', '-e', sql],
                                  env=settings, capture_output=True, text=True, timeout=15)
    assert invalid_view.returncode != 0 and not invalid_view.stdout and diagnostic in invalid_view.stderr, (
        sql, invalid_view.stdout, invalid_view.stderr)


def duplicate_view_with_missing_column(binary, root, settings):
    (sql, diagnostic) = ("CREATE TEMP VIEW v AS SELECT 1; CREATE TEMP VIEW v AS SELECT absent FROM slice_source; SELECT 9",
                 "unknown column")
    invalid_view = subprocess.run([str(binary), 'frontend', 'spark-sql', '-e', sql],
                                  env=settings, capture_output=True, text=True, timeout=15)
    assert invalid_view.returncode != 0 and not invalid_view.stdout and diagnostic in invalid_view.stderr, (
        sql, invalid_view.stdout, invalid_view.stderr)


def replace_dependent_view(binary, root, settings):
    (sql, diagnostic) = ("CREATE TEMP VIEW v AS SELECT 1; CREATE TEMP VIEW w AS SELECT * FROM v; "
                 "CREATE OR REPLACE TEMP VIEW v AS SELECT * FROM w", "cyclic temporary view reference")
    invalid_view = subprocess.run([str(binary), 'frontend', 'spark-sql', '-e', sql],
                                  env=settings, capture_output=True, text=True, timeout=15)
    assert invalid_view.returncode != 0 and not invalid_view.stdout and diagnostic in invalid_view.stderr, (
        sql, invalid_view.stdout, invalid_view.stderr)


def drop_referenced_view(binary, root, settings):
    (sql, diagnostic) = ("CREATE TEMP VIEW v AS SELECT 1; CREATE TEMP VIEW w AS SELECT * FROM v; "
                 "DROP VIEW v; SELECT * FROM w", "referenced temporary view no longer exists")
    invalid_view = subprocess.run([str(binary), 'frontend', 'spark-sql', '-e', sql],
                                  env=settings, capture_output=True, text=True, timeout=15)
    assert invalid_view.returncode != 0 and not invalid_view.stdout and diagnostic in invalid_view.stderr, (
        sql, invalid_view.stdout, invalid_view.stderr)


def view_session_isolation(binary, root, settings):
    (sql, diagnostic) = ("SELECT * FROM v", "source is not authorized")
    invalid_view = subprocess.run([str(binary), 'frontend', 'spark-sql', '-e', sql],
                                  env=settings, capture_output=True, text=True, timeout=15)
    assert invalid_view.returncode != 0 and not invalid_view.stdout and diagnostic in invalid_view.stderr, (
        sql, invalid_view.stdout, invalid_view.stderr)


def drop_missing_view(binary, root, settings):
    (sql, diagnostic) = ("DROP VIEW v", "temporary view does not exist")
    invalid_view = subprocess.run([str(binary), 'frontend', 'spark-sql', '-e', sql],
                                  env=settings, capture_output=True, text=True, timeout=15)
    assert invalid_view.returncode != 0 and not invalid_view.stdout and diagnostic in invalid_view.stderr, (
        sql, invalid_view.stdout, invalid_view.stderr)


def zero_sort_ordinal(binary, root, settings):
    ordinal_input = "VALUES (1,1), (1,2), (2,1), (2,2), (3,1), (3,2) AS data(a,b)"
    index = 0
    bad_ordinal = subprocess.run(
        [str(binary), 'frontend', 'spark-sql', '-e', f"SELECT * FROM {ordinal_input} ORDER BY {index}"],
        env=settings, capture_output=True, text=True, timeout=30)
    error = f"42805: [ORDER_BY_POS_OUT_OF_RANGE] ORDER BY position {index} is outside the SELECT list of size 2"
    assert bad_ordinal.returncode != 0 and not bad_ordinal.stdout and error in bad_ordinal.stderr, (
        index, bad_ordinal.stdout, bad_ordinal.stderr)


def negative_sort_ordinal(binary, root, settings):
    ordinal_input = "VALUES (1,1), (1,2), (2,1), (2,2), (3,1), (3,2) AS data(a,b)"
    index = -1
    bad_ordinal = subprocess.run(
        [str(binary), 'frontend', 'spark-sql', '-e', f"SELECT * FROM {ordinal_input} ORDER BY {index}"],
        env=settings, capture_output=True, text=True, timeout=30)
    error = f"42805: [ORDER_BY_POS_OUT_OF_RANGE] ORDER BY position {index} is outside the SELECT list of size 2"
    assert bad_ordinal.returncode != 0 and not bad_ordinal.stdout and error in bad_ordinal.stderr, (
        index, bad_ordinal.stdout, bad_ordinal.stderr)


def excessive_sort_ordinal(binary, root, settings):
    ordinal_input = "VALUES (1,1), (1,2), (2,1), (2,2), (3,1), (3,2) AS data(a,b)"
    index = 3
    bad_ordinal = subprocess.run(
        [str(binary), 'frontend', 'spark-sql', '-e', f"SELECT * FROM {ordinal_input} ORDER BY {index}"],
        env=settings, capture_output=True, text=True, timeout=30)
    error = f"42805: [ORDER_BY_POS_OUT_OF_RANGE] ORDER BY position {index} is outside the SELECT list of size 2"
    assert bad_ordinal.returncode != 0 and not bad_ordinal.stdout and error in bad_ordinal.stderr, (
        index, bad_ordinal.stdout, bad_ordinal.stderr)


def void_literal(binary, root, settings):
    void_query = "select null, Null, nUll"
    (sql, expected) = (f"{void_query}; DESC QUERY {void_query}",
                 ["\t".join([r"\N"] * 3)] + ["NULL\tvoid\t" + r"\N"] * 3)
    spark = subprocess.run([str(binary), 'frontend', 'spark-sql', '-e', sql], env=settings,
                           capture_output=True, text=True, timeout=30)
    assert spark.returncode == 0 and spark.stdout.splitlines() == expected, (
        sql, expected, spark.stdout, spark.stderr)


def void_distributed_column(binary, root, settings):
    void_query = "select null, Null, nUll"
    (sql, expected) = ("SELECT NULL AS absent FROM slice_source WHERE user_id = 1; "
                 "DESC QUERY SELECT NULL AS absent, CAST(NULL AS BOOLEAN) AS flag",
                 [r"\N", r"\N", "absent\tvoid\t" + r"\N", "flag\tboolean\t" + r"\N"])
    spark = subprocess.run([str(binary), 'frontend', 'spark-sql', '-e', sql], env=settings,
                           capture_output=True, text=True, timeout=30)
    assert spark.returncode == 0 and spark.stdout.splitlines() == expected, (
        sql, expected, spark.stdout, spark.stderr)


def role_denied_show_columns(binary, root, settings):
    first = "SELECT user_id AS k FROM slice_source WHERE user_id = 1"
    sql = "SHOW COLUMNS FROM slice_source"
    denied = subprocess.run([str(binary), 'frontend', 'spark-sql', '-e', sql],
                            env=dict(settings, LEMO_SPARK_SQL_ROLE='unauthorized_role'),
                            capture_output=True, text=True, timeout=30)
    assert denied.returncode != 0 and not denied.stdout, (sql, denied.stdout, denied.stderr)


def role_denied_explain(binary, root, settings):
    first = "SELECT user_id AS k FROM slice_source WHERE user_id = 1"
    sql = f"EXPLAIN {first}"
    denied = subprocess.run([str(binary), 'frontend', 'spark-sql', '-e', sql],
                            env=dict(settings, LEMO_SPARK_SQL_ROLE='unauthorized_role'),
                            capture_output=True, text=True, timeout=30)
    assert denied.returncode != 0 and not denied.stdout, (sql, denied.stdout, denied.stderr)


def role_denied_describe(binary, root, settings):
    first = "SELECT user_id AS k FROM slice_source WHERE user_id = 1"
    sql = f"DESC QUERY {first}"
    denied = subprocess.run([str(binary), 'frontend', 'spark-sql', '-e', sql],
                            env=dict(settings, LEMO_SPARK_SQL_ROLE='unauthorized_role'),
                            capture_output=True, text=True, timeout=30)
    assert denied.returncode != 0 and not denied.stdout, (sql, denied.stdout, denied.stderr)


def booleans(binary, root, settings):
    upstream_cases = (("select true, tRue, false, fALse", "true\ttrue\tfalse\tfalse",
             (("true", "boolean"), ("true", "boolean"), ("false", "boolean"), ("false", "boolean"))),)
    statements, expected_rows = [], []
    for query, output, schema in upstream_cases:
        statements.extend((query, f"DESCRIBE QUERY {query}"))
        expected_rows.append(output)
        expected_rows.extend(f"{name}\t{kind}\t" + r"\N" for name, kind in schema)
    upstream_result = subprocess.run(
        [str(binary), 'frontend', 'spark-sql', '-e', ';\n'.join(statements)], env=settings,
        capture_output=True, text=True, timeout=45)
    assert upstream_result.returncode == 0 and upstream_result.stdout.splitlines() == expected_rows, (
        expected_rows, upstream_result.stdout, upstream_result.stderr)


def tinyint_bounds(binary, root, settings):
    upstream_cases = (("select 127Y, -128Y", "127\t-128", (("127", "tinyint"), ("-128", "tinyint"))),)
    statements, expected_rows = [], []
    for query, output, schema in upstream_cases:
        statements.extend((query, f"DESCRIBE QUERY {query}"))
        expected_rows.append(output)
        expected_rows.extend(f"{name}\t{kind}\t" + r"\N" for name, kind in schema)
    upstream_result = subprocess.run(
        [str(binary), 'frontend', 'spark-sql', '-e', ';\n'.join(statements)], env=settings,
        capture_output=True, text=True, timeout=45)
    assert upstream_result.returncode == 0 and upstream_result.stdout.splitlines() == expected_rows, (
        expected_rows, upstream_result.stdout, upstream_result.stderr)


def smallint_bounds(binary, root, settings):
    upstream_cases = (("select 32767S, -32768S", "32767\t-32768", (("32767", "smallint"), ("-32768", "smallint"))),)
    statements, expected_rows = [], []
    for query, output, schema in upstream_cases:
        statements.extend((query, f"DESCRIBE QUERY {query}"))
        expected_rows.append(output)
        expected_rows.extend(f"{name}\t{kind}\t" + r"\N" for name, kind in schema)
    upstream_result = subprocess.run(
        [str(binary), 'frontend', 'spark-sql', '-e', ';\n'.join(statements)], env=settings,
        capture_output=True, text=True, timeout=45)
    assert upstream_result.returncode == 0 and upstream_result.stdout.splitlines() == expected_rows, (
        expected_rows, upstream_result.stdout, upstream_result.stderr)


def bigint_suffix(binary, root, settings):
    upstream_cases = (("select 1L, 2147483648L", "1\t2147483648", (("1", "bigint"), ("2147483648", "bigint"))),)
    statements, expected_rows = [], []
    for query, output, schema in upstream_cases:
        statements.extend((query, f"DESCRIBE QUERY {query}"))
        expected_rows.append(output)
        expected_rows.extend(f"{name}\t{kind}\t" + r"\N" for name, kind in schema)
    upstream_result = subprocess.run(
        [str(binary), 'frontend', 'spark-sql', '-e', ';\n'.join(statements)], env=settings,
        capture_output=True, text=True, timeout=45)
    assert upstream_result.returncode == 0 and upstream_result.stdout.splitlines() == expected_rows, (
        expected_rows, upstream_result.stdout, upstream_result.stderr)


def integer_bounds(binary, root, settings):
    upstream_cases = (("select 2147483647, -2147483648", "2147483647\t-2147483648",
             (("2147483647", "int"), ("-2147483648", "int"))),)
    statements, expected_rows = [], []
    for query, output, schema in upstream_cases:
        statements.extend((query, f"DESCRIBE QUERY {query}"))
        expected_rows.append(output)
        expected_rows.extend(f"{name}\t{kind}\t" + r"\N" for name, kind in schema)
    upstream_result = subprocess.run(
        [str(binary), 'frontend', 'spark-sql', '-e', ';\n'.join(statements)], env=settings,
        capture_output=True, text=True, timeout=45)
    assert upstream_result.returncode == 0 and upstream_result.stdout.splitlines() == expected_rows, (
        expected_rows, upstream_result.stdout, upstream_result.stderr)


def bigint_bounds(binary, root, settings):
    upstream_cases = (("select 9223372036854775807L, -9223372036854775808L", "9223372036854775807\t-9223372036854775808",
             (("9223372036854775807", "bigint"), ("-9223372036854775808", "bigint"))),)
    statements, expected_rows = [], []
    for query, output, schema in upstream_cases:
        statements.extend((query, f"DESCRIBE QUERY {query}"))
        expected_rows.append(output)
        expected_rows.extend(f"{name}\t{kind}\t" + r"\N" for name, kind in schema)
    upstream_result = subprocess.run(
        [str(binary), 'frontend', 'spark-sql', '-e', ';\n'.join(statements)], env=settings,
        capture_output=True, text=True, timeout=45)
    assert upstream_result.returncode == 0 and upstream_result.stdout.splitlines() == expected_rows, (
        expected_rows, upstream_result.stdout, upstream_result.stderr)


def decimal_promotion(binary, root, settings):
    upstream_cases = (("select 9223372036854775808, -9223372036854775809", "9223372036854775808\t-9223372036854775809",
             (("9223372036854775808", "decimal(19,0)"), ("-9223372036854775809", "decimal(19,0)"))),)
    statements, expected_rows = [], []
    for query, output, schema in upstream_cases:
        statements.extend((query, f"DESCRIBE QUERY {query}"))
        expected_rows.append(output)
        expected_rows.extend(f"{name}\t{kind}\t" + r"\N" for name, kind in schema)
    upstream_result = subprocess.run(
        [str(binary), 'frontend', 'spark-sql', '-e', ';\n'.join(statements)], env=settings,
        capture_output=True, text=True, timeout=45)
    assert upstream_result.returncode == 0 and upstream_result.stdout.splitlines() == expected_rows, (
        expected_rows, upstream_result.stdout, upstream_result.stderr)


def adjacent_strings(binary, root, settings):
    upstream_cases = (("""select 'hello' 'world', 'hello' " " 'lee'""", "helloworld\thello lee",
             (("helloworld", "string"), ("hello lee", "string"))),)
    statements, expected_rows = [], []
    for query, output, schema in upstream_cases:
        statements.extend((query, f"DESCRIBE QUERY {query}"))
        expected_rows.append(output)
        expected_rows.extend(f"{name}\t{kind}\t" + r"\N" for name, kind in schema)
    upstream_result = subprocess.run(
        [str(binary), 'frontend', 'spark-sql', '-e', ';\n'.join(statements)], env=settings,
        capture_output=True, text=True, timeout=45)
    assert upstream_result.returncode == 0 and upstream_result.stdout.splitlines() == expected_rows, (
        expected_rows, upstream_result.stdout, upstream_result.stderr)


def octal_escapes(binary, root, settings):
    upstream_cases = ((r"select '\110\145\154\154\157\041'", "Hello!", (("Hello!", "string"),)),)
    statements, expected_rows = [], []
    for query, output, schema in upstream_cases:
        statements.extend((query, f"DESCRIBE QUERY {query}"))
        expected_rows.append(output)
        expected_rows.extend(f"{name}\t{kind}\t" + r"\N" for name, kind in schema)
    upstream_result = subprocess.run(
        [str(binary), 'frontend', 'spark-sql', '-e', ';\n'.join(statements)], env=settings,
        capture_output=True, text=True, timeout=45)
    assert upstream_result.returncode == 0 and upstream_result.stdout.splitlines() == expected_rows, (
        expected_rows, upstream_result.stdout, upstream_result.stderr)


def unicode_escapes(binary, root, settings):
    upstream_cases = ((r"select '\u0057\u006F\u0072\u006C\u0064\u0020\u003A\u0029'", "World :)",
             (("World :)", "string"),)),)
    statements, expected_rows = [], []
    for query, output, schema in upstream_cases:
        statements.extend((query, f"DESCRIBE QUERY {query}"))
        expected_rows.append(output)
        expected_rows.extend(f"{name}\t{kind}\t" + r"\N" for name, kind in schema)
    upstream_result = subprocess.run(
        [str(binary), 'frontend', 'spark-sql', '-e', ';\n'.join(statements)], env=settings,
        capture_output=True, text=True, timeout=45)
    assert upstream_result.returncode == 0 and upstream_result.stdout.splitlines() == expected_rows, (
        expected_rows, upstream_result.stdout, upstream_result.stderr)


def floating_suffix(binary, root, settings):
    upstream_cases = (("SELECT 1F AS a, -.5f AS b, 1D AS c, 9.e+1 AS d, .1e5 AS e, 900e-1 AS f",
             "1.0\t-0.5\t1.0\t90.0\t10000.0\t90.0",
             (("a", "float"), ("b", "float"), ("c", "double"), ("d", "double"),
              ("e", "double"), ("f", "double"))),)
    statements, expected_rows = [], []
    for query, output, schema in upstream_cases:
        statements.extend((query, f"DESCRIBE QUERY {query}"))
        expected_rows.append(output)
        expected_rows.extend(f"{name}\t{kind}\t" + r"\N" for name, kind in schema)
    upstream_result = subprocess.run(
        [str(binary), 'frontend', 'spark-sql', '-e', ';\n'.join(statements)], env=settings,
        capture_output=True, text=True, timeout=45)
    assert upstream_result.returncode == 0 and upstream_result.stdout.splitlines() == expected_rows, (
        expected_rows, upstream_result.stdout, upstream_result.stderr)


def decimal_exponent(binary, root, settings):
    upstream_cases = (("SELECT 123.0E-28BD AS a, 1.20e2BD AS b, -1.20e-2bd AS c, 0e+3BD AS d, 5e36BD AS e",
             "0.00000000000000000000000001230\t120\t-0.0120\t0\t5000000000000000000000000000000000000",
             (("a", "decimal(29,29)"), ("b", "decimal(3,0)"), ("c", "decimal(4,4)"),
              ("d", "decimal(4,0)"), ("e", "decimal(37,0)"))),)
    statements, expected_rows = [], []
    for query, output, schema in upstream_cases:
        statements.extend((query, f"DESCRIBE QUERY {query}"))
        expected_rows.append(output)
        expected_rows.extend(f"{name}\t{kind}\t" + r"\N" for name, kind in schema)
    upstream_result = subprocess.run(
        [str(binary), 'frontend', 'spark-sql', '-e', ';\n'.join(statements)], env=settings,
        capture_output=True, text=True, timeout=45)
    assert upstream_result.returncode == 0 and upstream_result.stdout.splitlines() == expected_rows, (
        expected_rows, upstream_result.stdout, upstream_result.stderr)


def comment_delimited(binary, root, settings):
    upstream_cases = (("/**/\nSELECT 'selected content' AS fourth", "selected content", (("fourth", "string"),)),)
    statements, expected_rows = [], []
    for query, output, schema in upstream_cases:
        statements.extend((query, f"DESCRIBE QUERY {query}"))
        expected_rows.append(output)
        expected_rows.extend(f"{name}\t{kind}\t" + r"\N" for name, kind in schema)
    upstream_result = subprocess.run(
        [str(binary), 'frontend', 'spark-sql', '-e', ';\n'.join(statements)], env=settings,
        capture_output=True, text=True, timeout=45)
    assert upstream_result.returncode == 0 and upstream_result.stdout.splitlines() == expected_rows, (
        expected_rows, upstream_result.stdout, upstream_result.stderr)


def set_operation_precedence(binary, root, settings):
    key = "spark.sql.legacy.setopsPrecedence.enabled"
    first = "SELECT user_id AS k FROM slice_source WHERE user_id = 1"
    second = "SELECT user_id FROM slice_source WHERE user_id = 2"
    queries = [
        (f"FROM slice_source SELECT user_id AS k WHERE user_id = 1 INTERSECT {second} UNION {first} ORDER BY 1", ["1"]),
        (f"{first} UNION {second} INTERSECT {second} ORDER BY 1", ["1", "2"]),
        (f"({first} UNION {second}) INTERSECT {second} ORDER BY 1", ["2"]),
        (f"{first} EXCEPT {first} INTERSECT {second} ORDER BY 1", ["1"]),
        (f"({first} EXCEPT {first}) INTERSECT {second} ORDER BY 1", []),
        (f"{first} MINUS {first} INTERSECT {second} ORDER BY 1", ["1"]),
        (f"{first} EXCEPT {first} UNION {second} ORDER BY 1", ["2"]),
        (f"{first} UNION {second} EXCEPT {first} ORDER BY 1", ["2"]),
        (f"{first} UNION ALL {first} INTERSECT ALL {first} ORDER BY 1 LIMIT 1 OFFSET 2", ["1"]),
        (f"({first} UNION ALL {first}) INTERSECT ALL {first} ORDER BY 1 LIMIT 1 OFFSET 2", []),
    ]
    for sql, expected in queries:
        check_cli_success(binary, settings, sql, expected)
    for statement in (f"SET {key}", f"SET {key}=true", f"SET {key}=false", f"RESET {key}"):
        check_cli_failure(binary, settings, statement, [], 'unsupported Spark SQL session setting')


def order_by_ordinal_config(binary, root, settings):
    order = "spark.sql.orderByOrdinal"
    sql, expected = (f"SET {order}=false; SELECT 7 ORDER BY 2; SET; RESET; SET {order}",
                 [order + "\tfalse", "7", order + "\tfalse", order + "\ttrue"])
    check_cli_success(binary, settings, sql, expected)


def base64_chunk_config(binary, root, settings):
    chunk = "spark.sql.chunkBase64String.enabled"
    base64_long = "SELECT BASE64(REPEAT('a', 58))"
    chunks = "YWFh" * 19
    sql, expected = (f"SET {chunk}; {base64_long}; SET {chunk}=false; {base64_long}; "
                 f"RESET {chunk}; {base64_long}",
                 [chunk + "\ttrue", chunks + r"\r\n" + "YQ==", chunk + "\tfalse",
                  chunks + "YQ==", chunks + r"\r\n" + "YQ=="])
    check_cli_success(binary, settings, sql, expected)


def base64_values(binary, root, settings):
    sql, expected = ("SELECT k, BASE64(s) FROM VALUES (1, 'Spark SQL'), (2, 'é😀'), (3, ''), "
                 "(4, NULL) AS t(k, s) ORDER BY k; SELECT BASE64(X'00FF'), BASE64(NULL)",
                 ["1\tU3BhcmsgU1FM", "2\tw6nwn5iA", "3\t", "4\t" + r"\N", "AP8=\t" + r"\N"])
    check_cli_success(binary, settings, sql, expected)


def table_description(binary, root, settings):
    sql, expected = ("DESCRIBE TABLE slice_source; SHOW COLUMNS IN slice_source; DESC slice_source",
                 ["user_id\tbigint\t" + r"\N", "amount\tbigint\t" + r"\N", "user_id", "amount",
                  "user_id\tbigint\t" + r"\N", "amount\tbigint\t" + r"\N"])
    check_cli_success(binary, settings, sql, expected)


def qualified_column_description(binary, root, settings):
    sql, expected = ("DESCRIBE TABLE showdb.slice_source `AMOUNT`; DESC slice_source user_id",
                 ["col_name\tamount", "data_type\tbigint", "comment\tNULL",
                  "col_name\tuser_id", "data_type\tbigint", "comment\tNULL"])
    check_cli_success(binary, settings, sql, expected)


def extended_column_description(binary, root, settings):
    sql, expected = ("DESCRIBE TABLE EXTENDED slice_source amount; DESC FORMATTED slice_source amount",
                 ["col_name\tamount", "data_type\tbigint", "comment\tNULL"] * 2)
    check_cli_success(binary, settings, sql, expected)


def qualified_show_columns(binary, root, settings):
    sql, expected = ("SHOW COLUMNS IN slice_source FROM showdb; SHOW COLUMNS FROM slice_source IN showdb; "
                 "SHOW COLUMNS IN showdb.slice_source FROM SHOWDB", ["user_id", "amount"] * 3)
    check_cli_success(binary, settings, sql, expected)


def query_description(binary, root, settings):
    first = "SELECT user_id AS k FROM slice_source WHERE user_id = 1"
    sql, expected = (f"DESCRIBE QUERY {first}; DESC (SELECT CAST(1 AS INT) AS n); SELECT 9",
                 ["k\tbigint\t" + r"\N", "n\tint\t" + r"\N", "9"])
    check_cli_success(binary, settings, sql, expected)


def from_first_projection(binary, root, settings):
    sql, expected = ("FROM slice_source SELECT user_id k WHERE user_id = 2 ORDER BY k LIMIT 1; "
                 "DESCRIBE FROM slice_source s SELECT s.amount; "
                 "FROM (SELECT 7 AS k) t",
                 ["2", "amount\tbigint\t" + r"\N", "7"])
    check_cli_success(binary, settings, sql, expected)


def from_first_multi_select(binary, root, settings):
    sql, expected = ("SELECT k FROM (FROM (VALUES (1), (2)) t(k) "
                 "SELECT k WHERE k = 2 SELECT k WHERE k = 1) q ORDER BY k",
                 ["1", "2"])
    check_cli_success(binary, settings, sql, expected)


def from_first_join(binary, root, settings):
    sql, expected = ("FROM (SELECT 1 AS k) a JOIN (SELECT 1 AS k) b USING (k) SELECT k", ["1"])
    check_cli_success(binary, settings, sql, expected)


def folded_limit_offset(binary, root, settings):
    sql, expected = ("SELECT user_id, amount FROM slice_source ORDER BY user_id NULLS LAST, amount NULLS LAST "
                 "LIMIT 2 + 1 OFFSET (2 * 1); SELECT 9 LIMIT CAST(1 AS INT); "
                 "SELECT user_id FROM slice_source LIMIT 1 - 1",
                 ["1\t6", "2\t10", "2\t" + r"\N", "9"])
    check_cli_success(binary, settings, sql, expected)


def table_statement(binary, root, settings):
    sql, expected = ("TABLE `slice_source` ORDER BY user_id, amount LIMIT 1; "
                 "WITH t AS (SELECT 2 AS k) TABLE t UNION ALL SELECT 1 ORDER BY k; "
                 "DESC QUERY TABLE slice_source",
                 [r"\N" + "\t7", "1", "2", "user_id\tbigint\t" + r"\N", "amount\tbigint\t" + r"\N"])
    check_cli_success(binary, settings, sql, expected)


def order_all(binary, root, settings):
    sql, expected = ("SELECT user_id, amount FROM slice_source ORDER BY aLl NULLS LAST LIMIT 3; "
                 "SELECT user_id, amount FROM slice_source ORDER BY ALL DESC NULLS FIRST LIMIT 2; "
                 "SELECT amount, user_id AS `ALL` FROM slice_source ORDER BY all LIMIT 1",
                 ["0\t50", "1\t4", "1\t6", r"\N" + "\t7", "4\t12", "7\t" + r"\N"])
    check_cli_success(binary, settings, sql, expected)


def set_order_all(binary, root, settings):
    sql, expected = ("SELECT 3 AS x, 4 AS y UNION ALL SELECT 1, 2 ORDER BY ALL",
                 ["1\t2", "3\t4"])
    check_cli_success(binary, settings, sql, expected)


def string_lengths(binary, root, settings):
    sql, expected = ("SELECT LENGTH('é😀 '), LEN(''), CHAR_LENGTH('é'), CHARACTER_LENGTH('😀'), "
                 "OCTET_LENGTH('é😀 '), BIT_LENGTH('é😀 '), LENGTH(NULL); "
                 "DESC QUERY SELECT LENGTH('a') AS n; "
                 "SELECT COUNT(*) FROM slice_source WHERE LENGTH(CASE WHEN user_id = 1 "
                 "THEN 'é' ELSE '' END) = 1",
                 ["3\t0\t1\t1\t7\t56\t" + r"\N", "n\tint\t" + r"\N", "2"])
    check_cli_success(binary, settings, sql, expected)


def instr_and_replace(binary, root, settings):
    sql, expected = ("SELECT INSTR('é😀A', 'A'), INSTR('abc', 'z'), INSTR('abc', ''), INSTR(NULL, 'a'); "
                 "SELECT REPLACE('é😀é', 'é', 'X'), REPLACE('ababa', 'a'), REPLACE('abc', '', 'X'), "
                 "REPLACE('abc', 'a', NULL); DESC QUERY SELECT INSTR('ab', 'b') AS n, "
                 "REPLACE('ab', 'b') AS s",
                 ["3\t0\t1\t" + r"\N", "X😀X\tbb\tabc\t" + r"\N",
                  "n\tint\t" + r"\N", "s\tstring\t" + r"\N"])
    check_cli_success(binary, settings, sql, expected)


def hex_binary(binary, root, settings):
    sql, expected = ("SET spark.sql.binaryOutputStyle=hex; SELECT X'4142', X'00FF', X'abc' = X'0ABC', X'61' <> X'6100', "
                 "LENGTH(X'00FF'), OCTET_LENGTH(X'abc'), BIT_LENGTH(X''), OCTET_LENGTH(CAST(NULL AS BINARY)); "
                 "DESC QUERY SELECT X'00FF' AS bytes; "
                 "SELECT CAST('é😀' AS BINARY), CAST(r'\\x41' AS BINARY), 'abc' :: binary, "
                 "CAST(X'0123' AS BINARY), CAST(NULL AS BINARY)",
                 ["spark.sql.binaryOutputStyle\tHEX", "4142\t00FF\ttrue\ttrue\t2\t2\t0\t" + r"\N",
                  "bytes\tbinary\t" + r"\N",
                  "C3A9F09F9880\t5C783431\t616263\t0123\t" + r"\N"])
    check_cli_success(binary, settings, sql, expected)


def cast_strings_to_binary(binary, root, settings):
    sql, expected = ("SET spark.sql.binaryOutputStyle=HEX; "
                 "SELECT k, CAST(s AS BINARY), OCTET_LENGTH(s::BINARY) "
                 "FROM VALUES (1, 'é😀'), (2, r'\\x41'), (3, ''), (4, NULL) AS t(k, s) ORDER BY k",
                 ["spark.sql.binaryOutputStyle\tHEX", "1\tC3A9F09F9880\t6", "2\t5C783431\t4",
                  "3\t\t0", "4\t" + r"\N" + "\t" + r"\N"])
    check_cli_success(binary, settings, sql, expected)


def binary_output_modes(binary, root, settings):
    sql, expected = ("SET spark.sql.binaryOutputStyle=BASIC; SELECT X'4180FF', X''; "
                 "SET spark.sql.binaryOutputStyle=BASE64; SELECT X'00FF', X'ABCDEF'; "
                 "SET spark.sql.binaryOutputStyle=HEX_DISCRETE; SELECT X'00FF', X''; "
                 "SET spark.sql.binaryOutputStyle=UTF-8; SELECT X'C3A900FF'; "
                 "RESET spark.sql.binaryOutputStyle; SELECT X'41E282', X'09'; SET spark.sql.binaryOutputStyle",
                 ["spark.sql.binaryOutputStyle\tBASIC", "[65, -128, -1]\t[]",
                  "spark.sql.binaryOutputStyle\tBASE64", "AP8\tq83v",
                  "spark.sql.binaryOutputStyle\tHEX_DISCRETE", "[00 FF]\t[]",
                  "spark.sql.binaryOutputStyle\tUTF-8", "é" + r"\0" + "�",
                  "A�\t" + r"\t", "spark.sql.binaryOutputStyle\t<undefined>"])
    check_cli_success(binary, settings, sql, expected)


def concat(binary, root, settings):
    sql, expected = ("SELECT CONCAT() AS empty, CONCAT('a', 'é', 12, true), CONCAT('x', NULL, 'y'), "
                 "'a' || 'b' || (2 * 3), 'x' || NULL; "
                 "SET spark.sql.binaryOutputStyle=HEX; SELECT CONCAT(X'00', X'ff', X'01'), X'01' || X'02', "
                 "CONCAT(X'01', CAST(NULL AS BINARY)); "
                 "SELECT COUNT(*) FROM slice_source WHERE CONCAT('id=', user_id) = 'id=2'",
                 ["\taé12true\t" + r"\N" + "\tab6\t" + r"\N",
                  "spark.sql.binaryOutputStyle\tHEX", "00FF01\t0102\t" + r"\N", "2"])
    check_cli_success(binary, settings, sql, expected)


def concat_ws(binary, root, settings):
    sql, expected = ("SELECT CONCAT_WS('-', 'é', NULL, '', 12, TRUE), CONCAT_WS(NULL, 'x'), "
                 "CONCAT_WS(':'), CONCAT_WS(':', NULL, NULL), CONCAT_WS(2, 'a', 'b'); "
                 "SELECT COUNT(*) FROM slice_source WHERE CONCAT_WS('-', 'id', user_id) = 'id-2'",
                 ["é--12-true\t" + r"\N" + "\t\t\ta2b", "2"])
    check_cli_success(binary, settings, sql, expected)


def trim(binary, root, settings):
    sql, expected = ("SELECT TRIM('  x  '), TRIM(' x '), TRIM(BOTH FROM ' a '), "
                 "TRIM(LEADING 'xyz' FROM 'zzzytestxyz'), TRIM(TRAILING 'xyz' FROM 'xyztestxxzx'), "
                 "TRIM('花' FROM '花花世界花'), TRIM('x', 'xxax'), BTRIM('xxax', 'x'), "
                 "LTRIM('x', 'xxax'), RTRIM('x', 'xxax'), TRIM(NULL FROM 'abc'); "
                 "SELECT COUNT(*) FROM slice_source WHERE TRIM(LEADING '0' FROM CONCAT('00', user_id)) = '2'",
                 ["x\t x \ta\ttestxyz\txyztest\t世界\ta\ta\tax\txxa\t" + r"\N", "2"])
    check_cli_success(binary, settings, sql, expected)


def like_operator(binary, root, settings):
    sql, expected = ("SELECT 'abc' LIKE 'a%c', 'ABC' NOT LIKE 'a%', 'é😀' LIKE '__', "
                 r"'a_b' LIKE r'a\_b', 'a%b' LIKE 'a!%b' ESCAPE '!', "
                 "NULL NOT LIKE 'a%', ('abc' LIKE NULL) IS NULL; "
                 "SELECT COUNT(*) FROM slice_source WHERE CONCAT('id=', user_id) LIKE 'id=_' "
                 "AND CONCAT('id=', user_id) NOT LIKE 'id=3'",
                 ["true\ttrue\ttrue\ttrue\ttrue\t" + r"\N" + "\ttrue", "7"])
    check_cli_success(binary, settings, sql, expected)


def like_function(binary, root, settings):
    sql, expected = ("SELECT LIKE('a%b', 'a!%b', '!'), LIKE('é😀', '__'), LIKE('abc', 'd%'), "
                 "LIKE(NULL, 'a%'), NOT LIKE('abc', 'z%'); "
                 "SELECT COUNT(*) FROM slice_source WHERE LIKE(CONCAT('id=', user_id), 'id=2')",
                 ["true\ttrue\tfalse\t" + r"\N" + "\ttrue", "2"])
    check_cli_success(binary, settings, sql, expected)


def unicode_like_escape(binary, root, settings):
    sql, expected = ("SELECT 'a%b' LIKE 'a字%b' ESCAPE '字', LIKE('a_b', 'aé_b', 'é'), "
                 "'a字b' NOT LIKE 'a字字b' ESCAPE '字', "
                 r"r'a\b' LIKE r'a\b' ESCAPE '字', 'x' LIKE NULL ESCAPE '字'",
                 ["true\ttrue\tfalse\ttrue\t" + r"\N"])
    check_cli_success(binary, settings, sql, expected)


def substring(binary, root, settings):
    sql, expected = ("SELECT SUBSTRING('abc', 0, 2), SUBSTR('abc' FROM -5 FOR 3), "
                 "SUBSTRING('abc', 2, -1), SUBSTR('café😀' FROM -2), SUBSTR('abc', NULL, 2), "
                 "LEFT('é😀z', '2'), RIGHT('é😀z', 2), LEFT('abc', -2), RIGHT('abc', -2), "
                 "RIGHT('abc', NULL); "
                 "SELECT COUNT(*) FROM slice_source WHERE SUBSTR(CONCAT('xx', user_id), 3, 1) = '2'; "
                 "SELECT COUNT(*) FROM slice_source WHERE SUBSTR('012345', CAST(user_id AS INT), 1) = '1'",
                 ["ab\ta\t\té😀\t" + r"\N" + "\té😀\t😀z\t\t\t" + r"\N", "2", "2"])
    check_cli_success(binary, settings, sql, expected)


def position(binary, root, settings):
    sql, expected = ("SELECT POSITION('bar' IN 'foobarbar'), POSITION('bar', 'foobarbar', 5), "
                 "LOCATE('😀', 'é😀x😀', '3'), LOCATE('', 'abc', 99), LOCATE('z', 'abc', 99), "
                 "LOCATE(NULL, NULL, NULL), LOCATE(NULL, 'abc', 0), LOCATE('a', 'abc', 0); "
                 "SELECT COUNT(*) FROM slice_source WHERE LOCATE('a', 'aba', CAST(user_id AS INT)) = 3",
                 ["4\t7\t4\t1\t0\t0\t" + r"\N" + "\t0", "4"])
    check_cli_success(binary, settings, sql, expected)


def padding(binary, root, settings):
    sql, expected = ("SELECT LPAD('é', 4, '😀x'), RPAD('é', 4, '😀x'), LPAD('a', 3), RPAD('a', 3), "
                 "LPAD('abc', 5, ''), RPAD('abc', 2, ''), LPAD('abc', -1, ''), LPAD('abc', 2, NULL), "
                 "REPEAT('é😀', 2), REPEAT('x', -1), SPACE('2'), SPACE(NULL); "
                 "SELECT COUNT(*) FROM slice_source WHERE user_id = 2 AND "
                 "LPAD('x', 3, CASE WHEN amount IS NULL THEN '' ELSE '#' END) = 'x'",
                 ["😀x😀é\té😀x😀\t  a\ta  \tabc\tab\t\t" + r"\N" + "\té😀é😀\t\t  \t" + r"\N", "1"])
    check_cli_success(binary, settings, sql, expected)


def ascii_chr(binary, root, settings):
    sql, expected = ("SELECT ASCII(''), ASCII('é😀'), ASCII('😀é'), ASCII(NULL), "
                 "CHR('233'), CHAR(321), CHR(256), CHR(-1), CHR(NULL), CHR(9223372036854775807L); "
                 "SELECT COUNT(*) FROM slice_source WHERE CHR(user_id) = CHR(2); "
                 "SELECT COUNT(*) FROM slice_source WHERE CHR(amount) = ''",
                 ["0\t233\t128512\t" + r"\N" + "\té\tA\t" + r"\0" + "\t\t" + r"\N" + "\tÿ", "2", "1"])
    check_cli_success(binary, settings, sql, expected)


def starts_ends_contains(binary, root, settings):
    sql, expected = ("SELECT STARTSWITH('é😀a', 'é😀'), STARTSWITH('é😀a', '😀a'), "
                 "ENDSWITH('é😀a', '😀a'), ENDSWITH('a', 'longer'), CONTAINS('é😀a', '😀'), "
                 "CONTAINS(12, '1'), CONTAINS('Ab', 'a'), STARTSWITH('', ''), ENDSWITH('x', ''), "
                 "CONTAINS(NULL, 'x'), ENDSWITH('x', NULL); "
                 "SELECT COUNT(*) FROM slice_source WHERE STARTSWITH(CONCAT('id/', user_id), 'id/') "
                 "AND ENDSWITH(CONCAT('id/', user_id), '2')",
                 ["true\tfalse\ttrue\tfalse\ttrue\ttrue\tfalse\ttrue\ttrue\t" + r"\N" + "\t" + r"\N", "2"])
    check_cli_success(binary, settings, sql, expected)


def quantified_ilike(binary, root, settings):
    sql, expected = ("SELECT 'AbC' ILIKE ANY ('z%', 'a%'), 'AbC' ILIKE ALL ('a%', '%C'), "
                 "'AbC' NOT ILIKE SOME ('A%', 'z%'), 'AbC' ILIKE ANY ('z%', NULL), "
                 "'AbC' ILIKE ALL ('A%', NULL), 'AbC' NOT ILIKE ALL ('a%', 'z%')",
                 ["true\ttrue\ttrue\t" + r'\N' + "\t" + r'\N' + "\tfalse"])
    check_cli_success(binary, settings, sql, expected)


def quantified_like(binary, root, settings):
    sql, expected = ("SELECT 'abc' LIKE ANY ('z%', 'a%'), 'abc' LIKE SOME ('a%'), "
                 "'abc' LIKE ALL ('a%', '%c'), 'abc' NOT LIKE ANY ('a%', 'z%'), "
                 "'abc' NOT LIKE ALL ('a%', 'z%'), NOT ('abc' LIKE ANY ('a%', 'z%')), "
                 "'abc' LIKE ANY ('z%', NULL), 'abc' LIKE ALL ('a%', NULL), "
                 "'abc' LIKE ALL ('z%', NULL), NULL LIKE ANY ('a%', 'z%'); "
                 "SELECT COUNT(*) FROM slice_source WHERE CONCAT('id=', user_id) LIKE ANY ('id=2', CONCAT('id=', 4))",
                 ["true\ttrue\ttrue\ttrue\tfalse\tfalse\t" + r"\N" + "\t" + r"\N" + "\tfalse\t" + r"\N", "4"])
    check_cli_success(binary, settings, sql, expected)


def scalar_to_string(binary, root, settings):
    sql, expected = ("SELECT CAST(-128Y AS STRING), CAST(TRUE AS STRING), CAST(0.00000001 AS STRING), "
                 "LENGTH(12.340), INSTR(-123, 2), REPLACE('true/1', TRUE, 2); "
                 "SELECT COUNT(*) FROM slice_source WHERE LENGTH(amount) = 2",
                 ["-128\ttrue\t0.00000001\t6\t3\t2/1", "4"])
    check_cli_success(binary, settings, sql, expected)


def decimal_to_string(binary, root, settings):
    sql, expected = ("SELECT CAST(-0.10 AS STRING), CAST(0.00 AS STRING), "
                 "CAST(CAST(NULL AS DECIMAL(4, 2)) AS STRING), "
                 "CAST(CAST(0.25 AS DECIMAL(5, 2)) AS STRING), OCTET_LENGTH(-0.005)",
                 ["-0.10\t0.00\t" + r"\N" + "\t0.25\t6"])
    check_cli_success(binary, settings, sql, expected)


def duplicate_result_labels(binary, root, settings):
    sql, expected = ("SELECT * FROM (SELECT 1 AS x, 2 AS x) t; "
                 "WITH t(a, b) AS (SELECT 1 AS x, 2 AS x) SELECT b, a FROM t; "
                 "SELECT 1 AS x, 2 AS x UNION ALL SELECT 3, 4 ORDER BY 2; "
                 "DESC QUERY SELECT 1 AS x, 2 AS x UNION ALL SELECT 3, 4",
                 ["1\t2", "2\t1", "1\t2", "3\t4", "x\tint\t" + r"\N", "x\tint\t" + r"\N"])
    check_cli_success(binary, settings, sql, expected)


def statement_delimiters(binary, root, settings):
    sql, expected = ("SELECT 'a;b'; /* ; */ SELECT 8; -- comment ;", ["a;b", "8"])
    check_cli_success(binary, settings, sql, expected)


def explain_keeps_session(binary, root, settings):
    first = "SELECT user_id AS k FROM slice_source WHERE user_id = 1"
    explained = subprocess.run(
        [str(binary), 'frontend', 'spark-sql', '-e', f"EXPLAIN {first}; SELECT 9"],
        env=settings, capture_output=True, text=True, timeout=30)
    assert explained.returncode == 0 and explained.stdout.startswith("planning_path native\n"), (
        explained.stdout, explained.stderr)
    assert explained.stdout.splitlines()[-1] == "9", explained.stdout


def private_explain(binary, root, settings):
    sql, expected, error = ("EXPLAIN SELECT * FROM private_source", [], "source is not authorized")
    check_cli_failure(binary, settings, sql, expected, error)


def private_query_description(binary, root, settings):
    sql, expected, error = ("DESC QUERY SELECT * FROM private_source", [], "source is not authorized")
    check_cli_failure(binary, settings, sql, expected, error)


def private_table(binary, root, settings):
    sql, expected, error = ("TABLE private_source", [], "source is not authorized")
    check_cli_failure(binary, settings, sql, expected, error)


def private_from(binary, root, settings):
    sql, expected, error = ("FROM private_source SELECT *", [], "source is not authorized")
    check_cli_failure(binary, settings, sql, expected, error)


def negative_limit(binary, root, settings):
    sql, expected, error = ("SELECT 9 LIMIT -1", [], "42K0E: [INVALID_LIMIT_LIKE_EXPRESSION.IS_NEGATIVE]")
    check_cli_failure(binary, settings, sql, expected, error)


def null_limit(binary, root, settings):
    sql, expected, error = ("SELECT 9 LIMIT CAST(NULL AS INT)", [], "42K0E: [INVALID_LIMIT_LIKE_EXPRESSION.IS_NULL]")
    check_cli_failure(binary, settings, sql, expected, error)


def nonconstant_limit(binary, root, settings):
    sql, expected, error = ("SELECT user_id FROM slice_source LIMIT user_id > 3", [],
                 "42K0E: [INVALID_LIMIT_LIKE_EXPRESSION.IS_UNFOLDABLE]")
    check_cli_failure(binary, settings, sql, expected, error)


def boolean_limit(binary, root, settings):
    sql, expected, error = ("SELECT 9 LIMIT true", [], "42K0E: [INVALID_LIMIT_LIKE_EXPRESSION.DATA_TYPE]")
    check_cli_failure(binary, settings, sql, expected, error)


def string_limit(binary, root, settings):
    sql, expected, error = ("SELECT 9 LIMIT 'a'", [], "42K0E: [INVALID_LIMIT_LIKE_EXPRESSION.DATA_TYPE]")
    check_cli_failure(binary, settings, sql, expected, error)


def predicate_limit(binary, root, settings):
    sql, expected, error = ("SELECT 9 LIMIT 2 > 1", [], "42K0E: [INVALID_LIMIT_LIKE_EXPRESSION.DATA_TYPE]")
    check_cli_failure(binary, settings, sql, expected, error)


def long_limit(binary, root, settings):
    sql, expected, error = ("SELECT 9 LIMIT 1L", [], "42K0E: [INVALID_LIMIT_LIKE_EXPRESSION.DATA_TYPE]")
    check_cli_failure(binary, settings, sql, expected, error)


def overflowing_limit(binary, root, settings):
    sql, expected, error = ("SELECT 9 LIMIT 2147483647 + 1", [], "invalid LIMIT")
    check_cli_failure(binary, settings, sql, expected, error)


def negative_offset(binary, root, settings):
    sql, expected, error = ("SELECT 9 OFFSET 1 - 2", [], "42K0E: [INVALID_LIMIT_LIKE_EXPRESSION.IS_NEGATIVE]")
    check_cli_failure(binary, settings, sql, expected, error)


def null_offset(binary, root, settings):
    sql, expected, error = ("SELECT 9 OFFSET CAST(NULL AS INT)", [], "42K0E: [INVALID_LIMIT_LIKE_EXPRESSION.IS_NULL]")
    check_cli_failure(binary, settings, sql, expected, error)


def nonconstant_offset(binary, root, settings):
    sql, expected, error = ("SELECT user_id FROM slice_source OFFSET user_id", [], "invalid OFFSET")
    check_cli_failure(binary, settings, sql, expected, error)


def table_alias(binary, root, settings):
    sql, expected, error = ("TABLE slice_source AS s", [], "unsupported syntax after statement")
    check_cli_failure(binary, settings, sql, expected, error)


def ambiguous_unqualified_label(binary, root, settings):
    sql, expected, error = ("SELECT x FROM (SELECT 1 AS x, 2 AS x) t", [], "ambiguous column: x")
    check_cli_failure(binary, settings, sql, expected, error)


def ambiguous_qualified_label(binary, root, settings):
    sql, expected, error = ("SELECT t.x FROM (SELECT 1 AS x, 2 AS x) t", [], "ambiguous column: x")
    check_cli_failure(binary, settings, sql, expected, error)


def hidden_internal_label(binary, root, settings):
    sql, expected, error = ("SELECT __spark_output_1 FROM (SELECT 1 AS x, 2 AS x) t", [], "unknown column")
    check_cli_failure(binary, settings, sql, expected, error)


def ambiguous_set_sort_name(binary, root, settings):
    sql, expected, error = ("SELECT 1 AS x, 2 AS x UNION ALL SELECT 3, 4 ORDER BY x", [], "ambiguous ORDER BY name: x")
    check_cli_failure(binary, settings, sql, expected, error)


def unsupported_explain_extended(binary, root, settings):
    sql, expected, error = ("EXPLAIN EXTENDED SELECT 1", [], "unsupported EXPLAIN mode")
    check_cli_failure(binary, settings, sql, expected, error)


def unsupported_explain_logical(binary, root, settings):
    sql, expected, error = ("EXPLAIN LOGICAL SELECT 1", [], "42601: [INVALID_STATEMENT_OR_CLAUSE] The statement or clause: EXPLAIN LOGICAL is not valid.")
    check_cli_failure(binary, settings, sql, expected, error)


def unsupported_set_role(binary, root, settings):
    sql, expected, error = ("SET ROLE other; SELECT 1", [], "42601: [INVALID_STATEMENT_OR_CLAUSE] The statement or clause: SET ROLE is not valid.")
    check_cli_failure(binary, settings, sql, expected, error)


def unsupported_start_transaction(binary, root, settings):
    sql, expected, error = ("start /* comment */ transaction", [],
                 "42601: [INVALID_STATEMENT_OR_CLAUSE] The statement or clause: START TRANSACTION is not valid.")
    check_cli_failure(binary, settings, sql, expected, error)


def unsupported_commit(binary, root, settings):
    sql, expected, error = ("SELECT 7; COMMIT; SELECT 8", ["7"],
                 "42601: [INVALID_STATEMENT_OR_CLAUSE] The statement or clause: COMMIT is not valid.")
    check_cli_failure(binary, settings, sql, expected, error)


def unsupported_rollback(binary, root, settings):
    sql, expected, error = ("ROLLBACK", [],
                 "42601: [INVALID_STATEMENT_OR_CLAUSE] The statement or clause: ROLLBACK is not valid.")
    check_cli_failure(binary, settings, sql, expected, error)


def private_table_description(binary, root, settings):
    sql, expected, error = ("DESCRIBE TABLE private_source", [], "source is not authorized")
    check_cli_failure(binary, settings, sql, expected, error)


def private_column_description(binary, root, settings):
    sql, expected, error = ("DESC private_source amount", [], "source is not authorized")
    check_cli_failure(binary, settings, sql, expected, error)


def missing_described_column(binary, root, settings):
    sql, expected, error = ("DESC slice_source missing", [], "DESCRIBE column not found")
    check_cli_failure(binary, settings, sql, expected, error)


def extended_table_without_column(binary, root, settings):
    sql, expected, error = ("DESC EXTENDED slice_source", [], "extended DESCRIBE requires a column")
    check_cli_failure(binary, settings, sql, expected, error)


def private_show_columns(binary, root, settings):
    sql, expected, error = ("SHOW COLUMNS FROM private_source", [], "source is not authorized")
    check_cli_failure(binary, settings, sql, expected, error)


def private_columns_namespace(binary, root, settings):
    sql, expected, error = ("SHOW COLUMNS IN slice_source FROM private_schema", [], "source is not authorized")
    check_cli_failure(binary, settings, sql, expected, error)


def conflicting_show_columns_namespace(binary, root, settings):
    sql, expected, error = ("SHOW COLUMNS IN showdb.slice_source FROM otherdb", [],
                 "42K05: [SHOW_COLUMNS_WITH_CONFLICT_NAMESPACE] SHOW COLUMNS with conflicting namespaces: `otherdb` != `showdb`.")
    check_cli_failure(binary, settings, sql, expected, error)


def out_of_range_order_by(binary, root, settings):
    sql, expected, error = ("SELECT 7 ORDER BY 2", [], "42805: [ORDER_BY_POS_OUT_OF_RANGE]")
    check_cli_failure(binary, settings, sql, expected, error)


def length_arity(binary, root, settings):
    sql, expected, error = ("SELECT LENGTH('x', 'y')", [], "too many arguments")
    check_cli_failure(binary, settings, sql, expected, error)


def invalid_hex_literal(binary, root, settings):
    sql, expected, error = ("SELECT X'XuZ'", [], "invalid binary hex literal")
    check_cli_failure(binary, settings, sql, expected, error)


def boolean_to_binary(binary, root, settings):
    sql, expected, error = ("SELECT CAST(TRUE AS BINARY)", [], "CAST conversion is not supported")
    check_cli_failure(binary, settings, sql, expected, error)


def integer_to_binary(binary, root, settings):
    sql, expected, error = ("SELECT CAST(1 AS BINARY)", [], "CAST conversion is not supported")
    check_cli_failure(binary, settings, sql, expected, error)


def byte_to_binary(binary, root, settings):
    sql, expected, error = ("SELECT (123 :: byte) :: binary", [], "CAST conversion is not supported")
    check_cli_failure(binary, settings, sql, expected, error)


def concat_ws_arity(binary, root, settings):
    sql, expected, error = ("SELECT CONCAT_WS()", [], "CONCAT_WS requires a separator")
    check_cli_failure(binary, settings, sql, expected, error)


def btrim_arity(binary, root, settings):
    sql, expected, error = ("SELECT BTRIM('x', 'y', 'z')", [], "expected closing trim parenthesis")
    check_cli_failure(binary, settings, sql, expected, error)


def long_like_escape(binary, root, settings):
    sql, expected, error = ("SELECT 'abc' LIKE 'a%' ESCAPE '!!'", [], "LIKE ESCAPE requires one character")
    check_cli_failure(binary, settings, sql, expected, error)


def empty_like_any(binary, root, settings):
    sql, expected, error = ("SELECT 'abc' LIKE ANY ()", [], "[_LEGACY_ERROR_TEMP_0064] Expected something between '(' and ')'.")
    check_cli_failure(binary, settings, sql, expected, error)


def empty_like_escape(binary, root, settings):
    sql, expected, error = ("SELECT LIKE('abc', 'a%', '')", [], "LIKE ESCAPE requires one character")
    check_cli_failure(binary, settings, sql, expected, error)


def emoji_like_escape(binary, root, settings):
    sql, expected, error = ("SELECT LIKE('abc', 'a%', '😀')", [], "LIKE ESCAPE requires one character")
    check_cli_failure(binary, settings, sql, expected, error)


def variable_unicode_like_pattern(binary, root, settings):
    sql, expected, error = ("SELECT LIKE('abc', CONCAT('a', '%'), '字')", [], "non-ASCII LIKE ESCAPE requires a literal pattern")
    check_cli_failure(binary, settings, sql, expected, error)


def invalid_unicode_like_pattern(binary, root, settings):
    sql, expected, error = ("SELECT 'abc' LIKE 'a字b' ESCAPE '字'", [], "invalid LIKE pattern escape")
    check_cli_failure(binary, settings, sql, expected, error)


def null_like_escape(binary, root, settings):
    sql, expected, error = ("SELECT LIKE('abc', 'a%', NULL)", [], "LIKE ESCAPE requires a string literal")
    check_cli_failure(binary, settings, sql, expected, error)


def like_arity(binary, root, settings):
    sql, expected, error = ("SELECT LIKE('abc')", [], "requires at least two arguments")
    check_cli_failure(binary, settings, sql, expected, error)


def invalid_left_count(binary, root, settings):
    sql, expected, error = ("SELECT LEFT('abc', '1.2')", [], "invalid string slicing count")
    check_cli_failure(binary, settings, sql, expected, error)


def invalid_locate_start(binary, root, settings):
    sql, expected, error = ("SELECT LOCATE('a', 'abc', '1.2')", [], "invalid LOCATE start position")
    check_cli_failure(binary, settings, sql, expected, error)


def invalid_padding_length(binary, root, settings):
    sql, expected, error = ("SELECT RPAD('hi', 'invalid_length')", [], "invalid string length")
    check_cli_failure(binary, settings, sql, expected, error)


def chr_overflow(binary, root, settings):
    sql, expected, error = ("SELECT CHR('9223372036854775808')", [], "invalid CHR value")
    check_cli_failure(binary, settings, sql, expected, error)


def unknown_binary_output_style(binary, root, settings):
    sql, expected, error = ("SET spark.sql.binaryOutputStyle=octal", [], "invalid Spark SQL binary output style")
    check_cli_failure(binary, settings, sql, expected, error)


def instr_arity(binary, root, settings):
    sql, expected, error = ("SELECT INSTR('x')", [], "requires at least two arguments")
    check_cli_failure(binary, settings, sql, expected, error)


def replace_arity(binary, root, settings):
    sql, expected, error = ("SELECT REPLACE('x', 'y', 'z', 'w')", [], "too many arguments")
    check_cli_failure(binary, settings, sql, expected, error)


def nonstandalone_order_all(binary, root, settings):
    sql, expected, error = ("SELECT 1 AS x, 2 AS y ORDER BY ALL, x", [], "ORDER BY requires a projected name")
    check_cli_failure(binary, settings, sql, expected, error)


def nonconstant_identifier(binary, root, settings):
    sql, expected, error = ("SELECT IDENTIFIER(a) FROM VALUES ('a') AS t(a)", [], "IDENTIFIER requires a constant STRING")
    check_cli_failure(binary, settings, sql, expected, error)


def unknown_function_identifier(binary, root, settings):
    sql, expected, error = ("SELECT IDENTIFIER('unknown_function')()", [], "unknown function in IDENTIFIER")
    check_cli_failure(binary, settings, sql, expected, error)


def identifier_function_arity(binary, root, settings):
    sql, expected, error = ("SELECT IDENTIFIER('length')('a','b')", [], "too many arguments")
    check_cli_failure(binary, settings, sql, expected, error)


def pi_arity(binary, root, settings):
    sql, expected, error = ("SELECT PI(1)", [], "PI and E take no arguments")
    check_cli_failure(binary, settings, sql, expected, error)


def ceil_null_scale(binary, root, settings):
    sql, expected, error = ("SELECT CEIL(2.5,NULL)", [], "NON_FOLDABLE_ARGUMENT")
    check_cli_failure(binary, settings, sql, expected, error)


def abs_boolean(binary, root, settings):
    sql, expected, error = ("SELECT ABS(true)", [], "ABS requires a numeric operand")
    check_cli_failure(binary, settings, sql, expected, error)


def private_identifier(binary, root, settings):
    sql, expected, error = ("SELECT * FROM IDENTIFIER('private_source')", [], "source is not authorized")
    check_cli_failure(binary, settings, sql, expected, error)


def identifier_sql_injection_text(binary, root, settings):
    sql, expected, error = ("SELECT * FROM IDENTIFIER('slice_source; SELECT 1')", [], "invalid source name in IDENTIFIER")
    check_cli_failure(binary, settings, sql, expected, error)


def unknown_set_sort_column(binary, root, settings):
    sql, expected, error = ("SELECT 1 AS a UNION ALL SELECT 2 AS b ORDER BY b + 1", [], "unknown column: b")
    check_cli_failure(binary, settings, sql, expected, error)


def ambiguous_order_all(binary, root, settings):
    sql, expected, error = ("SELECT x FROM VALUES (1,2,3) AS t(x,`all`,`AlL`) ORDER BY ALL", [], "ambiguous column")
    check_cli_failure(binary, settings, sql, expected, error)


def unresolved_order_qualifier(binary, root, settings):
    sql, expected, error = ("SELECT a FROM VALUES (1) AS t(a) ORDER BY missing.a", [], "unresolved ORDER BY column")
    check_cli_failure(binary, settings, sql, expected, error)


def distinct_hidden_sort(binary, root, settings):
    sql, expected, error = ("SELECT DISTINCT a FROM VALUES (1,2) AS t(a,b) ORDER BY t.b", [], "unresolved ORDER BY column")
    check_cli_failure(binary, settings, sql, expected, error)


def unprojected_order_all(binary, root, settings):
    sql, expected, error = ("SELECT DISTINCT x FROM (SELECT 1 AS x, 2 AS `all`) t ORDER BY ALL",
                 [], "ORDER BY ALL source column must be projected")
    check_cli_failure(binary, settings, sql, expected, error)


def invalid_order_ordinal_setting(binary, root, settings):
    order = "spark.sql.orderByOrdinal"
    sql, expected, error = (f"SET {order}=wrong", [], "requires true or false")
    check_cli_failure(binary, settings, sql, expected, error)


def stop_session_at_private_query(binary, root, settings):
    sql, expected, error = ("SELECT 7; SELECT * FROM private_source; SELECT 8", ["7"], "source is not authorized")
    check_cli_failure(binary, settings, sql, expected, error)


SESSION_ENTRY_CASES = {
    'spark_sql_cli_script': (
        execute_sql_file,
        stop_file_at_error,
        missing_sql_file,
        statement_delimiters,
    ),
    'spark_sql_catalog_metadata': (
        list_tables_with_shadowing,
        list_qualified_sources,
        list_global_temp,
        list_namespaces,
        switch_namespace,
        unknown_namespace,
        set_catalog,
        missing_catalog,
        show_catalogs,
        show_function_scopes,
        show_function_inventory,
        show_function_namespace,
        invalid_function_pattern,
        invalid_catalog_pattern,
        current_catalog,
        current_catalog_arity,
        missing_table_namespace,
        missing_table_pattern,
        unauthorized_show_tables,
        unregistered_show_tables_source,
        missing_namespace_listing,
        missing_namespace_pattern,
        unauthorized_show_databases,
        table_description,
        qualified_column_description,
        extended_column_description,
        qualified_show_columns,
        query_description,
        explain_keeps_session,
        unsupported_explain_extended,
        unsupported_explain_logical,
        missing_described_column,
        extended_table_without_column,
        conflicting_show_columns_namespace,
    ),
    'spark_sql_session_views': (
        column_comments,
        invalid_column_comment,
        rename_temporary_view,
        schema_scoped_views,
        missing_view_namespace,
        alter_temporary_view,
        alter_requires_as,
        temporary_view_lifecycle,
        view_metadata,
        rename_existing_target,
        rename_qualified_target,
        rename_missing_view,
        rename_referenced_view,
        create_view_if_not_exists,
        replace_view_if_not_exists,
        private_source_view,
        missing_view_column,
        alter_missing_view,
        alter_view_private_source,
        cyclic_view,
        duplicate_casefolded_view,
        duplicate_view_with_private_source,
        duplicate_view_with_missing_column,
        replace_dependent_view,
        drop_referenced_view,
        view_session_isolation,
        drop_missing_view,
    ),
    'spark_sql_session': (
        dynamic_identifiers,
        variable_substitution,
        quoted_identifiers,
        cte_shadowing,
        list_reset_config,
        rtrim_session_policy,
        rtrim_like,
        rtrim_ordering,
        rtrim_grouping,
        rtrim_distinct_count,
        rtrim_having,
        rtrim_join,
        binary_comparison_domain,
        rtrim_comparison_domain,
        rtrim_window_ranking,
        rtrim_window_order_tuple,
        rtrim_window_partition_filter,
        arithmetic_policy,
        explain_arithmetic_policy,
        explain_window_argument,
        cyclic_substitution,
        unauthorized_substitution,
        trailing_substitution,
        set_operation_precedence,
        order_by_ordinal_config,
        base64_chunk_config,
        unsupported_set_role,
        unsupported_start_transaction,
        unsupported_commit,
        unsupported_rollback,
        nonconstant_identifier,
        unknown_function_identifier,
        identifier_function_arity,
        identifier_sql_injection_text,
        invalid_order_ordinal_setting,
    ),
    'spark_sql_numeric_functions': (
        abs_overflow,
        sign_functions,
        roots,
        logarithms,
        powers,
        rounding,
        extreme_rounding,
        pi_arity,
        ceil_null_scale,
        abs_boolean,
    ),
    'spark_sql_ordering': (
        ordinal_ordering,
        set_result_ordering,
        hidden_sort_columns,
        zero_sort_ordinal,
        negative_sort_ordinal,
        excessive_sort_ordinal,
        folded_limit_offset,
        order_all,
        set_order_all,
        negative_limit,
        null_limit,
        nonconstant_limit,
        boolean_limit,
        string_limit,
        predicate_limit,
        long_limit,
        overflowing_limit,
        negative_offset,
        null_offset,
        nonconstant_offset,
        ambiguous_set_sort_name,
        out_of_range_order_by,
        nonstandalone_order_all,
        unknown_set_sort_column,
        ambiguous_order_all,
        unresolved_order_qualifier,
        distinct_hidden_sort,
        unprojected_order_all,
    ),
    'spark_sql_literals': (
        void_literal,
        void_distributed_column,
        booleans,
        tinyint_bounds,
        smallint_bounds,
        bigint_suffix,
        integer_bounds,
        bigint_bounds,
        decimal_promotion,
        adjacent_strings,
        octal_escapes,
        unicode_escapes,
        floating_suffix,
        decimal_exponent,
        comment_delimited,
    ),
    'spark_sql_authorization': (
        role_denied_show_columns,
        role_denied_explain,
        role_denied_describe,
        private_explain,
        private_query_description,
        private_table,
        private_from,
        private_table_description,
        private_column_description,
        private_show_columns,
        private_columns_namespace,
        private_identifier,
        stop_session_at_private_query,
    ),
    'spark_sql_binary_functions': (
        base64_values,
        hex_binary,
        cast_strings_to_binary,
        binary_output_modes,
        invalid_hex_literal,
        boolean_to_binary,
        integer_to_binary,
        byte_to_binary,
        unknown_binary_output_style,
    ),
    'spark_sql_read_syntax': (
        from_first_projection,
        from_first_multi_select,
        from_first_join,
        table_statement,
        table_alias,
    ),
    'spark_sql_string_functions': (
        string_lengths,
        instr_and_replace,
        concat,
        concat_ws,
        trim,
        like_operator,
        like_function,
        unicode_like_escape,
        substring,
        position,
        padding,
        ascii_chr,
        starts_ends_contains,
        quantified_ilike,
        quantified_like,
        scalar_to_string,
        decimal_to_string,
        length_arity,
        concat_ws_arity,
        btrim_arity,
        long_like_escape,
        empty_like_any,
        empty_like_escape,
        emoji_like_escape,
        variable_unicode_like_pattern,
        invalid_unicode_like_pattern,
        null_like_escape,
        like_arity,
        invalid_left_count,
        invalid_locate_start,
        invalid_padding_length,
        chr_overflow,
        instr_arity,
        replace_arity,
    ),
    'spark_sql_projection_checks': (
        duplicate_result_labels,
        ambiguous_unqualified_label,
        ambiguous_qualified_label,
        hidden_internal_label,
    ),
}
