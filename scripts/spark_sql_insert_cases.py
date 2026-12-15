"""Spark SQL INSERT fixtures and independently executable write contracts."""

import subprocess

from spark_sql_cluster_fixture import start


def prepare_insert(binary, root, children, *, metadata, shared_cases=()):
    warehouse = root / 'warehouse'
    warehouse.mkdir()
    catalog = start(metadata, root, children, 'metadata', '127.0.0.1:0', warehouse)
    schema = root / 'insert-schema.txt'
    table_schemas = {
        'orders': '2 11 "user_id" 0 0 0 1 29 "amount" 0 0 0 1\n',
        'required_orders': '2 11 "user_id" 0 0 0 0 29 "amount" 0 0 0 1\n',
        'event_times': '2 11 "user_id" 5 0 0 0 29 "event_time" 13 0 0 1\n',
        'money': '2 11 "source_amount" 0 0 0 0 29 "rounded" 1 4 2 1\n',
    }
    # Physical names are distinct; SQL uses the original names in a case namespace.
    original_schemas = dict(table_schemas)
    if shared_cases:
        table_schemas = {}
    for case in shared_cases:
        for table, columns in original_schemas.items():
            table_schemas[f'shared_{case}__{table}'] = columns
    for table, columns in table_schemas.items():
        schema.write_text(columns)
        subprocess.run([str(binary), 'metadata-create', catalog, 'local.default.' + table,
                        f'create-{table}', str(schema)], check=True, capture_output=True, text=True, timeout=15)
    aliases = {} if shared_cases else {table: table for table in original_schemas}
    aliases.update({f'shared_{case}.{table}': f'shared_{case}__{table}'
                    for case in shared_cases for table in original_schemas})
    table_args = tuple(arg for alias, table in aliases.items() for arg in ('--master-internal-table', f'{alias}=local.default.{table}'))
    extra_sources = ('--master-metadata-endpoint', catalog, *table_args)
    return table_schemas, extra_sources


def insert_cli(binary, settings, table_schemas):
    settings['LEMO_SPARK_SQL_READ_SOURCES'] += '\n' + '\n'.join(table_schemas)
    settings['LEMO_SPARK_SQL_WRITE_TARGETS'] = '\n'.join(table_schemas)
    def run_sql(sql, overrides=None):
        return subprocess.run([str(binary), 'frontend', 'spark-sql', '-e', sql],
                              env=dict(settings, **(overrides or {})), capture_output=True, text=True, timeout=30)
    return run_sql


def column_mapping_and_assignment(run_sql):
    first = run_sql("INSERT INTO TABLE orders SELECT CAST(user_id AS INT), CAST(amount AS INT) "
                    "FROM slice_source WHERE user_id = 2")
    assert first.returncode == 0 and not first.stdout, (first.stdout, first.stderr)
    second = run_sql("INSERT INTO orders SELECT user_id, amount FROM slice_source WHERE user_id = 1")
    assert second.returncode == 0 and not second.stdout, (second.stdout, second.stderr)
    mapped = run_sql(
        "INSERT INTO orders (amount, USER_ID) SELECT amount, user_id FROM slice_source WHERE user_id = 0; "
        "INSERT INTO orders BY NAME SELECT amount, user_id AS USER_ID FROM slice_source WHERE user_id = 4")
    assert mapped.returncode == 0 and not mapped.stdout, (mapped.stdout, mapped.stderr)
    partial = run_sql(
        "INSERT INTO orders (USER_ID) SELECT CAST(user_id + 9 AS INT) FROM slice_source WHERE user_id = 0; "
        "INSERT INTO orders BY NAME SELECT amount + 40 AS amount FROM slice_source WHERE user_id = 0")
    assert partial.returncode == 0 and not partial.stdout, (partial.stdout, partial.stderr)
    key = "spark.sql.defaultColumn.useNullsForMissingDefaultValues"
    reset = run_sql(
        f"SET {key}=false; RESET {key}; "
        "INSERT INTO orders (user_id) SELECT user_id + 10 FROM slice_source WHERE user_id = 0")
    assert reset.returncode == 0 and reset.stdout.splitlines() == [f"{key}\tfalse"], (reset.stdout, reset.stderr)
    policy = "spark.sql.storeAssignmentPolicy"
    assignment = run_sql(
        f"SET {policy}; SET {policy}=STRICT; "
        "INSERT INTO orders (user_id) SELECT CAST(11 AS INT) FROM slice_source WHERE user_id = 0; "
        f"RESET {policy}; "
        "INSERT INTO orders (user_id) SELECT 12.25D FROM slice_source WHERE user_id = 0")
    assert assignment.returncode == 0 and assignment.stdout.splitlines() == [
        f"{policy}\tANSI", f"{policy}\tSTRICT"], (assignment.stdout, assignment.stderr)
    readback = run_sql("SELECT user_id, amount FROM orders WHERE amount < 100 OR amount IS NULL "
                       "ORDER BY user_id NULLS LAST, amount NULLS LAST")
    assert readback.returncode == 0 and readback.stdout.splitlines() == [
        "0\t50", "1\t4", "1\t6", "2\t10", "2\t" + r"\N", "4\t-1", "4\t12",
        "9\t" + r"\N", "10\t" + r"\N", "11\t" + r"\N", "12\t" + r"\N", r"\N" + "\t90"], (
            readback.stdout, readback.stderr)


def missing_default_disabled(run_sql):
    key = "spark.sql.defaultColumn.useNullsForMissingDefaultValues"
    disabled = run_sql(f"SET {key}=false; INSERT INTO orders BY NAME SELECT 91 AS amount")
    assert disabled.returncode != 0 and disabled.stdout.splitlines() == [f"{key}\tfalse"] and (
        "[INCOMPATIBLE_DATA_FOR_TABLE.CANNOT_FIND_DATA] INSERT into orders "
        "is missing data for target column: user_id" in disabled.stderr), (disabled.stdout, disabled.stderr)


def retired_assignment_policy(run_sql):
    key = "spark.sql.storeAssignmentPolicy"
    before = run_sql("SELECT COUNT(*) FROM orders")
    assert before.returncode == 0, (before.stdout, before.stderr)
    for value in ("LEGACY", "legacy"):
        failed = run_sql(f"SET {key}={value}; INSERT INTO orders VALUES (9, 90)")
        assert failed.returncode != 0 and not failed.stdout and "requires ANSI or STRICT" in failed.stderr, (
            failed.stdout, failed.stderr)
    after = run_sql("SELECT COUNT(*) FROM orders")
    assert after.returncode == 0 and after.stdout == before.stdout, (before.stdout, after.stdout, after.stderr)


def ansi_decimal_assignment(run_sql):
    written = run_sql("INSERT INTO money SELECT 1, CAST(1.235 AS DECIMAL(4,3)) "
                      "FROM slice_source WHERE user_id = 0; SELECT source_amount, rounded FROM money")
    assert written.returncode == 0 and written.stdout.splitlines() == ["1\t1.24"], (written.stdout, written.stderr)


def cte_write(run_sql):
    cte_write = run_sql(
        "WITH selected(k, v) AS (SELECT user_id, amount FROM slice_source WHERE user_id = 0), "
        "mapped AS (SELECT v + 400 AS amount, k + 17 AS user_id FROM selected) "
        "INSERT INTO orders BY NAME SELECT * FROM mapped; "
        "WITH selected AS (SELECT user_id, amount FROM slice_source WHERE amount = 4) "
        "INSERT INTO orders (user_id, amount) "
        "WITH mapped AS (SELECT user_id + 17, amount + 400 FROM selected) SELECT * FROM mapped; "
        "SELECT user_id, amount FROM orders WHERE amount >= 400 ORDER BY user_id")
    assert cte_write.returncode == 0 and cte_write.stdout.splitlines() == ["17\t450", "18\t404"], (
        cte_write.stdout, cte_write.stderr)


def from_first_write(run_sql):
    from_write = run_sql(
        "WITH selected AS (SELECT user_id, amount FROM slice_source WHERE user_id IN (0, 1)) "
        "FROM selected AS s INSERT INTO TABLE orders BY NAME "
        "SELECT s.amount + 500 AS amount, s.user_id + 20 AS user_id "
        "ORDER BY amount LIMIT 1; "
        "FROM slice_source INSERT INTO orders (user_id, amount) SELECT user_id + 20, amount + 500 "
        "WHERE user_id = 0; "
        "SELECT user_id, amount FROM orders WHERE amount >= 500 ORDER BY user_id")
    assert from_write.returncode == 0 and from_write.stdout.splitlines() == ["20\t550", "21\t504"], (
        from_write.stdout, from_write.stderr)


def temporal_assignment(run_sql):
    temporal_write = run_sql(
        "INSERT INTO event_times SELECT user_id, DATE '2024-02-29' FROM slice_source WHERE user_id = 0; "
        "INSERT INTO event_times BY NAME "
        "SELECT TIMESTAMP_NTZ '2024-03-01 12:34:56.123456' AS event_time, user_id "
        "FROM slice_source WHERE user_id = 0; "
        "SELECT COUNT(*) FROM event_times WHERE event_time = TIMESTAMP_LTZ '2024-02-29 00:00:00Z'; "
        "SELECT COUNT(*) FROM event_times WHERE event_time = TIMESTAMP_LTZ '2024-03-01 12:34:56.123456Z'")
    assert temporal_write.returncode == 0 and temporal_write.stdout.splitlines() == ["1", "1"], (
        temporal_write.stdout, temporal_write.stderr)


def reject_insert(run_sql, sql, error, overrides, *, check_required=False):
    failed = run_sql(sql, overrides)
    assert failed.returncode != 0 and not failed.stdout and error in failed.stderr, (
        sql, failed.stdout, failed.stderr)
    if check_required:
        required = run_sql("SELECT user_id, amount FROM required_orders")
        assert required.returncode == 0 and not required.stdout, (required.stdout, required.stderr)


def reject_strict(run_sql, value):
    policy = "spark.sql.storeAssignmentPolicy"
    failed = run_sql(
        f"SET {policy}=strict; INSERT INTO orders (user_id) SELECT {value} FROM slice_source WHERE user_id = 0")
    assert failed.returncode != 0 and failed.stdout.splitlines() == [f"{policy}\tstrict"] and (
        "[INCOMPATIBLE_DATA_FOR_TABLE.CANNOT_SAFELY_CAST]" in failed.stderr), (failed.stdout, failed.stderr)


INSERT_CASES = {
    'column_mapping_and_assignment': column_mapping_and_assignment,
    'missing_default_disabled': missing_default_disabled,
    'retired_assignment_policy': retired_assignment_policy,
    'ansi_decimal_assignment': ansi_decimal_assignment,
    'cte_write': cte_write,
    'from_first_write': from_first_write,
    'temporal_assignment': temporal_assignment,
}

INSERT_REJECTIONS = {
    'unauthorized_target': (
        'INSERT INTO slice_source VALUES (9, 90)',
        'target is not authorized', {},
    ),
    'unsafe_string_assignment': (
        "INSERT INTO orders VALUES ('9', 90)",
        '[INCOMPATIBLE_DATA_FOR_TABLE.CANNOT_SAFELY_CAST] INSERT cannot implicitly assign VARCHAR to BIGINT', {},
    ),
    'unauthorized_source': (
        'INSERT INTO orders SELECT * FROM private_source',
        'source is not authorized', {},
    ),
    'unauthorized_cte': (
        'WITH hidden AS (SELECT * FROM private_source) INSERT INTO orders SELECT * FROM hidden',
        'source is not authorized', {},
    ),
    'unauthorized_from': (
        'FROM private_source INSERT INTO orders SELECT *',
        'source is not authorized', {},
    ),
    'multiple_from_writes': (
        'FROM slice_source INSERT INTO orders SELECT 23, 525 WHERE user_id = 0 INSERT INTO orders SELECT 24, 526 WHERE user_id = 0',
        'multiple INSERT clauses sharing a FROM source are not supported', {},
    ),
    'too_few_values': (
        'INSERT INTO orders VALUES (9)',
        '[INSERT_COLUMN_ARITY_MISMATCH.NOT_ENOUGH_DATA_COLUMNS]', {},
    ),
    'too_many_values': (
        'INSERT INTO orders VALUES (9, 90, 99)',
        '[INSERT_COLUMN_ARITY_MISMATCH.TOO_MANY_DATA_COLUMNS]', {},
    ),
    'unsafe_boolean_assignment': (
        'INSERT INTO orders VALUES (9, TRUE)',
        'INSERT cannot implicitly assign BOOLEAN to BIGINT', {},
    ),
    'duplicate_target_columns': (
        'INSERT INTO orders (amount, AMOUNT) VALUES (9)',
        '[COLUMN_ALREADY_EXISTS]', {},
    ),
    'unknown_target_column': (
        'INSERT INTO orders (amount, missing) VALUES (9, 90)',
        '42703: [UNRESOLVED_COLUMN.WITH_SUGGESTION] Unknown INSERT column missing for orders. Target columns: user_id, amount', {},
    ),
    'too_many_explicit_columns': (
        'INSERT INTO orders (amount) SELECT user_id, amount FROM slice_source',
        '[INSERT_COLUMN_ARITY_MISMATCH.TOO_MANY_DATA_COLUMNS]', {},
    ),
    'too_few_explicit_columns': (
        'INSERT INTO orders (amount, user_id) SELECT amount FROM slice_source',
        '[INSERT_COLUMN_ARITY_MISMATCH.NOT_ENOUGH_DATA_COLUMNS]', {},
    ),
    'missing_required_column': (
        'INSERT INTO required_orders BY NAME SELECT amount FROM slice_source WHERE user_id = 0',
        '[INCOMPATIBLE_DATA_FOR_TABLE.CANNOT_FIND_DATA] INSERT into required_orders is missing data for target column: user_id', {},
    ),
    'ambiguous_named_columns': (
        'INSERT INTO orders BY NAME SELECT amount, user_id AS amount FROM slice_source',
        '[INCOMPATIBLE_DATA_FOR_TABLE.AMBIGUOUS_COLUMN_NAME]', {},
    ),
    'extra_named_column': (
        'INSERT INTO orders BY NAME SELECT amount, user_id AS extra FROM slice_source',
        'KD000: [INCOMPATIBLE_DATA_FOR_TABLE.EXTRA_COLUMNS] INSERT into orders has extra output columns: extra', {},
    ),
    'required_with_extra_column': (
        'INSERT INTO required_orders BY NAME SELECT amount, user_id AS extra FROM slice_source',
        'KD000: [INCOMPATIBLE_DATA_FOR_TABLE.CANNOT_FIND_DATA] INSERT into required_orders is missing data for target column: user_id', {},
    ),
    'too_many_named_columns': (
        'INSERT INTO orders BY NAME SELECT amount, user_id, 0 AS extra FROM slice_source',
        '[INSERT_COLUMN_ARITY_MISMATCH.TOO_MANY_DATA_COLUMNS]', {},
    ),
    'unsafe_temporal_assignment': (
        "INSERT INTO event_times SELECT user_id, '2024-02-29' FROM slice_source WHERE user_id = 0",
        '[INCOMPATIBLE_DATA_FOR_TABLE.CANNOT_SAFELY_CAST]', {},
    ),
    'unauthorized_role': (
        'INSERT INTO orders VALUES (9, 90)',
        '', {'LEMO_SPARK_SQL_ROLE': 'unauthorized_role'},
    ),
}

STRICT_REJECTIONS = {
    'strict_double_assignment': '11.25D',
    'strict_decimal_assignment': 'CAST(11 AS DECIMAL(20, 0))',
}

INSERT_ENTRY_CASES = {
    'spark_sql_insert': ('column_mapping_and_assignment', 'cte_write', 'from_first_write', 'temporal_assignment'),
    'spark_sql_insert_assignment': (
        'missing_default_disabled', 'retired_assignment_policy', 'ansi_decimal_assignment', *STRICT_REJECTIONS,
    ),
    'spark_sql_insert_validation': (
        'multiple_from_writes', 'too_few_values', 'too_many_values', 'duplicate_target_columns',
        'unknown_target_column', 'too_many_explicit_columns', 'too_few_explicit_columns',
        'missing_required_column', 'ambiguous_named_columns', 'extra_named_column',
        'required_with_extra_column', 'too_many_named_columns', 'unsafe_string_assignment',
        'unsafe_boolean_assignment', 'unsafe_temporal_assignment',
    ),
    'spark_sql_insert_authorization': (
        'unauthorized_target', 'unauthorized_source', 'unauthorized_cte', 'unauthorized_from', 'unauthorized_role',
    ),
}

INSERT_CASE_IDS = (*INSERT_CASES, *INSERT_REJECTIONS, *STRICT_REJECTIONS)


def check_insert(case_id, run_sql):
    if case_id in INSERT_REJECTIONS:
        sql, error, overrides = INSERT_REJECTIONS[case_id]
        reject_insert(run_sql, sql, error, overrides, check_required='INSERT INTO required_orders' in sql)
    elif case_id in STRICT_REJECTIONS:
        reject_strict(run_sql, STRICT_REJECTIONS[case_id])
    else:
        INSERT_CASES[case_id](run_sql)
