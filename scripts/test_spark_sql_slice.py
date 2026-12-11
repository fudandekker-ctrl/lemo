"""Verify Spark SQL grouping, ordering and result slicing through a real cluster."""
import json
import math
import os
from pathlib import Path
import re
import subprocess
import sys
import tempfile
from concurrent.futures import ThreadPoolExecutor
import time

import duckdb

from spark_sql_inventory import SPARK_COMMIT, golden_result_order


binary = Path(sys.argv[1]).resolve()
root = Path(tempfile.mkdtemp(prefix='spark-sql-slice-', dir=Path(__file__).resolve().parents[1]/'runs'))
children = []


def wait_for(check):
    deadline = time.monotonic() + 30
    while time.monotonic() < deadline:
        result = check()
        if result:
            return result
        time.sleep(0.05)
    raise AssertionError('Spark SQL slice cluster did not become ready')


def start(name, *arguments):
    log = root / f'{name}-{len(children)}.log'
    with log.open('w') as output:
        process = subprocess.Popen([str(binary), *map(str, arguments)],
                                   stdout=output, stderr=subprocess.STDOUT)
    children.append(process)

    def endpoint():
        assert process.poll() is None, log.read_text()
        prefix = name + '='
        return next((line.split()[0].split('=', 1)[1] for line in log.read_text().splitlines()
                     if line.startswith(prefix)), None)

    return wait_for(endpoint)


def regression_manifest(path, input_name):
    manifest = json.loads(Path(path).read_text(encoding='utf-8'))
    assert manifest['spark_baseline_commit'] == SPARK_COMMIT and manifest['file_index_verified']
    suite = next(item for item in manifest['inputs'] if item['input'] == input_name)
    configurations = suite['directive_configuration_sets']
    supported_directives = {'spark.sql.binaryOutputStyle', 'spark.sql.ansi.doubleQuotedIdentifiers',
                            'spark.sql.legacy.ctePrecedencePolicy'}
    assert len(configurations) == 1 and all(key in supported_directives for key, _ in configurations[0]), configurations
    directives = dict(configurations[0])
    golden = next(item for item in suite['execution_golden_files'] if item['path'].endswith('.out'))
    assert golden['input_sequence_matches'] and len(golden['expectations']) == len(suite['statements'])
    analyzer = next((item['expectations'] for item in suite['analyzer_golden_files']
                     if item['path'].endswith('.out') and item['input_sequence_matches']), None)
    analyses = ([item['analysis'] for item in analyzer]
                if analyzer is not None else [None] * len(suite['statements']))
    return list(zip(suite['statements'], golden['expectations'], analyses, strict=True)), directives


def replay_regression(input_name, cases, directives, settings):
    type_pattern = re.compile(
        r':(decimal\([0-9]+,[0-9]+\)|array<[a-z][a-z0-9_]*>|'
        r'interval [a-z]+(?: to [a-z]+)?|[a-z][a-z0-9_]*)(?=,|>)'
    )

    def expected_error_condition(output):
        diagnostic = json.loads(output.split('\n', 1)[1])
        condition = f"[{diagnostic['errorClass']}]"
        sqlstate = diagnostic.get('sqlState')
        return f"{sqlstate}: {condition}" if sqlstate else condition

    def lines_from_stdout(text):
        return text.removesuffix('\n').split('\n') if text else []

    def rows(lines, null_marker, order):
        parsed = [tuple(None if value == null_marker else value for value in line.split('\t')) for line in lines]
        if order == 'ordered':
            return parsed
        return sorted(parsed, key=lambda row: tuple((value is not None, value or '') for value in row))

    def expected_rows(record, analysis):
        output = record['expected']
        if output:
            return rows(output.split('\n'), 'NULL', record['comparison_order'])
        if record['expected_types'] not in (['string'], ['binary']):
            return []
        if analysis and re.fullmatch(r'Project \[[^\n]*\]\n\+- OneRowRelation', analysis):
            record['empty_result_evidence'] = 'analyzed_one_row_projection'
            return [('',)]
        record['empty_result_evidence'] = 'ambiguous_golden_output'
        return None

    def comparable_order(record, expected):
        if record['comparison_order'] is not None:
            return True
        if expected is not None and len(expected) <= 1:
            record['comparison_order_evidence'] = 'at_most_one_expected_row'
            return True
        return False

    def equivalent(actual, expected, types):
        if len(actual) != len(expected):
            return False
        for actual_row, expected_row in zip(actual, expected, strict=True):
            if len(actual_row) != len(expected_row) or len(actual_row) != len(types):
                return False
            for value, reference, column_type in zip(actual_row, expected_row, types, strict=True):
                if value == reference:
                    continue
                if value is None or reference is None or column_type not in ('float', 'double'):
                    return False
                try:
                    matches = math.isclose(float(value), float(reference), rel_tol=1e-12, abs_tol=1e-12)
                except ValueError:
                    return False
                if not matches:
                    return False
        return True

    # These upstream files consist entirely of independent SELECTs.
    # Reopen the CLI after each so expected errors do not suppress later cases.
    if input_name in ('ceil-floor-with-scale-param.sql', 'inline-table.sql', 'cte-nested.sql',
                      'try_arithmetic.sql', 'try_cast.sql', 'try_aggregates.sql'):
        assert not directives, directives
        records = []
        for position, (sql, golden, analysis) in enumerate(cases, start=1):
            order = golden_result_order(analysis)
            types = type_pattern.findall(golden['schema'])
            assert types or golden['schema'] == 'struct<>', golden['schema']
            record = {'statement': position, 'sql': sql, 'expected': golden['output'],
                      'expected_types': types, 'comparison_order': order}
            records.append(record)
            command = sql + ('; DESCRIBE QUERY ' + sql if types else '')
            result = subprocess.run([str(binary), 'frontend', 'spark-sql', '-e', command],
                                    env=settings, capture_output=True, text=True, timeout=30)
            record.update(stdout=result.stdout, stderr=result.stderr, returncode=result.returncode)
            if types:
                lines = lines_from_stdout(result.stdout)
                expected = expected_rows(record, analysis)
                actual = lines[:-len(types)]
                record['actual_result_line_count'] = len(actual)
                metadata = [line.split('\t') for line in lines[-len(types):]]
                record['actual_types'] = [row[1] for row in metadata if len(row) == 3]
                matched = (expected is not None and comparable_order(record, expected) and result.returncode == 0 and
                           record['actual_types'] == types and equivalent(rows(actual, r'\N', order), expected, types))
            else:
                condition = expected_error_condition(golden['output'])
                record['expected_error'] = condition
                matched = result.returncode != 0 and not result.stdout and condition in result.stderr
            record['status'] = ('matched' if matched else 'unverified'
                                if record.get('empty_result_evidence') == 'ambiguous_golden_output' and
                                result.returncode == 0 and actual in ([], ['']) and
                                record['actual_types'] == types else 'mismatch')
        report = root / f'spark-{Path(input_name).stem}.json'
        report.write_text(json.dumps({'spark_commit': SPARK_COMMIT, 'input': input_name,
                                      'execution': 'independent CLI session per statement', 'results': records},
                                     indent=2) + '\n', encoding='utf-8')
        failures = [record['statement'] for record in records if record['status'] != 'matched']
        print(f'Spark {input_name} comparison: {len(cases) - len(failures)}/{len(cases)}; report={report}', flush=True)
        assert not failures, (failures, report)
        return

    # Interleave metadata checks in the same session, after each official query.
    commands = [f"SET {key}=`{value.replace('`', '``')}`" for key, value in directives.items()]
    checks, records, expected_results = [], [], {}
    for position, (sql, golden, analysis) in enumerate(cases, start=1):
        order = golden_result_order(analysis)
        schema = golden['schema']
        expected_types = type_pattern.findall(schema)
        assert expected_types or schema == 'struct<>', schema
        record = {'statement': position, 'sql': sql, 'expected': golden['output'], 'comparison_order': order,
                  'result_status': 'not_completed', 'expected_types': expected_types}
        records.append(record)
        if not expected_types and golden['output'].startswith('org.apache.spark.'):
            record['expected_error'] = expected_error_condition(golden['output'])
        else:
            expected_results[position] = expected_rows(record, analysis)
        checks.append((record, 'result_status', sql))
        if expected_types and analysis and analysis.startswith('SetCommand '):
            # CLI SettingRows is a vector of (string key, string value) pairs.
            # A SET command cannot be the input to DESCRIBE QUERY.
            record['actual_types'] = ['string', 'string']
            record['type_evidence'] = 'cli_setting_rows_contract'
            record['type_status'] = 'matched' if record['actual_types'] == expected_types else 'mismatch'
        elif expected_types:
            record['type_status'] = 'not_completed'
            checks.append((record, 'type_status', f'DESCRIBE QUERY {sql}'))

    for index, (_, _, sql) in enumerate(checks, start=1):
        commands.append(f"{sql}; SELECT '__lemo_regression_end_{index}__'")
    session_file = root / 'spark-regression-session.sql'
    session_file.write_text(';\n'.join(commands) + '\n', encoding='utf-8')
    # Record unexpected errors too without suppressing later statements in this session.
    command = [str(binary), 'frontend', 'spark-sql', '-f', str(session_file),
               '--hiveconf', 'hive.cli.errors.ignore=true']
    result = subprocess.run(command, env=settings, capture_output=True, text=True, timeout=60)
    errors_by_statement = {}
    for line in result.stderr.splitlines():
        if line.startswith('{'):
            try:
                diagnostic = json.loads(line)
            except ValueError:
                diagnostic = {}
            if (isinstance(diagnostic, dict) and diagnostic.get('component') == 'spark-sql'
                    and diagnostic.get('event') == 'command_failed'):
                errors_by_statement.setdefault(int(diagnostic['statement_index']), []).append(diagnostic['message'])
    stdout = lines_from_stdout(result.stdout)
    prelude_size = len(directives)
    configuration_errors = [error for index in range(1, prelude_size + 1)
                            for error in errors_by_statement.pop(index, [])]
    expected_prelude = [f'{key}\t{value}' for key, value in directives.items()]
    actual_prelude = stdout[:prelude_size]
    completed, pending = 0, []
    for line in stdout[prelude_size:]:
        if line != f'__lemo_regression_end_{completed + 1}__':
            pending.append(line)
            continue
        record, field, _ = checks[completed]
        errors = errors_by_statement.pop(prelude_size + completed * 2 + 1, [])
        unverified = False
        if field == 'result_status':
            record['stdout'] = '\n'.join(pending)
            record['actual_result_line_count'] = len(pending)
            order = record['comparison_order']
            if 'expected_error' in record:
                matches = not pending and len(errors) == 1 and record['expected_error'] in errors[0]
            else:
                expected = expected_results[record['statement']]
                unverified = expected is None and not errors and pending in ([], [''])
                matches = (expected is not None and not errors and comparable_order(record, expected)
                           and equivalent(rows(pending, r'\N', order), expected, record['expected_types']))
        else:
            metadata_rows = [row.split('\t') for row in pending]
            actual_types = [row[1] for row in metadata_rows if len(row) == 3]
            record['actual_types'] = actual_types
            matches = not errors and len(actual_types) == len(metadata_rows) and actual_types == record['expected_types']
        if errors:
            record['actual_errors'] = errors
        record[field] = 'matched' if matches else 'unverified' if unverified else 'mismatch'
        pending = []
        completed += 1
    for record in records:
        result_status = record['result_status']
        type_status = record.get('type_status', 'matched')
        if 'mismatch' in (result_status, type_status):
            record['status'] = 'mismatch'
        elif result_status == 'unverified':
            record['status'] = 'unverified'
        elif result_status == type_status == 'matched':
            record['status'] = 'matched'
        else:
            record['status'] = 'not_completed'

    report = root / f'spark-{Path(input_name).stem}.json'
    report.write_text(json.dumps({'spark_commit': SPARK_COMMIT, 'input': input_name,
                                  'execution': 'single Spark SQL CLI file session with original statements',
                                  'requested_directives': directives, 'directive_stdout': actual_prelude,
                                  'directive_errors': configuration_errors,
                                  'returncode': result.returncode, 'stderr': result.stderr,
                                  'unassigned_stdout': '\n'.join(pending), 'results': records},
                                 indent=2) + '\n', encoding='utf-8')
    failures = [record['statement'] for record in records if record['status'] != 'matched']
    print(f'Spark {input_name} comparison: {len(cases) - len(failures)}/{len(cases)}; report={report}', flush=True)
    assert (result.returncode == 0 and actual_prelude == expected_prelude and not configuration_errors
            and not failures and not pending and not errors_by_statement), (failures, report)
    session_file.unlink()


try:
    db = duckdb.connect()
    db.execute("CREATE TABLE slice_source(user_id BIGINT, amount BIGINT)")
    db.execute("INSERT INTO slice_source VALUES (1, 4), (1, 6), (2, 10), (2, NULL), "
               "(3, NULL), (3, NULL), (4, 12), (4, -1), (NULL, 7), (0, 50)")
    facts = [root / f'part-{i}.parquet' for i in range(2)]
    for i, path in enumerate(facts):
        db.execute("COPY (SELECT * FROM slice_source WHERE rowid % 2 = ?) TO ? (FORMAT PARQUET)",
                   [i, str(path)])
    extra_sources = ('--shared-table', f'showdb.slice_source={facts[0]}') if sys.argv[2:] == ["session"] else ()
    manifest_path = os.environ.get('LEMO_SPARK_SQL_REGRESSION_MANIFEST') if sys.argv[2:] == ["grouping"] else None
    upstream_input = os.environ.get('LEMO_SPARK_SQL_REGRESSION_INPUT', 'linear-regression.sql')
    upstream_cases = regression_manifest(manifest_path, upstream_input) if manifest_path else None
    if sys.argv[2:] == ["insert"]:
        warehouse = root / 'warehouse'
        warehouse.mkdir()
        catalog = start('catalog', 'catalog-serve', '127.0.0.1:0', root/'catalog.sqlite', root/'catalog')
        schema = root / 'insert-schema.txt'
        table_schemas = {
            'orders': '2 11 "user_id" 0 0 0 1 29 "amount" 0 0 0 1\n',
            'required_orders': '2 11 "user_id" 0 0 0 0 29 "amount" 0 0 0 1\n',
            'event_times': '2 11 "user_id" 5 0 0 0 29 "event_time" 13 0 0 1\n',
            'money': '2 11 "source_amount" 0 0 0 0 29 "rounded" 1 4 2 1\n',
        }
        for table, columns in table_schemas.items():
            schema.write_text(columns)
            subprocess.run([str(binary), 'internal-create', catalog, str(warehouse), table,
                            f'create-{table}', str(schema)], check=True, capture_output=True, text=True, timeout=15)
        table_args = tuple(arg for table in table_schemas for arg in ('--internal-table', f'{table}={table}'))
        extra_sources = ('--catalog', catalog, '--internal-warehouse', warehouse,
                         *table_args)
    master = start('coordinator', 'master', '127.0.0.1:0', root/'master',
                   '--frontend-role', 'fixture', '--shared-table', f'slice_source={facts[0]}',
                   '--shared-table', f'slice_source={facts[1]}', *extra_sources)
    for i in range(2):
        start('worker', 'worker', master, '127.0.0.1:0', root/f'worker-{i}', '--heartbeat-ms', '250')

    def members_ready():
        result = subprocess.run([str(binary), 'cluster-members', master], capture_output=True,
                                text=True, check=True, timeout=10)
        return sum(' alive ' in line for line in result.stdout.splitlines()[1:]) == 2

    wait_for(members_ready)
    settings = dict(os.environ, LEMO_SPARK_SQL_MASTER=master,
                    LEMO_SPARK_SQL_ROLE='fixture', LEMO_SPARK_SQL_READ_SOURCES='slice_source')
    if upstream_cases:
        cases, directives = upstream_cases
        replay_regression(upstream_input, cases, directives, settings)
    if sys.argv[2:] == ["insert"]:
        settings['LEMO_SPARK_SQL_READ_SOURCES'] += '\n' + '\n'.join(table_schemas)
        settings['LEMO_SPARK_SQL_WRITE_TARGETS'] = '\n'.join(table_schemas)
        def run_sql(sql, overrides=None):
            return subprocess.run([str(binary), 'frontend', 'spark-sql', '-e', sql],
                                  env=dict(settings, **(overrides or {})), capture_output=True, text=True, timeout=30)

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
        for sql, error, overrides in (
                ("INSERT INTO slice_source VALUES (9, 90)", "target is not authorized", {}),
                ("INSERT INTO orders VALUES ('9', 90)",
                 "[INCOMPATIBLE_DATA_FOR_TABLE.CANNOT_SAFELY_CAST] INSERT cannot implicitly assign VARCHAR to BIGINT", {}),
                ("INSERT INTO orders SELECT * FROM private_source", "source is not authorized", {}),
                ("WITH hidden AS (SELECT * FROM private_source) INSERT INTO orders SELECT * FROM hidden",
                 "source is not authorized", {}),
                ("FROM private_source INSERT INTO orders SELECT *", "source is not authorized", {}),
                ("FROM slice_source INSERT INTO orders SELECT 23, 525 WHERE user_id = 0 "
                 "INSERT INTO orders SELECT 24, 526 WHERE user_id = 0",
                 "multiple INSERT clauses sharing a FROM source are not supported", {}),
                ("INSERT INTO orders VALUES (9)", "[INSERT_COLUMN_ARITY_MISMATCH.NOT_ENOUGH_DATA_COLUMNS]", {}),
                ("INSERT INTO orders VALUES (9, 90, 99)", "[INSERT_COLUMN_ARITY_MISMATCH.TOO_MANY_DATA_COLUMNS]", {}),
                ("INSERT INTO orders VALUES (9, TRUE)", "INSERT cannot implicitly assign BOOLEAN to BIGINT", {}),
                ("INSERT INTO orders (amount, AMOUNT) VALUES (9)", "[COLUMN_ALREADY_EXISTS]", {}),
                ("INSERT INTO orders (amount, missing) VALUES (9, 90)",
                 "42703: [UNRESOLVED_COLUMN.WITH_SUGGESTION] Unknown INSERT column missing for orders. "
                 "Target columns: user_id, amount", {}),
                ("INSERT INTO orders (amount) SELECT user_id, amount FROM slice_source",
                 "[INSERT_COLUMN_ARITY_MISMATCH.TOO_MANY_DATA_COLUMNS]", {}),
                ("INSERT INTO orders (amount, user_id) SELECT amount FROM slice_source",
                 "[INSERT_COLUMN_ARITY_MISMATCH.NOT_ENOUGH_DATA_COLUMNS]", {}),
                ("INSERT INTO required_orders BY NAME SELECT amount FROM slice_source WHERE user_id = 0",
                 "[INCOMPATIBLE_DATA_FOR_TABLE.CANNOT_FIND_DATA] INSERT into required_orders "
                 "is missing data for target column: user_id", {}),
                ("INSERT INTO orders BY NAME SELECT amount, user_id AS amount FROM slice_source",
                 "[INCOMPATIBLE_DATA_FOR_TABLE.AMBIGUOUS_COLUMN_NAME]", {}),
                ("INSERT INTO orders BY NAME SELECT amount, user_id AS extra FROM slice_source",
                 "KD000: [INCOMPATIBLE_DATA_FOR_TABLE.EXTRA_COLUMNS] INSERT into orders has extra output columns: extra",
                 {}),
                ("INSERT INTO required_orders BY NAME SELECT amount, user_id AS extra FROM slice_source",
                 "KD000: [INCOMPATIBLE_DATA_FOR_TABLE.CANNOT_FIND_DATA] INSERT into required_orders "
                 "is missing data for target column: user_id", {}),
                ("INSERT INTO orders BY NAME SELECT amount, user_id, 0 AS extra FROM slice_source",
                 "[INSERT_COLUMN_ARITY_MISMATCH.TOO_MANY_DATA_COLUMNS]", {}),
                ("INSERT INTO event_times SELECT user_id, '2024-02-29' FROM slice_source WHERE user_id = 0",
                 "[INCOMPATIBLE_DATA_FOR_TABLE.CANNOT_SAFELY_CAST]", {}),
                ("INSERT INTO orders VALUES (9, 90)", "", {"LEMO_SPARK_SQL_ROLE": "unauthorized_role"})):
            failed = run_sql(sql, overrides)
            assert failed.returncode != 0 and not failed.stdout and error in failed.stderr, (
                sql, failed.stdout, failed.stderr)
        key = "spark.sql.defaultColumn.useNullsForMissingDefaultValues"
        disabled = run_sql(f"SET {key}=false; INSERT INTO orders BY NAME SELECT 91 AS amount")
        assert disabled.returncode != 0 and disabled.stdout.splitlines() == [f"{key}\tfalse"] and (
            "[INCOMPATIBLE_DATA_FOR_TABLE.CANNOT_FIND_DATA] INSERT into orders "
            "is missing data for target column: user_id" in disabled.stderr), (disabled.stdout, disabled.stderr)
        reset = run_sql(
            f"SET {key}=false; RESET {key}; "
            "INSERT INTO orders (user_id) SELECT user_id + 10 FROM slice_source WHERE user_id = 0")
        assert reset.returncode == 0 and reset.stdout.splitlines() == [f"{key}\tfalse"], (reset.stdout, reset.stderr)
        policy = "spark.sql.storeAssignmentPolicy"
        for value in ("11.25D", "CAST(11 AS DECIMAL(20, 0))"):
            failed = run_sql(
                f"SET {policy}=strict; INSERT INTO orders (user_id) SELECT {value} FROM slice_source WHERE user_id = 0")
            assert failed.returncode != 0 and failed.stdout.splitlines() == [f"{policy}\tstrict"] and (
                "[INCOMPATIBLE_DATA_FOR_TABLE.CANNOT_SAFELY_CAST]" in failed.stderr), (failed.stdout, failed.stderr)
        assignment = run_sql(
            f"SET {policy}; SET {policy}=STRICT; "
            "INSERT INTO orders (user_id) SELECT CAST(11 AS INT) FROM slice_source WHERE user_id = 0; "
            f"RESET {policy}; "
            "INSERT INTO orders (user_id) SELECT 12.25D FROM slice_source WHERE user_id = 0")
        assert assignment.returncode == 0 and assignment.stdout.splitlines() == [
            f"{policy}\tANSI", f"{policy}\tSTRICT"], (assignment.stdout, assignment.stderr)
        legacy = run_sql(
            f"SET {policy}=LEGACY; "
            "INSERT INTO orders SELECT CASE amount WHEN 4 THEN ' 31.25 ' WHEN 6 THEN 'bad' "
            "WHEN 10 THEN '9223372036854775808.0' ELSE '+.' END, amount + 100 "
            "FROM slice_source WHERE user_id IN (0, 1) OR amount = 10; "
            "INSERT INTO event_times (user_id) SELECT 2147483648L FROM slice_source WHERE user_id = 0; "
            "SELECT user_id, amount FROM orders WHERE amount >= 100 ORDER BY amount; "
            "SELECT user_id FROM event_times WHERE event_time IS NULL")
        assert legacy.returncode == 0 and legacy.stdout.splitlines() == [
            f"{policy}\tLEGACY", "31\t104", r"\N" + "\t106", r"\N" + "\t110", "0\t150", "-2147483648"], (
                legacy.stdout, legacy.stderr)
        legacy_floating = run_sql(
            f"SET {policy}=LEGACY; "
            "INSERT INTO orders SELECT CASE amount "
            "WHEN 4 THEN CAST('NaN' AS DOUBLE) WHEN 6 THEN CAST('Infinity' AS DOUBLE) "
            "WHEN 10 THEN CAST('-Infinity' AS DOUBLE) WHEN 12 THEN -21.75D END, amount + 200 "
            "FROM slice_source WHERE amount IN (-1, 4, 6, 10, 12); "
            "INSERT INTO event_times (user_id) SELECT CAST(2147483648D AS FLOAT) FROM slice_source WHERE user_id = 0; "
            "SELECT user_id, amount FROM orders WHERE amount >= 199 ORDER BY amount; "
            "SELECT user_id FROM event_times WHERE user_id = 2147483647")
        assert legacy_floating.returncode == 0 and legacy_floating.stdout.splitlines() == [
            f"{policy}\tLEGACY", r"\N" + "\t199", "0\t204", "9223372036854775807\t206",
            "-9223372036854775808\t210", "-21\t212", "2147483647"], (
                legacy_floating.stdout, legacy_floating.stderr)
        legacy_decimal = run_sql(
            f"SET {policy}=LEGACY; "
            "INSERT INTO money SELECT amount, CASE amount WHEN 4 THEN 9.995BD WHEN 6 THEN -9.995BD "
            "WHEN 10 THEN 99.994BD WHEN 12 THEN 99.995BD WHEN -1 THEN -99.995BD END "
            "FROM slice_source WHERE amount IN (-1, 4, 6, 7, 10, 12); "
            "INSERT INTO money SELECT amount, amount * 3 FROM slice_source WHERE amount = 50; "
            "SELECT source_amount, rounded FROM money ORDER BY source_amount")
        assert legacy_decimal.returncode == 0 and legacy_decimal.stdout.splitlines() == [
            f"{policy}\tLEGACY", "-1\t" + r"\N", "4\t10.00", "6\t-10.00",
            "7\t" + r"\N", "10\t99.99", "12\t" + r"\N", "50\t" + r"\N"], (
                legacy_decimal.stdout, legacy_decimal.stderr)
        legacy_decimal_integer = run_sql(
            f"SET {policy}=LEGACY; "
            "INSERT INTO orders SELECT CASE amount WHEN 4 THEN 9223372036854775808.99BD "
            "WHEN 6 THEN -9223372036854775809.99BD WHEN 10 THEN 18446744073709551617.75BD "
            "WHEN 12 THEN -0.99BD END, amount + 300 "
            "FROM slice_source WHERE amount IN (-1, 4, 6, 10, 12); "
            "INSERT INTO event_times (user_id) SELECT 2147483649.99BD FROM slice_source WHERE user_id = 0; "
            "SELECT user_id, amount FROM orders WHERE amount >= 299 ORDER BY amount; "
            "SELECT user_id FROM event_times WHERE user_id = -2147483647")
        assert legacy_decimal_integer.returncode == 0 and legacy_decimal_integer.stdout.splitlines() == [
            f"{policy}\tLEGACY", r"\N" + "\t299", "-9223372036854775808\t304", "9223372036854775807\t306",
            "1\t310", "0\t312", "-2147483647"], (legacy_decimal_integer.stdout, legacy_decimal_integer.stderr)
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
        required_readback = run_sql("SELECT user_id, amount FROM required_orders")
        assert required_readback.returncode == 0 and not required_readback.stdout, (
            required_readback.stdout, required_readback.stderr)
        temporal_write = run_sql(
            "INSERT INTO event_times SELECT user_id, DATE '2024-02-29' FROM slice_source WHERE user_id = 0; "
            "INSERT INTO event_times BY NAME "
            "SELECT TIMESTAMP_NTZ '2024-03-01 12:34:56.123456' AS event_time, user_id "
            "FROM slice_source WHERE user_id = 0; "
            "SELECT COUNT(*) FROM event_times WHERE event_time = TIMESTAMP_LTZ '2024-02-29 00:00:00Z'; "
            "SELECT COUNT(*) FROM event_times WHERE event_time = TIMESTAMP_LTZ '2024-03-01 12:34:56.123456Z'")
        assert temporal_write.returncode == 0 and temporal_write.stdout.splitlines() == ["1", "1"], (
            temporal_write.stdout, temporal_write.stderr)
        readback = run_sql("SELECT user_id, amount FROM orders WHERE amount < 100 OR amount IS NULL "
                           "ORDER BY user_id NULLS LAST, amount NULLS LAST")
        assert readback.returncode == 0 and readback.stdout.splitlines() == [
            "0\t50", "1\t4", "1\t6", "2\t10", "2\t" + r"\N", "4\t-1", "4\t12",
            "9\t" + r"\N", "10\t" + r"\N", "11\t" + r"\N", "12\t" + r"\N", r"\N" + "\t90"], (
                readback.stdout, readback.stderr)
    elif sys.argv[2:] == ["session"]:
        settings['LEMO_SPARK_SQL_READ_SOURCES'] += '\nshowdb.slice_source'
        def run_metadata_sql(sql, **overrides):
            return subprocess.run(
                [str(binary), 'frontend', 'spark-sql', '-e', sql],
                env=dict(settings, **overrides), capture_output=True, text=True, timeout=30)

        sql_file = root / "session script.sql"
        sql_file.write_text(
            "-- Semicolons in comments and literals are part of the input.\n"
            "USE showdb;\n"
            "CREATE TEMP VIEW from_file AS SELECT COUNT(*) AS n FROM slice_source;\n"
            "SELECT n, 'part;two' FROM from_file",
            encoding="utf-8",
        )
        file_query = subprocess.run([str(binary), "frontend", "spark-sql", "-f", str(sql_file)],
                                    env=settings, capture_output=True, text=True, timeout=30)
        assert file_query.returncode == 0 and file_query.stdout == "5\tpart;two\n", (
            file_query.stdout, file_query.stderr)
        sql_file.write_text("SELECT 1; SELECT * FROM private_source; SELECT 9;", encoding="utf-8")
        file_error = subprocess.run([str(binary), "frontend", "spark-sql", "-f", str(sql_file)],
                                    env=settings, capture_output=True, text=True, timeout=30)
        assert file_error.returncode != 0 and file_error.stdout == "1\n" and (
            "source is not authorized" in file_error.stderr), (file_error.stdout, file_error.stderr)
        sql_file.unlink()
        missing_file = subprocess.run([str(binary), "frontend", "spark-sql", "-f", str(sql_file)],
                                      env=settings, capture_output=True, text=True, timeout=30)
        assert missing_file.returncode != 0 and not missing_file.stdout and (
            "could not open Spark SQL file" in missing_file.stderr), (missing_file.stdout, missing_file.stderr)

        table_listing = run_metadata_sql(
            "CREATE TEMP VIEW slice_source AS SELECT 1 AS n; "
            "SHOW TABLES; SHOW TABLES IN showdb LIKE 'SLICE*'; "
            "SHOW TABLES FROM showdb 'other'; SHOW TABLES LIKE 'absent'")
        assert table_listing.returncode == 0 and table_listing.stdout.splitlines() == [
            "default\tslice_source\tfalse", "\tslice_source\ttrue",
            "showdb\tslice_source\tfalse", "\tslice_source\ttrue",
        ], (table_listing.stdout, table_listing.stderr)
        table_listing = run_metadata_sql("SHOW TABLES", LEMO_SPARK_SQL_READ_SOURCES="showdb.slice_source")
        assert table_listing.returncode == 0 and not table_listing.stdout, table_listing.stderr
        global_listing = run_metadata_sql(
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
        for sql, overrides, message in (
            ("SHOW TABLES IN missing", {}, "42704: [SCHEMA_NOT_FOUND] The schema `spark_catalog`.`missing`"),
            ("SHOW TABLES LIKE", {}, "requires a string literal"),
            ("SHOW TABLES", {"LEMO_SPARK_SQL_ROLE": "invalid_role"}, "frontend role not authorized"),
            ("SHOW TABLES", {"LEMO_SPARK_SQL_READ_SOURCES": "slice_source\nzzz_missing"}, "unregistered source"),
        ):
            failed_listing = run_metadata_sql(sql, **overrides)
            assert failed_listing.returncode != 0 and not failed_listing.stdout and message in failed_listing.stderr, (
                failed_listing.stdout, failed_listing.stderr)
        namespace_listing = run_metadata_sql(
            "SHOW DATABASES; SHOW SCHEMAS LIKE 'SHOW*'; SHOW NAMESPACES IN spark_catalog 'def*'; "
            "SHOW NAMESPACES FROM showdb; SHOW CURRENT SCHEMA; "
            "USE showdb; SHOW CURRENT NAMESPACE; SHOW DATABASES LIKE 'none'")
        assert namespace_listing.returncode == 0 and namespace_listing.stdout.splitlines() == [
            "default", "showdb", "showdb", "default", "spark_catalog\tdefault", "spark_catalog\tshowdb",
        ], (namespace_listing.stdout, namespace_listing.stderr)
        for sql, overrides, message in (
            ("SHOW NAMESPACES FROM missing", {}, "42704: [SCHEMA_NOT_FOUND] The schema `spark_catalog`.`missing`"),
            ("SHOW NAMESPACES LIKE", {}, "requires a string literal"),
            ("SHOW DATABASES", {"LEMO_SPARK_SQL_ROLE": "invalid_role"}, "frontend role not authorized"),
        ):
            failed_namespaces = run_metadata_sql(sql, **overrides)
            assert failed_namespaces.returncode != 0 and not failed_namespaces.stdout and message in failed_namespaces.stderr, (
                failed_namespaces.stdout, failed_namespaces.stderr)
        view_comments = run_metadata_sql(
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
        invalid_view_comment = run_metadata_sql("CREATE TEMP VIEW annotated (a COMMENT 1) AS SELECT 1")
        assert invalid_view_comment.returncode != 0 and "COMMENT requires a string literal" in invalid_view_comment.stderr, (
            invalid_view_comment.stdout, invalid_view_comment.stderr)
        renamed_views = run_metadata_sql(
            "CREATE TEMP VIEW original (value) AS SELECT 17; "
            "ALTER VIEW original RENAME TO replacement; "
            "SELECT value FROM replacement; DESCRIBE replacement; SHOW VIEWS LIKE 'orig*'; "
            "ALTER TABLE replacement RENAME TO final_name; SHOW VIEWS; SELECT value FROM final_name")
        assert renamed_views.returncode == 0 and renamed_views.stdout.splitlines() == [
            "17", "value\tint\t" + r"\N", "\tfinal_name\ttrue", "17",
        ], (renamed_views.stdout, renamed_views.stderr)
        for sql, message in (
            ("ALTER VIEW original RENAME TO taken", "rename target already exists"),
            ("ALTER VIEW original RENAME TO default.replacement", "requires a single-part name"),
            ("ALTER VIEW missing RENAME TO replacement", "temporary view does not exist"),
            ("ALTER VIEW original RENAME TO replacement; SELECT * FROM dependent",
             "referenced temporary view no longer exists"),
        ):
            rejected_rename = run_metadata_sql(
                "CREATE TEMP VIEW original AS SELECT 1 AS n; CREATE TEMP VIEW taken AS SELECT 2 AS n; "
                "CREATE TEMP VIEW dependent AS SELECT n FROM original; " + sql)
            assert rejected_rename.returncode != 0 and not rejected_rename.stdout and message in rejected_rename.stderr, (
                rejected_rename.stdout, rejected_rename.stderr)
        scoped_views = run_metadata_sql(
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
        missing_view_namespace = run_metadata_sql("SHOW VIEWS IN wrongdb LIKE 'view_*'")
        assert missing_view_namespace.returncode != 0 and not missing_view_namespace.stdout and (
            "42704: [SCHEMA_NOT_FOUND] The schema `spark_catalog`.`wrongdb`" in missing_view_namespace.stderr
        ), (missing_view_namespace.stdout, missing_view_namespace.stderr)
        altered_view = run_metadata_sql(
            "CREATE TEMP VIEW changed AS SELECT 1 AS n; "
            "ALTER VIEW changed AS SELECT 2 AS n; SELECT n FROM changed; "
            "ALTER VIEW changed SELECT 3 AS n; SELECT n FROM changed")
        assert altered_view.returncode == 0 and altered_view.stdout.splitlines() == ["2", "3"], (
            altered_view.stdout, altered_view.stderr)
        missing_view_as = run_metadata_sql("CREATE TEMP VIEW changed SELECT 1")
        assert missing_view_as.returncode != 0 and not missing_view_as.stdout and (
            "expected AS before temporary view query" in missing_view_as.stderr
        ), (missing_view_as.stdout, missing_view_as.stderr)
        for sql, condition in (
            ("CREATE TEMP VIEW IF NOT EXISTS fresh AS SELECT 1", "_LEGACY_ERROR_TEMP_0053"),
            ("CREATE OR REPLACE TEMP VIEW IF NOT EXISTS taken AS SELECT 2", "_LEGACY_ERROR_TEMP_0052"),
        ):
            rejected_create = run_metadata_sql("CREATE TEMP VIEW taken AS SELECT 1; " + sql + "; SELECT 3")
            assert rejected_create.returncode != 0 and not rejected_create.stdout and (
                f"[{condition}]" in rejected_create.stderr
            ), (rejected_create.stdout, rejected_create.stderr)
        namespace_switch = run_metadata_sql(
            "CREATE TEMP VIEW original_scope AS SELECT COUNT(*) AS n FROM slice_source; "
            "USE SCHEMA spark_catalog.showdb; SELECT current_database(), current_schema(); "
            "SHOW TABLES LIKE 'slice_*'; SHOW COLUMNS IN slice_source; SELECT COUNT(*) FROM slice_source; "
            "SELECT n FROM original_scope; RESET; SELECT current_schema(); "
            "USE default; SELECT COUNT(*) FROM slice_source")
        assert namespace_switch.returncode == 0 and namespace_switch.stdout.splitlines() == [
            "showdb\tshowdb", "showdb\tslice_source\tfalse", "user_id", "amount", "5", "10", "showdb", "10",
        ], (namespace_switch.stdout, namespace_switch.stderr)
        unknown_namespace = run_metadata_sql("USE missing; SELECT current_schema()")
        assert unknown_namespace.returncode != 0 and not unknown_namespace.stdout and (
            "42704: [SCHEMA_NOT_FOUND] The schema `spark_catalog`.`missing`" in unknown_namespace.stderr
        ), (
            unknown_namespace.stdout, unknown_namespace.stderr)
        set_catalog = run_metadata_sql(
            "USE showdb; SET CATALOG spark_catalog; "
            "SET CATALOG IDENTIFIER('spark_' || 'catalog'); SELECT current_schema(), current_catalog(); "
            "SET CATALOG 'SPARK_CATALOG'; SELECT current_schema(), current_catalog()")
        assert set_catalog.returncode == 0 and set_catalog.stdout.splitlines() == [
            "showdb\tspark_catalog", "default\tspark_catalog",
        ], (
            set_catalog.stdout, set_catalog.stderr)
        missing_catalog = run_metadata_sql("SET CATALOG missing; SELECT current_schema()")
        assert missing_catalog.returncode != 0 and not missing_catalog.stdout and (
            "42P08: [CATALOG_NOT_FOUND]" in missing_catalog.stderr), (missing_catalog.stdout, missing_catalog.stderr)
        show_catalogs = subprocess.run(
            [str(binary), 'frontend', 'spark-sql', '-e',
             "SHOW CATALOGS; SHOW CATALOGS LIKE 'other|SPARK*'; SHOW CATALOGS 'spark_catalog'; "
             "SHOW CATALOGS LIKE 'no_match'; SHOW CATALOGS '['"],
            env=settings, capture_output=True, text=True, timeout=30)
        assert show_catalogs.returncode == 0 and show_catalogs.stdout.splitlines() == [
            "spark_catalog", "spark_catalog", "spark_catalog",
        ], (show_catalogs.stdout, show_catalogs.stderr)
        invalid_catalog_pattern = subprocess.run(
            [str(binary), 'frontend', 'spark-sql', '-e', "SHOW CATALOGS LIKE"],
            env=settings, capture_output=True, text=True, timeout=30)
        assert invalid_catalog_pattern.returncode != 0 and "requires a string literal" in invalid_catalog_pattern.stderr, (
            invalid_catalog_pattern.stdout, invalid_catalog_pattern.stderr)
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
        invalid_catalog_arity = subprocess.run(
            [str(binary), 'frontend', 'spark-sql', '-e', "SELECT current_catalog(1)"],
            env=settings, capture_output=True, text=True, timeout=30)
        assert invalid_catalog_arity.returncode != 0 and "take no arguments" in invalid_catalog_arity.stderr, (
            invalid_catalog_arity.stdout, invalid_catalog_arity.stderr)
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
        abs_overflow = subprocess.run(
            [str(binary), 'frontend', 'spark-sql', '-e', "SELECT ABS(-2147483648)"],
            env=settings, capture_output=True, text=True, timeout=30)
        assert abs_overflow.returncode != 0 and not abs_overflow.stdout and 'overflow' in abs_overflow.stderr.lower(), (
            abs_overflow.stdout, abs_overflow.stderr)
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
        extreme_rounding = subprocess.run(
            [str(binary), 'frontend', 'spark-sql', '-e', "SELECT CEIL(1,-38)"],
            env=settings, capture_output=True, text=True, timeout=30)
        assert extreme_rounding.returncode != 0 and not extreme_rounding.stdout, (
            extreme_rounding.stdout, extreme_rounding.stderr)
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
        for sql, diagnostic in (
                ("SET spark.sql.variable.substitute=false; SET app.loop=${app.loop}; "
                 "RESET spark.sql.variable.substitute; SELECT ${app.loop}", "cyclic or excessively nested"),
                ("SET app.source=private_source; SELECT * FROM ${app.source}", "source is not authorized"),
                ("SET app.tail=`1; SELECT 2`; SELECT ${app.tail}", "substitution produced trailing SQL")):
            invalid_substitution = subprocess.run(
                [str(binary), 'frontend', 'spark-sql', '-e', sql],
                env=settings, capture_output=True, text=True, timeout=30)
            assert invalid_substitution.returncode != 0 and diagnostic in invalid_substitution.stderr, (
                sql, invalid_substitution.stdout, invalid_substitution.stderr)
        # Spark 4.0.1 double-quoted-identifiers-enabled.sql imports the base cases.
        quoted_names = subprocess.run(
            [str(binary), 'frontend', 'spark-sql', '-e',
             'SELECT "hello"; SET spark.sql.ansi.doubleQuotedIdentifiers=true; '
             'WITH "v"("a") AS (SELECT 1) SELECT "t"."b" AS "out" FROM "v" "t"("b"); '
             'SELECT r"raw", \'single\'; RESET spark.sql.ansi.doubleQuotedIdentifiers; SELECT "hello"'],
            env=settings, capture_output=True, text=True, timeout=30)
        assert quoted_names.returncode == 0 and quoted_names.stdout.splitlines() == [
            'hello', 'spark.sql.ansi.doubleQuotedIdentifiers\ttrue', '1', 'raw\tsingle', 'hello',
        ], (quoted_names.stdout, quoted_names.stderr)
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
        for sql, diagnostic in (
                ("CREATE TEMP VIEW v AS SELECT * FROM private_source", "source is not authorized"),
                ("CREATE TEMP VIEW v AS SELECT absent FROM slice_source", "unknown column"),
                ("ALTER VIEW absent AS SELECT 1", "temporary view does not exist"),
                ("CREATE TEMP VIEW v AS SELECT 1; ALTER VIEW v AS SELECT * FROM private_source",
                 "source is not authorized"),
                ("CREATE TEMP VIEW v AS SELECT 1; ALTER VIEW v AS SELECT * FROM v",
                 "cyclic temporary view reference"),
                ("CREATE TEMP VIEW v AS SELECT 1 AS n; CREATE TEMP VIEW V AS SELECT n FROM v; SELECT 9",
                 "42P07: [TEMP_TABLE_OR_VIEW_ALREADY_EXISTS] Cannot create the temporary view `V`"),
                ("CREATE TEMP VIEW v AS SELECT 1; CREATE TEMP VIEW v AS SELECT * FROM private_source; SELECT 9",
                 "source is not authorized"),
                ("CREATE TEMP VIEW v AS SELECT 1; CREATE TEMP VIEW v AS SELECT absent FROM slice_source; SELECT 9",
                 "unknown column"),
                ("CREATE TEMP VIEW v AS SELECT 1; CREATE TEMP VIEW w AS SELECT * FROM v; "
                 "CREATE OR REPLACE TEMP VIEW v AS SELECT * FROM w", "cyclic temporary view reference"),
                ("CREATE TEMP VIEW v AS SELECT 1; CREATE TEMP VIEW w AS SELECT * FROM v; "
                 "DROP VIEW v; SELECT * FROM w", "referenced temporary view no longer exists"),
                ("SELECT * FROM v", "source is not authorized"),
                ("DROP VIEW v", "temporary view does not exist")):
            invalid_view = subprocess.run([str(binary), 'frontend', 'spark-sql', '-e', sql],
                                          env=settings, capture_output=True, text=True, timeout=15)
            assert invalid_view.returncode != 0 and not invalid_view.stdout and diagnostic in invalid_view.stderr, (
                sql, invalid_view.stdout, invalid_view.stderr)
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
        cte_settings = subprocess.run(
            [str(binary), 'frontend', 'spark-sql', '-e',
             'SET spark.sql.legacy.ctePrecedencePolicy; SET spark.sql.legacy.ctePrecedencePolicy=exception; '
             'SET; WITH t AS (SELECT 1) SELECT * FROM ((WITH t AS (SELECT 2) SELECT * FROM t)) q; '
             'RESET spark.sql.legacy.ctePrecedencePolicy; SET spark.sql.legacy.ctePrecedencePolicy; '
             'WITH t AS (SELECT 1) SELECT (WITH t AS (SELECT 2) SELECT * FROM t)'],
            env=settings, capture_output=True, text=True, timeout=30)
        assert cte_settings.returncode == 0 and cte_settings.stdout.splitlines() == [
            'spark.sql.legacy.ctePrecedencePolicy\tCORRECTED',
            'spark.sql.legacy.ctePrecedencePolicy\tEXCEPTION',
            'spark.sql.legacy.ctePrecedencePolicy\tEXCEPTION', '2',
            'spark.sql.legacy.ctePrecedencePolicy\tCORRECTED', '2',
        ], (cte_settings.stdout, cte_settings.stderr)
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
        # Spark 4.0.1 SQLQueryTestSuite results/order-by-ordinal.sql.out.
        # Inline the temporary view so only ORDER BY semantics are exercised.
        ordinal_input = "VALUES (1,1), (1,2), (2,1), (2,2), (3,1), (3,2) AS data(a,b)"
        ordinal_queries = [f"SELECT * FROM {ordinal_input} ORDER BY 1 DESC, {second} DESC"
                           for second in ("b", "2")]
        ordinal_result = subprocess.run(
            [str(binary), 'frontend', 'spark-sql', '-e', '; '.join(ordinal_queries)],
            env=settings, capture_output=True, text=True, timeout=30)
        assert ordinal_result.returncode == 0 and ordinal_result.stdout.splitlines() == [
            '3\t2', '3\t1', '2\t2', '2\t1', '1\t2', '1\t1',
        ] * 2, (ordinal_result.stdout, ordinal_result.stderr)
        for index in (0, -1, 3):
            bad_ordinal = subprocess.run(
                [str(binary), 'frontend', 'spark-sql', '-e', f"SELECT * FROM {ordinal_input} ORDER BY {index}"],
                env=settings, capture_output=True, text=True, timeout=30)
            error = f"42805: [ORDER_BY_POS_OUT_OF_RANGE] ORDER BY position {index} is outside the SELECT list of size 2"
            assert bad_ordinal.returncode != 0 and not bad_ordinal.stdout and error in bad_ordinal.stderr, (
                index, bad_ordinal.stdout, bad_ordinal.stderr)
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
        # Spark 4.0.1 (29434ea766b0fc3c3bf6eaadb43a8f931133649e), SQLQueryTestSuite
        # results/literals.sql.out and results/comments.sql.out, in the order shown below.
        # Query output and DESCRIBE QUERY rows both come from the same upstream records.
        upstream_cases = (
            ("select true, tRue, false, fALse", "true\ttrue\tfalse\tfalse",
             (("true", "boolean"), ("true", "boolean"), ("false", "boolean"), ("false", "boolean"))),
            ("select 127Y, -128Y", "127\t-128", (("127", "tinyint"), ("-128", "tinyint"))),
            ("select 32767S, -32768S", "32767\t-32768", (("32767", "smallint"), ("-32768", "smallint"))),
            ("select 1L, 2147483648L", "1\t2147483648", (("1", "bigint"), ("2147483648", "bigint"))),
            ("select 2147483647, -2147483648", "2147483647\t-2147483648",
             (("2147483647", "int"), ("-2147483648", "int"))),
            ("select 9223372036854775807L, -9223372036854775808L", "9223372036854775807\t-9223372036854775808",
             (("9223372036854775807", "bigint"), ("-9223372036854775808", "bigint"))),
            ("select 9223372036854775808, -9223372036854775809", "9223372036854775808\t-9223372036854775809",
             (("9223372036854775808", "decimal(19,0)"), ("-9223372036854775809", "decimal(19,0)"))),
            ("""select 'hello' 'world', 'hello' " " 'lee'""", "helloworld\thello lee",
             (("helloworld", "string"), ("hello lee", "string"))),
            (r"select '\110\145\154\154\157\041'", "Hello!", (("Hello!", "string"),)),
            (r"select '\u0057\u006F\u0072\u006C\u0064\u0020\u003A\u0029'", "World :)",
             (("World :)", "string"),)),
            ("SELECT 1F AS a, -.5f AS b, 1D AS c, 9.e+1 AS d, .1e5 AS e, 900e-1 AS f",
             "1.0\t-0.5\t1.0\t90.0\t10000.0\t90.0",
             (("a", "float"), ("b", "float"), ("c", "double"), ("d", "double"),
              ("e", "double"), ("f", "double"))),
            ("SELECT 123.0E-28BD AS a, 1.20e2BD AS b, -1.20e-2bd AS c, 0e+3BD AS d, 5e36BD AS e",
             "0.00000000000000000000000001230\t120\t-0.0120\t0\t5000000000000000000000000000000000000",
             (("a", "decimal(29,29)"), ("b", "decimal(3,0)"), ("c", "decimal(4,4)"),
              ("d", "decimal(4,0)"), ("e", "decimal(37,0)"))),
            ("/**/\nSELECT 'selected content' AS fourth", "selected content", (("fourth", "string"),)),
        )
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
        key = "spark.sql.legacy.setopsPrecedence.enabled"
        order = "spark.sql.orderByOrdinal"
        chunk = "spark.sql.chunkBase64String.enabled"
        base64_long = "SELECT BASE64(REPEAT('a', 58))"
        chunks = "YWFh" * 19
        first = "SELECT user_id AS k FROM slice_source WHERE user_id = 1"
        second = "SELECT user_id FROM slice_source WHERE user_id = 2"
        set_query = f"{first} UNION {second} INTERSECT {second} ORDER BY 1"
        def check_session_success(case):
            sql, expected = case
            spark = run_metadata_sql(sql)
            assert spark.returncode == 0 and spark.stdout.splitlines() == expected, (
                sql, expected, spark.stdout, spark.stderr)

        session_checks = (
                (f"SET {key}; {set_query}; SET {key}=true; {set_query}; RESET {key}; {set_query}",
                 [key + "\tfalse", "1", "2", key + "\ttrue", "2", "1", "2"]),
                (f"SET {order}=false; SELECT 7 ORDER BY 2; SET; RESET; SET {order}",
                 [order + "\tfalse", "7", order + "\tfalse", order + "\ttrue"]),
                (f"SET {chunk}; {base64_long}; SET {chunk}=false; {base64_long}; "
                 f"RESET {chunk}; {base64_long}",
                 [chunk + "\ttrue", chunks + r"\r\n" + "YQ==", chunk + "\tfalse",
                  chunks + "YQ==", chunks + r"\r\n" + "YQ=="]),
                ("SELECT k, BASE64(s) FROM VALUES (1, 'Spark SQL'), (2, 'é😀'), (3, ''), "
                 "(4, NULL) AS t(k, s) ORDER BY k; SELECT BASE64(X'00FF'), BASE64(NULL)",
                 ["1\tU3BhcmsgU1FM", "2\tw6nwn5iA", "3\t", "4\t" + r"\N", "AP8=\t" + r"\N"]),
                ("DESCRIBE TABLE slice_source; SHOW COLUMNS IN slice_source; DESC slice_source",
                 ["user_id\tbigint\t" + r"\N", "amount\tbigint\t" + r"\N", "user_id", "amount",
                  "user_id\tbigint\t" + r"\N", "amount\tbigint\t" + r"\N"]),
                ("DESCRIBE TABLE showdb.slice_source `AMOUNT`; DESC slice_source user_id",
                 ["col_name\tamount", "data_type\tbigint", "comment\tNULL",
                  "col_name\tuser_id", "data_type\tbigint", "comment\tNULL"]),
                ("DESCRIBE TABLE EXTENDED slice_source amount; DESC FORMATTED slice_source amount",
                 ["col_name\tamount", "data_type\tbigint", "comment\tNULL"] * 2),
                ("SHOW COLUMNS IN slice_source FROM showdb; SHOW COLUMNS FROM slice_source IN showdb; "
                 "SHOW COLUMNS IN showdb.slice_source FROM SHOWDB", ["user_id", "amount"] * 3),
                (f"DESCRIBE QUERY {first}; DESC (SELECT CAST(1 AS INT) AS n); SELECT 9",
                 ["k\tbigint\t" + r"\N", "n\tint\t" + r"\N", "9"]),
                ("FROM slice_source SELECT user_id k WHERE user_id = 2 ORDER BY k LIMIT 1; "
                 "DESCRIBE FROM slice_source s SELECT s.amount; "
                 "FROM (SELECT 7 AS k) t",
                 ["2", "amount\tbigint\t" + r"\N", "7"]),
                ("SELECT k FROM (FROM (VALUES (1), (2)) t(k) "
                 "SELECT k WHERE k = 2 SELECT k WHERE k = 1) q ORDER BY k",
                 ["1", "2"]),
                ("FROM (SELECT 1 AS k) a JOIN (SELECT 1 AS k) b USING (k) SELECT k", ["1"]),
                ("SELECT user_id, amount FROM slice_source ORDER BY user_id NULLS LAST, amount NULLS LAST "
                 "LIMIT 2 + 1 OFFSET (2 * 1); SELECT 9 LIMIT CAST(1 AS INT); "
                 "SELECT user_id FROM slice_source LIMIT 1 - 1",
                 ["1\t6", "2\t10", "2\t" + r"\N", "9"]),
                ("TABLE `slice_source` ORDER BY user_id, amount LIMIT 1; "
                 "WITH t AS (SELECT 2 AS k) TABLE t UNION ALL SELECT 1 ORDER BY k; "
                 "DESC QUERY TABLE slice_source",
                 [r"\N" + "\t7", "1", "2", "user_id\tbigint\t" + r"\N", "amount\tbigint\t" + r"\N"]),
                ("SELECT user_id, amount FROM slice_source ORDER BY aLl NULLS LAST LIMIT 3; "
                 "SELECT user_id, amount FROM slice_source ORDER BY ALL DESC NULLS FIRST LIMIT 2; "
                 "SELECT amount, user_id AS `ALL` FROM slice_source ORDER BY all LIMIT 1",
                 ["0\t50", "1\t4", "1\t6", r"\N" + "\t7", "4\t12", "7\t" + r"\N"]),
                ("SELECT 3 AS x, 4 AS y UNION ALL SELECT 1, 2 ORDER BY ALL",
                 ["1\t2", "3\t4"]),
                ("SELECT LENGTH('é😀 '), LEN(''), CHAR_LENGTH('é'), CHARACTER_LENGTH('😀'), "
                 "OCTET_LENGTH('é😀 '), BIT_LENGTH('é😀 '), LENGTH(NULL); "
                 "DESC QUERY SELECT LENGTH('a') AS n; "
                 "SELECT COUNT(*) FROM slice_source WHERE LENGTH(CASE WHEN user_id = 1 "
                 "THEN 'é' ELSE '' END) = 1",
                 ["3\t0\t1\t1\t7\t56\t" + r"\N", "n\tint\t" + r"\N", "2"]),
                ("SELECT INSTR('é😀A', 'A'), INSTR('abc', 'z'), INSTR('abc', ''), INSTR(NULL, 'a'); "
                 "SELECT REPLACE('é😀é', 'é', 'X'), REPLACE('ababa', 'a'), REPLACE('abc', '', 'X'), "
                 "REPLACE('abc', 'a', NULL); DESC QUERY SELECT INSTR('ab', 'b') AS n, "
                 "REPLACE('ab', 'b') AS s",
                 ["3\t0\t1\t" + r"\N", "X😀X\tbb\tabc\t" + r"\N",
                  "n\tint\t" + r"\N", "s\tstring\t" + r"\N"]),
                ("SET spark.sql.binaryOutputStyle=hex; SELECT X'4142', X'00FF', X'abc' = X'0ABC', X'61' <> X'6100', "
                 "LENGTH(X'00FF'), OCTET_LENGTH(X'abc'), BIT_LENGTH(X''), OCTET_LENGTH(CAST(NULL AS BINARY)); "
                 "DESC QUERY SELECT X'00FF' AS bytes; "
                 "SELECT CAST('é😀' AS BINARY), CAST(r'\\x41' AS BINARY), 'abc' :: binary, "
                 "CAST(X'0123' AS BINARY), CAST(NULL AS BINARY)",
                 ["spark.sql.binaryOutputStyle\tHEX", "4142\t00FF\ttrue\ttrue\t2\t2\t0\t" + r"\N",
                  "bytes\tbinary\t" + r"\N",
                  "C3A9F09F9880\t5C783431\t616263\t0123\t" + r"\N"]),
                ("SET spark.sql.binaryOutputStyle=HEX; "
                 "SELECT k, CAST(s AS BINARY), OCTET_LENGTH(s::BINARY) "
                 "FROM VALUES (1, 'é😀'), (2, r'\\x41'), (3, ''), (4, NULL) AS t(k, s) ORDER BY k",
                 ["spark.sql.binaryOutputStyle\tHEX", "1\tC3A9F09F9880\t6", "2\t5C783431\t4",
                  "3\t\t0", "4\t" + r"\N" + "\t" + r"\N"]),
                ("SET spark.sql.binaryOutputStyle=BASIC; SELECT X'4180FF', X''; "
                 "SET spark.sql.binaryOutputStyle=BASE64; SELECT X'00FF', X'ABCDEF'; "
                 "SET spark.sql.binaryOutputStyle=HEX_DISCRETE; SELECT X'00FF', X''; "
                 "SET spark.sql.binaryOutputStyle=UTF-8; SELECT X'C3A900FF'; "
                 "RESET spark.sql.binaryOutputStyle; SELECT X'41E282', X'09'; SET spark.sql.binaryOutputStyle",
                 ["spark.sql.binaryOutputStyle\tBASIC", "[65, -128, -1]\t[]",
                  "spark.sql.binaryOutputStyle\tBASE64", "AP8\tq83v",
                  "spark.sql.binaryOutputStyle\tHEX_DISCRETE", "[00 FF]\t[]",
                  "spark.sql.binaryOutputStyle\tUTF-8", "é" + r"\0" + "�",
                  "A�\t" + r"\t", "spark.sql.binaryOutputStyle\t<undefined>"]),
                ("SELECT CONCAT() AS empty, CONCAT('a', 'é', 12, true), CONCAT('x', NULL, 'y'), "
                 "'a' || 'b' || (2 * 3), 'x' || NULL; "
                 "SET spark.sql.binaryOutputStyle=HEX; SELECT CONCAT(X'00', X'ff', X'01'), X'01' || X'02', "
                 "CONCAT(X'01', CAST(NULL AS BINARY)); "
                 "SELECT COUNT(*) FROM slice_source WHERE CONCAT('id=', user_id) = 'id=2'",
                 ["\taé12true\t" + r"\N" + "\tab6\t" + r"\N",
                  "spark.sql.binaryOutputStyle\tHEX", "00FF01\t0102\t" + r"\N", "2"]),
                ("SELECT CONCAT_WS('-', 'é', NULL, '', 12, TRUE), CONCAT_WS(NULL, 'x'), "
                 "CONCAT_WS(':'), CONCAT_WS(':', NULL, NULL), CONCAT_WS(2, 'a', 'b'); "
                 "SELECT COUNT(*) FROM slice_source WHERE CONCAT_WS('-', 'id', user_id) = 'id-2'",
                 ["é--12-true\t" + r"\N" + "\t\t\ta2b", "2"]),
                ("SELECT TRIM('  x  '), TRIM(' x '), TRIM(BOTH FROM ' a '), "
                 "TRIM(LEADING 'xyz' FROM 'zzzytestxyz'), TRIM(TRAILING 'xyz' FROM 'xyztestxxzx'), "
                 "TRIM('花' FROM '花花世界花'), TRIM('x', 'xxax'), BTRIM('xxax', 'x'), "
                 "LTRIM('x', 'xxax'), RTRIM('x', 'xxax'), TRIM(NULL FROM 'abc'); "
                 "SELECT COUNT(*) FROM slice_source WHERE TRIM(LEADING '0' FROM CONCAT('00', user_id)) = '2'",
                 ["x\t x \ta\ttestxyz\txyztest\t世界\ta\ta\tax\txxa\t" + r"\N", "2"]),
                ("SELECT 'abc' LIKE 'a%c', 'ABC' NOT LIKE 'a%', 'é😀' LIKE '__', "
                 r"'a_b' LIKE r'a\_b', 'a%b' LIKE 'a!%b' ESCAPE '!', "
                 "NULL NOT LIKE 'a%', ('abc' LIKE NULL) IS NULL; "
                 "SELECT COUNT(*) FROM slice_source WHERE CONCAT('id=', user_id) LIKE 'id=_' "
                 "AND CONCAT('id=', user_id) NOT LIKE 'id=3'",
                 ["true\ttrue\ttrue\ttrue\ttrue\t" + r"\N" + "\ttrue", "7"]),
                ("SELECT LIKE('a%b', 'a!%b', '!'), LIKE('é😀', '__'), LIKE('abc', 'd%'), "
                 "LIKE(NULL, 'a%'), NOT LIKE('abc', 'z%'); "
                 "SELECT COUNT(*) FROM slice_source WHERE LIKE(CONCAT('id=', user_id), 'id=2')",
                 ["true\ttrue\tfalse\t" + r"\N" + "\ttrue", "2"]),
                ("SELECT 'a%b' LIKE 'a字%b' ESCAPE '字', LIKE('a_b', 'aé_b', 'é'), "
                 "'a字b' NOT LIKE 'a字字b' ESCAPE '字', "
                 r"r'a\b' LIKE r'a\b' ESCAPE '字', 'x' LIKE NULL ESCAPE '字'",
                 ["true\ttrue\tfalse\ttrue\t" + r"\N"]),
                ("SELECT SUBSTRING('abc', 0, 2), SUBSTR('abc' FROM -5 FOR 3), "
                 "SUBSTRING('abc', 2, -1), SUBSTR('café😀' FROM -2), SUBSTR('abc', NULL, 2), "
                 "LEFT('é😀z', '2'), RIGHT('é😀z', 2), LEFT('abc', -2), RIGHT('abc', -2), "
                 "RIGHT('abc', NULL); "
                 "SELECT COUNT(*) FROM slice_source WHERE SUBSTR(CONCAT('xx', user_id), 3, 1) = '2'; "
                 "SELECT COUNT(*) FROM slice_source WHERE SUBSTR('012345', CAST(user_id AS INT), 1) = '1'",
                 ["ab\ta\t\té😀\t" + r"\N" + "\té😀\t😀z\t\t\t" + r"\N", "2", "2"]),
                ("SELECT POSITION('bar' IN 'foobarbar'), POSITION('bar', 'foobarbar', 5), "
                 "LOCATE('😀', 'é😀x😀', '3'), LOCATE('', 'abc', 99), LOCATE('z', 'abc', 99), "
                 "LOCATE(NULL, NULL, NULL), LOCATE(NULL, 'abc', 0), LOCATE('a', 'abc', 0); "
                 "SELECT COUNT(*) FROM slice_source WHERE LOCATE('a', 'aba', CAST(user_id AS INT)) = 3",
                 ["4\t7\t4\t1\t0\t0\t" + r"\N" + "\t0", "4"]),
                ("SELECT LPAD('é', 4, '😀x'), RPAD('é', 4, '😀x'), LPAD('a', 3), RPAD('a', 3), "
                 "LPAD('abc', 5, ''), RPAD('abc', 2, ''), LPAD('abc', -1, ''), LPAD('abc', 2, NULL), "
                 "REPEAT('é😀', 2), REPEAT('x', -1), SPACE('2'), SPACE(NULL); "
                 "SELECT COUNT(*) FROM slice_source WHERE user_id = 2 AND "
                 "LPAD('x', 3, CASE WHEN amount IS NULL THEN '' ELSE '#' END) = 'x'",
                 ["😀x😀é\té😀x😀\t  a\ta  \tabc\tab\t\t" + r"\N" + "\té😀é😀\t\t  \t" + r"\N", "1"]),
                ("SELECT ASCII(''), ASCII('é😀'), ASCII('😀é'), ASCII(NULL), "
                 "CHR('233'), CHAR(321), CHR(256), CHR(-1), CHR(NULL), CHR(9223372036854775807L); "
                 "SELECT COUNT(*) FROM slice_source WHERE CHR(user_id) = CHR(2); "
                 "SELECT COUNT(*) FROM slice_source WHERE CHR(amount) = ''",
                 ["0\t233\t128512\t" + r"\N" + "\té\tA\t" + r"\0" + "\t\t" + r"\N" + "\tÿ", "2", "1"]),
                ("SELECT STARTSWITH('é😀a', 'é😀'), STARTSWITH('é😀a', '😀a'), "
                 "ENDSWITH('é😀a', '😀a'), ENDSWITH('a', 'longer'), CONTAINS('é😀a', '😀'), "
                 "CONTAINS(12, '1'), CONTAINS('Ab', 'a'), STARTSWITH('', ''), ENDSWITH('x', ''), "
                 "CONTAINS(NULL, 'x'), ENDSWITH('x', NULL); "
                 "SELECT COUNT(*) FROM slice_source WHERE STARTSWITH(CONCAT('id/', user_id), 'id/') "
                 "AND ENDSWITH(CONCAT('id/', user_id), '2')",
                 ["true\tfalse\ttrue\tfalse\ttrue\ttrue\tfalse\ttrue\ttrue\t" + r"\N" + "\t" + r"\N", "2"]),
                ("SELECT 'AbC' ILIKE ANY ('z%', 'a%'), 'AbC' ILIKE ALL ('a%', '%C'), "
                 "'AbC' NOT ILIKE SOME ('A%', 'z%'), 'AbC' ILIKE ANY ('z%', NULL), "
                 "'AbC' ILIKE ALL ('A%', NULL), 'AbC' NOT ILIKE ALL ('a%', 'z%')",
                 ["true\ttrue\ttrue\t" + r'\N' + "\t" + r'\N' + "\tfalse"]),
                ("SELECT 'abc' LIKE ANY ('z%', 'a%'), 'abc' LIKE SOME ('a%'), "
                 "'abc' LIKE ALL ('a%', '%c'), 'abc' NOT LIKE ANY ('a%', 'z%'), "
                 "'abc' NOT LIKE ALL ('a%', 'z%'), NOT ('abc' LIKE ANY ('a%', 'z%')), "
                 "'abc' LIKE ANY ('z%', NULL), 'abc' LIKE ALL ('a%', NULL), "
                 "'abc' LIKE ALL ('z%', NULL), NULL LIKE ANY ('a%', 'z%'); "
                 "SELECT COUNT(*) FROM slice_source WHERE CONCAT('id=', user_id) LIKE ANY ('id=2', CONCAT('id=', 4))",
                 ["true\ttrue\ttrue\ttrue\tfalse\tfalse\t" + r"\N" + "\t" + r"\N" + "\tfalse\t" + r"\N", "4"]),
                ("SELECT CAST(-128Y AS STRING), CAST(TRUE AS STRING), CAST(0.00000001 AS STRING), "
                 "LENGTH(12.340), INSTR(-123, 2), REPLACE('true/1', TRUE, 2); "
                 "SELECT COUNT(*) FROM slice_source WHERE LENGTH(amount) = 2",
                 ["-128\ttrue\t0.00000001\t6\t3\t2/1", "4"]),
                ("SELECT CAST(-0.10 AS STRING), CAST(0.00 AS STRING), "
                 "CAST(CAST(NULL AS DECIMAL(4, 2)) AS STRING), "
                 "CAST(CAST(0.25 AS DECIMAL(5, 2)) AS STRING), OCTET_LENGTH(-0.005)",
                 ["-0.10\t0.00\t" + r"\N" + "\t0.25\t6"]),
                ("SELECT * FROM (SELECT 1 AS x, 2 AS x) t; "
                 "WITH t(a, b) AS (SELECT 1 AS x, 2 AS x) SELECT b, a FROM t; "
                 "SELECT 1 AS x, 2 AS x UNION ALL SELECT 3, 4 ORDER BY 2; "
                 "DESC QUERY SELECT 1 AS x, 2 AS x UNION ALL SELECT 3, 4",
                 ["1\t2", "2\t1", "1\t2", "3\t4", "x\tint\t" + r"\N", "x\tint\t" + r"\N"]),
                ("SELECT 'a;b'; /* ; */ SELECT 8; -- comment ;", ["a;b", "8"]))
        # Each item already runs in a fresh CLI. Preserve statement order
        # inside an item and use the fixture's two reserved slots across items.
        with ThreadPoolExecutor(max_workers=2) as pool:
            for _ in pool.map(check_session_success, session_checks):
                pass
        # Spark 4.0.1 results/literals.sql.out describes each bare NULL as VOID.
        void_query = "select null, Null, nUll"
        for sql, expected in (
                (f"{void_query}; DESC QUERY {void_query}",
                 ["\t".join([r"\N"] * 3)] + ["NULL\tvoid\t" + r"\N"] * 3),
                ("SELECT NULL AS absent FROM slice_source WHERE user_id = 1; "
                 "DESC QUERY SELECT NULL AS absent, CAST(NULL AS BOOLEAN) AS flag",
                 [r"\N", r"\N", "absent\tvoid\t" + r"\N", "flag\tboolean\t" + r"\N"])):
            spark = subprocess.run([str(binary), 'frontend', 'spark-sql', '-e', sql], env=settings,
                                   capture_output=True, text=True, timeout=30)
            assert spark.returncode == 0 and spark.stdout.splitlines() == expected, (
                sql, expected, spark.stdout, spark.stderr)
        explained = subprocess.run(
            [str(binary), 'frontend', 'spark-sql', '-e', f"EXPLAIN {first}; SELECT 9"],
            env=settings, capture_output=True, text=True, timeout=30)
        assert explained.returncode == 0 and explained.stdout.startswith("planning_path native\n"), (
            explained.stdout, explained.stderr)
        assert explained.stdout.splitlines()[-1] == "9", explained.stdout
        def check_session_failure(case):
            sql, expected, error = case
            spark = run_metadata_sql(sql)
            assert spark.returncode != 0 and spark.stdout.splitlines() == expected and error in spark.stderr, (
                sql, expected, spark.stdout, spark.stderr)

        failure_checks = (
                ("EXPLAIN SELECT * FROM private_source", [], "source is not authorized"),
                ("DESC QUERY SELECT * FROM private_source", [], "source is not authorized"),
                ("TABLE private_source", [], "source is not authorized"),
                ("FROM private_source SELECT *", [], "source is not authorized"),
                # Spark 4.0.1 SQLQueryTestSuite results/limit.sql.out and
                # CheckAnalysis.checkLimitLikeClause share SQLSTATE 42K0E.
                ("SELECT 9 LIMIT -1", [], "42K0E: [INVALID_LIMIT_LIKE_EXPRESSION.IS_NEGATIVE]"),
                ("SELECT 9 LIMIT CAST(NULL AS INT)", [], "42K0E: [INVALID_LIMIT_LIKE_EXPRESSION.IS_NULL]"),
                ("SELECT user_id FROM slice_source LIMIT user_id > 3", [],
                 "42K0E: [INVALID_LIMIT_LIKE_EXPRESSION.IS_UNFOLDABLE]"),
                ("SELECT 9 LIMIT true", [], "42K0E: [INVALID_LIMIT_LIKE_EXPRESSION.DATA_TYPE]"),
                ("SELECT 9 LIMIT 'a'", [], "42K0E: [INVALID_LIMIT_LIKE_EXPRESSION.DATA_TYPE]"),
                ("SELECT 9 LIMIT 2 > 1", [], "42K0E: [INVALID_LIMIT_LIKE_EXPRESSION.DATA_TYPE]"),
                ("SELECT 9 LIMIT 1L", [], "42K0E: [INVALID_LIMIT_LIKE_EXPRESSION.DATA_TYPE]"),
                ("SELECT 9 LIMIT 2147483647 + 1", [], "invalid LIMIT"),
                ("SELECT 9 OFFSET 1 - 2", [], "42K0E: [INVALID_LIMIT_LIKE_EXPRESSION.IS_NEGATIVE]"),
                ("SELECT 9 OFFSET CAST(NULL AS INT)", [], "42K0E: [INVALID_LIMIT_LIKE_EXPRESSION.IS_NULL]"),
                ("SELECT user_id FROM slice_source OFFSET user_id", [], "invalid OFFSET"),
                ("TABLE slice_source AS s", [], "unsupported syntax after statement"),
                ("SELECT x FROM (SELECT 1 AS x, 2 AS x) t", [], "ambiguous column: x"),
                ("SELECT t.x FROM (SELECT 1 AS x, 2 AS x) t", [], "ambiguous column: x"),
                ("SELECT __spark_output_1 FROM (SELECT 1 AS x, 2 AS x) t", [], "unknown column"),
                ("SELECT 1 AS x, 2 AS x UNION ALL SELECT 3, 4 ORDER BY x", [], "ambiguous ORDER BY name: x"),
                ("EXPLAIN EXTENDED SELECT 1", [], "unsupported EXPLAIN mode"),
                ("EXPLAIN LOGICAL SELECT 1", [], "42601: [INVALID_STATEMENT_OR_CLAUSE] The statement or clause: EXPLAIN LOGICAL is not valid."),
                ("SET ROLE other; SELECT 1", [], "42601: [INVALID_STATEMENT_OR_CLAUSE] The statement or clause: SET ROLE is not valid."),
                ("start /* comment */ transaction", [],
                 "42601: [INVALID_STATEMENT_OR_CLAUSE] The statement or clause: START TRANSACTION is not valid."),
                ("SELECT 7; COMMIT; SELECT 8", ["7"],
                 "42601: [INVALID_STATEMENT_OR_CLAUSE] The statement or clause: COMMIT is not valid."),
                ("ROLLBACK", [],
                 "42601: [INVALID_STATEMENT_OR_CLAUSE] The statement or clause: ROLLBACK is not valid."),
                ("DESCRIBE TABLE private_source", [], "source is not authorized"),
                ("DESC private_source amount", [], "source is not authorized"),
                ("DESC slice_source missing", [], "DESCRIBE column not found"),
                ("DESC EXTENDED slice_source", [], "extended DESCRIBE requires a column"),
                ("SHOW COLUMNS FROM private_source", [], "source is not authorized"),
                ("SHOW COLUMNS IN slice_source FROM private_schema", [], "source is not authorized"),
                ("SHOW COLUMNS IN showdb.slice_source FROM otherdb", [],
                 "42K05: [SHOW_COLUMNS_WITH_CONFLICT_NAMESPACE] SHOW COLUMNS with conflicting namespaces: `otherdb` != `showdb`."),
                ("SELECT 7 ORDER BY 2", [], "42805: [ORDER_BY_POS_OUT_OF_RANGE]"),
                ("SELECT LENGTH('x', 'y')", [], "too many arguments"),
                ("SELECT X'XuZ'", [], "invalid binary hex literal"),
                ("SELECT CAST(TRUE AS BINARY)", [], "CAST conversion is not supported"),
                ("SELECT CAST(1 AS BINARY)", [], "CAST conversion is not supported"),
                ("SELECT (123 :: byte) :: binary", [], "CAST conversion is not supported"),
                ("SELECT CONCAT_WS()", [], "CONCAT_WS requires a separator"),
                ("SELECT BTRIM('x', 'y', 'z')", [], "expected closing trim parenthesis"),
                ("SELECT 'abc' LIKE 'a%' ESCAPE '!!'", [], "LIKE ESCAPE requires one character"),
                ("SELECT 'abc' LIKE ANY ()", [], "[_LEGACY_ERROR_TEMP_0064] Expected something between '(' and ')'."),
                ("SELECT LIKE('abc', 'a%', '')", [], "LIKE ESCAPE requires one character"),
                ("SELECT LIKE('abc', 'a%', '😀')", [], "LIKE ESCAPE requires one character"),
                ("SELECT LIKE('abc', CONCAT('a', '%'), '字')", [], "non-ASCII LIKE ESCAPE requires a literal pattern"),
                ("SELECT 'abc' LIKE 'a字b' ESCAPE '字'", [], "invalid LIKE pattern escape"),
                ("SELECT LIKE('abc', 'a%', NULL)", [], "LIKE ESCAPE requires a string literal"),
                ("SELECT LIKE('abc')", [], "requires at least two arguments"),
                ("SELECT LEFT('abc', '1.2')", [], "invalid string slicing count"),
                ("SELECT LOCATE('a', 'abc', '1.2')", [], "invalid LOCATE start position"),
                ("SELECT RPAD('hi', 'invalid_length')", [], "invalid string length"),
                ("SELECT CHR('9223372036854775808')", [], "invalid CHR value"),
                ("SET spark.sql.binaryOutputStyle=octal", [], "invalid Spark SQL binary output style"),
                ("SELECT INSTR('x')", [], "requires at least two arguments"),
                ("SELECT REPLACE('x', 'y', 'z', 'w')", [], "too many arguments"),
                ("SELECT 1 AS x, 2 AS y ORDER BY ALL, x", [], "ORDER BY requires a projected name"),
                ("SELECT IDENTIFIER(a) FROM VALUES ('a') AS t(a)", [], "IDENTIFIER requires a constant STRING"),
                ("SELECT IDENTIFIER('unknown_function')()", [], "unknown function in IDENTIFIER"),
                ("SELECT IDENTIFIER('length')('a','b')", [], "too many arguments"),
                ("SELECT PI(1)", [], "PI and E take no arguments"),
                ("SELECT CEIL(2.5,NULL)", [], "NON_FOLDABLE_ARGUMENT"),
                ("SELECT ABS(true)", [], "ABS requires a numeric operand"),
                ("SELECT * FROM IDENTIFIER('private_source')", [], "source is not authorized"),
                ("SELECT * FROM IDENTIFIER('slice_source; SELECT 1')", [], "invalid source name in IDENTIFIER"),
                ("SELECT 1 AS a UNION ALL SELECT 2 AS b ORDER BY b + 1", [], "unknown column: b"),
                ("SELECT x FROM VALUES (1,2,3) AS t(x,`all`,`AlL`) ORDER BY ALL", [], "ambiguous column"),
                ("SELECT a FROM VALUES (1) AS t(a) ORDER BY missing.a", [], "unresolved ORDER BY column"),
                ("SELECT DISTINCT a FROM VALUES (1,2) AS t(a,b) ORDER BY t.b", [], "unresolved ORDER BY column"),
                ("SELECT DISTINCT x FROM (SELECT 1 AS x, 2 AS `all`) t ORDER BY ALL",
                 [], "ORDER BY ALL source column must be projected"),
                (f"SET {order}=wrong", [], "requires true or false"),
                ("SELECT 7; SELECT * FROM private_source; SELECT 8", ["7"], "source is not authorized"))
        with ThreadPoolExecutor(max_workers=2) as pool:
            for _ in pool.map(check_session_failure, failure_checks):
                pass
        for sql in ("SHOW COLUMNS FROM slice_source", f"EXPLAIN {first}", f"DESC QUERY {first}"):
            denied = subprocess.run([str(binary), 'frontend', 'spark-sql', '-e', sql],
                                    env=dict(settings, LEMO_SPARK_SQL_ROLE='unauthorized_role'),
                                    capture_output=True, text=True, timeout=30)
            assert denied.returncode != 0 and not denied.stdout, (sql, denied.stdout, denied.stderr)
    elif sys.argv[2:] == ["temporal"]:
        def run_sql(sql):
            return subprocess.run([str(binary), 'frontend', 'spark-sql', '-e', sql], env=settings,
                                  capture_output=True, text=True, timeout=30)
        try_timestamp = run_sql(
            "SELECT TRY_TO_TIMESTAMP('2016-12-31 00:12:00') = TIMESTAMP '2016-12-31 00:12:00', "
            "TRY_TO_TIMESTAMP('2016-12-31 abc') IS NULL, "
            "TRY_TO_TIMESTAMP('2019-02-29') IS NULL, TYPEOF(TRY_TO_TIMESTAMP(NULL)), "
            "TRY_TO_TIMESTAMP(1) = TIMESTAMP '1970-01-01 00:00:01', "
            "TRY_TO_TIMESTAMP(-1L) = TIMESTAMP '1969-12-31 23:59:59', "
            "TRY_TO_TIMESTAMP('2020-02-29', 'yyyy-MM-dd') = TIMESTAMP '2020-02-29', "
            "TRY_TO_TIMESTAMP('2020-2-29', 'yyyy-MM-dd') IS NULL, "
            "TRY_TO_TIMESTAMP('2019-02-29', 'yyyy-MM-dd') IS NULL, "
            "TRY_TO_TIMESTAMP('2020-02-29', NULL) IS NULL, "
            "TRY_TO_TIMESTAMP('12-31', 'MM-dd') = TIMESTAMP '1970-12-31', "
            "TRY_TO_TIMESTAMP('02-29', 'MM-dd') IS NULL, "
            "TRY_TO_TIMESTAMP('2-28', 'MM-dd') IS NULL; "
            "SET spark.sql.timestampType=TIMESTAMP_NTZ; "
            "SELECT TYPEOF(TRY_TO_TIMESTAMP('2020-02-29')), "
            "TRY_TO_TIMESTAMP('2020-02-29') = TIMESTAMP_NTZ '2020-02-29 00:00:00'")
        assert try_timestamp.returncode == 0 and try_timestamp.stdout.splitlines() == [
            "true\ttrue\ttrue\ttimestamp\ttrue\ttrue\ttrue\ttrue\ttrue\ttrue\ttrue\ttrue\ttrue", "spark.sql.timestampType\tTIMESTAMP_NTZ", "timestamp_ntz\ttrue",
        ], (try_timestamp.stdout, try_timestamp.stderr)
        division = run_sql(
            "SELECT 3 / 2, 2 + 9 / 3 * 2, 8 / 4 / 2, CAST(3 AS FLOAT) / 2, 3.0BD / 2D, "
            "NULL / 1, 1 / NULL, NULL / NULL, CAST(NULL AS DOUBLE) / 0, CAST('bad' AS DOUBLE) / NULL; "
            "SELECT x / y FROM VALUES (3, 2), (NULL, 2) AS t(x,y); "
            "DESCRIBE QUERY SELECT 3 / 2 AS ratio, 3 DIV 2 AS whole")
        assert division.returncode == 0 and division.stdout.splitlines() == [
            "1.5\t8.0\t1.0\t1.5\t1.5\t" + "\t".join([r"\N"] * 5),
            "1.5", r"\N", "ratio\tdouble\t" + r"\N", "whole\tbigint\t" + r"\N",
        ], (division.stdout, division.stderr)
        text_division = run_sql(
            "SELECT 4 / '2', 4.4 / '2', 4.4 / '2.2', '3.0' / '2.0', "
            "'4' / 2, CAST(NULL AS STRING) / 0, 'bad' / NULL; "
            "SELECT k, x / 2 FROM VALUES (1, '9'), (2, NULL) AS t(k,x) ORDER BY k; "
            "DESCRIBE QUERY SELECT 4 / '2' AS int_text, 4.4 / '2' AS decimal_text")
        assert text_division.returncode == 0 and text_division.stdout.splitlines() == [
            "2.0\t2.2\t2.0\t1.5\t2.0\t" + "\t".join([r"\N"] * 2),
            "1\t4.5", "2\t" + r"\N", "int_text\tdouble\t" + r"\N", "decimal_text\tdouble\t" + r"\N",
        ], (text_division.stdout, text_division.stderr)
        for sql in ("SELECT 4 / '1.5'", "SELECT 'bad' / 2D"):
            rejected_division = run_sql(sql)
            assert rejected_division.returncode != 0 and not rejected_division.stdout, (
                rejected_division.stdout, rejected_division.stderr)
        chained_division = run_sql(
            "SELECT x / y / z, x / (y / z), (x / y) / (z / y) "
            "FROM VALUES (24, 6, 2), (24, 6, NULL) AS t(x,y,z)")
        assert chained_division.returncode == 0 and chained_division.stdout.splitlines() == [
            "2.0\t8.0\t12.0", "\t".join([r"\N"] * 3),
        ], (chained_division.stdout, chained_division.stderr)
        for sql, diagnostic in (
            ("SELECT 1 / 0", "zero"),
            ("SELECT 1 / x FROM VALUES (-0.0D) AS t(x)", "zero"),
            ("SELECT 1.0BD / 3", "exact DECIMAL division is not supported"),
            ("SELECT TRUE / 2", "division requires numeric or STRING operands"),
        ):
            invalid_division = run_sql(sql)
            assert invalid_division.returncode != 0 and not invalid_division.stdout and (
                diagnostic in invalid_division.stderr.lower() if diagnostic == "zero"
                else diagnostic in invalid_division.stderr
            ), (invalid_division.stdout, invalid_division.stderr)
        datetime_promotion = run_sql(
            "SELECT TIMESTAMP_NTZ '2022-01-01 00:00:00' = DATE '2022-01-01', "
            "TIMESTAMP_NTZ '2022-01-01 00:00:00' > DATE '2022-01-01', "
            "TIMESTAMP_NTZ '2022-01-01 00:00:00' < DATE '2022-01-01', "
            "DATE '2022-01-01' < TIMESTAMP_NTZ '2022-01-01 00:00:00.000001'; "
            "SELECT CASE WHEN TRUE THEN DATE '2022-01-01' ELSE TIMESTAMP_NTZ '2022-01-02 01:02:03' END; "
            "SELECT d FROM VALUES (DATE '2022-01-01'), (TIMESTAMP_NTZ '2022-01-02 01:02:03') AS t(d) ORDER BY d; "
            "SELECT d FROM (SELECT DATE '2022-01-01' AS d UNION ALL "
            "SELECT TIMESTAMP_NTZ '2022-01-02 01:02:03' AS d) AS t ORDER BY d")
        assert datetime_promotion.returncode == 0 and datetime_promotion.stdout.splitlines() == [
            "true\tfalse\tfalse\ttrue", "2022-01-01 00:00:00",
            "2022-01-01 00:00:00", "2022-01-02 01:02:03",
            "2022-01-01 00:00:00", "2022-01-02 01:02:03",
        ], (datetime_promotion.stdout, datetime_promotion.stderr)
        atomic_comparison = run_sql(
            "SELECT ' ' = X'0020', ' ' >= X'001F', X'001F' > ' ', CAST(NULL AS STRING) = X'0020'; "
            "SELECT 'yes' = TRUE, FALSE <=> 'NO', DATE '2024-02-01' = ' 2024-2-1 ', "
            "CAST(NULL AS STRING) <=> CAST(NULL AS DATE); "
            "SELECT k FROM VALUES (1, '2024-02-01'), (2, '2023-12-31'), (3, NULL) AS t(k,d) "
            "WHERE d >= DATE '2024-01-01'")
        assert atomic_comparison.returncode == 0 and atomic_comparison.stdout.splitlines() == [
            "false\ttrue\tfalse\t" + r"\N", "true\ttrue\ttrue\ttrue", "1",
        ], (atomic_comparison.stdout, atomic_comparison.stderr)
        for sql in ("SELECT TRUE = 'unknown'", "SELECT FALSE = 'OFF'",
                    "SELECT DATE '2024-01-01' = '2023-02-29'"):
            invalid_atomic_comparison = run_sql(sql)
            assert invalid_atomic_comparison.returncode != 0 and not invalid_atomic_comparison.stdout, (
                invalid_atomic_comparison.stdout, invalid_atomic_comparison.stderr)
        exact_float = run_sql(
            "SELECT CAST(1.000000059604644775390625BD AS FLOAT) = CAST(1 AS FLOAT) AS midpoint, "
            "CAST(1.0000000596046447753906250001BD AS FLOAT) > CAST(1 AS FLOAT) AS above, "
            "'2147483648' > 2147483647, 1.25BD = '1.25'; "
            "SELECT value = 1.5D FROM VALUES ('1.5'), (NULL) AS t(value)")
        assert exact_float.returncode == 0 and exact_float.stdout.splitlines() == [
            "true\ttrue\ttrue\ttrue", "true", r"\N",
        ], (exact_float.stdout, exact_float.stderr)
        invalid_comparison = run_sql("SELECT 'bad' = 1")
        assert invalid_comparison.returncode != 0 and not invalid_comparison.stdout, invalid_comparison.stderr
        type_names = run_sql(
            "SELECT TYPEOF(NULL), TYPEOF(TRUE), TYPEOF(1Y), TYPEOF(1S), TYPEOF(1), TYPEOF(1L); "
            "SELECT TYPEOF(CAST(1.0 AS FLOAT)), TYPEOF(1.0D), TYPEOF(1.2), "
            "TYPEOF(DATE '1986-05-23'), TYPEOF(X'ABCD'), TYPEOF('SPARK'); "
            "SELECT TYPEOF(n), TYPEOF(s), TYPEOF(v) FROM VALUES "
            "(1, CAST(NULL AS STRING), NULL) AS t(n,s,v); "
            "SELECT TYPEOF(CAST('bad' AS INT)), TYPEOF(1 / 0)")
        assert type_names.returncode == 0 and type_names.stdout.splitlines() == [
            "void\tboolean\ttinyint\tsmallint\tint\tbigint",
            "float\tdouble\tdecimal(2,1)\tdate\tbinary\tstring",
            "int\tstring\tvoid", "int\tdouble",
        ], (type_names.stdout, type_names.stderr)
        unresolved_type = run_sql("SELECT TYPEOF(no_such_column)")
        assert unresolved_type.returncode != 0 and "unknown column: no_such_column" in unresolved_type.stderr, (
            unresolved_type.stdout, unresolved_type.stderr)
        unix_date = run_sql("SELECT UNIX_DATE(DATE('1970-01-01')), UNIX_DATE(DATE('2020-12-04')), UNIX_DATE(NULL); "
                            "SELECT UNIX_DATE(d) AS days FROM VALUES "
                            "(DATE '1969-12-31'), (DATE '1970-01-02') AS t(d) ORDER BY days; "
                            "DESC QUERY SELECT UNIX_DATE(NULL) AS days")
        assert unix_date.returncode == 0 and unix_date.stdout.splitlines() == [
            "0\t18600\t" + r"\N", "-1", "1", "days\tint\t" + r"\N",
        ], (unix_date.stdout, unix_date.stderr)
        unix_date_string = run_sql("SELECT UNIX_DATE('1970-01-01')")
        assert unix_date_string.returncode != 0 and "UNIX_DATE requires DATE" in unix_date_string.stderr, (
            unix_date_string.stdout, unix_date_string.stderr)
        from_unix_date = run_sql(
            "SELECT DATE_FROM_UNIX_DATE(0), DATE_FROM_UNIX_DATE(1000), DATE_FROM_UNIX_DATE(NULL); "
            "SELECT DATE_FROM_UNIX_DATE(-1S), DATE_FROM_UNIX_DATE('1'); "
            "SELECT UNIX_DATE(DATE_FROM_UNIX_DATE(n)) AS days FROM VALUES (-1000), (1000) AS t(n) ORDER BY days")
        assert from_unix_date.returncode == 0 and from_unix_date.stdout.splitlines() == [
            "1970-01-01\t1972-09-27\t" + r"\N", "1969-12-31\t1970-01-02", "-1000", "1000",
        ], (from_unix_date.stdout, from_unix_date.stderr)
        for argument, error in (("1L", "requires INT"), ("1.5", "requires INT"), ("'bad'", "to INT32")):
            invalid = run_sql(f"SELECT DATE_FROM_UNIX_DATE({argument})")
            assert invalid.returncode != 0 and error in invalid.stderr, (invalid.stdout, invalid.stderr)
        last_day = run_sql("SELECT LAST_DAY('2000-02-01'), LAST_DAY(DATE '1900-02-04'), LAST_DAY(NULL); "
                           "SELECT k, LAST_DAY(d) FROM VALUES (1, DATE '2024-02-01'), (2, NULL), "
                           "(3, DATE '2024-12-01') AS t(k,d) ORDER BY k; "
                           "SELECT k, CAST(s AS DATE), LAST_DAY(s) FROM VALUES (1, ' 2024-2-1 '), "
                           "(2, NULL), (3, '1900-02-02'), (4, '2024'), (5, '2024-2'), "
                           "(6, '+2024-2-3T15:45:00'), (7, '+0002024-2') AS t(k,s) ORDER BY k; "
                           "SELECT CAST('+0002024-2' AS DATE); "
                           "SELECT TO_DATE(s), DATE(s) FROM VALUES ('2024-2') AS t(s); "
                           "SELECT TO_DATE(NULL), TO_DATE(TIMESTAMP_NTZ '2024-2-3 12:34:56'); "
                           "SELECT MAKE_DATE(2019, 1, 1), MAKE_DATE(12, 12, 12), MAKE_DATE('2024', 2, 29); "
                           "select make_date(999999, 3, 18), make_date(-1, 1, 28); "
                           "SELECT MAKE_DATE(0, 2, 29), MAKE_DATE(10000, 1, 1); "
                           "SELECT CAST(MAKE_DATE(-1, 1, 28) AS STRING), STRING(MAKE_DATE(0, 2, 29)), "
                           "STRING(MAKE_DATE(999999, 3, 18)), STRING(CAST(NULL AS DATE)); "
                           "SELECT DATE '-0001-1-28', CAST('+999999-03-18' AS DATE); "
                           "SELECT k, DATE(s) FROM VALUES (1,'-0001-1-28'), (2,'+999999-03-18'), "
                           "(3,'0000-02-29') AS t(k,s) ORDER BY k; "
                           "SELECT k, DATE_ADD(s, 1), DATE_SUB(s, 1), DATEDIFF(s, DATE '2024-02-01') "
                           "FROM VALUES (1,'2024-02-29'), (2,NULL) AS t(k,s) ORDER BY k; "
                           "SELECT k, DATE_ADD(DATE '2024-02-29', n), DATE_SUB(DATE '2024-02-29', n) "
                           "FROM VALUES (1, ' +2 '), (2, '-1'), (3, NULL) AS t(k,n) ORDER BY k; "
                           "SELECT DATEDIFF(MAKE_DATE(5000000,1,1), MAKE_DATE(-5000000,1,1)), "
                           "DATE_DIFF(MAKE_DATE(-5000000,1,1), MAKE_DATE(5000000,1,1)), "
                           "DATEDIFF(NULL, CAST('bad date' AS DATE)); "
                           "SELECT k, MAKE_DATE(y, 2, 1) FROM VALUES (1, 2024), (2, NULL) AS t(k,y) ORDER BY k")
        assert last_day.returncode == 0 and last_day.stdout.splitlines() == [
            "2000-02-29\t1900-02-28\t" + r"\N", "1\t2024-02-29", "2\t" + r"\N", "3\t2024-12-31",
            "1\t2024-02-01\t2024-02-29", "2\t" + r"\N" + "\t" + r"\N", "3\t1900-02-02\t1900-02-28",
            "4\t2024-01-01\t2024-01-31", "5\t2024-02-01\t2024-02-29", "6\t2024-02-03\t2024-02-29",
            "7\t2024-02-01\t2024-02-29", "2024-02-01", "2024-02-01\t2024-02-01", r"\N" + "\t2024-02-03",
            "2019-01-01\t0012-12-12\t2024-02-29", "+999999-03-18\t-0001-01-28",
            "0000-02-29\t+10000-01-01", "-0001-01-28\t0000-02-29\t+999999-03-18\t" + r"\N",
            "-0001-01-28\t+999999-03-18", "1\t-0001-01-28", "2\t+999999-03-18", "3\t0000-02-29",
            "1\t2024-03-01\t2024-02-28\t28", "2\t" + "\t".join([r"\N"] * 3),
            "1\t2024-03-02\t2024-02-27", "2\t2024-02-28\t2024-03-01", "3\t" + r"\N" + "\t" + r"\N",
            "-642542296\t642542296\t" + r"\N",
            "1\t2024-02-01", "2\t" + r"\N",
        ], (last_day.stdout, last_day.stderr)
        invalid_days = run_sql("SELECT DATE_ADD(DATE '2024-02-29', n) FROM VALUES ('1.5') AS t(n)")
        assert invalid_days.returncode != 0 and "to INT32" in invalid_days.stderr, invalid_days.stderr
        null_date = run_sql("SELECT DATE_ADD(NULL, 'bad'), DATE_SUB(NULL, 'bad'); "
                            "SELECT k, DATE_ADD(d, n), DATE_SUB(d, n) FROM VALUES "
                            "(1, NULL, 'bad'), (2, DATE '2024-02-29', '1') AS t(k,d,n) ORDER BY k")
        assert null_date.returncode == 0 and null_date.stdout.splitlines() == [
            r"\N" + "\t" + r"\N", "1\t" + r"\N" + "\t" + r"\N", "2\t2024-03-01\t2024-02-28",
        ], (null_date.stdout, null_date.stderr)
        for invalid_sql in (
                *(f"SELECT LAST_DAY(s) FROM VALUES ('{invalid_date}'), ('2024-02-01') AS t(s)"
                  for invalid_date in ("1900-02-29", "infinity", "2024-02T15:45:00")),
                "SELECT MAKE_DATE(2000, 13, 1)", "SELECT MAKE_DATE(1900, 2, 29)"):
            invalid = run_sql(invalid_sql)
            assert invalid.returncode != 0 and "date" in invalid.stderr.lower(), invalid.stderr
        for query in (
                ("SELECT user_id, COUNT(*) OVER (ORDER BY CAST(user_id AS DOUBLE) NULLS FIRST "
                 "RANGE BETWEEN CURRENT ROW AND 2.5 FOLLOWING) FROM slice_source"),
                ("SELECT user_id, COUNT(*) OVER w FROM slice_source WINDOW w AS "
                 "(ORDER BY CAST(user_id AS DOUBLE) DESC NULLS LAST RANGE BETWEEN 1 PRECEDING AND .5 FOLLOWING)")):
            expected = sorted("\t".join(r"\N" if value is None else str(value) for value in row)
                              for row in db.execute(query).fetchall())
            spark = run_sql(query)
            assert spark.returncode == 0 and sorted(spark.stdout.splitlines()) == expected, (
                query, expected, spark.stdout, spark.stderr)
        sql = ("SELECT user_id, COUNT(*) OVER (ORDER BY k NULLS FIRST "
               "RANGE BETWEEN CURRENT ROW AND .5 FOLLOWING) FROM "
               "(SELECT user_id, CASE user_id WHEN 0 THEN 1F WHEN 1 THEN 1.5F ELSE 1.500001F END AS k "
               "FROM slice_source WHERE user_id <= 2) t ORDER BY user_id")
        spark = subprocess.run([str(binary), 'frontend', 'spark-sql', '-e', sql], env=settings,
                               capture_output=True, text=True, timeout=30)
        assert spark.returncode == 0 and spark.stdout.splitlines() == [
            "0\t3", "1\t4", "1\t4", "2\t2", "2\t2"], (sql, spark.stdout, spark.stderr)
        sql = ("SELECT d, MAX(d) OVER (ORDER BY d RANGE BETWEEN CURRENT ROW AND 2 FOLLOWING) AS latest "
               "FROM (SELECT DATE_ADD(DATE '2024-02-28', CAST(user_id AS INT)) AS d FROM slice_source) t "
               "ORDER BY d")
        expected = [
            "\t".join([r"\N"] * 2), "2024-02-28\t2024-03-01",
            *["2024-02-29\t2024-03-02"] * 2, *["2024-03-01\t2024-03-03"] * 2,
            *["2024-03-02\t2024-03-03"] * 2, *["2024-03-03\t2024-03-03"] * 2,
        ]
        spark = run_sql(sql)
        assert spark.returncode == 0 and spark.stdout.splitlines() == expected, (
            sql, expected, spark.stdout, spark.stderr)
        interval_sql = sql.replace("2 FOLLOWING", "INTERVAL 2 DAYS FOLLOWING")
        timestamp_sql = interval_sql.replace(
            "DATE_ADD(DATE '2024-02-28', CAST(user_id AS INT)) AS d",
            "CAST(DATE_ADD(DATE '2024-02-28', CAST(user_id AS INT)) AS TIMESTAMP_NTZ) AS d")

        def timestamp_rows(rows):
            return ["\t".join(value if value == r"\N" else value + " 00:00:00" for value in row.split("\t"))
                    for row in rows]

        for temporal_sql, temporal_rows in (
                (interval_sql, expected),
                (timestamp_sql, timestamp_rows(expected)),
                (timestamp_sql.replace("2 DAYS", "1 DAY 24 HOURS"), timestamp_rows(expected)),
                (timestamp_sql.replace("2 DAYS", "1 DAY 23 HOURS 59 MINUTES 59 SECONDS"), timestamp_rows([
                    "\t".join([r"\N"] * 2), "2024-02-28\t2024-02-29",
                    *["2024-02-29\t2024-03-01"] * 2, *["2024-03-01\t2024-03-02"] * 2,
                    *["2024-03-02\t2024-03-03"] * 2, *["2024-03-03\t2024-03-03"] * 2,
                ]))):
            spark = run_sql(temporal_sql)
            assert spark.returncode == 0 and spark.stdout.splitlines() == temporal_rows, (
                temporal_sql, temporal_rows, spark.stdout, spark.stderr)
        invalid_interval = ("SELECT COUNT(*) OVER (ORDER BY user_id RANGE INTERVAL 1 DAY PRECEDING) "
                            "FROM slice_source")
        spark = run_sql(invalid_interval)
        assert spark.returncode != 0 and "interval RANGE requires DATE or TIMESTAMP_NTZ" in spark.stderr, (
            invalid_interval, spark.stdout, spark.stderr)
        for invalid, error in (
                (interval_sql.replace("2 DAYS", "48 HOURS"), "DATE RANGE interval must use only DAY"),
                (timestamp_sql.replace("2 DAYS", "9223372036854775807 SECONDS"), "day-time interval exceeds Spark range"),
                (timestamp_sql.replace("CURRENT ROW AND INTERVAL 2 DAYS FOLLOWING",
                                       "INTERVAL 25 HOURS FOLLOWING AND INTERVAL 1 DAY FOLLOWING"),
                 "invalid window frame boundary order")):
            spark = run_sql(invalid)
            assert spark.returncode != 0 and error in spark.stderr, (invalid, spark.stdout, spark.stderr)
        invalid = sql.replace("2 FOLLOWING", "2L FOLLOWING")
        spark = run_sql(invalid)
        assert spark.returncode != 0 and "DATE RANGE offset must have type INT" in spark.stderr, (
            invalid, spark.stdout, spark.stderr)
        month_sql = (
            "SELECT d, MAX(d) OVER (ORDER BY d RANGE BETWEEN CURRENT ROW AND INTERVAL 1 MONTH FOLLOWING) "
            "FROM (SELECT CASE user_id WHEN 0 THEN DATE '2024-01-31' WHEN 1 THEN DATE '2024-02-29' "
            "WHEN 2 THEN DATE '2024-03-01' WHEN 3 THEN DATE '2024-03-30' WHEN 4 THEN DATE '2024-03-31' "
            "ELSE CAST(NULL AS DATE) END AS d FROM slice_source) t ORDER BY d")
        month_expected = ["\t".join([r"\N"] * 2), "2024-01-31\t2024-02-29",
                          *["2024-02-29\t2024-03-01"] * 2, *["2024-03-01\t2024-03-31"] * 2,
                          *["2024-03-30\t2024-03-31"] * 2, *["2024-03-31\t2024-03-31"] * 2]
        for interval in ("1 MONTH", "'0-1' YEAR TO MONTH"):
            query = month_sql.replace("INTERVAL 1 MONTH", f"INTERVAL {interval}")
            spark = run_sql(query)
            assert spark.returncode == 0 and spark.stdout.splitlines() == month_expected, (
                query, month_expected, spark.stdout, spark.stderr)
        long_month = timestamp_sql.replace("2 DAYS", "1 YEAR 1 MONTH")
        numeric_month = run_sql(long_month)
        quoted_month = run_sql(long_month.replace("1 YEAR 1 MONTH", "'1-1' YEAR TO MONTH"))
        assert numeric_month.returncode == quoted_month.returncode == 0 and (
            numeric_month.stdout == quoted_month.stdout), (numeric_month.stderr, quoted_month.stderr)
        for interval, error in (("'1-12' YEAR TO MONTH", "invalid YEAR TO MONTH interval"),
                                ("1 MONTH 1 DAY", "cannot mix year-month and day-time units")):
            invalid = month_sql.replace("INTERVAL 1 MONTH", f"INTERVAL {interval}")
            spark = run_sql(invalid)
            assert spark.returncode != 0 and error in spark.stderr, (invalid, spark.stdout, spark.stderr)
        micros_sql = (
            "SELECT user_id, COUNT(*) OVER (ORDER BY t RANGE BETWEEN CURRENT ROW AND "
            "INTERVAL .000001999 SECONDS FOLLOWING) AS n FROM "
            "(SELECT user_id, CASE user_id WHEN 0 THEN TIMESTAMP_NTZ '2024-01-01 23:59:59.999999' "
            "WHEN 1 THEN TIMESTAMP_NTZ '2024-01-02 00:00:00' "
            "ELSE TIMESTAMP_NTZ '2024-01-02 00:00:00.000001' END AS t "
            "FROM slice_source WHERE user_id <= 2) s ORDER BY user_id")
        for seconds in (".000001999", "0.000001", "-.000001"):
            query = micros_sql.replace(".000001999 SECONDS FOLLOWING", f"{seconds} SECONDS " +
                                       ("PRECEDING" if seconds.startswith("-") else "FOLLOWING"))
            spark = run_sql(query)
            assert spark.returncode == 0 and spark.stdout.splitlines() == [
                "0\t3", "1\t4", "1\t4", "2\t2", "2\t2"], (query, spark.stdout, spark.stderr)
        for interval in ("'0 0:0:0.000001999' DAY TO SECOND", "'0:0:0.000001' HOUR TO SECOND",
                         "'0:0.000001' MINUTE TO SECOND"):
            query = micros_sql.replace(".000001999 SECONDS", interval)
            spark = run_sql(query)
            assert spark.returncode == 0 and spark.stdout.splitlines() == [
                "0\t3", "1\t4", "1\t4", "2\t2", "2\t2"], (query, spark.stdout, spark.stderr)
        for interval in ("'1 24' DAY TO HOUR", "'1:60' HOUR TO MINUTE", "'1:60' MINUTE TO SECOND"):
            invalid = micros_sql.replace(".000001999 SECONDS", interval)
            spark = run_sql(invalid)
            assert spark.returncode != 0 and "quoted day-time interval field out of range" in spark.stderr, (
                invalid, spark.stdout, spark.stderr)
        for interval, error in ((".5 MINUTES", "only interval SECOND can have a fractional part"),
                                ("0.0000010001 SECONDS", "at most nine fractional digits")):
            invalid = micros_sql.replace(".000001999 SECONDS", interval)
            spark = run_sql(invalid)
            assert spark.returncode != 0 and error in spark.stderr, (invalid, spark.stdout, spark.stderr)
        for sql, expected in (
                ("SELECT DATE '2024-2-29T12:00:00', DATE'0015', DATE ' +2000-2 ', "
                 "DATE '2024-12-31' > DATE '2024-1-1'; "
                 "DESC QUERY SELECT DATE '0001-1-1' AS d; "
                 "SELECT date FROM (SELECT DATE '2023-6-2' AS date) t",
                 ["2024-02-29\t0015-01-01\t2000-02-01\ttrue", "d\tdate\t" + r"\N", "2023-06-02"]),
                ("SELECT TRUNC(d, f) AS d FROM VALUES "
                 "(1, '2024-05-19', 'week'), (2, '2024-02-29', 'Mm'), "
                 "(3, '2024-05-19', 'quarter'), (4, '2024-05-19', 'yy'), "
                 "(5, '2024-05-19', 'day'), (6, '2024-05-19', ' week '), "
                 "(7, NULL, 'month'), (8, '2024-05-19', NULL) AS t(k,d,f) ORDER BY k; "
                 "DESC QUERY SELECT TRUNC(TIMESTAMP_NTZ '2024-05-19 12:30:00', 'MON') AS d",
                 ["2024-05-13", "2024-02-01", "2024-04-01", "2024-01-01",
                  r"\N", r"\N", r"\N", r"\N", "d\tdate\t" + r"\N"]),
                ("SELECT ADD_MONTHS(d, m) FROM VALUES "
                 "(1, DATE '2024-01-31', 1), (2, DATE '2023-03-31', -1), "
                 "(3, DATE '2024-02-29', 1), (4, DATE '0000-01-31', -1), "
                 "(5, DATE '2024-12-31', 2), (6, NULL, 2), "
                 "(7, DATE '2024-01-31', NULL) AS t(k,d,m) ORDER BY k; "
                 "SELECT ADD_MONTHS('2024-01-31', ' +1 '), ADD_MONTHS(DATE '2024-01-31', 1L); "
                 "DESC QUERY SELECT ADD_MONTHS(DATE '2024-01-31', 1) AS d",
                 ["2024-02-29", "2023-02-28", "2024-03-29", "-0001-12-31", "2025-02-28",
                  r"\N", r"\N", "2024-02-29\t2024-02-29", "d\tdate\t" + r"\N"]),
                ("SELECT TIMESTAMP_NTZ '2016-12-31', TIMESTAMP_NTZ '2024-2-29T1:2:3.123456789', "
                 "TIMESTAMP_NTZ '2024-2-29 1:2', CAST(NULL AS TIMESTAMP_NTZ); "
                 "DESC QUERY SELECT TIMESTAMP_NTZ '2024-01-01' AS t",
                 ["2016-12-31 00:00:00\t2024-02-29 01:02:03.123456\t2024-02-29 01:02:00\t" + r"\N",
                  "t\ttimestamp_ntz\t" + r"\N"]),
                ("SELECT CAST(DATE '0015' AS STRING), "
                 "CAST(TIMESTAMP_NTZ '2024-02-29T1:2:3.100000' AS STRING), "
                 "CAST(TIMESTAMP_NTZ '1969-12-31 23:59:59.999999' AS DATE), "
                 "CAST(DATE '2024-02-29' AS TIMESTAMP_NTZ), LENGTH(DATE '2024-2-29'), "
                 "CAST(CAST(NULL AS TIMESTAMP_NTZ) AS STRING)",
                 ["0015-01-01\t2024-02-29 01:02:03.1\t1969-12-31\t2024-02-29 00:00:00\t10\t" + r"\N"]),
                ("SELECT YEAR(DATE '1500-1-1'), QUARTER(DATE '2024-4-1'), "
                 "MONTH(TIMESTAMP_NTZ '1582-10-15 13:10:15'), DAY(DATE '2024-2-29'), "
                 "DAYOFMONTH(DATE '2024-2-29'), DAYOFYEAR(DATE '2024-12-31'), YEAR(NULL); "
                 "DESC QUERY SELECT YEAR(DATE '2024') AS y",
                 ["1500\t2\t10\t29\t29\t366\t" + r"\N", "y\tint\t" + r"\N"]),
                ("SELECT DAYOFWEEK(DATE '2024-6-2'), DAYOFWEEK(DATE '2024-6-3'), "
                 "WEEKDAY(DATE '2024-6-2'), WEEKDAY(DATE '2024-6-3'), "
                 "WEEKOFYEAR(DATE '2021-1-1'), WEEKOFYEAR(TIMESTAMP_NTZ '2018-12-31 23:59:59'), "
                 "DAYOFWEEK(NULL), WEEKDAY(NULL), WEEKOFYEAR(NULL)",
                 ["1\t2\t6\t0\t53\t1\t" + "\t".join([r"\N"] * 3)]),
                ("SELECT CAST('2020-2' AS DATE), CAST('1969-12-31T23:59:59.9999999' AS TIMESTAMP_NTZ), "
                 "YEAR('1500-01-01'), WEEKDAY('1582-10-15 13:10:15'), "
                 "CASE WHEN TRUE THEN DATE '2024' ELSE CAST('invalid' AS DATE) END",
                 ["2020-02-01\t1969-12-31 23:59:59.999999\t1500\t4\t2024-01-01"]),
                ("SELECT TIMESTAMP_NTZ '-0001-03-18 16:00:00', TIMESTAMP_NTZ '0000', "
                 "CAST('+99999-03-18T12:03:17' AS TIMESTAMP_NTZ)",
                 ["-0001-03-18 16:00:00\t0000-01-01 00:00:00\t+99999-03-18 12:03:17"]),
                ("SELECT TIMESTAMP '2024-01-01T00:15:00+01:00', TIMESTAMP_LTZ '2024-01-01T00:15:00Z', "
                 "TIMESTAMP '-0001', TIMESTAMP '+99999-03-18T12:03:17'",
                 ["2023-12-31 23:15:00\t2024-01-01 00:15:00\t-0001-01-01 00:00:00\t+99999-03-18 12:03:17"]),
                ("SELECT DATE '1969-12-31' = TIMESTAMP_LTZ '1969-12-31T01:00:00+01:00', "
                 "TIMESTAMP_LTZ '1970-01-01T01:00:00+01:00' < TIMESTAMP_NTZ '1970-01-01 00:00:00.000001', "
                 "TIMESTAMP_NTZ '1970-01-01' = TIMESTAMP_LTZ '1970-01-01T01:00:00+01:00', "
                 "CAST(NULL AS DATE) = TIMESTAMP_LTZ '1970-01-01'",
                 ["true\ttrue\ttrue\t" + r"\N"]),
                # Spark 4.0.1 typeCoercion/native/binaryComparison.sql and UTC/NTZ variants.
                ("SELECT '1996-09-09 12:12:12.4' = TIMESTAMP('1996-09-09 12:12:12.4'), "
                 "TIMESTAMP_LTZ '1970-01-01' = '1970-01-01T01:00:00+01:00', "
                 "TIMESTAMP_NTZ '2024-02-29 00:00:00' < '2024-2-29T0:0:0.000001', "
                 "TIMESTAMP('1996-09-09 12:12:12.4') = CAST(NULL AS STRING)",
                 ["true\ttrue\ttrue\t" + r"\N"]),
                ("SELECT TIMESTAMP '2024-01-01 00:15:00+1', TIMESTAMP '2024-01-01T00:15:00+0130', "
                 "TIMESTAMP '2024-01-01 00:15:00 -2:30', TIMESTAMP '2024-01-01 00:15:00+01:5'",
                 ["2023-12-31 23:15:00\t2023-12-31 22:45:00\t2024-01-01 02:45:00\t2023-12-31 23:10:00"]),
                ("SELECT CAST('2024-01-01T00:15:00+0130' AS TIMESTAMP), "
                 "CAST('-0001' AS TIMESTAMP_LTZ), TYPEOF(CAST(NULL AS TIMESTAMP_LTZ))",
                 ["2023-12-31 22:45:00\t-0001-01-01 00:00:00\ttimestamp"]),
                ("SELECT CAST('2024-01-01T00:15:00.123456+0130' AS TIMESTAMP_NTZ), "
                 "CAST('2024-01-01T00:15:00Z' AS TIMESTAMP_NTZ), "
                 "TIMESTAMP_NTZ '2024-01-01 00:15:00' = '2024-01-01T00:15:00-2:30'",
                 ["2024-01-01 00:15:00.123456\t2024-01-01 00:15:00\ttrue"]),
                ("SELECT TIMESTAMP_LTZ '2024-01-01 00:15:00 UTC', "
                 "CAST('2024-01-01 00:15:00 GMT+01:30' AS TIMESTAMP_LTZ), "
                 "CAST('2024-01-01 00:15:00 UT-02:00' AS TIMESTAMP_NTZ)",
                 ["2024-01-01 00:15:00\t2023-12-31 22:45:00\t2024-01-01 00:15:00"]),
                ("SELECT TIMESTAMP_LTZ '1970-01-01T00:00:30.123456+00:00:31', "
                 "CAST('1970-01-01T00:00:00-000031' AS TIMESTAMP_LTZ), "
                 "CAST('1970-01-01T00:00:00 GMT+00:00:31' AS TIMESTAMP_NTZ)",
                 ["1969-12-31 23:59:59.123456\t1970-01-01 00:00:31\t1970-01-01 00:00:00"]),
                ("SET spark.sql.timestampType=TIMESTAMP_NTZ; "
                 "SELECT TIMESTAMP '-0001', CAST('2024-01-02' AS TIMESTAMP), TYPEOF(CAST(NULL AS TIMESTAMP)); "
                 "RESET spark.sql.timestampType; SET spark.sql.timestampType",
                 ["spark.sql.timestampType\tTIMESTAMP_NTZ",
                  "-0001-01-01 00:00:00\t2024-01-02 00:00:00\ttimestamp_ntz",
                  "spark.sql.timestampType\tTIMESTAMP_LTZ"]),
                ("SET spark.sql.timestampType=TIMESTAMP_NTZ; "
                 "SELECT TIMESTAMP('1991-12-06 00:00:00.0'), TYPEOF(TIMESTAMP(NULL)), "
                 "TYPEOF(TIMESTAMP '1991-12-06'), TYPEOF(CAST('1991-12-06' AS TIMESTAMP)), "
                 "TIMESTAMP(DATE '1969-12-31'); RESET spark.sql.timestampType",
                 ["spark.sql.timestampType\tTIMESTAMP_NTZ",
                  "1991-12-06 00:00:00\ttimestamp\ttimestamp_ntz\ttimestamp_ntz\t1969-12-31 00:00:00"]),
                ("SELECT TO_TIMESTAMP_NTZ(NULL), TO_TIMESTAMP_NTZ('2016-12-31 00:12:00'), "
                 "TO_TIMESTAMP_LTZ(NULL), TO_TIMESTAMP_LTZ(TO_DATE('2016-12-31')), "
                 "TYPEOF(TO_TIMESTAMP(NULL)); SET spark.sql.timestampType=TIMESTAMP_NTZ; "
                 "SELECT TYPEOF(TO_TIMESTAMP(NULL)), TYPEOF(TO_TIMESTAMP_LTZ(NULL)), "
                 "TO_TIMESTAMP('1970-01-01T01:00:00+01:00'); RESET spark.sql.timestampType",
                 ["\t".join([r"\N", "2016-12-31 00:12:00", r"\N", "2016-12-31 00:00:00", "timestamp"]),
                  "spark.sql.timestampType\tTIMESTAMP_NTZ", "timestamp_ntz\ttimestamp\t1970-01-01 01:00:00"]),
                ("SELECT HOUR(TIMESTAMP_NTZ '1969-12-31 23:59:59.999999'), "
                 "MINUTE(TIMESTAMP_NTZ '2024-1-1T2:5:7'), SECOND(TIMESTAMP_NTZ '2024-1-1T2:5:7.999999'), "
                 "SECOND(DATE '2024-1-1'), HOUR(NULL), MINUTE(CAST(NULL AS TIMESTAMP_NTZ)); "
                 "DESC QUERY SELECT SECOND(TIMESTAMP_NTZ '2024-1-1') AS s",
                 ["23\t5\t7\t0\t" + r"\N" + "\t" + r"\N", "s\tint\t" + r"\N"]),
                ("SELECT EXTRACT(YEAROFWEEK FROM DATE '2021-1-1'), EXTRACT(dow FROM DATE '2024-6-2'), "
                 "EXTRACT(dow_iso FROM DATE '2024-6-2'), DATE_PART('mOn', DATE '2024-6-2'), "
                 "EXTRACT(SECOND FROM TIMESTAMP_NTZ '1969-12-31T23:59:59.999999'), "
                 "DATE_PART('seconds', TIMESTAMP_NTZ '2024-1-1T0:0:0.000001'), DATE_PART(NULL, DATE '2024'); "
                 "DESC QUERY SELECT EXTRACT(SECOND FROM NULL) AS s, DATE_PART(NULL, NULL) AS n",
                 ["2020\t1\t7\t6\t59.999999\t0.000001\t" + r"\N",
                  "s\tdecimal(8,6)\t" + r"\N", "n\tdouble\t" + r"\N"]),
                ("SELECT DATE_ADD(DATE '2024-2-28', 1Y), DATEADD('2024-2-28', ' +2 '), "
                 "DATE_SUB(TIMESTAMP_NTZ '2024-3-1 12:00:00', 1S), DATE_SUB(DATE '2024', -1), "
                 "DATE_ADD(NULL, 1), DATE_SUB(DATE '2024', NULL); "
                 "SELECT COUNT(*) FROM slice_source WHERE DATE_ADD(DATE '2024-2-27', CAST(user_id AS INT)) "
                 "= DATE '2024-2-29'",
                 ["2024-02-29\t2024-03-01\t2024-02-29\t2024-01-02\t" + r"\N" + "\t" + r"\N", "2"]),
                ("SELECT DATE '2001-9-28' + 7Y, 7S + DATE '2001-9-28', DATE '2001-10-1' - 7, "
                 "DATE '2024-2-28' + 1 + 1, DATE '2024' + NULL, NULL + DATE '2024', DATE '2024' - NULL; "
                 "SELECT COUNT(*) FROM slice_source WHERE CAST(user_id AS INT) + DATE '2024-2-27' = DATE '2024-2-29'",
                 ["2001-10-05\t2001-10-05\t2001-09-24\t2024-03-01\t" + "\t".join([r"\N"] * 3), "2"]),
                ("SELECT DATEDIFF(DATE '1582-10-15', '1582-10-04'), DATE_DIFF('2000-2-28', '2000-3-1'), "
                 "DATEDIFF(TIMESTAMP_NTZ '1969-12-31T23:59:59', TIMESTAMP_NTZ '1970-1-1T0:0:1'), "
                 "DATEDIFF(NULL, DATE '2024'); "
                 "SELECT COUNT(*) FROM slice_source WHERE DATEDIFF(DATE_ADD(DATE '2024', CAST(user_id AS INT)), "
                 "DATE '2024') = 2; DESC QUERY SELECT DATEDIFF(DATE '2024', DATE '2024') AS d",
                 ["11\t-2\t-1\t" + r"\N", "2", "d\tint\t" + r"\N"])):
            spark = run_sql(sql)
            assert spark.returncode == 0 and spark.stdout.splitlines() == expected, (
                sql, expected, spark.stdout, spark.stderr)
        for sql, expected, error in (
                ("SELECT DATE '1900-2-29'", [], "invalid DATE literal"),
                ("SELECT DATE '2024-2T10:00:00'", [], "invalid DATE literal"),
                ("SELECT TIMESTAMP_NTZ '2024-02-29 24:00:00'", [], "invalid TIMESTAMP_NTZ literal"),
                ("SELECT TIMESTAMP_NTZ '2024-02-29 00:00:00Z'", [], "invalid TIMESTAMP_NTZ literal"),
                ("SELECT CAST('2024-01-01T00:15:00+18:01' AS TIMESTAMP_NTZ)", [],
                 "invalid Spark temporal input"),
                ("SELECT CAST('2024-01-01 00:15:00 UTC+19:00' AS TIMESTAMP_NTZ)", [],
                 "invalid Spark temporal input"),
                ("SELECT CAST('2024-01-01 00:15 UTC' AS TIMESTAMP_LTZ)", [],
                 "invalid Spark temporal input"),
                ("SELECT CAST('2024-01-01T00:15:00+18:00:01' AS TIMESTAMP_LTZ)", [],
                 "invalid Spark temporal input"),
                ("SELECT CAST('2024-01-01T00:15:00-000060' AS TIMESTAMP_NTZ)", [],
                 "invalid Spark temporal input"),
                ("SELECT CAST('2024-01-01T00:15:00+01:2:03' AS TIMESTAMP_LTZ)", [],
                 "invalid Spark temporal input"),
                ("SELECT CAST('2023-2-29' AS DATE)", [], "invalid Spark temporal input"),
                ("SELECT YEAR('2023-13-01')", [], "invalid Spark temporal input"),
                ("SELECT EXTRACT(EPOCH FROM DATE '2024')", [], "unsupported EXTRACT field"),
                ("SELECT DATE_ADD(DATE '2024', 1L)", [], "day count requires INT, SMALLINT or TINYINT"),
                ("SELECT DATE_SUB(DATE '2024', '1.2')", [], "to INT32"),
                ("SELECT DATE_ADD(DATE '2024', '2147483648')", [], "to INT32"),
                ("SELECT DATE '2024' + '1'", [], "day count requires INT, SMALLINT or TINYINT"),
                ("SELECT DATE '2024' - 1L", [], "day count requires INT, SMALLINT or TINYINT"),
                ("SELECT TIMESTAMP_LTZ '2024-01-01' = 'invalid'", [], "invalid Spark temporal input"),
                ("SELECT TO_TIMESTAMP_NTZ('invalid')", [], "invalid Spark temporal input"),
                ("SELECT DATE_PART(user_id, DATE '2024') FROM slice_source", [], "requires a string literal or NULL")):
            spark = run_sql(sql)
            assert spark.returncode != 0 and spark.stdout.splitlines() == expected and error in spark.stderr, (
                sql, expected, spark.stdout, spark.stderr)
    elif sys.argv[2:] == ["case"]:
        for sql, expected in (
                # Spark 4.0.1 SQLQueryTestSuite results/sql-compatibility-functions.sql.out.
                ("SELECT nvl2(null, 'x', 'y'), nvl2('n', 'x', 'y'), nvl2(null, null, null); "
                 "DESC QUERY SELECT nvl2(null, 'x', 'y'), nvl2('n', 'x', 'y'), nvl2(null, null, null)",
                 ["y\tx\t" + r"\N", "nvl2(NULL, x, y)\tstring\t" + r"\N",
                  "nvl2(n, x, y)\tstring\t" + r"\N", "nvl2(NULL, NULL, NULL)\tvoid\t" + r"\N"]),
                ("SELECT IF(1 = 1, 7L, 1 DIV 0) AS chosen, IF(NULL, 'yes', 'no') AS unknown, "
                 "IF(FALSE, NULL, 2) AS fallback",
                 ["7\tno\t2"]),
                ("SELECT ifnull(null, 'x'), ifnull('y', 'x'), ifnull(null, null); "
                 "DESC QUERY SELECT ifnull(null, 'x'), ifnull('y', 'x'), ifnull(null, null); "
                 "SELECT nvl(null, 'x'), nvl('y', 'x'), nvl(null, null); "
                 "SELECT nullif('x', 'x'), nullif('x', 'y')",
                 ["x\ty\t" + r"\N", "ifnull(NULL, x)\tstring\t" + r"\N",
                  "ifnull(y, x)\tstring\t" + r"\N", "ifnull(NULL, NULL)\tvoid\t" + r"\N",
                  "x\ty\t" + r"\N", r"\N" + "\tx"]),
                ("SELECT NULLIF(3Y, 4L) AS k, NVL(7L, 1 DIV 0) AS lazy_value; "
                 "DESC QUERY SELECT NULLIF(3Y, 4L) AS k",
                 ["3\t7", "k\ttinyint\t" + r"\N"]),
                ("SELECT NULLIF(DATE '1969-12-31', TIMESTAMP_LTZ '1969-12-31T01:00:00+01:00') AS same_day, "
                 "NULLIF(DATE '1969-12-31', TIMESTAMP_LTZ '1969-12-31T00:00:00.000001Z') AS other_day, "
                 "NULLIF('1970-01-01T01:00:00+01:00', TIMESTAMP_LTZ '1970-01-01') AS same_instant, "
                 "NULLIF('yes', FALSE) AS original_text; "
                 "DESC QUERY SELECT NULLIF(DATE '1969-12-31', TIMESTAMP_LTZ '1970-01-01') AS d, "
                 "NULLIF('yes', FALSE) AS s",
                 ["\t".join([r"\N", "1969-12-31", r"\N", "yes"]), "d\tdate\t" + r"\N",
                  "s\tstring\t" + r"\N"]),
                ("SELECT COALESCE(NULL, 7, 8) AS first, COALESCE(NULL, NULL) AS missing; "
                 "DESC QUERY SELECT COALESCE(NULL, 7L) AS first, COALESCE(NULL, NULL) AS missing",
                 ["7\t" + r"\N", "first\tbigint\t" + r"\N", "missing\tvoid\t" + r"\N"]),
                ("WITH t AS (SELECT COALESCE(NULL, NULL) AS missing) "
                 "SELECT COALESCE(missing, 'fallback') AS label FROM t; "
                 "SELECT COALESCE(MIN(amount), 0L) AS amount FROM slice_source WHERE user_id = 3",
                 ["fallback", "0"]),
                ("SELECT COALESCE(7L, 1 DIV 0) AS k", ["7"]),
                ("SELECT CASE WHEN TRUE THEN NULL END AS k; "
                 "DESC QUERY SELECT CASE WHEN FALSE THEN NULL ELSE NULL END AS k",
                 [r"\N", "k\tvoid\t" + r"\N"]),
                ("WITH t AS (SELECT CASE WHEN TRUE THEN NULL END AS missing) "
                 "SELECT CASE WHEN TRUE THEN missing ELSE 7 END AS k FROM t; "
                 "DESC QUERY SELECT CASE WHEN FALSE THEN CASE WHEN TRUE THEN NULL END ELSE 7 END AS k",
                 [r"\N", "k\tint\t" + r"\N"]),
                ("DESC QUERY SELECT CASE WHEN TRUE THEN NULL ELSE CAST(NULL AS BOOLEAN) END AS k",
                 ["k\tboolean\t" + r"\N"])):
            spark = subprocess.run([str(binary), 'frontend', 'spark-sql', '-e', sql], env=settings,
                                   capture_output=True, text=True, timeout=30)
            assert spark.returncode == 0 and spark.stdout.splitlines() == expected, (
                sql, expected, spark.stdout, spark.stderr)
        for sql, oracle in (
                ("SELECT CASE WHEN COUNT(*) > 1 THEN MIN(amount) ELSE CAST(NULL AS BIGINT) END AS k "
                 "FROM slice_source WHERE user_id = 1", "SELECT 4"),
                ("SELECT user_id, CASE WHEN COUNT(*) > 1 THEN 'many' ELSE 'one' END AS label "
                 "FROM slice_source GROUP BY user_id ORDER BY user_id NULLS FIRST", None),
                ("SELECT MIN(CAST(2 AS BIGINT)) AS a, MIN(CAST(3 AS BIGINT)) AS b", "SELECT 2, 3"),
                ("SELECT SUM(CASE WHEN amount IS NULL THEN 1 ELSE 0 END) AS n FROM slice_source", "SELECT 3"),
                ("SELECT CASE WHEN TRUE THEN 7 WHEN TRUE THEN 8 ELSE 9 END AS k",
                 "SELECT 7"),
                ("SELECT user_id, amount, CASE amount WHEN 4 THEN 'four' WHEN 6 THEN 'six' END AS label "
                 "FROM slice_source ORDER BY 1 NULLS FIRST, 2 NULLS FIRST", None),
                ("SELECT user_id FROM slice_source WHERE CASE WHEN amount > 5 THEN TRUE ELSE FALSE END "
                 "ORDER BY 1 NULLS FIRST", "SELECT user_id FROM slice_source WHERE amount > 5 ORDER BY 1 NULLS FIRST"),
                ("SELECT CASE WHEN TRUE THEN 1.25 ELSE 9223372036854775807L END AS k",
                 "SELECT 1.25"),
                ("SELECT CASE WHEN FALSE THEN CAST(128 AS TINYINT) ELSE 7 END AS k", "SELECT 7"),
                ("SELECT CASE WHEN TRUE THEN CASE WHEN FALSE THEN 7 ELSE 9 END ELSE 10 END AS k", "SELECT 9")):
            expected = ['\t'.join(r'\N' if value is None else str(value) for value in row)
                        for row in db.execute(oracle or sql).fetchall()]
            spark = subprocess.run([str(binary), 'frontend', 'spark-sql', '-e', sql], env=settings,
                                   capture_output=True, text=True, timeout=30)
            assert spark.returncode == 0 and spark.stdout.splitlines() == expected, (
                sql, expected, spark.stdout, spark.stderr)
        for sql, error in (
                ("SELECT CASE WHEN COUNT(*) > 1 THEN amount ELSE 0 END FROM slice_source", "must appear in GROUP BY"),
                ("SELECT CASE WHEN 1 THEN 2 ELSE 3 END", "predicate must be BOOLEAN"),
                ("SELECT COALESCE(1, FALSE)", "types are incompatible"),
                ("SELECT IFNULL(1)", "require exactly two arguments"),
                ("SELECT NULLIF(1, 2, 3)", "require exactly two arguments"),
                ("SELECT IF(1, 2, 3)", "predicate must be BOOLEAN"),
                ("SELECT NVL2(NULL, 1)", "requires exactly three arguments"),
                ("SELECT CASE WHEN TRUE THEN 1 ELSE FALSE END", "types are incompatible")):
            spark = subprocess.run([str(binary), 'frontend', 'spark-sql', '-e', sql], env=settings,
                                   capture_output=True, text=True, timeout=30)
            assert spark.returncode != 0 and error in spark.stderr, (sql, spark.stdout, spark.stderr)
    elif sys.argv[2:] == ["joins"]:
        for sql, expected in (
                ("SELECT a.k, b.v FROM VALUES (1), (2) AS a(k), VALUES (7), (8) AS b(v) "
                 "WHERE a.k = 2 ORDER BY b.v", ["2\t7", "2\t8"]),
                ("FROM (SELECT 3 AS a) x, (SELECT 4 AS b) y SELECT x.a, y.b", ["3\t4"]),
                ("SELECT a.k, b.v, c.y FROM (SELECT 1 AS k UNION ALL SELECT 2) a, "
                 "(SELECT 7 AS v) b JOIN (SELECT 2 AS k, 8 AS y) c ON a.k = c.k",
                 ["2\t7\t8"]),
                # The first statement is verbatim from Spark 4.0.1 results/selectExcept.sql.out.
                ("SELECT * EXCEPT (`a-b-c`) FROM (SELECT 1 a_b_c, 2 `a-b-c`); "
                 "DESC QUERY SELECT t.* EXCEPT (t.amount) FROM slice_source AS t",
                 ["1", "user_id\tbigint\t" + r"\N"]),
                ("SELECT * EXCEPT (a.k), 9 AS extra FROM (SELECT 1 AS k, 7 AS x) a "
                 "JOIN (SELECT 1 AS k, 8 AS y) b ON a.k = b.k", ["7\t1\t8\t9"]),
                ("SELECT * EXCEPT (x), 9 AS extra FROM (SELECT 1 AS x)", ["9"]),
                ("SELECT amount best FROM slice_source WHERE user_id = 1 ORDER BY best DESC LIMIT 1; "
                 "DESC QUERY SELECT 1 + 2 `from`, 1 = 2 matches",
                 ["6", "from\tint\t" + r"\N", "matches\tboolean\t" + r"\N"]),
                ("SELECT 0 AS start, a.*, b.*, 9 AS last FROM (SELECT 1 AS k, 7 AS l) a "
                 "JOIN (SELECT 1 AS k, 8 AS r) b USING (k)", ["0\t1\t7\t1\t8\t9"]),
                ("SELECT *, 9 AS last FROM (SELECT 1 AS k, 7 AS l) a "
                 "JOIN (SELECT 1 AS k, 8 AS r) b USING (k)", ["1\t7\t8\t9"]),
                ("SELECT `t`.*, COUNT(*) AS n FROM (VALUES (1, 2), (1, 2)) t(a, b) "
                 "GROUP BY 1, 2", ["1\t2\t2"])):
            spark = subprocess.run([str(binary), 'frontend', 'spark-sql', '-e', sql], env=settings,
                                   capture_output=True, text=True, timeout=30)
            assert spark.returncode == 0 and spark.stdout.splitlines() == expected, (
                sql, expected, spark.stdout, spark.stderr)
        aliased_source = subprocess.run(
            [str(binary), 'frontend', 'spark-sql', '-e',
             'SET spark.sql.ansi.doubleQuotedIdentifiers=true; '
             'SELECT "t"."key", "value" FROM slice_source AS "t"("key", "value") '
             'WHERE "key" = 1 ORDER BY "value"'],
            env=settings, capture_output=True, text=True, timeout=30)
        assert aliased_source.returncode == 0 and aliased_source.stdout.splitlines() == [
            'spark.sql.ansi.doubleQuotedIdentifiers\ttrue', '1\t4', '1\t6',
        ], (aliased_source.stdout, aliased_source.stderr)
        aliased_join = subprocess.run(
            [str(binary), 'frontend', 'spark-sql', '-e',
             'SELECT dst.* FROM (slice_source a JOIN slice_source b ON a.user_id = b.user_id) '
             'AS dst(left_id, left_value, right_id, right_value) '
             'WHERE dst.left_value = 4 ORDER BY dst.right_value'],
            env=settings, capture_output=True, text=True, timeout=30)
        assert aliased_join.returncode == 0 and aliased_join.stdout.splitlines() == [
            '1\t4\t1\t4', '1\t4\t1\t6',
        ], (aliased_join.stdout, aliased_join.stderr)
        left = "(SELECT user_id AS k, amount AS l FROM slice_source WHERE user_id <= 2) a"
        right = "(SELECT user_id AS k, amount AS r FROM slice_source WHERE user_id >= 2) b"
        for sql in (
                *(f"SELECT * FROM {left} NATURAL {kind} JOIN {right}"
                  for kind in ("INNER", "LEFT", "RIGHT", "FULL")),
                "SELECT * FROM (SELECT 1 AS x UNION ALL SELECT 2) a CROSS JOIN (SELECT 7 AS y UNION ALL SELECT 8) b",
                "SELECT * FROM (SELECT 1 AS x UNION ALL SELECT 2) a NATURAL JOIN (SELECT 7 AS y UNION ALL SELECT 8) b",
                "SELECT * FROM (SELECT 1 AS x) a NATURAL LEFT JOIN (SELECT 7 AS y WHERE FALSE) b",
                *(f"SELECT * FROM {left} {kind} JOIN {right} USING (k)"
                  for kind in ("INNER", "LEFT", "RIGHT", "FULL")),
                f"SELECT k, a.k AS left_k, b.k AS right_k FROM {left} FULL JOIN {right} USING(k)",
                f"SELECT k, COUNT(*) AS n FROM {left} JOIN {right} USING(k) GROUP BY k",
                f"SELECT a.l, b.r FROM {left} JOIN {right} ON a.k < b.k",
                f"SELECT a.k, b.k FROM {left} LEFT JOIN {right} ON a.k > b.k",
                f"SELECT a.k, b.k FROM {left} FULL JOIN {right} ON a.k > b.k",
                "SELECT a.user_id, b.user_id FROM slice_source a JOIN slice_source b ON a.amount <=> b.amount",
                "SELECT * FROM (SELECT 2 AS first, 1 AS second, 7 AS l) a "
                "JOIN (SELECT 2 AS first, 1 AS second, 8 AS r) b USING (second, first)"):
            oracle = sql.replace("SELECT *", "SELECT second, first, l, r", 1) if "USING (second, first)" in sql else sql
            if "a NATURAL JOIN (SELECT 7 AS y" in sql:
                oracle = sql.replace("NATURAL JOIN", "CROSS JOIN")
            elif "a NATURAL LEFT JOIN (SELECT 7 AS y" in sql:
                oracle = sql.replace("NATURAL LEFT JOIN", "LEFT JOIN") + " ON TRUE"
            expected = sorted('\t'.join(r'\N' if value is None else str(value) for value in row)
                              for row in db.execute(oracle.replace("<=>", "IS NOT DISTINCT FROM")).fetchall())
            spark = subprocess.run([str(binary), 'frontend', 'spark-sql', '-e', sql], env=settings,
                                   capture_output=True, text=True, timeout=30)
            assert spark.returncode == 0 and sorted(spark.stdout.splitlines()) == expected, (
                sql, expected, spark.stdout, spark.stderr)
        for sql, error in (
                ("SELECT missing.* FROM slice_source", "unknown star qualifier: missing"),
                ("SELECT t.* EXCEPT (missing) FROM slice_source AS t", "unknown star EXCEPT column: missing"),
                ("SELECT * EXCEPT (user_id, t.user_id) FROM slice_source AS t",
                 "duplicate star EXCEPT column: t.user_id"),
                ("SELECT * EXCEPT (k) FROM (SELECT 1 AS k) a JOIN (SELECT 1 AS k) b ON a.k = b.k",
                 "ambiguous star EXCEPT column: k"),
                (f"SELECT * FROM {left} JOIN {right} USING (absent)", "JOIN USING column missing"),
                (f"SELECT * FROM {left} JOIN {right} USING (k, k)", "duplicate JOIN USING column")):
            spark = subprocess.run([str(binary), 'frontend', 'spark-sql', '-e', sql], env=settings,
                                   capture_output=True, text=True, timeout=30)
            assert spark.returncode != 0 and error in spark.stderr, (sql, spark.stdout, spark.stderr)
    elif sys.argv[2:] == ["grouping"]:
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
        for sample, diagnostic in (
            ("-1 ROWS", "42K0E: [INVALID_LIMIT_LIKE_EXPRESSION.IS_NEGATIVE]"),
            ("CAST(NULL AS INT) ROWS", "42K0E: [INVALID_LIMIT_LIKE_EXPRESSION.IS_NULL]"),
            ("1.5 ROWS", "42K0E: [INVALID_LIMIT_LIKE_EXPRESSION.DATA_TYPE]"),
            ("10 PERCENT", "requires a row count followed by ROWS"),
        ):
            failed_sample = subprocess.run(
                [str(binary), 'frontend', 'spark-sql', '-e', f"SELECT * FROM slice_source TABLESAMPLE ({sample})"],
                env=settings, capture_output=True, text=True, timeout=30)
            assert failed_sample.returncode != 0 and not failed_sample.stdout and diagnostic in failed_sample.stderr, (
                sample, failed_sample.stdout, failed_sample.stderr)
        for sql, diagnostic in (
            ("SELECT id + COUNT(*) FROM VALUES (1), (2) AS t(id) GROUP BY ALL",
             "42803: [UNRESOLVED_ALL_IN_GROUP_BY]"),
            ("SELECT (id + id) / 2 + COUNT(*) * 2 FROM VALUES (1), (2) AS t(id) GROUP BY ALL",
             "42803: [UNRESOLVED_ALL_IN_GROUP_BY]"),
            ("SELECT id + COUNT(*), k FROM VALUES (1, 2) AS t(id,k) GROUP BY ALL",
             "projected column must appear in GROUP BY"),
            ("SELECT non_exist FROM VALUES (1) AS t(id) GROUP BY ALL", "unknown column: non_exist"),
        ):
            unresolved_group = subprocess.run(
                [str(binary), 'frontend', 'spark-sql', '-e', sql],
                env=settings, capture_output=True, text=True, timeout=30)
            assert unresolved_group.returncode != 0 and not unresolved_group.stdout and diagnostic in unresolved_group.stderr, (
                sql, unresolved_group.stdout, unresolved_group.stderr)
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
        bad_count_if = subprocess.run(
            [str(binary), 'frontend', 'spark-sql', '-e', "SELECT COUNT_IF(1)"],
            env=settings, capture_output=True, text=True, timeout=30)
        assert bad_count_if.returncode != 0 and "COUNT_IF requires a BOOLEAN operand" in bad_count_if.stderr, (
            bad_count_if.stdout, bad_count_if.stderr)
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
        for invalid_bit_input in ("1.5D", "'3'"):
            invalid_bit = subprocess.run(
                [str(binary), 'frontend', 'spark-sql', '-e', f"SELECT BIT_XOR({invalid_bit_input})"],
                env=settings, capture_output=True, text=True, timeout=30)
            assert invalid_bit.returncode != 0 and "bit aggregate requires an integral operand" in invalid_bit.stderr, (
                invalid_bit.stdout, invalid_bit.stderr)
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
        bad_moment = subprocess.run(
            [str(binary), 'frontend', 'spark-sql', '-e', "SELECT VAR_POP(TRUE)"],
            env=settings, capture_output=True, text=True, timeout=30)
        assert bad_moment.returncode != 0 and "requires an operand coercible to DOUBLE" in bad_moment.stderr, (
            bad_moment.stdout, bad_moment.stderr)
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
        invalid_group_sort = subprocess.run(
            [str(binary), 'frontend', 'spark-sql', '-e',
             "SELECT COUNT(*) FROM VALUES (1,2) AS t(a,b) GROUP BY a ORDER BY b"],
            env=settings, capture_output=True, text=True, timeout=30)
        assert invalid_group_sort.returncode != 0 and "ORDER BY requires" in invalid_group_sort.stderr, (
            invalid_group_sort.stdout, invalid_group_sort.stderr)
        for sql, oracle in (
                ("SELECT user_id + 1 AS k, COUNT(*) AS n FROM slice_source GROUP BY user_id + 1", None),
                ("SELECT (user_id + 1) * 2 AS k, COUNT(*) AS n FROM slice_source "
                 "GROUP BY user_id + 1 HAVING user_id + 1 > 2", None),
                ("SELECT user_id + 1 AS k, COUNT(*) AS n FROM slice_source GROUP BY k", None),
                ("SELECT user_id > 2 AS k, COUNT(*) AS n FROM slice_source GROUP BY user_id > 2", None),
                ("SELECT user_id + 1 AS k, GROUPING(user_id + 1) AS g, COUNT(*) AS n "
                 "FROM slice_source GROUP BY ROLLUP(user_id + 1)", None),
                ("SELECT COALESCE(user_id, 0L) AS k, GROUPING_ID() AS g, COUNT(*) AS n "
                 "FROM slice_source GROUP BY CUBE(k)",
                 "SELECT COALESCE(user_id, 0) AS k, GROUPING_ID(COALESCE(user_id, 0)) AS g, COUNT(*) AS n "
                 "FROM slice_source GROUP BY CUBE(COALESCE(user_id, 0))"),
                ("SELECT user_id + 1 AS k, amount > 0 AS positive, COUNT(*) AS n "
                 "FROM slice_source GROUP BY user_id + 1, GROUPING SETS ((amount > 0), ())", None),
                ("SELECT user_id + 1 AS k, COUNT(*) AS n FROM slice_source GROUP BY ROLLUP(1)",
                 "SELECT user_id + 1 AS k, COUNT(*) AS n FROM slice_source GROUP BY ROLLUP(user_id + 1)"),
                ("SELECT user_id + 1 AS k, amount AS a, COUNT(*) AS n FROM slice_source GROUP BY 1, 2 WITH CUBE",
                 "SELECT user_id + 1 AS k, amount AS a, COUNT(*) AS n FROM slice_source GROUP BY CUBE(user_id + 1, amount)"),
                ("SELECT user_id, amount, COUNT(*) AS n FROM slice_source GROUP BY user_id, amount WITH ROLLUP",
                 "SELECT user_id, amount, COUNT(*) AS n FROM slice_source GROUP BY ROLLUP(user_id, amount)"),
                ("SELECT user_id + 1 AS k, amount AS a, COUNT(*) AS n FROM slice_source "
                 "GROUP BY 1, GROUPING SETS ((2), ())",
                 "SELECT user_id + 1 AS k, amount AS a, COUNT(*) AS n FROM slice_source "
                 "GROUP BY user_id + 1, GROUPING SETS ((amount), ())"),
                ("SELECT user_id, amount, GROUPING_ID() AS g, COUNT(*) AS n FROM slice_source "
                 "GROUP BY user_id, amount GROUPING SETS ((amount), (user_id), ())",
                 "SELECT user_id, amount, GROUPING_ID(user_id, amount) AS g, COUNT(*) AS n FROM slice_source "
                 "GROUP BY GROUPING SETS ((user_id), (amount), ())"),
                ("SELECT user_id + 1 AS k, amount, GROUPING_ID() AS g, COUNT(*) AS n FROM slice_source "
                 "GROUP BY k, amount GROUPING SETS ((k), (k))",
                 "SELECT user_id + 1 AS k, CAST(NULL AS BIGINT) AS amount, 1 AS g, COUNT(*) AS n FROM slice_source "
                 "GROUP BY GROUPING SETS ((user_id + 1), (user_id + 1))"),
                ("SELECT user_id, amount, COUNT(*) AS n FROM slice_source "
                 "GROUP BY GROUPING SETS (ROLLUP(user_id), (amount), ())",
                 "SELECT user_id, amount, COUNT(*) AS n FROM slice_source "
                 "GROUP BY GROUPING SETS ((user_id), (), (amount), ())"),
                ("SELECT user_id, amount, GROUPING_ID(amount, user_id) AS gid, COUNT(*) AS n "
                 "FROM slice_source GROUP BY CUBE(amount), user_id",
                 "SELECT user_id, amount, GROUPING_ID(amount, user_id) AS gid, COUNT(*) AS n "
                 "FROM slice_source GROUP BY GROUPING SETS ((amount, user_id), (user_id))"),
                ("SELECT user_id, amount, COUNT(*) AS n FROM slice_source "
                 "GROUP BY ROLLUP(user_id), GROUPING SETS ((amount), (), ())",
                 "SELECT user_id, amount, COUNT(*) AS n FROM slice_source "
                 "GROUP BY GROUPING SETS ((user_id, amount), (user_id), (user_id), (amount), (), ())"),
                ("SELECT user_id, amount, COUNT(*) AS n FROM slice_source GROUP BY GROUPING SETS ((user_id), (amount), (), ())", None),
                ("SELECT user_id, amount, COUNT(*) AS n FROM slice_source GROUP BY ROLLUP(user_id, amount)", None),
                ("SELECT user_id, amount, COUNT(*) AS n FROM slice_source GROUP BY CUBE(user_id, amount)", None),
                ("SELECT user_id, amount, GROUPING(user_id) AS g, GROUPING_ID() AS gid, COUNT(*) AS n "
                 "FROM slice_source GROUP BY CUBE(user_id, amount)",
                 "SELECT user_id, amount, GROUPING(user_id) AS g, GROUPING_ID(user_id, amount) AS gid, COUNT(*) AS n "
                 "FROM slice_source GROUP BY CUBE(user_id, amount)"),
                ("SELECT user_id, GROUPING_ID(user_id) AS gid, COUNT(*) AS n FROM slice_source "
                 "GROUP BY ROLLUP(user_id) HAVING GROUPING(user_id) = 1", None)):
            expected = sorted('\t'.join(r'\N' if value is None else
                                        str(value).lower() if isinstance(value, bool) else str(value) for value in row)
                              for row in db.execute(oracle or sql).fetchall())
            spark = subprocess.run([str(binary), 'frontend', 'spark-sql', '-e', sql], env=settings,
                                   capture_output=True, text=True, timeout=30)
            assert spark.returncode == 0 and sorted(spark.stdout.splitlines()) == expected, (
                sql, expected, spark.stdout, spark.stderr)
        for sql, error in (
                ("SELECT user_id, COUNT(*) FROM slice_source GROUP BY user_id + 1",
                 "projected column must appear in GROUP BY"),
                ("SELECT COUNT(*) FROM slice_source GROUP BY COUNT(*) + 1",
                 "GROUP BY cannot reference an aggregate"),
                ("SELECT user_id, COUNT(*) FROM slice_source GROUP BY CUBE(2)", "GROUP BY cannot reference an aggregate"),
                ("SELECT user_id FROM slice_source GROUP BY GROUPING SETS ((2), ())",
                 "GROUP BY ordinal exceeds SELECT list"),
                ("SELECT COUNT(*) FROM slice_source GROUP BY ROLLUP(user_id, ())", "require nonempty grouping elements"),
                ("SELECT GROUPING(user_id) FROM slice_source GROUP BY user_id", "require grouping sets"),
                ("SELECT GROUPING(amount) FROM slice_source GROUP BY ROLLUP(user_id)", "must be a grouping key"),
                ("SELECT GROUPING_ID(amount, user_id) FROM slice_source GROUP BY CUBE(user_id, amount)",
                 "must match all grouping keys in order")):
            spark = subprocess.run([str(binary), 'frontend', 'spark-sql', '-e', sql], env=settings,
                                   capture_output=True, text=True, timeout=30)
            assert spark.returncode != 0 and error in spark.stderr, (sql, spark.stdout, spark.stderr)
        sql = ("SET spark.sql.groupByOrdinal=false; "
               "SELECT COUNT(*) FROM slice_source GROUP BY GROUPING SETS ((1), ()); "
               "RESET spark.sql.groupByOrdinal; SET spark.sql.groupByOrdinal")
        spark = subprocess.run([str(binary), 'frontend', 'spark-sql', '-e', sql], env=settings,
                               capture_output=True, text=True, timeout=30)
        assert spark.returncode == 0 and spark.stdout.splitlines() == [
            "spark.sql.groupByOrdinal\tfalse", "10", "10", "spark.sql.groupByOrdinal\ttrue"], (
            sql, spark.stdout, spark.stderr)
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
        for limit, legacy in ((64, False), (32, True)):
            keys = ", ".join(f"user_id + {i}" for i in range(limit + 1))
            query = f"SELECT COUNT(*) FROM slice_source GROUP BY {keys} GROUPING SETS ((user_id + 0), ())"
            sql = f"SET {key}=true; {query}" if legacy else query
            spark = subprocess.run([str(binary), 'frontend', 'spark-sql', '-e', sql], env=settings,
                                   capture_output=True, text=True, timeout=30)
            assert spark.returncode != 0 and f"grouping sets support up to {limit} keys" in spark.stderr, (
                sql, spark.stdout, spark.stderr)
        key = "spark.sql.groupByAliases"
        for grouping in ("k", "ROLLUP(k)", "k + 1", "ROLLUP(k + 1)"):
            query = f"SELECT user_id + 1 AS k, COUNT(*) FROM slice_source GROUP BY {grouping}"
            sql = f"SET {key}=false; {query}"
            spark = subprocess.run([str(binary), 'frontend', 'spark-sql', '-e', sql], env=settings,
                                   capture_output=True, text=True, timeout=30)
            assert spark.returncode != 0 and "unknown GROUP BY column: k" in spark.stderr, (
                sql, spark.stdout, spark.stderr)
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
        # Spark 4.0.1 SQLQueryTestSuite results/group-by-alias.sql.out.
        query = "SELECT MAX(col1), 3 as abc FROM VALUES(1),(2),(3),(4) GROUP BY col1 % abc"
        spark = subprocess.run([str(binary), 'frontend', 'spark-sql', '-e', query], env=settings,
                               capture_output=True, text=True, timeout=30)
        assert spark.returncode == 0 and sorted(spark.stdout.splitlines()) == [
            "2\t3", "3\t3", "4\t3"], (query, spark.stdout, spark.stderr)
        query = ("SELECT COUNT(*) AS n, 3 AS k FROM slice_source "
                 "GROUP BY GROUPING SETS ((user_id % k), ())")
        expected = sorted(f"{count}\t{k}" for count, k in db.execute(
            query.replace("user_id % k", "user_id % 3")).fetchall())
        spark = subprocess.run([str(binary), 'frontend', 'spark-sql', '-e', query], env=settings,
                               capture_output=True, text=True, timeout=30)
        assert spark.returncode == 0 and sorted(spark.stdout.splitlines()) == expected, (
            query, expected, spark.stdout, spark.stderr)
        for sql in (
                "SELECT COUNT(*) FILTER (WHERE amount > 0), COUNT(*) FILTER (WHERE amount < 0), "
                "COUNT(*) FILTER (WHERE amount > 0), COUNT(*), COUNT(*) FILTER (WHERE CAST(NULL AS BOOLEAN)), "
                "SUM(amount) FILTER (WHERE FALSE) FROM slice_source",
                "SELECT user_id, COUNT(DISTINCT amount) FILTER (WHERE amount > 0), "
                "COUNT(DISTINCT amount), AVG(amount) FILTER (WHERE amount < 0) FROM slice_source "
                "GROUP BY user_id HAVING COUNT(*) FILTER (WHERE amount IS NOT NULL) > 0",
                "SELECT user_id, COUNT(*) FILTER (WHERE amount > 0) FROM slice_source "
                "GROUP BY GROUPING SETS ((user_id), ())"):
            expected = sorted("\t".join(r"\N" if value is None else str(value) for value in row)
                              for row in db.execute(sql).fetchall())
            spark = subprocess.run([str(binary), 'frontend', 'spark-sql', '-e', sql], env=settings,
                                   capture_output=True, text=True, timeout=30)
            assert spark.returncode == 0 and sorted(spark.stdout.splitlines()) == expected, (
                sql, expected, spark.stdout, spark.stderr)
        for condition, error in (("amount", "predicate must be BOOLEAN"),
                                 ("NULL", "aggregate FILTER must be BOOLEAN"),
                                 ("MAX(amount) > 0", "aggregate requires SELECT or HAVING")):
            sql = f"SELECT COUNT(*) FILTER (WHERE {condition}) FROM slice_source"
            spark = subprocess.run([str(binary), 'frontend', 'spark-sql', '-e', sql], env=settings,
                                   capture_output=True, text=True, timeout=30)
            assert spark.returncode != 0 and error in spark.stderr, (sql, spark.stdout, spark.stderr)
    elif sys.argv[2:] == ["values"]:
        range_checks = [
            ("SELECT d, TYPEOF(d) FROM VALUES (DATE '1969-12-31'), "
             "(TIMESTAMP_NTZ '1970-01-01 00:00:00.000001'), (TIMESTAMP_LTZ '1970-01-01T01:00:00+01:00'), "
             "(NULL) AS t(d) ORDER BY d",
             [r'\N' + '\ttimestamp', '1969-12-31 00:00:00\ttimestamp',
              '1970-01-01 00:00:00\ttimestamp', '1970-01-01 00:00:00.000001\ttimestamp']),
            ("SELECT d, TYPEOF(d), c, TYPEOF(c) FROM (SELECT "
             "CASE WHEN TRUE THEN DATE '1969-12-31' ELSE CAST('bad' AS TIMESTAMP_LTZ) END AS d, "
             "COALESCE(CAST(NULL AS DATE), TIMESTAMP_NTZ '1970-01-01 00:00:00.000001', "
             "CAST('bad' AS TIMESTAMP_LTZ)) AS c) AS q",
             ['1969-12-31 00:00:00\ttimestamp\t1970-01-01 00:00:00.000001\ttimestamp']),
            ("SELECT CAST(DATE '-0001' AS TIMESTAMP_LTZ), "
             "CAST(TIMESTAMP_NTZ '-0001-03-18 16:00:00.123456' AS TIMESTAMP_LTZ), "
             "CAST(CAST(NULL AS TIMESTAMP_NTZ) AS TIMESTAMP_LTZ)",
             ['-0001-01-01 00:00:00\t-0001-03-18 16:00:00.123456\t' + r'\N']),
            ("SELECT d, TYPEOF(d) FROM (SELECT DATE '1969-12-31' AS d UNION ALL "
             "SELECT TIMESTAMP_LTZ '1970-01-01T01:00:00+01:00' UNION ALL "
             "SELECT TIMESTAMP_NTZ '1970-01-01 00:00:00.123456') AS t ORDER BY d",
             ['1969-12-31 00:00:00\ttimestamp', '1970-01-01 00:00:00\ttimestamp',
              '1970-01-01 00:00:00.123456\ttimestamp']),
            ("SELECT n, TYPEOF(n) FROM (SELECT '2' AS n UNION ALL SELECT 1) AS t ORDER BY n",
             ['1\tbigint', '2\tbigint']),
            ("SELECT '1.25' AS n INTERSECT SELECT 1.25BD",
             ['1.25']),
            ("SELECT DATE '2024-02-29' AS d EXCEPT SELECT '2024-2-28'",
             ['2024-02-29']),
            ("SELECT b, TYPEOF(b) FROM (SELECT 'yes' AS b UNION SELECT FALSE) AS t ORDER BY b",
             ['false\tboolean', 'true\tboolean']),
            ("SELECT TRY_SUM(n), TRY_AVG(n) > 0, TYPEOF(TRY_SUM(n)) FROM VALUES "
             "(9223372036854775807L), (1L), (NULL) AS t(n)",
             [r'\N' + '\ttrue\tbigint']),
            ("SELECT * FROM VALUES (ABS(-3), LOWER('SPARK')), (2 + 3, CONCAT('s', 'ql')) "
             "AS t(n, s) ORDER BY n", ['3\tspark', '5\tsql']),
            ("SELECT * FROM VALUES (TRY_DIVIDE(5, 2), TRY_DIVIDE(5, 0), 10 + TRY_DIVIDE(5, 0))",
             ['2.5\t' + r'\N' + '\t' + r'\N']),
            ("SELECT TRY_DIVIDE(5, d) FROM VALUES (1, 2), (2, 0), (3, NULL) AS t(k,d) ORDER BY k",
             ['2.5', r'\N', r'\N']),
            ("SELECT TRY_MOD(-5, 3), TRY_MOD(5.5D, 2D), TRY_MOD(5, 0), TRY_MOD(5D, -0.0D), "
             "TRY_MOD(NULL, 2L), TYPEOF(TRY_MOD(5Y, 2S))",
             ['\t'.join(['-2', '1.5', *([r'\N'] * 3), 'smallint'])]),
            ("SELECT TRY_MOD(5, d) FROM VALUES (1, 2), (2, 0), (3, NULL) AS t(k,d) ORDER BY k",
             ['1', r'\N', r'\N']),
            ("SELECT PMOD(-5, 3), PMOD(-5, -3), PMOD(-5.5D, 2D), PMOD(-127Y, -128Y), "
             "PMOD(-1, -2147483648), PMOD(-1L, -9223372036854775808L), PMOD(NULL, 3)",
             ['1\t-2\t0.5\t-127\t2147483647\t9223372036854775807\t' + r'\N']),
            ("SELECT MOD(123.456BD, 1.2BD), TRY_MOD(123.456BD, 0.00BD), PMOD(-5.5BD, 2.0BD), "
             "TYPEOF(MOD(123.456BD, 1.2BD)), 5 % 2.00BD",
             ['1.056\t' + r'\N' + '\t0.5\tdecimal(4,3)\t1.00']),
            ("SELECT TRY_ADD(5, 2), TRY_ADD(127Y, 1Y), TRY_ADD(-32768S, -1S), "
             "TRY_ADD(2147483647, 1), TRY_ADD(9223372036854775807L, 1L), TRY_ADD(NULL, 1L), "
             "TYPEOF(TRY_ADD(1Y, 1S))",
             ['\t'.join(['7', *([r'\N'] * 5), 'smallint'])]),
            ("SELECT TRY_ADD(n, 1) FROM VALUES (1, 2), (2, 2147483647), (3, NULL) AS t(k,n) ORDER BY k",
             ['3', r'\N', r'\N']),
            ("SELECT TRY_SUBTRACT(5Y, 2S), TRY_MULTIPLY(-3, 2L), TRY_SUBTRACT(-9223372036854775808L, 1L), "
             "TRY_MULTIPLY(-9223372036854775808L, -1L), TRY_MULTIPLY(9223372036854775807L, 9223372036854775807L), "
             "TRY_MULTIPLY(NULL, 2), TYPEOF(TRY_SUBTRACT(5Y, 2S))",
             ['\t'.join(['3', '-6', *([r'\N'] * 4), 'smallint'])]),
            ("SELECT TRY_ADD(1.5F, 2.0F), TRY_SUBTRACT(3, 1.5F), TRY_MULTIPLY(1e308D, 10D), "
             "TRY_SUBTRACT(CAST('Infinity' AS DOUBLE), CAST('Infinity' AS DOUBLE)), "
             "TRY_ADD(NULL, 1.0D), TYPEOF(TRY_ADD(1.0F, 1.0F)), TYPEOF(TRY_ADD(1, 1.0F))",
             ['3.5\t1.5\tInfinity\tNaN\t' + r'\N' + '\tfloat\tdouble']),
            ("SELECT TRY_ADD(12.30BD, 0.123BD), TRY_SUBTRACT(12.30BD, 2), TRY_MULTIPLY(1.25BD, 2.0BD), "
             "TYPEOF(TRY_ADD(12.30BD, 0.123BD)), TYPEOF(TRY_MULTIPLY(1.25BD, 2.0BD)), "
             "TRY_ADD(CAST(NULL AS DECIMAL(5,2)), 0.12BD)",
             ['12.423\t10.30\t2.500\tdecimal(6,3)\tdecimal(6,3)\t' + r'\N']),
            ("SELECT TRY_CAST(s AS BIGINT) FROM VALUES (1, '+00000000000000000000042'), "
             "(2, '9223372036854775808'), (3, '-9223372036854775808'), (4, '3.2'), (5, NULL) AS t(k,s) ORDER BY k",
             ['42', r'\N', '-9223372036854775808', r'\N', r'\N']),
            ("SELECT TRY_CAST(128 AS TINYINT), TRY_CAST(127 AS TINYINT), "
             "TRY_CAST('bad' AS BOOLEAN), TRY_CAST(' YeS ' AS BOOLEAN)",
             [r'\N' + '\t127\t' + r'\N' + '\ttrue']),
            ("SELECT TRY_CAST(3.9D AS INT), TRY_CAST(-3.9D AS INT), TRY_CAST(2147483648D AS INT), "
             "TRY_CAST(CAST('NaN' AS DOUBLE) AS BIGINT), TRY_CAST(CAST('Infinity' AS DOUBLE) AS SMALLINT), "
             "TRY_CAST(CAST('-2147483648' AS FLOAT) AS INT)",
             ['\t'.join(['3', '-3', *([r'\N'] * 3), '-2147483648'])]),
            ("SELECT TRY_CAST(127.9BD AS TINYINT), TRY_CAST(-128.9BD AS TINYINT), "
             "TRY_CAST(128.0BD AS TINYINT), TRY_CAST(9223372036854775807.99BD AS BIGINT), "
             "TRY_CAST(-9223372036854775808.99BD AS BIGINT), TRY_CAST(9223372036854775808.00BD AS BIGINT)",
             ['\t'.join(['127', '-128', r'\N', '9223372036854775807', '-9223372036854775808', r'\N'])]),
            ("SELECT TRY_CAST(s AS DOUBLE) FROM VALUES (1, ' 1e2 '), (2, 'NaN'), (3, 'Infinity'), "
             "(4, '3e'), (5, 'bad'), (6, NULL) AS t(k,s) ORDER BY k",
             ['100.0', 'NaN', 'Infinity', r'\N', r'\N', r'\N']),
            ("SELECT TRY_CAST(TRUE AS INT), TRY_CAST(12 AS FLOAT), TRY_CAST('1.5' AS FLOAT), "
             "TRY_CAST('bad' AS FLOAT), HEX(TRY_CAST('ok' AS BINARY))",
             ['1\t12.0\t1.5\t' + r'\N' + '\t6F6B']),
            ("SELECT TRY_ADD(DATE '2024-02-28', 1Y), TRY_ADD(2S, DATE '2024-02-28'), "
             "TRY_SUBTRACT(DATE '2024-03-01', 1), TRY_ADD(DATE '2024-02-28', NULL)",
             ['2024-02-29\t2024-03-01\t2024-02-29\t' + r'\N']),
            ("SELECT * FROM RANGE(1 + 2)", ['0', '1', '2']),
            ("SELECT r.n FROM RANGE(7, 0, -3, 2) AS r(n) ORDER BY n DESC", ['7', '4', '1']),
            ("SELECT COUNT(*) FROM RANGE(2, 2)", ['0']),
            ("SELECT * FROM RANGE(-9223372036854775808L, -9223372036854775807L)", ['-9223372036854775808']),
            ("DESCRIBE QUERY SELECT * FROM RANGE(1 + 2)", ['id\tbigint\t' + r'\N']),
        ]
        range_failures = []
        for sql, expected in range_checks:
            result = subprocess.run([str(binary), 'frontend', 'spark-sql', '-e', sql],
                                    env=settings, capture_output=True, text=True, timeout=15)
            if result.returncode != 0 or result.stdout.splitlines() != expected:
                range_failures.append((sql, result.stdout, result.stderr))
        assert not range_failures, range_failures
        for call, expected in (
            ('RANGE(1, 4, 0)', 'RANGE step cannot be zero'),
            ('RANGE(1, 4, 1, 0)', 'RANGE partition count must be positive'),
            ('RANGE(1.5D)', 'RANGE requires constant integer arguments'),
        ):
            invalid_range = subprocess.run([str(binary), 'frontend', 'spark-sql', '-e', f'SELECT * FROM {call}'],
                                           env=settings, capture_output=True, text=True, timeout=15)
            assert invalid_range.returncode != 0 and expected in invalid_range.stderr, (
                call, invalid_range.stdout, invalid_range.stderr)
        # Spark 4.0.1 SQLQueryTestSuite results/inline-table.sql.out.
        all_null_values = 'select * from values ("one", null), ("two", null) as data(a, b)'
        upstream = subprocess.run(
            [str(binary), 'frontend', 'spark-sql', '-e', all_null_values], env=settings,
            capture_output=True, text=True, timeout=30)
        assert upstream.returncode == 0 and sorted(upstream.stdout.splitlines()) == [
            "one\t" + r"\N", "two\t" + r"\N"], (upstream.stdout, upstream.stderr)
        for sql, expected in (
                (f"DESC QUERY {all_null_values}", ["a\tstring\t" + r"\N", "b\tvoid\t" + r"\N"]),
                ("VALUES (NULL), (NULL); DESC QUERY VALUES (NULL), (NULL); "
                 "DESC QUERY VALUES (CAST(NULL AS BOOLEAN)), (NULL)",
                 [r"\N", r"\N", "col1\tvoid\t" + r"\N", "col1\tboolean\t" + r"\N"]),
                ("VALUES (NULL) AS t(k) UNION ALL VALUES (3) ORDER BY k NULLS FIRST; "
                 "DESC QUERY VALUES (NULL) AS t(k) UNION ALL VALUES (3)",
                 [r"\N", "3", "k\tint\t" + r"\N"]),
                # Spark 4.0.1 SQLQueryTestSuite results/inline-table.sql.out.
                ('select * from values ("one", 1 + 0), ("two", 1 + 3L) as data(a, b)',
                 ["one\t1", "two\t4"]),
                ("SELECT 2 + 3 * 4 AS a, (2 + 3) * 4 AS b, 8 - 3 - 2 AS c",
                 ["14\t20\t3"]),
                ("SELECT user_id * 2 - 1 AS k FROM slice_source "
                 "WHERE (user_id + 1) * 2 = 6 ORDER BY k", ["3", "3"]),
                ("DESC QUERY SELECT 1Y + 2L AS n", ["n\tbigint\t" + r"\N"]),
                # Spark 4.0.1 SQLQueryTestSuite results/operators.sql.out.
                ("select 5 % 3; DESC QUERY select 5 % 3; "
                 "SELECT MOD(-7, 3) AS a, 7 % -3L AS b, 3 + 7 % 4 * 2 AS c, MOD(7, NULL) AS d",
                 ["2", "(5 % 3)\tint\t" + r"\N", "-1\t1\t9\t" + r"\N"]),
                ("VALUES (MOD(7, 2)), (10 % 3) ORDER BY 1; "
                 "DESC QUERY SELECT MOD(7Y, 3L) AS k",
                 ["1", "1", "k\tbigint\t" + r"\N"]),
                ("select 5 div 2; DESC QUERY select 5 div 2",
                 ["2", "(5 div 2)\tbigint\t" + r"\N"]),
                ("select 5 div null; DESC QUERY select 5 div null; "
                 "select null div 5; DESC QUERY select null div 5",
                 [r"\N", "(5 div NULL)\tbigint\t" + r"\N",
                  r"\N", "(NULL div 5)\tbigint\t" + r"\N"]),
                ("SELECT amount DIV NULL AS a, NULL DIV user_id AS b FROM slice_source WHERE user_id = 0; "
                 "VALUES (NULL DIV 5), (5 DIV NULL); "
                 "SELECT CAST(NULL DIV 5 AS INT), CASE WHEN TRUE THEN NULL DIV 5 ELSE 2L END",
                 [r"\N" + "\t" + r"\N", r"\N", r"\N", r"\N" + "\t" + r"\N"]),
                ("SELECT -7 DIV 2 AS a, 7 DIV -2 AS b, 3 + 10 DIV 3 * 2 AS c, "
                 "CAST(NULL AS INT) DIV 5 AS d", ["-3\t-3\t9\t" + r"\N"]),
                ("VALUES (2, 'b'), (1, 'a') AS t(k, label) ORDER BY k", ["1\ta", "2\tb"]),
                ("DESC QUERY VALUES (1.00BD, 'hello') t(amount, greeting)",
                 ["amount\tdecimal(3,2)\t" + r"\N", "greeting\tstring\t" + r"\N"]),
                ("WITH t(x) AS (SELECT NULL) SELECT * FROM t; "
                 "DESC QUERY WITH t(x) AS (SELECT NULL) SELECT * FROM t; "
                 "SELECT CAST(t.x AS BIGINT) AS n, t.x = 1 AS missing FROM (SELECT NULL AS x) t",
                 [r"\N", "x\tvoid\t" + r"\N", r"\N" + "\t" + r"\N"]),
                ("SELECT NULL AS k UNION ALL SELECT 1 ORDER BY k NULLS FIRST; "
                 "DESC QUERY SELECT NULL AS k UNION ALL SELECT 1; "
                 "DESC QUERY SELECT NULL AS k UNION ALL SELECT NULL",
                 [r"\N", "1", "k\tint\t" + r"\N", "k\tvoid\t" + r"\N"]),
                ("DESC QUERY SELECT (SELECT NULL) AS k", ["k\tvoid\t" + r"\N"]),
                ("VALUES 2 AS t(k) UNION ALL SELECT 1 ORDER BY k", ["1", "2"])):
            spark = subprocess.run([str(binary), 'frontend', 'spark-sql', '-e', sql], env=settings,
                                   capture_output=True, text=True, timeout=30)
            assert spark.returncode == 0 and spark.stdout.splitlines() == expected, (
                sql, expected, spark.stdout, spark.stderr)
        for sql, expected in (
                ("SELECT .0120 AS a, -2. AS b, 3BD AS c, 9223372036854775808 AS d",
                 ["0.0120\t-2\t3\t9223372036854775808"]),
                ("SELECT 1.25 AS k UNION ALL SELECT 9223372036854775807L ORDER BY k",
                 ["1.25", "9223372036854775807.00"]),
                ("WITH t AS (SELECT 1 AS k UNION SELECT 1.00) SELECT (SELECT k FROM t) AS result",
                 ["1.00"]),
                ("SELECT 1 AS k INTERSECT SELECT 1.00 ORDER BY k", ["1.00"]),
                ("SELECT 2 AS k EXCEPT SELECT 3.00 ORDER BY k", ["2.00"]),
                ("VALUES (1.20), (9223372036854775807L), (NULL) ORDER BY 1 NULLS LAST",
                 ["1.20", "9223372036854775807.00", r"\N"]),
                ("SELECT CAST(7 AS DECIMAL(5, 2)) AS k, CAST(NULL AS DECIMAL) AS missing",
                 ["7.00\t" + r"\N"]),
                ("SELECT CAST(12.3 AS DECIMAL(5, 3)) AS v", ["12.300"]),
                ("VALUES (1.20), (12.345) ORDER BY 1", ["1.200", "12.345"]),
                ("SELECT CAST(7 AS BIGINT) AS k, CAST(NULL AS STRING) AS missing", ["7\t" + r"\N"]),
                ("SELECT CAST(col1 AS SMALLINT) AS k FROM VALUES (127), (128) ORDER BY k", ["127", "128"]),
                ("VALUES (CAST(NULL AS BIGINT)), (NULL) ORDER BY 1", [r"\N", r"\N"]),
                ("VALUES (2, 'b'), (1, 'a') ORDER BY col1", ["1\ta", "2\tb"]),
                ("SELECT t.n, t.label FROM VALUES (1Y, 'a'), (2147483648L, 'b'), (NULL, 'c') "
                 "AS t(n, label) ORDER BY n NULLS LAST", ["1\ta", "2147483648\tb", r"\N" + "\tc"]),
                ("WITH q AS (VALUES 1, 2, 2) SELECT COUNT(*) FROM q", ["3"]),
                ("SELECT 3 UNION ALL VALUES (1), (2) ORDER BY 1", ["1", "2", "3"]),
                ("VALUES (1F), (16777217), (NULL) ORDER BY 1 NULLS LAST",
                 ["1.0", "16777217.0", r"\N"]),
                ("DESC QUERY VALUES (1F), (2F); DESC QUERY VALUES (1F), (2Y); "
                 "DESC QUERY VALUES (1F), (2.5BD)",
                 ["col1\tfloat\t" + r"\N", "col1\tdouble\t" + r"\N", "col1\tdouble\t" + r"\N"]),
                ("SELECT 1F AS v UNION ALL SELECT 16777217L ORDER BY v", ["1.0", "16777217.0"]),
                ("SELECT 1F AS v UNION SELECT 1.0BD", ["1.0"]),
                ("SELECT CASE WHEN FALSE THEN 1F ELSE 16777217 END AS v", ["16777217.0"])):
            spark = subprocess.run([str(binary), 'frontend', 'spark-sql', '-e', sql], env=settings,
                                   capture_output=True, text=True, timeout=30)
            assert spark.returncode == 0 and spark.stdout.splitlines() == expected, (
                sql, expected, spark.stdout, spark.stderr)
        for sql, expected in (
                ("SELECT user_id, RANK() OVER (ORDER BY user_id) AS r, DENSE_RANK() OVER (ORDER BY user_id) AS d "
                 "FROM slice_source WHERE user_id <= 2",
                 ["0\t1\t1", "1\t2\t2", "1\t2\t2", "2\t4\t3", "2\t4\t3"]),
                ("SELECT user_id, amount, ROW_NUMBER() OVER (PARTITION BY user_id ORDER BY amount DESC NULLS LAST "
                 "ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS n FROM slice_source WHERE user_id = 1",
                 ["1\t6\t1", "1\t4\t2"])):
            spark = subprocess.run([str(binary), 'frontend', 'spark-sql', '-e', sql], env=settings,
                                   capture_output=True, text=True, timeout=30)
            assert spark.returncode == 0 and sorted(spark.stdout.splitlines()) == sorted(expected), (
                sql, expected, spark.stdout, spark.stderr)
        for sql, expected in (
                ("SELECT user_id, NTILE(1 + 1) OVER (ORDER BY user_id, amount) AS tile "
                 "FROM slice_source WHERE user_id <= 2 ORDER BY user_id",
                 ["0\t1", "1\t1", "1\t1", "2\t2", "2\t2"]),
                ("SELECT amount, NTILE(5) OVER w AS tile, NTILE() OVER w AS one "
                 "FROM slice_source WHERE user_id = 1 WINDOW w AS (PARTITION BY user_id ORDER BY amount DESC) "
                 "ORDER BY amount DESC", ["6\t1\t1", "4\t2\t1"]),
                ("DESCRIBE QUERY SELECT NTILE(2) OVER (ORDER BY user_id) AS tile FROM slice_source",
                 ["tile\tint\t" + r"\N"])):
            spark = subprocess.run([str(binary), 'frontend', 'spark-sql', '-e', sql], env=settings,
                                   capture_output=True, text=True, timeout=30)
            assert spark.returncode == 0 and spark.stdout.splitlines() == expected, (
                sql, expected, spark.stdout, spark.stderr)
        for window, fractions in (
                ("PERCENT_RANK() OVER (ORDER BY user_id)", [0.0, 0.5, 0.5]),
                ("CUME_DIST() OVER (ORDER BY user_id RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)",
                 [1/3, 1.0, 1.0])):
            sql = (f"SELECT user_id, {window} AS w FROM slice_source WHERE user_id <= 1")
            spark = subprocess.run([str(binary), 'frontend', 'spark-sql', '-e', sql], env=settings,
                                   capture_output=True, text=True, timeout=30)
            assert spark.returncode == 0, (sql, spark.stdout, spark.stderr)
            actual = sorted((int(row[0]), float(row[1])) for row in
                            (line.split('\t') for line in spark.stdout.splitlines()))
            assert len(actual) == 3 and [row[0] for row in actual] == [0, 1, 1] and all(
                abs(row[1] - expected) < 1e-12 for row, expected in zip(actual, fractions)), actual
        for sql, expected in (
                ("SELECT user_id, COUNT(*) OVER (w) AS n, RANK() OVER alias_w AS r "
                 "FROM slice_source WHERE user_id <= 2 "
                 "WINDOW alias_w AS w, w AS (ORDER BY user_id) ORDER BY user_id",
                 ["0\t1\t1", "1\t3\t2", "1\t3\t2", "2\t5\t4", "2\t5\t4"]),
                ("SELECT COUNT(*) OVER w AS n FROM slice_source WHERE user_id = 1 "
                 "ORDER BY n WINDOW w AS () LIMIT 1", ["2"]),
                ("WITH q AS (SELECT COUNT(*) OVER w AS n FROM slice_source WHERE user_id = 1 "
                 "WINDOW w AS ()) SELECT MAX(n) OVER w AS m FROM q WINDOW w AS (ORDER BY n)",
                 ["2", "2"])):
            spark = subprocess.run([str(binary), 'frontend', 'spark-sql', '-e', sql], env=settings,
                                   capture_output=True, text=True, timeout=30)
            assert spark.returncode == 0 and spark.stdout.splitlines() == expected, (
                sql, expected, spark.stdout, spark.stderr)
        for sql, expected in (
                ("SELECT user_id, amount, FIRST_VALUE(amount) RESPECT NULLS OVER w AS first_amount, "
                 "LAST_VALUE(amount, false) OVER w AS last_amount FROM slice_source WHERE user_id = 2 "
                 "WINDOW w AS (PARTITION BY user_id ORDER BY amount NULLS FIRST "
                 "ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) ORDER BY amount NULLS FIRST",
                 ["\t".join(("2", r"\N", r"\N", "10")), "\t".join(("2", "10", r"\N", "10"))]),
                ("SELECT amount, LEAD(amount) OVER w, LAG(amount, -1, 99) RESPECT NULLS OVER w, "
                 "LAG(amount, 0) OVER w FROM slice_source WHERE user_id = 2 "
                 "WINDOW w AS (PARTITION BY user_id ORDER BY amount NULLS LAST) ORDER BY amount NULLS LAST",
                 ["\t".join(("10", r"\N", r"\N", "10")), "\t".join((r"\N", r"\N", "99", r"\N"))]),
                ("SELECT amount, LEAD(amount, 1 + 1, 99) OVER (ORDER BY amount), "
                 "LAG(amount, 1, 0) OVER (ORDER BY amount) FROM slice_source "
                 "WHERE user_id = 1 ORDER BY amount", ["4\t99\t0", "6\t99\t4"]),
                ("SELECT amount, NTH_VALUE(amount, 1 + 1) RESPECT NULLS OVER w, "
                 "NTH_VALUE(amount, 3, false) OVER w FROM slice_source WHERE user_id = 1 "
                 "WINDOW w AS (ORDER BY amount) ORDER BY amount",
                 ["\t".join(("4", r"\N", r"\N")), "\t".join(("6", "6", r"\N"))]),
                ("SELECT amount, NTH_VALUE(amount, 1) OVER (ORDER BY amount NULLS FIRST "
                 "ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) FROM slice_source "
                 "WHERE user_id = 2 ORDER BY amount NULLS FIRST",
                 ["\t".join((r"\N", r"\N")), "10\t" + r"\N"]),
                ("SELECT amount, FIRST_VALUE(amount) OVER (ORDER BY amount ROWS BETWEEN 1 PRECEDING AND CURRENT ROW), "
                 "LAST_VALUE(amount) OVER (ORDER BY amount) FROM slice_source "
                 "WHERE user_id = 1 ORDER BY amount", ["4\t4\t4", "6\t4\t6"])):
            spark = subprocess.run([str(binary), 'frontend', 'spark-sql', '-e', sql], env=settings,
                                   capture_output=True, text=True, timeout=30)
            assert spark.returncode == 0 and spark.stdout.splitlines() == expected, (
                sql, expected, spark.stdout, spark.stderr)
        for sql, equivalent in (
                ("SELECT user_id, RANK() OVER (DISTRIBUTE BY user_id % 2 SORT BY amount NULLS LAST) "
                 "FROM slice_source", ("DISTRIBUTE BY", "PARTITION BY", "SORT BY", "ORDER BY")),
                ("SELECT user_id, COUNT(*) OVER w FROM slice_source WINDOW w AS (CLUSTER BY amount > 0)",
                 ("CLUSTER BY", "PARTITION BY")),
                ("SELECT user_id, COUNT(*) OVER (ORDER BY user_id NULLS FIRST "
                 "RANGE BETWEEN (1 + 1) PRECEDING AND (2 - 1) FOLLOWING) FROM slice_source",
                 ("(1 + 1) PRECEDING", "2 PRECEDING", "(2 - 1) FOLLOWING", "1 FOLLOWING")),
                ("SELECT amount, COUNT(*) OVER (SORT BY amount ROWS BETWEEN (-1 + 0) FOLLOWING AND 0 FOLLOWING) "
                 "FROM slice_source WHERE user_id = 1",
                 ("SORT BY", "ORDER BY", "(-1 + 0) FOLLOWING", "1 PRECEDING", "0 FOLLOWING", "CURRENT ROW"))):
            oracle = sql
            for old, new in zip(equivalent[::2], equivalent[1::2]):
                oracle = oracle.replace(old, new)
            expected = sorted("\t".join(r"\N" if value is None else str(value) for value in row)
                              for row in db.execute(oracle).fetchall())
            spark = subprocess.run([str(binary), 'frontend', 'spark-sql', '-e', sql], env=settings,
                                   capture_output=True, text=True, timeout=30)
            assert spark.returncode == 0 and sorted(spark.stdout.splitlines()) == expected, (
                sql, expected, spark.stdout, spark.stderr)
        for sql in (
                ("SELECT user_id, COUNT(*) OVER w + 1 AS n, "
                 "CAST(RANK() OVER w AS BIGINT) + COUNT(*) OVER w AS combined "
                 "FROM slice_source WINDOW w AS (ORDER BY user_id NULLS FIRST)"),
                ("SELECT user_id, RANK() OVER w FROM slice_source "
                 "WINDOW w AS (PARTITION BY user_id % 2 ORDER BY user_id + 1 DESC NULLS LAST)"),
                ("SELECT user_id, COUNT(*) OVER (PARTITION BY amount > 0) FROM slice_source"),
                ("SELECT user_id, COUNT(*) + RANK() OVER (ORDER BY user_id + 1 NULLS FIRST) "
                 "FROM slice_source GROUP BY user_id"),
                ("SELECT user_id, COALESCE(MAX(amount) OVER (PARTITION BY user_id), CAST(0 AS BIGINT)) AS most "
                 "FROM slice_source"),
                ("SELECT user_id, COUNT(*) + RANK() OVER (ORDER BY user_id NULLS FIRST) AS score "
                 "FROM slice_source GROUP BY user_id"),
                ("SELECT user_id, COUNT(*) OVER (), COUNT(amount) OVER (PARTITION BY user_id), "
                 "MIN(amount) OVER (PARTITION BY user_id), MAX(amount) OVER (PARTITION BY user_id) "
                 "FROM slice_source"),
                "SELECT user_id, COUNT(*) OVER (ORDER BY user_id NULLS FIRST) FROM slice_source",
                ("SELECT user_id, SUM(amount) OVER (ORDER BY user_id NULLS FIRST "
                 "RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) FROM slice_source"),
                ("SELECT user_id, amount, AVG(amount) OVER (PARTITION BY user_id ORDER BY amount NULLS LAST "
                 "ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) FROM slice_source"),
                ("SELECT user_id, COUNT(*) OVER (ORDER BY user_id NULLS FIRST "
                 "ROWS BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING) FROM slice_source GROUP BY user_id"),
                ("SELECT user_id, COUNT(*) OVER (ORDER BY user_id ASC NULLS FIRST RANGE 1 PRECEDING), "
                 "SUM(amount) OVER (ORDER BY user_id DESC NULLS LAST RANGE BETWEEN CURRENT ROW AND 1 FOLLOWING) "
                 "FROM slice_source"),
                ("SELECT user_id, MAX(amount) OVER w FROM slice_source "
                 "WINDOW w AS (ORDER BY user_id NULLS FIRST RANGE BETWEEN 1 PRECEDING AND 2147483648 FOLLOWING)"),
                ("SELECT user_id, COUNT(*) OVER (ORDER BY user_id NULLS FIRST RANGE BETWEEN 0 PRECEDING AND "
                 "0 FOLLOWING) FROM slice_source"),
                ("SELECT user_id, COUNT(*) OVER (ORDER BY CAST(user_id AS DECIMAL(8, 2)) DESC NULLS FIRST "
                 "RANGE BETWEEN .50 PRECEDING AND 1.25 FOLLOWING) FROM slice_source"),
                ("SELECT user_id, COUNT(*) OVER w FROM slice_source WINDOW w AS "
                 "(ORDER BY CAST(user_id AS DECIMAL(8, 2)) NULLS FIRST RANGE 1.25 PRECEDING)")):
            expected = sorted("\t".join(r"\N" if value is None else str(value) for value in row)
                              for row in db.execute(sql).fetchall())
            spark = subprocess.run([str(binary), 'frontend', 'spark-sql', '-e', sql], env=settings,
                                   capture_output=True, text=True, timeout=30)
            actual = sorted(spark.stdout.splitlines())
            assert spark.returncode == 0 and actual == expected, (sql, expected, actual, spark.stderr)
        for sql, error in (
                ("SELECT CUME_DIST() OVER (ORDER BY user_id ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) "
                 "FROM slice_source", "window frame must match"),
                ("SELECT ROW_NUMBER() OVER ()", "ranking window requires ORDER BY"),
                ("SELECT 1E309", "DOUBLE literal out of range"),
                ("SELECT -3.4028235E39f", "FLOAT literal out of range"),
                ("SELECT 1e+", "expected digits in numeric exponent"),
                ("SELECT 1.20E-38BD", "DECIMAL literal precision exceeds 38"),
                ("SELECT 1E38BD", "DECIMAL literal precision exceeds 38"),
                ("SELECT 1E2147483648BD", "DECIMAL exponent out of range"),
                ("SELECT COUNT(*) OVER (CLUSTER BY user_id ORDER BY amount) FROM slice_source",
                 "expected closing window parenthesis"),
                ("SELECT COUNT(*) OVER (ORDER BY amount ROWS user_id PRECEDING) FROM slice_source",
                 "ROWS frame offset requires a constant INT"),
                ("SELECT COUNT(*), RANK() OVER (ORDER BY amount + 1) FROM slice_source GROUP BY user_id",
                 "window key must appear in GROUP BY"),
                ("SELECT LEAD(amount, user_id) OVER (ORDER BY amount) FROM slice_source", "constant INT offset"),
                ("SELECT LAG(amount) OVER () FROM slice_source", "LEAD and LAG require ORDER BY"),
                ("SELECT NTH_VALUE(amount, 0) OVER (ORDER BY user_id) FROM slice_source",
                 "NTH_VALUE requires a positive constant INT position"),
                ("SELECT NTH_VALUE(amount, 1) OVER () FROM slice_source", "NTH_VALUE requires ORDER BY"),
                ("SELECT LEAD(amount) OVER (ORDER BY amount ROWS CURRENT ROW) FROM slice_source",
                 "LEAD and LAG do not accept a window frame"),
                ("SELECT LAST_VALUE(amount, amount > 0) OVER (ORDER BY user_id) FROM slice_source",
                 "first/last null policy must be a BOOLEAN literal"),
                ("SELECT NTILE(0) OVER (ORDER BY user_id) FROM slice_source", "positive constant INT"),
                ("SELECT NTILE(user_id) OVER (ORDER BY amount) FROM slice_source", "positive constant INT"),
                ("SELECT NTILE(2) OVER () FROM slice_source", "ranking window requires ORDER BY"),
                ("SELECT NTILE(2) OVER (ORDER BY user_id RANGE UNBOUNDED PRECEDING) FROM slice_source",
                 "window frame must match"),
                ("SELECT user_id FROM slice_source WHERE COUNT(*) OVER () > 0", "aggregate requires SELECT or HAVING"),
                ("SELECT COUNT(*) FROM slice_source HAVING RANK() OVER (ORDER BY user_id) > 0",
                 "HAVING does not support window functions"),
                ("SELECT COUNT(*) OVER missing FROM slice_source", "unknown WINDOW reference"),
                ("SELECT COUNT(*) OVER w FROM slice_source WINDOW w AS (), w AS ()", "duplicate WINDOW definition"),
                ("SELECT COUNT(*) OVER w FROM slice_source WINDOW w AS missing", "unknown WINDOW definition"),
                ("SELECT COUNT(*) OVER w FROM slice_source WINDOW w AS b, b AS c, c AS ()",
                 "WINDOW definition must reference an inline specification"),
                ("WITH q AS (SELECT COUNT(*) OVER w AS n FROM slice_source WINDOW w AS ()) "
                 "SELECT MAX(n) OVER w FROM q", "unknown WINDOW reference"),
                ("SELECT COUNT(amount) FILTER (WHERE amount > 1) OVER (PARTITION BY user_id) FROM slice_source",
                 "aggregate window functions do not support FILTER"),
                ("SELECT COUNT(DISTINCT amount) OVER (PARTITION BY user_id) FROM slice_source",
                 "aggregate window functions do not support DISTINCT"),
                ("SELECT COUNT(*) OVER (ORDER BY user_id ROWS BETWEEN 1 PRECEDING AND 2 PRECEDING) "
                 "FROM slice_source", "invalid window frame boundary order"),
                ("SELECT COUNT(*) OVER (RANGE 1 PRECEDING) FROM slice_source",
                 "RANGE offsets require exactly one ORDER BY column"),
                ("SELECT COUNT(*) OVER (ORDER BY user_id, amount RANGE 1 PRECEDING) FROM slice_source",
                 "RANGE offsets require exactly one ORDER BY column"),
                ("SELECT COUNT(*) OVER (ORDER BY user_id RANGE BETWEEN 1 PRECEDING AND 2 PRECEDING) "
                 "FROM slice_source", "invalid window frame boundary order"),
                ("SELECT COUNT(*) OVER (ORDER BY user_id RANGE BETWEEN (3 - 2) PRECEDING AND (1 + 1) PRECEDING) "
                 "FROM slice_source", "invalid window frame boundary order"),
                ("SELECT COUNT(*) OVER (ORDER BY user_id RANGE (2147483647 + 1) PRECEDING) FROM slice_source",
                 "RANGE requires a representable constant integer offset"),
                ("SELECT COUNT(*) OVER (ORDER BY CAST(user_id AS DECIMAL(8, 2)) "
                 "RANGE BETWEEN .55 PRECEDING AND 1.1 PRECEDING) FROM slice_source",
                 "invalid window frame boundary order"),
                ("SELECT COUNT(*) OVER (ORDER BY CAST(user_id AS DECIMAL(8, 2)) "
                 "RANGE .125 PRECEDING) FROM slice_source", "RANGE offset exceeds the exact DECIMAL sort-key type"),
                ("select 5 div 0", "zero"),
                ("select 5 % 0", "zero"),
                ("select mod(7, 0)", "zero"),
                ("SELECT 123456789012345678901234567890123456789", "DECIMAL literal precision exceeds 38"),
                ("VALUES (1, 2), (3)", "same width"),
                ("VALUES (1, 2) AS t(k)", "column alias count must match query output"),
                ("VALUES (1), (TRUE)", "types are incompatible"),
                ("SELECT CAST(1 AS DECIMAL(2, 3))", "invalid DECIMAL precision or scale"),
                ("SELECT CAST(128 AS TINYINT)", "out of range")):
            spark = subprocess.run([str(binary), 'frontend', 'spark-sql', '-e', sql], env=settings,
                                   capture_output=True, text=True, timeout=30)
            assert spark.returncode != 0 and error in spark.stderr, (sql, spark.stdout, spark.stderr)
    elif sys.argv[2:] == ["membership"]:
        for sql, expected in (
                ("SELECT NULL = 1 AS a, NULL <=> NULL AS b, NULL IS DISTINCT FROM 1 AS c, "
                 "NOT NULL AS d, NULL IS UNKNOWN AS e, FALSE AND NULL AS f",
                 ["\t".join((r"\N", "true", "true", r"\N", "true", "false"))]),
                ("SELECT 1 IN (2, NULL) AS a, 1 IN (1, NULL) AS b, NULL IN (1, 2) AS c, "
                 "3 BETWEEN NULL AND 2 AS d, 1 BETWEEN NULL AND 2 AS e",
                 ["\t".join((r"\N", "true", r"\N", "false", r"\N"))]),
                ("SELECT 16777217 = 16777216F AS a, 16777217 <=> 16777216F AS b, "
                 "16777217 IN (16777216F, NULL) AS c, 16777217 NOT IN (16777216F, 1D) AS d, "
                 "16777217 BETWEEN 16777216F AND 16777216F AS e, 1.5F IN (1.5BD) AS f",
                 ["\t".join(("false", "false", r"\N", "true", "false", "true"))]),
                ("SELECT user_id FROM slice_source WHERE user_id BETWEEN 1.5F AND 3.5D "
                 "AND user_id IN (2F, 3.0BD) ORDER BY user_id", ["2", "2", "3", "3"]),
                ("SELECT 16777217 IN (SELECT 16777216F), 16777216F IN (SELECT 16777217L), "
                 "1.5BD IN (SELECT 1.5F), 16777217 NOT IN (SELECT 16777216F UNION ALL SELECT NULL)",
                 ["\t".join(("false", "false", "true", r"\N"))]),
                ("SELECT NULL IN (SELECT 1) AS a, NULL IN (SELECT 1 WHERE FALSE) AS b; "
                 "SELECT 7 WHERE NULL; SELECT CASE NULL WHEN 1 THEN 1 ELSE 2 END",
                 [r"\N" + "\tfalse", "2"]),
                ("SELECT 1 = 1 AS eq, 1 = 2 OR FALSE AS miss, "
                 "CAST(NULL AS BOOLEAN) AND TRUE AS unknown_value", ["true\tfalse\t" + r"\N"]),
                ("SELECT (amount = 4) IS NOT FALSE AS match FROM slice_source "
                 "WHERE user_id = 2 ORDER BY match", ["false", "true"]),
                ("SELECT (amount = 4) IS DISTINCT FROM TRUE AS differs, "
                 "amount IS NOT DISTINCT FROM CAST(NULL AS BIGINT) AS missing "
                 "FROM slice_source WHERE user_id = 2 ORDER BY missing",
                 ["true\tfalse", "true\ttrue"]),
                ("SELECT COUNT(*) > 1 AS multiple FROM slice_source WHERE user_id = 1", ["true"])):
            spark = subprocess.run([str(binary), 'frontend', 'spark-sql', '-e', sql], env=settings,
                                   capture_output=True, text=True, timeout=30)
            assert spark.returncode == 0 and spark.stdout.splitlines() == expected, (
                sql, expected, spark.stdout, spark.stderr)
        for test, expected in (
                ("IS TRUE", ["1"]), ("IS NOT TRUE", ["2", "3"]),
                ("IS FALSE", ["2"]), ("IS NOT FALSE", ["1", "3"]),
                ("IS UNKNOWN", ["3"]), ("IS NOT UNKNOWN", ["1", "2"])):
            sql = ("SELECT k FROM (VALUES (1, TRUE), (2, FALSE), (3, CAST(NULL AS BOOLEAN))) t(k, b) "
                   f"WHERE b {test} ORDER BY k")
            spark = subprocess.run([str(binary), 'frontend', 'spark-sql', '-e', sql], env=settings,
                                   capture_output=True, text=True, timeout=30)
            assert spark.returncode == 0 and spark.stdout.splitlines() == expected, (
                sql, expected, spark.stdout, spark.stderr)
        for sql, expected in (
                ("WITH t(table) AS (SELECT 7) SELECT (TABLE t) AS k", ["7"]),
                ("WITH t(table) AS (SELECT 7) SELECT ((table)) FROM t "
                 "WHERE (table) IN ((table)) AND (table IN (7)) AND ((table)) = (7)", ["7"]),
                ("WITH t AS (SELECT 7 AS k UNION ALL SELECT 9) SELECT 7 WHERE 7 IN ((TABLE t))", ["7"]),
                ("SELECT 7 WHERE EXISTS (TABLE slice_source)", ["7"])):
            spark = subprocess.run([str(binary), 'frontend', 'spark-sql', '-e', sql], env=settings,
                                   capture_output=True, text=True, timeout=30)
            assert spark.returncode == 0 and spark.stdout.splitlines() == expected, (
                sql, expected, spark.stdout, spark.stderr)
        for predicate in (
                "user_id IN (1, 3, 3)",
                "((user_id)) BETWEEN (1) AND (3) AND (amount) IS NOT NULL",
                "(amount = 4) IS NOT FALSE",
                "amount IS DISTINCT FROM user_id",
                "amount IS NOT DISTINCT FROM CAST(NULL AS BIGINT)",
                "((SELECT 4) = user_id)",
                "user_id IN ((SELECT amount FROM slice_source WHERE amount = 4))",
                "user_id NOT IN (amount, 2)",
                "user_id BETWEEN 1 AND 3 AND amount IS NOT NULL",
                "amount NOT BETWEEN 0 AND 10 OR amount IS NULL",
                "user_id IN (SELECT amount FROM slice_source WHERE amount IS NULL OR amount = 4)",
                "user_id NOT IN (SELECT amount FROM slice_source WHERE amount IS NULL OR amount = 4)",
                "user_id NOT IN (SELECT amount FROM slice_source WHERE amount = 4)",
                "user_id NOT IN (SELECT amount FROM slice_source WHERE FALSE)"):
            sql = f"SELECT user_id FROM slice_source WHERE {predicate} ORDER BY 1 NULLS FIRST"
            expected = [r"\N" if row[0] is None else str(row[0]) for row in db.execute(sql).fetchall()]
            spark = subprocess.run([str(binary), 'frontend', 'spark-sql', '-e', sql], env=settings,
                                   capture_output=True, text=True, timeout=30)
            assert spark.returncode == 0 and spark.stdout.splitlines() == expected, (
                sql, expected, spark.stdout, spark.stderr)
        sql = "SELECT 7 WHERE 7 IN (SELECT 7, 8)"
        spark = subprocess.run([str(binary), 'frontend', 'spark-sql', '-e', sql], env=settings,
                               capture_output=True, text=True, timeout=30)
        assert spark.returncode != 0 and "IN subquery must return exactly one column" in spark.stderr
    elif not sys.argv[2:]:
        def run_session_sql(sql):
            return subprocess.run(
                [str(binary), 'frontend', 'spark-sql', '-e', sql],
                env=settings, capture_output=True, text=True, timeout=30)

        time_zone = "spark.sql.session.timeZone"
        utc_session = run_session_sql(
            f"SET {time_zone}; SELECT current_timezone(); SET TIME ZONE 'Z'; "
            "SELECT current_timezone(), TIMESTAMP '2024-03-01 00:00:00'; "
            f"SET {time_zone}=+00:00; SELECT current_timezone(); "
            f"RESET {time_zone}; SELECT current_timezone(); DESCRIBE QUERY SELECT current_timezone()")
        assert utc_session.returncode == 0 and utc_session.stdout.splitlines() == [
            f"{time_zone}\tUTC", "UTC", f"{time_zone}\tZ", "Z\t2024-03-01 00:00:00",
            f"{time_zone}\t+00:00", "+00:00", "UTC", "current_timezone()\tstring\t" + r"\N",
        ], (utc_session.stdout, utc_session.stderr)
        non_utc_session = run_session_sql("SET TIME ZONE 'Asia/Shanghai'; SELECT current_timezone()")
        assert non_utc_session.returncode != 0 and not non_utc_session.stdout and (
            "supports only UTC session time zones" in non_utc_session.stderr), (
                non_utc_session.stdout, non_utc_session.stderr)

        sql = (
            "SELECT MONTHNAME(DATE '2024-01-01'), DAYNAME(DATE '2024-06-02'), "
            "MONTHNAME(TIMESTAMP_NTZ '1582-10-15 13:10:15'), DAYNAME('1582-10-15'), "
            "MONTHNAME('2024-12-31'), DAYNAME(DATE '2024-06-08'), "
            "MONTHNAME(NULL), DAYNAME(NULL); "
            "DESCRIBE QUERY SELECT MONTHNAME(DATE '2024-01-01') AS month, DAYNAME(DATE '2024-06-02') AS day")
        expected = ["Jan\tSun\tOct\tFri\tDec\tSat\t" + r"\N" + "\t" + r"\N",
                    "month\tstring\t" + r"\N", "day\tstring\t" + r"\N"]
        spark = subprocess.run([str(binary), 'frontend', 'spark-sql', '-e', sql], env=settings,
                               capture_output=True, text=True, timeout=30)
        assert spark.returncode == 0 and spark.stdout.splitlines() == expected, (spark.stdout, spark.stderr)
        for sql in (
                "SELECT user_id AS k, amount AS v FROM slice_source "
                "ORDER BY 1 ASC NULLS FIRST, 2 DESC LIMIT 4 OFFSET 2",
                "SELECT user_id, amount FROM slice_source ORDER BY 1 DESC, 2 DESC LIMIT ALL OFFSET 2",
                "SELECT user_id, amount FROM slice_source ORDER BY 1 DESC, 2 DESC OFFSET 2",
                "SELECT user_id AS k, COUNT(*) AS n FROM slice_source GROUP BY user_id "
                "ORDER BY 2 DESC, 1 ASC NULLS FIRST LIMIT 3 OFFSET 1",
                "SELECT user_id FROM slice_source ORDER BY 1 DESC LIMIT 0 OFFSET 2",
                "SELECT 1 AS v OFFSET 2",
                "SELECT user_id AS k, COUNT(*) AS n FROM slice_source GROUP BY 1 "
                "HAVING n > 1 ORDER BY 1 DESC",
                "SELECT user_id AS k, COUNT(*) AS n FROM slice_source GROUP BY k ORDER BY k DESC",
                "SELECT user_id AS amount, COUNT(*) AS n FROM slice_source "
                "GROUP BY amount, user_id ORDER BY 1 DESC, 2 DESC",
                "SELECT 7 AS k, COUNT(*) AS n FROM slice_source GROUP BY 1",
                "SELECT user_id AS k, COUNT(*) AS n FROM slice_source GROUP BY ALL ORDER BY k DESC",
                "SELECT COUNT(*) AS n FROM slice_source WHERE user_id > 100 GROUP BY ALL",
                "SELECT * FROM slice_source GROUP BY ALL ORDER BY 1 DESC, 2 DESC"):
            expected = ['\t'.join(r'\N' if value is None else str(value) for value in row)
                        for row in db.execute(sql).fetchall()]
            spark = subprocess.run([str(binary), 'frontend', 'spark-sql', '-e', sql], env=settings,
                                   capture_output=True, text=True, timeout=30)
            assert spark.returncode == 0 and spark.stdout.splitlines() == expected, (
                sql, expected, spark.stdout, spark.stderr)
        first = "SELECT user_id AS k FROM slice_source WHERE user_id < 3 OR user_id IS NULL"
        second = "SELECT user_id FROM slice_source WHERE user_id > 1 OR user_id IS NULL"
        for sql in (
                *(f"{first} {operator} {second} ORDER BY 1 DESC"
                  for operator in ("UNION ALL", "UNION", "INTERSECT", "EXCEPT")),
                "SELECT 1 AS k UNION SELECT 2 INTERSECT SELECT 3 ORDER BY k DESC",
                "(SELECT user_id AS k FROM slice_source ORDER BY 1 DESC LIMIT 3) "
                "UNION ALL SELECT 9 ORDER BY 1 DESC LIMIT 2 OFFSET 1",
                "SELECT 1 AS k UNION ALL SELECT 2147483648 ORDER BY 1 DESC",
                f"{first} MINUS {second} ORDER BY 1 DESC",
                f"{first} INTERSECT ALL {second} ORDER BY 1 DESC NULLS LAST",
                f"{first} EXCEPT ALL {second} ORDER BY 1 ASC NULLS FIRST",
                "SELECT user_id, amount FROM slice_source INTERSECT ALL "
                "SELECT user_id, amount FROM slice_source WHERE user_id > 0 "
                "ORDER BY 1 DESC NULLS LAST, 2 ASC NULLS FIRST",
                "(SELECT user_id AS k FROM slice_source ORDER BY 1 DESC LIMIT 3) "
                "ORDER BY k ASC NULLS FIRST OFFSET 1"):
            oracle = sql.replace(" MINUS ", " EXCEPT ")
            expected = ['\t'.join(r'\N' if value is None else str(value) for value in row)
                        for row in db.execute(oracle).fetchall()]
            spark = subprocess.run([str(binary), 'frontend', 'spark-sql', '-e', sql], env=settings,
                                   capture_output=True, text=True, timeout=30)
            assert spark.returncode == 0 and spark.stdout.splitlines() == expected, (
                sql, expected, spark.stdout, spark.stderr)
        for sql in (
                f"{first} INTERSECT ALL {second}",
                f"{first} EXCEPT ALL {second}",
                f"{first} EXCEPT ALL SELECT user_id FROM slice_source WHERE user_id > 100",
                "SELECT user_id, amount FROM slice_source EXCEPT ALL "
                "SELECT user_id, amount FROM slice_source WHERE amount IS NULL",
                f"{first} INTERSECT ALL SELECT user_id FROM slice_source WHERE user_id > 100",
                "SELECT user_id, amount FROM slice_source INTERSECT ALL "
                "SELECT user_id, amount FROM slice_source WHERE user_id > 0"):
            expected = sorted('\t'.join(r'\N' if value is None else str(value) for value in row)
                              for row in db.execute(sql).fetchall())
            spark = subprocess.run([str(binary), 'frontend', 'spark-sql', '-e', sql], env=settings,
                                   capture_output=True, text=True, timeout=30)
            assert spark.returncode == 0 and sorted(spark.stdout.splitlines()) == expected, (
                sql, expected, spark.stdout, spark.stderr)
    elif sys.argv[2:] == ["binary_overlay"]:
        binary_overlay = subprocess.run(
            [str(binary), 'frontend', 'spark-sql', '-e',
             "SELECT HEX(OVERLAY(X'00FF80' PLACING X'ABCD' FROM 2)), "
             "HEX(OVERLAY(X'00FF80', X'AB', 2, 0)), HEX(OVERLAY(X'00FF80', X'AB', 0, 0)), "
             "HEX(OVERLAY(X'00FF80', X'AB', -2, 1)), HEX(OVERLAY(X'00FF80', X'AB', 9)), "
             "HEX(OVERLAY(X'00FF80', X'AB', 2, NULL)), "
             "TYPEOF(OVERLAY(X'00FF80', CAST(NULL AS BINARY), 2)); "
             "SELECT HEX(OVERLAY(b, X'ABCD', p, n)) FROM VALUES "
             "(1, X'00FF80', 2, -1), (2, X'00FF80', 2, 1), (3, NULL, 1, 1), "
             "(4, X'00FF80', 2147483647, 1), (5, X'00FF80', -2147483648, 0), "
             "(6, X'00FF80', NULL, 1) AS t(k,b,p,n) ORDER BY k"],
            env=settings, capture_output=True, text=True, timeout=30)
        assert binary_overlay.returncode == 0 and binary_overlay.stdout.splitlines() == [
            "00ABCD\t00ABFF80\tAB00FF80\tAB80\t00FF80AB\t" + r"\N" + "\tbinary",
            "00ABCD", "00ABCD80", r"\N", "00FF80ABCD00FF80", "00FF80ABCD00FF80", r"\N",
        ], (binary_overlay.stdout, binary_overlay.stderr)
        binary_conversion = subprocess.run(
            [str(binary), 'frontend', 'spark-sql', '-e',
             "SELECT HEX(TO_BINARY('é', 'UtF8')), HEX(TRY_TO_BINARY('é', 'UTF-8')), "
             "HEX(TRY_TO_BINARY('abc')), HEX(TRY_TO_BINARY('00ff', 'HEX')), "
             "HEX(TRY_TO_BINARY('zz')), HEX(TRY_TO_BINARY('x', 'invalid')), "
             "TYPEOF(TO_BINARY('x', CAST(NULL AS STRING))), HEX(TRY_TO_BINARY('abc', 1)); "
             "SELECT HEX(TRY_TO_BINARY('  ', 'utf8')), HEX(TRY_TO_BINARY('abc', 'Hex')); "
             "SELECT HEX(TRY_TO_BINARY(s)) FROM VALUES (1, '0'), (2, 'xx'), "
             "(3, NULL) AS t(id,s) ORDER BY id"],
            env=settings, capture_output=True, text=True, timeout=30)
        assert binary_conversion.returncode == 0 and binary_conversion.stdout.splitlines() == [
            "C3A9\tC3A9\t0ABC\t00FF\t" + r"\N" + "\t" + r"\N" + "\tbinary\t" + r"\N",
            "2020\t0ABC",
            "00", r"\N", r"\N",
        ], (binary_conversion.stdout, binary_conversion.stderr)
        for name in ("TO_BINARY", "TRY_TO_BINARY"):
            for arguments in ("", "'x', 'utf-8', NULL"):
                wrong_arity = subprocess.run(
                    [str(binary), 'frontend', 'spark-sql', '-e', f"SELECT {name}({arguments})"],
                    env=settings, capture_output=True, text=True, timeout=30)
                assert wrong_arity.returncode != 0 and (
                    "42605: [WRONG_NUM_ARGS.WITHOUT_SUGGESTION]" in wrong_arity.stderr
                ), (name, arguments, wrong_arity.stdout, wrong_arity.stderr)
        for sql, condition in [
            ("SELECT TO_BINARY('x', 'invalid')", "INVALID_ARG_VALUE"),
            ("SELECT TRY_TO_BINARY('x', fmt) FROM VALUES ('hex') AS t(fmt)", "NON_FOLDABLE_INPUT"),
        ]:
            invalid_conversion = subprocess.run(
                [str(binary), 'frontend', 'spark-sql', '-e', sql],
                env=settings, capture_output=True, text=True, timeout=30)
            assert invalid_conversion.returncode != 0 and (
                f"42K09: [DATATYPE_MISMATCH.{condition}]" in invalid_conversion.stderr
            ), (sql, invalid_conversion.stdout, invalid_conversion.stderr)
    elif sys.argv[2:] == ["expressions"]:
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
        count_struct = subprocess.run(
            [str(binary), 'frontend', 'spark-sql', '-e',
             'SELECT COUNT(STRUCT(a AS x, STRUCT(b))), COUNT(STRUCT(t.*)), COUNT(a, b) '
             'FROM VALUES (1, NULL), (NULL, 2), (1, 2) t(a,b); '
             'SELECT COUNT(STRUCT(a, b)) FROM VALUES (1, 2) t(a,b) WHERE FALSE'],
            env=settings, capture_output=True, text=True, timeout=30)
        assert count_struct.returncode == 0 and count_struct.stdout.splitlines() == [
            '3\t3\t1', '0',
        ], (count_struct.stdout, count_struct.stderr)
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
        negative_overflow = subprocess.run(
            [str(binary), 'frontend', 'spark-sql', '-e', "SELECT NEGATIVE(-9223372036854775808L)"],
            env=settings, capture_output=True, text=True, timeout=30)
        assert negative_overflow.returncode != 0 and not negative_overflow.stdout and (
            "overflow" in negative_overflow.stderr.lower()
        ), (negative_overflow.stdout, negative_overflow.stderr)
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
        factorial_overflow = subprocess.run(
            [str(binary), 'frontend', 'spark-sql', '-e', "SELECT FACTORIAL(2147483648L)"],
            env=settings, capture_output=True, text=True, timeout=30)
        assert factorial_overflow.returncode != 0 and not factorial_overflow.stdout and (
            "out of range for the destination type INT32" in factorial_overflow.stderr
        ), (factorial_overflow.stdout, factorial_overflow.stderr)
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
        binary_concat = subprocess.run(
            [str(binary), 'frontend', 'spark-sql', '-e',
             "SELECT X'C3A9' || 'x' || X'57', CONCAT('x', X'C3A9', 2), "
             "CONCAT_WS(X'7C', X'C3A9', NULL, 'z'), HEX(X'FF' || X'80'), "
             "TYPEOF(CONCAT(X'FF', X'80')), CONCAT('x', CAST(NULL AS BINARY)); "
             "SET spark.sql.function.concatBinaryAsString=true; "
             "SELECT X'C3A9' || X'57', TYPEOF(CONCAT(X'C3A9', X'57')); "
             "RESET spark.sql.function.concatBinaryAsString; SELECT TYPEOF(X'C3A9' || X'57')"],
            env=settings, capture_output=True, text=True, timeout=30)
        assert binary_concat.returncode == 0 and binary_concat.stdout.splitlines() == [
            "éxW\txé2\té|z\tFF80\tbinary\t" + r"\N",
            "spark.sql.function.concatBinaryAsString\ttrue", "éW\tstring", "binary",
        ], (binary_concat.stdout, binary_concat.stderr)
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
             "SET spark.sql.legacy.lpadRpadAlwaysReturnString=true; "
             "SELECT LPAD(X'57', 3), RPAD(X'C3A9', 2), TYPEOF(LPAD(X'57', 3)); "
             "RESET spark.sql.legacy.lpadRpadAlwaysReturnString; SELECT TYPEOF(LPAD(X'57', 3))"],
            env=settings, capture_output=True, text=True, timeout=30)
        assert binary_padding.returncode == 0 and binary_padding.stdout.splitlines() == [
            "000000AABB\tAABB000000\t1F2E1F2E1FAA\tAA1F2E1F2E1F\tAABB\tAABBCC\tbinary\t\t" + r"\N",
            "FFAABB", "AA", r"\N", "WWabc\tabcaW\tabcWW\tWabca",
            "spark.sql.legacy.lpadRpadAlwaysReturnString\ttrue", "  W\té \tstring", "binary",
        ], (binary_padding.stdout, binary_padding.stderr)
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
        for sql in ("SELECT ISNULL()", "SELECT ISNOTNULL(1, 2)"):
            invalid_predicate_arity = subprocess.run(
                [str(binary), 'frontend', 'spark-sql', '-e', sql],
                env=settings, capture_output=True, text=True, timeout=30)
            assert invalid_predicate_arity.returncode != 0 and "requires exactly one argument" in invalid_predicate_arity.stderr, (
                invalid_predicate_arity.stdout, invalid_predicate_arity.stderr)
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
        nan_failure = subprocess.run(
            [str(binary), 'frontend', 'spark-sql', '-e', "SELECT NANVL('NaN', 1/0)"],
            env=settings, capture_output=True, text=True, timeout=30)
        assert nan_failure.returncode != 0 and not nan_failure.stdout and "zero" in nan_failure.stderr.lower(), (
            nan_failure.stdout, nan_failure.stderr)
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
        for sql in ("SELECT NULLIFZERO('abc')", "SELECT ZEROIFNULL('abc')"):
            invalid_zero_function = subprocess.run(
                [str(binary), 'frontend', 'spark-sql', '-e', sql],
                env=settings, capture_output=True, text=True, timeout=30)
            assert invalid_zero_function.returncode != 0 and not invalid_zero_function.stdout, (
                invalid_zero_function.stdout, invalid_zero_function.stderr)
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
        malformed_utf8 = subprocess.run(
            [str(binary), 'frontend', 'spark-sql', '-e', "SELECT DECODE(X'C080', 'UTF-8')"],
            env=settings, capture_output=True, text=True, timeout=30)
        assert malformed_utf8.returncode != 0 and not malformed_utf8.stdout and "invalid UTF8" in malformed_utf8.stderr, (
            malformed_utf8.stdout, malformed_utf8.stderr)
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
        invalid_charset = subprocess.run(
            [str(binary), 'frontend', 'spark-sql', '-e', "SELECT ENCODE('a', 'UTF-16')"],
            env=settings, capture_output=True, text=True, timeout=30)
        assert invalid_charset.returncode != 0 and "requires a UTF-8 charset literal" in invalid_charset.stderr, (
            invalid_charset.stdout, invalid_charset.stderr)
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
        for arguments in ("1", "1, 2, 3"):
            invalid_equal_null = subprocess.run(
                [str(binary), 'frontend', 'spark-sql', '-e', f"SELECT EQUAL_NULL({arguments})"],
                env=settings, capture_output=True, text=True, timeout=30)
            assert invalid_equal_null.returncode != 0 and "requires exactly two arguments" in invalid_equal_null.stderr, (
                invalid_equal_null.stdout, invalid_equal_null.stderr)
        for sql, expected in (
                ("SELECT HEX('abc' :: binary); "
                 "SELECT LOWER('Spark SQL'), UPPER('Spark SQL'), LOWER(NULL), UPPER(123), "
                 "LCASE('Élan'), UCASE('élan'), UCASE(NULL); "
                 "SELECT k, LOWER(s), UPPER(s) FROM VALUES (1,'É😀'), (2,NULL), (3,'') AS t(k,s) ORDER BY k; "
                 "SELECT REVERSE('é界'), REVERSE('😀ab'), REVERSE(''), REVERSE(NULL); "
                 "SELECT k, REVERSE(s) FROM VALUES (1,'é界'), (2,NULL), (3,''), (4,'😀ab') AS t(k,s) "
                 "WHERE REVERSE(s) <> 'ba😀' OR s IS NULL ORDER BY k; "
                 "SELECT REVERSE(CAST(amount AS STRING)) FROM slice_source WHERE user_id = 2 ORDER BY 1 NULLS FIRST; "
                 "DESC QUERY select position('bar' in 'foobarbar'), position(null, 'foobarbar'), position('aaads', null); "
                 "SELECT BOOLEAN('yes'), TINYINT('1'), SMALLINT('2'), INT('3'), BIGINT('4'), FLOAT('5'), "
                 "DOUBLE('6'), DECIMAL('7'), HEX(BINARY('8')), STRING(9)",
                 ["616263", "spark sql\tSPARK SQL\t" + r"\N" + "\t123\télan\tÉLAN\t" + r"\N",
                  "1\té😀\tÉ😀", "2\t" + r"\N" + "\t" + r"\N", "3\t\t",
                  "界́e\tba😀\t\t" + r"\N", "1\t界́e", "2\t" + r"\N", "3\t", r"\N", "01",
                  "locate(bar, foobarbar, 1)\tint\t" + r"\N",
                  "position(NULL, foobarbar, 1)\tint\t" + r"\N",
                  "position(aaads, NULL, 1)\tint\t" + r"\N", "true\t1\t2\t3\t4\t5.0\t6.0\t7\t38\t9"]),
                ("SELECT CAST(16777217D AS FLOAT) = 16777216F, "
                 "CAST(16777219D AS FLOAT) = 16777220F, "
                 "CAST(3.4028235677973362e38D AS FLOAT) = CAST('3.4028234663852886e38' AS FLOAT), "
                 "CAST(3.4028235677973366e38D AS FLOAT) = CAST('Infinity' AS FLOAT), "
                 "CAST(-3.4028235677973366e38D AS FLOAT) = CAST('-Infinity' AS FLOAT), "
                 "CAST(1e-50D AS FLOAT) = 0F, "
                 "CAST(CAST('NaN' AS DOUBLE) AS FLOAT) = CAST('NaN' AS FLOAT)",
                 ["true\ttrue\ttrue\ttrue\ttrue\ttrue\ttrue"]),
                ("SELECT k, CAST(d AS FLOAT) AS f FROM VALUES (1, 1.25D), (2, NULL) AS t(k,d) ORDER BY k",
                 ["1\t1.25", "2\t" + r"\N"]),
                ("SELECT CAST(-1.9F AS INT), CAST(127.99D AS TINYINT), "
                 "CAST(-32768.99D AS SMALLINT), CAST(2147483647.9D AS INT), "
                 "CAST(9223372036854775808D AS BIGINT), CAST(9223372036854775808F AS BIGINT), "
                 "CAST(-9223372036854775808D AS BIGINT)",
                 ["-1\t127\t-32768\t2147483647\t9223372036854775807\t9223372036854775807\t-9223372036854775808"]),
                ("SELECT k, CAST(f AS BIGINT) FROM VALUES (1, -1.9D), (2, NULL), "
                 "(3, 1.9D) AS t(k,f) ORDER BY k", ["1\t-1", "2\t" + r"\N", "3\t1"]),
                ("select cast(' 1' as float), cast(' 1 ' as DOUBLE), "
                 "CAST('-.125e1' AS FLOAT), CAST('+2.e-2' AS DOUBLE), CAST(13L AS FLOAT)",
                 ["1.0\t1.0\t-1.25\t0.02\t13.0"]),
                ("SELECT CAST('1e309' AS DOUBLE) = CAST('INF' AS DOUBLE), "
                 "CAST('-1e39' AS FLOAT) = CAST('-Infinity' AS FLOAT), "
                 "CAST('NaN' AS DOUBLE) = CAST('nAn' AS DOUBLE), "
                 "CAST('1e-999' AS DOUBLE) = 0D", ["true\ttrue\ttrue\ttrue"]),
                ("SELECT k, CAST(s AS DOUBLE) FROM VALUES (1,'3e1'), (2,NULL), "
                 "(3,' -2.5 ') AS t(k,s) ORDER BY k", ["1\t30.0", "2\t" + r"\N", "3\t-2.5"]),
                (r"SELECT CAST(' 1\t' AS TINYINT), CAST(' +32767 ' AS SMALLINT), "
                 r"'-2147483648' :: int, CAST('-9223372036854775808' AS BIGINT), BIN('13')",
                 ["1\t32767\t-2147483648\t-9223372036854775808\t1101"]),
                ("SELECT k, s::INT FROM VALUES (1, '-003'), (2, NULL), (3, '+2') AS t(k,s) ORDER BY k",
                 ["1\t-3", "2\t" + r"\N", "3\t2"]),
                ("select cast('23.45' as decimal(4, 2)), cast('1.0 ' as DEC), "
                 "CAST('-.125' AS DECIMAL(4,2)), CAST(' +2. ' AS DECIMAL(4,2)), "
                 "CAST('99999999999999999999999999999999999.99' AS DECIMAL(38,2))",
                 ["23.45\t1\t-0.13\t2.00\t99999999999999999999999999999999999.99"]),
                ("SELECT k, CAST(s AS DECIMAL(5,2)) FROM VALUES (1, '1.235'), (2, NULL), "
                 "(3, '-1.235') AS t(k,s) ORDER BY k",
                 ["1\t1.24", "2\t" + r"\N", "3\t-1.24"]),
                ("SELECT BIN(13), BIN(-13), BIN(0Y), BIN(-9223372036854775808L), BIN(NULL)",
                 ["1101\t" + "1" * 60 + "0011\t0\t1" + "0" * 63 + "\t" + r"\N"]),
                ("SELECT BIN(amount) AS bits FROM slice_source WHERE user_id = 2 ORDER BY bits NULLS FIRST",
                 [r"\N", "1010"]),
                ("SELECT find_in_set('ab','abc,b,ab,c,def')", ["3"]),
                ("SELECT FIND_IN_SET('b','b,a,b'), FIND_IN_SET('a,b','a,b'), FIND_IN_SET('', ''), "
                 "FIND_IN_SET('', 'a,'), FIND_IN_SET('É','é,É'), FIND_IN_SET(2,'a,2'), "
                 "FIND_IN_SET(NULL, CAST('on' AS BOOLEAN)), FIND_IN_SET('a',NULL)",
                 ["1\t0\t1\t2\t2\t2\t" + r"\N" + "\t" + r"\N"]),
                ("SELECT k, FIND_IN_SET(word, csv) FROM VALUES (1, 'b', 'a,b'), "
                 "(2, 'b', 'a'), (3, 'b', NULL) AS t(k, word, csv) ORDER BY k",
                 ["1\t2", "2\t0", "3\t" + r"\N"]),
                ("SELECT HEX(UNHEX('123')), HEX(UNHEX('aB00')), HEX(UNHEX('')), "
                 "HEX(UNHEX('0x01')), HEX(UNHEX('é')), HEX(UNHEX(NULL)), HEX(UNHEX(123))",
                 ["0123\tAB00\t\t" + "\t".join([r"\N"] * 3) + "\t0123"]),
                ("SELECT k, HEX(UNHEX(s)) FROM VALUES (1, 'f'), (2, 'AA '), (3, NULL), "
                 "(4, '002B') AS t(k, s) ORDER BY k",
                 ["1\t0F", "2\t" + r"\N", "3\t" + r"\N", "4\t002B"]),
                ("SELECT HEX(17), HEX(-1Y), HEX(-9223372036854775808L), HEX(0), "
                 "HEX('é😀'), HEX(X'00FF'), HEX(NULL), HEX('')",
                 ["11\tFFFFFFFFFFFFFFFF\t8000000000000000\t0\tC3A9F09F9880\t00FF\t" + r"\N" + "\t"]),
                ("SELECT HEX(amount) AS h FROM slice_source WHERE user_id = 2 ORDER BY h NULLS FIRST",
                 [r"\N", "A"]),
                ("SELECT NULL :: int", [r"\N"]),
                (r"select '\t\t true \n\r ' :: boolean", ["true"]),
                ("SELECT 1 + 1::STRING::BOOLEAN::INT * 3, (1 + 2)::STRING", ["4\t3"]),
                ("SELECT user_id::BIGINT AS id FROM slice_source "
                 "WHERE (amount + 1)::BIGINT = 11", ["2"]),
                (r"select cast('\t\t true \n\r ' as boolean), cast('\t\n false \t\r' as boolean)",
                 ["true\tfalse"]),
                ("SELECT s AS token, CAST(s AS BOOLEAN) AS flag "
                 "FROM VALUES ('Y'), ('no'), ('1'), ('0'), (NULL) AS t(s) ORDER BY token NULLS FIRST",
                 [r"\N" + "\t" + r"\N", "0\tfalse", "1\ttrue", "Y\ttrue", "no\tfalse"]),
                ("SELECT CAST(s AS BOOLEAN) FROM VALUES ('Y'), ('no'), ('1'), ('0'), (NULL) AS t(s) "
                 "ORDER BY s NULLS FIRST", [r"\N", "false", "false", "true", "true"]),
                ("DESC QUERY SELECT CAST(NULL AS int), CAST(NULL AS long), CAST(1 AS STRING), "
                 "CAST(s AS BOOLEAN) FROM VALUES ('yes') AS t(s)",
                 [name + "\t" + kind + "\t" + r"\N" for name, kind in (
                     ("CAST(NULL AS INT)", "int"), ("CAST(NULL AS BIGINT)", "bigint"),
                     ("CAST(1 AS STRING)", "string"), ("s", "boolean"))]),
                ("SELECT CASE WHEN FALSE THEN CAST('xyz' AS BOOLEAN) ELSE TRUE END", ["true"]),
                ("SELECT CAST(TRUE AS TINYINT), CAST(FALSE AS BIGINT), "
                 "CAST(TRUE AS FLOAT), CAST(FALSE AS DOUBLE), CAST(TRUE AS DECIMAL(5,2))",
                 ["1\t0\t1.0\t0.0\t1.00"]),
                ("SELECT CAST(0 AS BOOLEAN), CAST(-2L AS BOOLEAN), CAST(-0.0D AS BOOLEAN), "
                 "CAST(0.00000000000000000001BD AS BOOLEAN), "
                 "CAST(CAST(NULL AS DECIMAL(38,20)) AS BOOLEAN)",
                 ["false\ttrue\tfalse\ttrue\t" + r"\N"]),
                ("SELECT CAST(127.99BD AS TINYINT), CAST(-128.99BD AS TINYINT), "
                 "CAST(-32768.9BD AS SMALLINT), CAST(-1.9BD AS INT), "
                 "CAST(9223372036854775807.9BD AS BIGINT), CAST(-9223372036854775808.9BD AS BIGINT)",
                 ["127\t-128\t-32768\t-1\t9223372036854775807\t-9223372036854775808"]),
                ("SELECT CAST(CAST(amount AS DECIMAL(8,2)) * .125BD AS INT) AS truncated "
                 "FROM slice_source WHERE user_id = 4 ORDER BY truncated", ["0", "1"]),
                ("SELECT CAST(CAST(amount AS DECIMAL(8,2)) AS INT) AS truncated "
                 "FROM slice_source WHERE user_id = 2 ORDER BY truncated NULLS FIRST", [r"\N", "10"]),
                ("SELECT CAST(1.235BD AS DECIMAL(4,2)), CAST(-1.235BD AS DECIMAL(4,2)), "
                 "CAST(1.234BD AS DECIMAL(4,2)), CAST(NULL AS DECIMAL(38,7))",
                 ["1.24\t-1.24\t1.23\t" + r"\N"]),
                ("SELECT CAST(CAST(amount AS DECIMAL(8,2)) * .125BD AS DECIMAL(4,2)) AS rounded "
                 "FROM slice_source WHERE user_id = 4 ORDER BY rounded", ["-0.13", "1.50"]),
                ("SELECT 1.5F + .5F AS a, 16777217 - 16777216F AS b, 1.2BD * 2.5D AS c, NULL + 1D AS d",
                 ["2.0\t1.0\t3.0\t" + r"\N"]),
                ("SELECT -5.5F % 2F, MOD(5.5D, -2D), 16777217 % 16777216F, MOD(5.5BD, 2D), NULL % 2D",
                 ["-1.5\t1.5\t1.0\t1.5\t" + r"\N"]),
                ("SELECT MOD(CAST(NULL AS DOUBLE), 0D), CASE WHEN FALSE THEN MOD(1D, 0D) ELSE 2D END",
                 [r"\N" + "\t2.0"]),
                ("DESC QUERY SELECT 5.5F % 2F AS f, MOD(5.5F, 2) AS d",
                 ["f\tfloat\t" + r"\N", "d\tdouble\t" + r"\N"]),
                ("DESC QUERY SELECT 1F + 2F AS f, 1F - 2Y AS d",
                 ["f\tfloat\t" + r"\N", "d\tdouble\t" + r"\N"]),
                ("SELECT 1.20BD + 0.003BD AS a, 9.0BD - 0.25BD AS b, 1.20BD * 2.50BD AS c, "
                 "NULL * 1.20BD AS d", ["1.203\t8.75\t3.0000\t" + r"\N"]),
                ("DESC QUERY SELECT 1.20BD + 0.003BD AS a, 9.0BD - 0.25BD AS b, 1.20BD * 2.50BD AS c",
                 ["a\tdecimal(5,3)\t" + r"\N", "b\tdecimal(4,2)\t" + r"\N", "c\tdecimal(7,4)\t" + r"\N"]),
                ("SELECT CAST(amount AS DECIMAL(8, 2)) * 0.50BD AS half FROM slice_source "
                 "WHERE user_id = 2 ORDER BY half NULLS FIRST", [r"\N", "5.0000"]),
                ("SELECT 1.20BD * 2 AS a, -12 + 1.20BD AS b, 1L - 0.25BD AS c",
                 ["2.40\t-10.80\t0.75"]),
                ("DESC QUERY SELECT 1.20BD * 2 AS a, -12 + 1.20BD AS b, amount * .50BD AS c FROM slice_source",
                 ["a\tdecimal(5,2)\t" + r"\N", "b\tdecimal(5,2)\t" + r"\N", "c\tdecimal(23,2)\t" + r"\N"]),
                ("SELECT .50BD * amount AS half FROM slice_source WHERE user_id = 2 ORDER BY half NULLS FIRST",
                 [r"\N", "5.00"]),
                ("SELECT CAST(1.200000BD AS DECIMAL(38, 6)) + .000001BD AS a, "
                 "CAST(1.20BD AS DECIMAL(38, 2)) * 2 AS b", ["1.200001\t2.40"]),
                ("DESC QUERY SELECT CAST(1.200000BD AS DECIMAL(38, 6)) + .000001BD AS a, "
                 "CAST(1.20BD AS DECIMAL(38, 2)) * 2 AS b",
                 ["a\tdecimal(38,6)\t" + r"\N", "b\tdecimal(38,2)\t" + r"\N"]),
                ("SELECT CAST(.00000005BD AS DECIMAL(18,8)) * CAST(1 AS DECIMAL(20,0)), "
                 "CAST(-.00000005BD AS DECIMAL(18,8)) * CAST(1 AS DECIMAL(20,0))",
                 ["0.0000001\t-0.0000001"]),
                ("DESC QUERY SELECT CAST(.00000005BD AS DECIMAL(18,8)) * "
                 "CAST(1 AS DECIMAL(20,0)) AS rounded", ["rounded\tdecimal(38,7)\t" + r"\N"]),
                ("SELECT amount * .5F AS half FROM slice_source WHERE user_id = 2 ORDER BY half NULLS FIRST",
                 [r"\N", "5.0"])):
            spark = subprocess.run([str(binary), 'frontend', 'spark-sql', '-e', sql], env=settings,
                                   capture_output=True, text=True, timeout=30)
            assert spark.returncode == 0 and spark.stdout.splitlines() == expected, (sql, spark.stdout, spark.stderr)
        for sql, oracle in (
                ("-- leading comment;\nSELECT/* outer /* nested */ end */ 7; ; -- trailing",
                 "SELECT 7"),
                ("SELECT 7 -- line continuation " + "\\" + "\nignored;\n;", "SELECT 7"),
                ("SELECT 7 AS `/* alias -- */`;", "SELECT 7"),
                ("SELECT -128y, 127Y, -32768s, 32767S, 1l, 9223372036854775807L",
                 "SELECT -128, 127, -32768, 32767, 1, 9223372036854775807"),
                ("SELECT 1Y AS k UNION ALL SELECT 32767S UNION ALL SELECT 2147483648L ORDER BY 1",
                 "SELECT 1 AS k UNION ALL SELECT 32767 UNION ALL SELECT 2147483648 ORDER BY 1"),
                ("SELECT (SELECT 7) AS k, (SELECT 8 WHERE FALSE) AS missing",
                 "SELECT 7, NULL"),
                ("SELECT user_id FROM slice_source WHERE user_id = (SELECT 2) ORDER BY 1",
                 "SELECT user_id FROM slice_source WHERE user_id = 2 ORDER BY 1"),
                ("SELECT 7 WHERE EXISTS (SELECT 1) AND NOT EXISTS (SELECT 2 WHERE FALSE)",
                 "SELECT 7"),
                ("WITH t(x, y) AS (SELECT 7 AS a, 8 AS b) SELECT y, x FROM t",
                 "SELECT 8, 7"),
                ("WITH t ( /* nested */ (SELECT 7 AS k)) SELECT k FROM t", "SELECT 7"),
                ("SELECT t.x FROM (SELECT 7 AS a UNION ALL SELECT 8) AS t(x) ORDER BY x DESC",
                 "SELECT 8 UNION ALL SELECT 7 ORDER BY 1 DESC"),
                ("WITH t AS (SELECT user_id AS k FROM slice_source), "
                 "u AS (SELECT k FROM T WHERE k > 1) SELECT k FROM u ORDER BY 1",
                 "SELECT user_id FROM slice_source WHERE user_id > 1 ORDER BY 1"),
                ("WITH t AS (SELECT 1 AS k) SELECT k FROM (WITH t AS (SELECT 2 AS k) SELECT k FROM t)",
                 "SELECT 2"),
                ("WITH t AS (SELECT 7 AS k UNION ALL SELECT 8) "
                 "SELECT a.k FROM t AS a JOIN t AS b ON a.k = b.k ORDER BY 1",
                 "SELECT 7 UNION ALL SELECT 8 ORDER BY 1"),
                ("WITH t AS (SELECT 1 AS k) SELECT 8",
                 "SELECT 8"),
                ("SELECT t.k FROM (SELECT user_id AS k FROM slice_source WHERE user_id > 1) AS t ORDER BY 1",
                 "SELECT user_id FROM slice_source WHERE user_id > 1 ORDER BY 1"),
                ("SELECT k FROM (SELECT k FROM (SELECT 7 AS k))",
                 "SELECT 7"),
                ("SELECT a.k FROM (SELECT 7 AS k UNION ALL SELECT 8) a "
                 "JOIN (SELECT 8 AS k) b ON a.k = b.k",
                 "SELECT 8"),
                ("SELECT COUNT(1), COUNT(DISTINCT 2), MIN(2), MIN(3)",
                 "SELECT COUNT(1), COUNT(DISTINCT 2), MIN(2), MIN(3)"),
                ("SELECT COUNT(1), COUNT(DISTINCT 2) WHERE FALSE",
                 "SELECT COUNT(1), COUNT(DISTINCT 2) WHERE FALSE"),
                ("SELECT COUNT(DISTINCT 3, 2)", "SELECT COUNT(DISTINCT (3, 2))"),
                ("SELECT COUNT(*)", "SELECT COUNT(*)"),
                ("SELECT COUNT(*) WHERE FALSE", "SELECT COUNT(*) WHERE FALSE"),
                ("SELECT 7 AS k, COUNT(*) AS n GROUP BY 1", "SELECT 7 AS k, COUNT(*) AS n GROUP BY 1"),
                ("SELECT 7 AS k, COUNT(*) AS n WHERE FALSE GROUP BY 1",
                 "SELECT 7 AS k, COUNT(*) AS n WHERE FALSE GROUP BY 1"),
                ("SELECT 7 WHERE FALSE", "SELECT 7 WHERE FALSE"),
                ("SELECT 7 AS k WHERE TRUE UNION ALL SELECT 8 WHERE FALSE ORDER BY 1",
                 "SELECT 7 AS k WHERE TRUE UNION ALL SELECT 8 WHERE FALSE ORDER BY 1"),
                ("SELECT TRUE, false", "SELECT CAST(true AS VARCHAR), CAST(false AS VARCHAR)"),
                ("SELECT user_id FROM slice_source WHERE TrUe AND NOT false ORDER BY 1 NULLS FIRST",
                 "SELECT user_id FROM slice_source ORDER BY 1 NULLS FIRST"),
                ("SELECT user_id FROM slice_source WHERE false", "SELECT user_id FROM slice_source WHERE false"),
                ("SELECT user_id, amount FROM slice_source WHERE user_id <=> amount "
                 "ORDER BY 1 NULLS FIRST, 2 NULLS FIRST",
                 "SELECT user_id, amount FROM slice_source WHERE user_id IS NOT DISTINCT FROM amount "
                 "ORDER BY 1 NULLS FIRST, 2 NULLS FIRST"),
                ("SELECT user_id FROM slice_source WHERE amount IS NULL AND amount <=> amount "
                 "ORDER BY 1",
                 "SELECT user_id FROM slice_source WHERE amount IS NULL ORDER BY 1"),
                ("SELECT user_id, amount FROM slice_source WHERE NOT (amount <=> 2) "
                 "ORDER BY 1 NULLS FIRST, 2 NULLS FIRST",
                 "SELECT user_id, amount FROM slice_source WHERE amount IS DISTINCT FROM 2 "
                 "ORDER BY 1 NULLS FIRST, 2 NULLS FIRST"),
                ("SELECT user_id FROM slice_source WHERE user_id !> 3 AND user_id !< 1 "
                 "AND user_id == 2 ORDER BY 1",
                 "SELECT user_id FROM slice_source WHERE user_id <= 3 AND user_id >= 1 "
                 "AND user_id = 2 ORDER BY 1"),
                ("SELECT a.user_id FROM slice_source AS a JOIN slice_source AS b "
                 "ON a.user_id == b.user_id WHERE a.user_id = 2 ORDER BY 1",
                 "SELECT a.user_id FROM slice_source AS a JOIN slice_source AS b "
                 "ON a.user_id = b.user_id WHERE a.user_id = 2 ORDER BY 1"),
                ("SELECT user_id AS `all`, COUNT(*) AS n FROM slice_source GROUP BY `all` ORDER BY 1 DESC",
                 "SELECT user_id, COUNT(*) FROM slice_source GROUP BY user_id ORDER BY user_id DESC"),
                # Spark retains a constant grouping key, unlike DuckDB's implicit GROUP BY ALL.
                ("SELECT 7 AS k, COUNT(*) AS n FROM slice_source WHERE user_id > 100 GROUP BY ALL",
                 "SELECT 7 AS k, COUNT(*) AS n FROM slice_source WHERE user_id > 100 GROUP BY 1")):
            expected = ['\t'.join(r'\N' if value is None else str(value) for value in row)
                        for row in db.execute(oracle).fetchall()]
            spark = subprocess.run([str(binary), 'frontend', 'spark-sql', '-e', sql], env=settings,
                                   capture_output=True, text=True, timeout=30)
            assert spark.returncode == 0 and spark.stdout.splitlines() == expected, (
                sql, expected, spark.stdout, spark.stderr)
        for sql, expected in (
                (r"""SELECT 'a' /* join tokens */ "b", r'\n', '\141', '\u3042' AS kana, '\U0001F44D' AS emoji""",
                 [r"ab" + "\t" + r"\\n" + "\ta\tあ\t👍"]),
                (r"""SELECT 'line\nnext', 'it\'s', ''""",
                 [r"line\nnext" + "\tit's\t"]),
                ("SELECT 'kept' WHERE 'x' = 'x'", ["kept"])):
            spark = subprocess.run([str(binary), 'frontend', 'spark-sql', '-e', sql], env=settings,
                                   capture_output=True, text=True, timeout=30)
            assert spark.returncode == 0 and spark.stdout.splitlines() == expected, (
                sql, expected, spark.stdout, spark.stderr)
    elif sys.argv[2:] == ["expression_errors"]:
        for sql, error in (
                ("SELECT BIN(13.3BD)", "BIN requires an integral or STRING operand"),
                ("SELECT CAST('1.2' AS INT)", "to INT32"),
                ("SELECT CAST('1_000' AS BIGINT)", "to INT64"),
                ("SELECT CAST('128' AS TINYINT)", "to INT8"),
                ("SELECT CAST('9223372036854775808' AS BIGINT)", "to INT64"),
                ("SELECT CAST('1_000' AS DOUBLE)", "to DOUBLE"),
                ("SELECT CAST(128.01D AS TINYINT)", "out of range"),
                ("SELECT CAST(9223372036854777856D AS BIGINT)", "out of range"),
                ("SELECT CAST(CAST('NaN' AS DOUBLE) AS INT)", "out of range"),
                ("SELECT CAST(CAST('-Inf' AS FLOAT) AS BIGINT)", "out of range"),
                ("SELECT CAST('nan(payload)' AS FLOAT)", "to FLOAT"),
                ("select cast('123.45' as decimal(4, 2))", "to DECIMAL(4,2)"),
                ("select cast('xyz' as decimal(4, 2))", "to DECIMAL(4,2)"),
                ("SELECT CAST('9.995' AS DECIMAL(3,2))", "to DECIMAL(3,2)"),
                ("SELECT UNHEX(CAST('on' AS BOOLEAN))", "to BOOL"),
                ("SELECT 1 :: BINT", "unsupported CAST target"),
                ("SELECT 'on' :: BOOLEAN", "to BOOL"),
                ("SELECT CAST('on' AS BOOLEAN)", "to BOOL"),
                ("SELECT CAST(TRUE AS DECIMAL(1,1))", "Could not cast value 1 to DECIMAL(1,1)"),
                ("SELECT CAST(128.1BD AS TINYINT)", "Failed to cast decimal value"),
                ("SELECT CAST(-9223372036854775809.1BD AS BIGINT)", "Failed to cast decimal value"),
                ("SELECT CAST(9.995BD AS DECIMAL(3,2))", "out of range"),
                ("SELECT CAST(1.0000000BD AS DECIMAL(38, 7)) + 0.0000001BD", "requiring scale reduction"),
                ("SELECT CAST(1.0000000BD AS DECIMAL(38, 7)) * 2", "requiring scale reduction"),
                ("SELECT 9e37BD + 1e37BD", "Overflow"),
                ("SELECT MOD(5.5D, 0D)", "zero"),
                ("SELECT (SELECT 1 UNION ALL SELECT 2)", "21000: SCALAR_SUBQUERY_TOO_MANY_ROWS"),
                ("SELECT (SELECT 1, 2)", "scalar subquery must return exactly one column"),
                ("SELECT (TABLE slice_source)", "scalar subquery must return exactly one column"),
                ("SELECT 7 WHERE 7 IN (TABLE private_source)", "source is not authorized"),
                ("SELECT 7 WHERE 1 IS UNKNOWN", "truth test requires a BOOLEAN operand"),
                ("SELECT 7 WHERE EXISTS (SELECT user_id FROM private_source)", "source is not authorized"),
                ("WITH t(x, y) AS (SELECT 1) SELECT * FROM t", "column alias count must match query output"),
                ("SELECT * FROM (SELECT 1, 2) t(x)", "column alias count must match query output"),
                ("SELECT a FROM (SELECT 7 AS a) t(x)", "unknown column: a"),
                ("WITH t AS (SELECT 1), T AS (SELECT 2) SELECT * FROM t", "duplicate CTE name"),
                ("WITH t AS (SELECT user_id FROM private_source) SELECT * FROM t", "source is not authorized"),
                ("SELECT * FROM (SELECT user_id FROM private_source) t", "source is not authorized"),
                ("SELECT t.user_id FROM (SELECT user_id AS k FROM slice_source) t", "unknown column: user_id"),
                ("SELECT 7 WHERE user_id = 2", "unknown column: user_id"),
                (r"SELECT '\0' AS nul", "NUL in string literal is not supported"),
                ("SELECT 'unfinished", "unterminated string literal"),
                ("SELECT 128Y", "TINYINT literal out of range"),
                ("SELECT -129y", "TINYINT literal out of range"),
                ("SELECT 32768S", "SMALLINT literal out of range"),
                ("SELECT -32769s", "SMALLINT literal out of range"),
                ("SELECT 9223372036854775808L", "expected signed 64-bit integer literal"),
                ("SELECT user_id FROM slice_source WHERE user_id", "predicate must be BOOLEAN"),
                ("SELECT 7 /* unclosed /* nested */", "unclosed block comment"),
                ("SELECT 7 /* separator */ SELECT 8", "unsupported syntax after statement"),
                ("SELECT user_id FROM slice_source ORDER BY 2", "42805: [ORDER_BY_POS_OUT_OF_RANGE]"),
                ("SELECT 1 UNION SELECT 1, 2", "42826: [NUM_COLUMNS_MISMATCH]"),
                ("SELECT 1 UNION SELECT user_id FROM private_source", "source is not authorized"),
                ("SELECT user_id FROM slice_source LIMIT 1 OFFSET -1", "invalid OFFSET"),
                ("SELECT user_id FROM slice_source GROUP BY 2", "GROUP BY ordinal exceeds SELECT list"),
                ("SELECT COUNT(*) AS n FROM slice_source GROUP BY 1", "GROUP BY cannot reference an aggregate"),
                ("SELECT COUNT(*) AS n FROM slice_source GROUP BY n", "GROUP BY cannot reference an aggregate"),
                ("SELECT COUNT(*) AS `all` FROM slice_source GROUP BY `all`",
                 "GROUP BY cannot reference an aggregate")):
            spark = subprocess.run([str(binary), 'frontend', 'spark-sql', '-e', sql], env=settings,
                                   capture_output=True, text=True, timeout=30)
            assert spark.returncode != 0 and error in spark.stderr, (sql, spark.stdout, spark.stderr)
    else:
        raise ValueError(f"unknown Spark SQL test group: {sys.argv[2:]}")
finally:
    for process in reversed(children):
        if process.poll() is None:
            process.kill()
            process.wait(timeout=10)
    print('evidence=' + str(root), flush=True)
