"""Pinned Spark SQL golden-result replay for the grouping E2E entry."""

import json
import math
import os
from pathlib import Path
import re
import subprocess

from spark_sql_inventory import SPARK_COMMIT, golden_result_order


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


def replay_regression(binary, root, input_name, cases, directives, settings):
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



def check_regression(binary, root):
    path = os.environ['LEMO_SPARK_SQL_REGRESSION_MANIFEST']
    input_name = os.environ.get('LEMO_SPARK_SQL_REGRESSION_INPUT', 'linear-regression.sql')
    cases, directives = regression_manifest(path, input_name)
    if cases:
        replay_regression(binary, root, input_name, cases, directives, os.environ)
