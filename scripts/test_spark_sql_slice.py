"""Verify Spark SQL grouping, ordering and result slicing through a real cluster."""
import os
from pathlib import Path
import subprocess
import sys
import tempfile

import duckdb

from contextlib import ExitStack
from hdfs_fixture import install_warehouse
from spark_sql_cluster_fixture import close_cluster, prepare_facts, start_cluster, start_metastore
from spark_sql_cli_assertions import verify_cli_batches
from spark_sql_value_cases import VALUES_ENTRIES, VALUE_ENTRY_CASES
from spark_sql_grouping_cases import GROUPING_ENTRY_CASES
from spark_sql_regression import regression_manifest, replay_regression
from spark_sql_insert_cases import INSERT_CASE_IDS, check_insert, insert_cli, prepare_insert
from spark_sql_temporal_cases import TEMPORAL_CASES, check_temporal_case
from spark_sql_session_cases import SESSION_ENTRY_CASES
from spark_sql_range_cases import RANGE_ERRORS, RANGE_RESULTS
from spark_sql_select_cases import SPARK_SQL_CASES, UNORDERED_SET_CASES, expected_oracle_rows, verify_sql


binary = Path(sys.argv[1]).resolve()
root = Path(tempfile.mkdtemp(prefix='spark-sql-slice-', dir=Path(__file__).resolve().parents[1]/'runs'))
children = []
if '--metadata' in sys.argv:
    index = sys.argv.index('--metadata')
    metadata_binary = sys.argv[index + 1]
    del sys.argv[index:index + 2]
elif sys.argv[2:3] == ['insert'] and len(sys.argv) == 4:
    metadata_binary = sys.argv[3]
else:
    raise ValueError('Spark SQL system tests require --metadata PATH')


storage = ExitStack()
try:
    install_warehouse(storage, root)
    db = duckdb.connect()
    facts = prepare_facts(db, root)
    catalog = start_metastore(metadata_binary, root, children)
    extra_sources = ('--master-internal-table', 'showdb.slice_source=local.default.slice_source_part0') if sys.argv[2:] == ["session"] else ()
    manifest_path = os.environ.get('LEMO_SPARK_SQL_REGRESSION_MANIFEST') if sys.argv[2:] == ["grouping"] else None
    upstream_input = os.environ.get('LEMO_SPARK_SQL_REGRESSION_INPUT', 'linear-regression.sql')
    upstream_cases = regression_manifest(manifest_path, upstream_input) if manifest_path else None
    if sys.argv[2:3] == ["insert"]:
        table_schemas, extra_sources = prepare_insert(binary, root, children, catalog=catalog)
    settings = start_cluster(binary, root, children, extra_sources, catalog=catalog)
    if upstream_cases:
        cases, directives = upstream_cases
        replay_regression(binary, root, upstream_input, cases, directives, settings)
    if sys.argv[2:3] == ["insert"]:
        write_cli = insert_cli(binary, settings, table_schemas)
        for case_id in INSERT_CASE_IDS:
            check_insert(case_id, write_cli)
    elif sys.argv[2:] == ["session"]:
        settings['LEMO_SPARK_SQL_READ_SOURCES'] += '\nshowdb.slice_source'
        for cases in SESSION_ENTRY_CASES.values():
            for case in cases:
                case(binary, root, settings)
    elif sys.argv[2:] == ["temporal"]:
        for cases in TEMPORAL_CASES.values():
            for case in cases:
                check_temporal_case(binary, settings, case, lambda sql: expected_oracle_rows(db, sql))
    elif sys.argv[2:] == ["grouping"]:
        for cases in GROUPING_ENTRY_CASES.values():
            for case in cases:
                case(binary, settings, db)
    elif len(sys.argv) == 3 and f'spark_sql_{sys.argv[2]}' in SPARK_SQL_CASES:
        cases = SPARK_SQL_CASES[f'spark_sql_{sys.argv[2]}']
        if sys.argv[2] == 'joins':
            cases += SPARK_SQL_CASES['spark_sql_projection']
        for _, sql, expected, error, oracle in cases:
            if oracle is not None:
                expected = expected_oracle_rows(db, oracle)
            verify_sql(binary, settings, sql, expected, error,
                       unordered=sys.argv[2] == 'joins' and oracle is not None)
    elif sys.argv[2:] == ["range"]:
        verify_cli_batches(binary, [(sql, expected) for _, sql, expected in RANGE_RESULTS], settings, timeout=15)
        for _, sql, expected in RANGE_ERRORS:
            invalid_range = subprocess.run([str(binary), 'frontend', 'spark-sql', '-e', sql],
                                           env=settings, capture_output=True, text=True, timeout=15)
            assert invalid_range.returncode != 0 and expected in invalid_range.stderr, (
                sql, invalid_range.stdout, invalid_range.stderr)
    elif sys.argv[2:] == ["values"]:
        for entry in VALUES_ENTRIES:
            for case in VALUE_ENTRY_CASES[entry]:
                case(binary, settings, db)
    elif not sys.argv[2:]:
        for entry in ('spark_sql_time_zone', 'spark_sql_calendar_names', 'spark_sql_slice',
                      'spark_sql_group_by', 'spark_sql_set_operations'):
            for name, sql, expected, error, oracle in SPARK_SQL_CASES[entry]:
                if oracle is not None:
                    expected = expected_oracle_rows(db, oracle)
                verify_sql(binary, settings, sql, expected, error,
                           unordered=name in UNORDERED_SET_CASES,
                           empty_error_output=name == 'reject_non_utc')
    elif sys.argv[2:] == ["expressions"]:
        for entry, cases in VALUE_ENTRY_CASES.items():
            if entry not in VALUES_ENTRIES:
                for case in cases:
                    case(binary, settings, db)
    else:
        raise ValueError(f"unknown Spark SQL test group: {sys.argv[2:]}")
finally:
    try:
        close_cluster(root, children)
    finally:
        storage.close()
