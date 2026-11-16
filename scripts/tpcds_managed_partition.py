"""Small, explicit SF2 comparison through the PG managed Iceberg fixture."""

from collections import defaultdict
import json
from pathlib import Path
import statistics
import time
from uuid import uuid4

import duckdb
from pyiceberg.table import StaticTable

from tpcds_baseline import cell, digest, literal


MONTH = 199911
TABLES = ('sales_plain', 'sales_month')
COLUMNS = ('ss_sold_date_sk BIGINT, ss_item_sk BIGINT, '
           'ss_ext_sales_price DECIMAL(7,2), sale_month BIGINT')
MONTH_SQL = ('SELECT COUNT(*), SUM(ss_ext_sales_price) FROM {sales} '
             f'WHERE sale_month = {MONTH}')
FULL_SQL = 'SELECT COUNT(*), SUM(ss_ext_sales_price) FROM {sales}'
Q55_SQL = """SELECT i_brand_id AS brand_id, i_brand AS brand,
       SUM(ss_ext_sales_price) AS ext_price
FROM {date_dim}, {sales}, {item}
WHERE d_date_sk = ss_sold_date_sk
  AND ss_item_sk = i_item_sk
  AND i_manager_id = 28
  AND d_moy = 11
  AND d_year = 1999
GROUP BY i_brand, i_brand_id
ORDER BY ext_price DESC, i_brand_id
LIMIT 100"""


def prepare(root):
    sources = {'sales_input': []}
    with duckdb.connect(config={'threads': '2', 'memory_limit': '1GB',
                                'temp_directory': str(root / 'generator-spill')}) as db:
        assert duckdb.__version__ == '2.0.0'
        db.execute('LOAD tpcds')
        extension, version = db.execute(
            "SELECT install_path, extension_version FROM duckdb_extensions() WHERE extension_name = 'tpcds'"
        ).fetchone()
        db.execute('CALL dsdgen(sf=2)')
        db.execute("SET default_null_order='NULLS_LAST_ON_ASC_FIRST_ON_DESC'")
        rows, last_ticket = db.execute('SELECT COUNT(*), MAX(ss_ticket_number) FROM store_sales').fetchone()
        assert rows > 5_000_000, rows
        shard_size = (last_ticket + 7) // 8
        for n in range(8):
            path = root / f'sales-input-{n}.parquet'
            db.execute(f"""
                COPY (
                    SELECT ss_sold_date_sk::BIGINT AS ss_sold_date_sk,
                           ss_item_sk::BIGINT AS ss_item_sk,
                           ss_ext_sales_price,
                           (d_year * 100 + d_moy)::BIGINT AS sale_month
                    FROM store_sales LEFT JOIN date_dim ON ss_sold_date_sk = d_date_sk
                    WHERE ss_ticket_number > {n * shard_size}
                      AND ss_ticket_number <= {(n + 1) * shard_size}
                    ORDER BY sale_month NULLS LAST
                ) TO {literal(path)} (FORMAT PARQUET, COMPRESSION SNAPPY)
            """)
            sources['sales_input'].append(path)
        for name, projection in {
            'date_dim': 'd_date_sk::BIGINT AS d_date_sk, d_year, d_moy',
            'item': 'i_item_sk::BIGINT AS i_item_sk, i_manager_id, i_brand_id, i_brand',
        }.items():
            path = root / f'{name}.parquet'
            db.execute(f'COPY (SELECT {projection} FROM {name}) TO {literal(path)} (FORMAT PARQUET)')
            sources[name] = [path]
        db.read_parquet([str(path) for path in sources['sales_input']]).create_view('sales_input')
        sql = {'month_equality': MONTH_SQL, 'q55': Q55_SQL, 'full_scan': FULL_SQL}
        expected = {}
        for name, template in sql.items():
            reference = template.format(sales='sales_input' if name == 'month_equality' else 'store_sales',
                                        date_dim='date_dim', item='item')
            expected[name] = [[cell(value) for value in row] for row in db.execute(reference).fetchall()]
        assert int(expected['full_scan'][0][0]) == rows and expected['q55']
    return {'sources': sources, 'sql': sql, 'expected': expected, 'rows': rows,
            'generator': {'duckdb': duckdb.__version__, 'extension_version': version,
                          'extension_sha256': digest(Path(extension)), 'scale_factor': 2}}


def compare(root, experiment, query, reads_drained, reads, location):
    query('CREATE SCHEMA bench')
    layouts = {}
    for table in TABLES:
        options = " WITH (cspark_partition_by = 'sale_month')" if table == 'sales_month' else ''
        query(f'CREATE TABLE bench.{table} ({COLUMNS}){options}')
        started = time.perf_counter()
        query(f'INSERT INTO bench.{table} SELECT * FROM business.sales_input')
        load_seconds = time.perf_counter() - started
        reads_drained()
        iceberg = StaticTable.from_metadata(location(table, 'tpcds'))
        files = [task.file for task in iceberg.scan().plan_files()]
        assert sum(file.record_count for file in files) == experiment['rows']
        partition_fields = [field.name for field in iceberg.spec().fields]
        assert partition_fields == (['sale_month'] if options else [])
        layouts[table] = {
            'metadata': iceberg.metadata_location, 'snapshot': iceberg.current_snapshot().snapshot_id,
            'partition_fields': partition_fields, 'load_seconds': load_seconds,
            'files': len(files), 'bytes': sum(file.file_size_in_bytes for file in files),
        }
        print(f'Loaded {table}: {len(files)} files in {load_seconds:.2f}s', flush=True)

    report = {'generator': experiment['generator'], 'rows': experiment['rows'], 'layouts': layouts,
              'input_order': '8 ticket ranges, each ordered by sale_month',
              'resources': {'workers': 1, 'slots': 1, 'worker_threads': 2, 'worker_memory_bytes': 1024**3},
              'cases': {}}
    measure(experiment, query, reads_drained, reads, report)
    (root / 'partition-comparison.json').write_text(json.dumps(report, indent=2) + '\n')


def measure(experiment, query, reads_drained, reads, report):
    layouts = report['layouts']
    for name, template in experiment['sql'].items():
        by_table = {table: [] for table in TABLES}
        sql = {}
        for table in TABLES:
            sql[table] = template.format(sales='bench.' + table,
                                         date_dim='business.date_dim', item='business.item')
        for round_no in range(7):
            order = TABLES if round_no % 2 == 0 else TABLES[::-1]
            for table in order:
                offset = len(reads)
                started = time.perf_counter()
                actual = query(sql[table])
                seconds = time.perf_counter() - started
                reads_drained()
                assert actual == experiment['expected'][name], (name, table, actual[:2], experiment['expected'][name][:2])
                scan, = reads[offset:]
                assert scan['table'] == table and scan['snapshot'] == layouts[table]['snapshot'], scan
                assert scan['integer_equality'] == (name == 'month_equality'), (name, scan)
                by_table[table].append({
                    'round': round_no, 'warmup': round_no == 0, 'seconds': seconds,
                    'candidate_files': len(scan['paths']),
                    'candidate_bytes': sum(path.stat().st_size for path in map(Path, scan['paths'])),
                })
        if name == 'month_equality':
            assert by_table['sales_month'][0]['candidate_bytes'] < by_table['sales_plain'][0]['candidate_bytes']
        elif name == 'full_scan' or name == 'q55':
            for table in TABLES:
                assert by_table[table][0]['candidate_files'] == layouts[table]['files']
        medians = {table: statistics.median([r['seconds'] for r in rounds if not r['warmup']])
                   for table, rounds in by_table.items()}
        report['cases'][name] = {'sql': sql, 'result_matches_duckdb': True, 'result_rows': len(actual),
                                 'samples': by_table, 'median_seconds': medians,
                                 'plain_over_partitioned': medians['sales_plain'] / medians['sales_month']}
        print(f'{name}: plain {medians["sales_plain"]:.4f}s, month {medians["sales_month"]:.4f}s', flush=True)


def prepare_compaction(previous):
    baseline = json.loads((previous / 'partition-comparison.json').read_text())
    cleanup = json.loads((previous / 'frontend/fixture-cleanup.json').read_text())
    assert cleanup['complete'] and baseline['generator']['scale_factor'] == 2
    paths = sorted(previous.glob('sales-input-*.parquet'))
    assert len(paths) == 8 and all(path.is_file() for path in paths)
    sources = {'date_dim': [previous / 'date_dim.parquet'], 'item': [previous / 'item.parquet']}
    sql = {'month_equality': MONTH_SQL, 'q55': Q55_SQL, 'full_scan': FULL_SQL}
    expected = {}
    with duckdb.connect(config={'threads': '2', 'memory_limit': '1GB'}) as db:
        db.execute("SET default_null_order='NULLS_LAST_ON_ASC_FIRST_ON_DESC'")
        db.read_parquet([str(path) for path in paths]).create_view('sales_input')
        for name, (path,) in sources.items():
            db.read_parquet(str(path)).create_view(name)
        for name, template in sql.items():
            reference = template.format(sales='sales_input', date_dim='date_dim', item='item')
            expected[name] = [[cell(value) for value in row] for row in db.execute(reference).fetchall()]
            for table in TABLES:
                assert template.format(sales='bench.' + table, date_dim='business.date_dim', item='business.item') == (
                    baseline['cases'][name]['sql'][table])
    assert int(expected['full_scan'][0][0]) == baseline['rows']
    return {'sources': sources, 'sql': sql, 'expected': expected, 'baseline': baseline,
            'baseline_report': str(previous / 'partition-comparison.json')}


def partition_files(table):
    groups = defaultdict(list)
    for task in table.scan().plan_files():
        groups[task.file.partition[0]].append(task.file)
    return groups


def compact_and_compare(root, experiment, query, reads_drained, reads, location, run,
                        binary, master, principal):
    baseline = experiment['baseline']
    layouts = baseline['layouts']
    assert location('sales_plain', 'tpcds') == layouts['sales_plain']['metadata']
    original = StaticTable.from_metadata(layouts['sales_month']['metadata'])
    current = StaticTable.from_metadata(location('sales_month', 'tpcds'))
    assert current.metadata.table_uuid == original.metadata.table_uuid
    assert current.snapshot_by_id(original.current_snapshot().snapshot_id) is not None
    initial_groups = partition_files(original)
    groups = partition_files(current)
    assert groups.keys() == initial_groups.keys()
    for key in sorted(key for key in groups if key is not None):
        files = groups[key]
        if len(files) == 1:
            continue
        assert 2 <= len(files) <= 32 and sum(file.file_size_in_bytes for file in files) <= 64 * 1024**2
        operation = 'sf2-month-' + uuid4().hex
        command = [binary, 'cluster-rewrite-files', master, principal, 'managed:bench:sales_month',
                   operation, '--partition', key, *sorted(file.file_path for file in files)]
        with (root / 'compaction-operations.jsonl').open('a') as log:
            log.write(json.dumps({'partition': key, 'operation': operation, 'inputs': len(files),
                                  'state': 'submitting'}) + '\n')
            log.flush()
            receipt = run(command)
            log.write(json.dumps({'partition': key, 'operation': operation,
                                  'state': 'returned', 'receipt': receipt}) + '\n')
    reads_drained()
    current = StaticTable.from_metadata(location('sales_month', 'tpcds'))
    groups = partition_files(current)
    assert initial_groups.keys() == groups.keys()
    partition_summary = []
    for key, files in groups.items():
        rows = sum(file.record_count for file in files)
        assert rows == sum(file.record_count for file in initial_groups[key])
        if key is None:
            assert {f.file_path for f in files} == {f.file_path for f in initial_groups[key]}
        else:
            assert len(files) == 1, (key, len(files))
        partition_summary.append({'month': key, 'files_before': len(initial_groups[key]),
                                  'files_after': len(files), 'rows': rows})
    assert sum(row['rows'] for row in partition_summary) == baseline['rows']
    report = {'baseline_report': experiment['baseline_report'], 'rows': baseline['rows'],
              'resources': baseline['resources'], 'layouts': dict(layouts),
              'partitions': partition_summary, 'cases': {}}
    report['layouts']['sales_month'] = {
        'metadata': current.metadata_location, 'snapshot': current.current_snapshot().snapshot_id,
        'partition_fields': layouts['sales_month']['partition_fields'],
        'files': sum(len(files) for files in groups.values()),
        'bytes': sum(file.file_size_in_bytes for files in groups.values() for file in files),
    }
    measure(experiment, query, reads_drained, reads, report)
    for name, case in report['cases'].items():
        case['before_compaction_median_seconds'] = baseline['cases'][name]['median_seconds']['sales_month']
        case['before_over_after'] = (case['before_compaction_median_seconds'] /
                                     case['median_seconds']['sales_month'])
    (root / 'partition-compaction-comparison.json').write_text(json.dumps(report, indent=2) + '\n')
