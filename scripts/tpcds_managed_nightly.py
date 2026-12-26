"""One SF10 pass with managed monthly store_sales and a historical Spark reference."""

import hashlib
import json
import os
from pathlib import Path
import shutil
import statistics
import subprocess
import time
from datetime import datetime, timedelta, timezone

import duckdb
from pyiceberg.table import StaticTable

from nightly_compare import assemble_lemo_once, compare, historical_match, normalize
from nightly_report import render as render_nightly
from tpcds_baseline import literal


def read(path):
    return json.loads(path.read_text())


def write(path, data):
    temporary = path.with_suffix(path.suffix + '.tmp')
    temporary.write_text(json.dumps(data, ensure_ascii=False, indent=2) + '\n')
    temporary.replace(path)


def prepare_nightly(repo, root):
    dataset = Path(os.environ['LEMO_TPCDS_SF10_DATASET']).resolve()
    baseline = Path(os.environ['LEMO_TPCDS_SPARK_BASELINE']).resolve()
    manifest = read(repo / 'scripts/nightly/dataset.json')
    pin = read(repo / 'scripts/nightly/site.json')['dataset_manifest_sha256']
    history = read(baseline / 'nightly-config.json')
    assert history['nightly']['dataset']['manifest_sha256'] == pin
    assert manifest['scale'] == 10 and manifest['query_sha256'] == read(
        repo / 'scripts/tpcds/query-manifest.json')['query_sha256']
    for name, sha in manifest['query_sha256'].items():
        assert hashlib.sha256((dataset / 'queries' / name).read_bytes()).hexdigest() == sha, name
    sources = {t['name']: sorted((dataset / t['name']).glob('*.parquet')) for t in manifest['tables']}
    assert all(sources.values()) and len(sources) == 24
    fingerprint = read(Path(os.environ.get('LEMO_TPCDS_SF10_FINGERPRINT',
                                          dataset / 'nightly-row-fingerprints.json')))
    staged = root / 'ingest'
    sales = next(t for t in manifest['tables'] if t['name'] == 'store_sales')
    write(root / 'state.json', {'stage': 'verify 24 input tables', 'completed': 0})
    with duckdb.connect(config={'threads': '2', 'memory_limit': '3GB',
                               'temp_directory': str(root / 'data-prep-spill')}) as db:
        assert duckdb.__version__ == '2.0.0'
        for table in manifest['tables']:
            name = table['name']
            paths = list(map(str, sources[name]))
            fields = ','.join('"' + field['name'] + '"' for field in table['fields'])
            query = f'SELECT count(*),sum(hash({fields})::HUGEINT),bit_xor(hash({fields})) FROM read_parquet(?)'
            row, = db.execute(query, [paths]).fetchall()
            assert list(row) == fingerprint[name], name
        write(root / 'input-row-fingerprints.json', fingerprint)
        write(root / 'state.json', {'stage': 'prepare store_sales input grouped by month', 'completed': 0})
        db.read_parquet(list(map(str, sources.pop('store_sales')))).create_view('raw_sales')
        db.read_parquet(list(map(str, sources['date_dim']))).create_view('raw_dates')
        db.execute(f"""
            COPY (
                SELECT raw_sales.*, (d_year * 100 + d_moy)::BIGINT AS sale_month
                FROM raw_sales LEFT JOIN raw_dates ON ss_sold_date_sk=d_date_sk
            ) TO {literal(staged)}
            (FORMAT PARQUET, COMPRESSION SNAPPY, PARTITION_BY (sale_month), WRITE_PARTITION_COLUMNS true)
        """)
    files = sorted(staged.glob('*/*.parquet'))
    assert files
    # Explicit Parquet registration reads the physical BIGINT column. Keep
    # Hive directory names out of the paths so no virtual column is inferred.
    sources['sales_input'] = [
        path.rename(staged / f'part-{index:04}.parquet')
        for index, path in enumerate(files)
    ]
    return {'sources': sources, 'dataset': dataset, 'history': history, 'baseline': baseline,
            'sales': sales, 'manifest_pin': pin, 'repo': repo}


def execute_nightly(root, experiment, client, query, reads_drained, reads, location):
    results, oracle = root / 'results', root / 'oracle'
    results.mkdir()
    oracle.mkdir()
    history, baseline = experiment['history'], experiment['baseline']
    for q in range(1, 100):
        shutil.copyfile(baseline / 'oracle' / f'q{q}.json', oracle / f'q{q}.json')
    query("SET statement_timeout='300s'; SET timezone='UTC'; SET lemo.query_partitions=16")
    query('CREATE SCHEMA bench')
    query('CREATE SCHEMA IF NOT EXISTS business')
    for name in experiment['sources']:
        ddl = query("SELECT pg_catalog.lemo_source_ddl('business'," + literal(name) + ',' + literal(name) + ')')[0][0]
        query(ddl)
    fields = experiment['sales']['fields']
    columns = ', '.join(f"{f['name']} {f['type']}" for f in fields)
    query(f"CREATE TABLE bench.store_sales ({columns}, sale_month BIGINT) "
          "WITH (lemo_partition_by = 'sale_month')")
    write(root / 'state.json', {'stage': 'load managed Iceberg store_sales', 'completed': 0})
    start = time.perf_counter()
    query('INSERT INTO bench.store_sales SELECT * FROM business.sales_input')
    load_seconds = time.perf_counter() - start
    reads_drained()
    iceberg = StaticTable.from_metadata(location('store_sales', 'tpcds'))
    tasks = list(iceberg.scan().plan_files())
    assert sum(t.file.record_count for t in tasks) == experiment['sales']['rows']
    assert [f.name for f in iceberg.spec().fields] == ['sale_month']
    layout = {'metadata': iceberg.metadata_location, 'snapshot': iceberg.current_snapshot().snapshot_id,
              'rows': experiment['sales']['rows'], 'partitions': len({t.file.partition[0] for t in tasks}),
              'files': len(tasks), 'bytes': sum(t.file.file_size_in_bytes for t in tasks),
              'load_seconds': load_seconds}
    write(root / 'store-sales-layout.json', layout)
    query('SET search_path TO bench,business,pg_catalog,public')
    coordinator_log, = root.glob('coordinator-*.log')
    print(f'Loaded {layout["rows"]} store_sales rows in {load_seconds:.1f}s: {layout["files"]} files', flush=True)
    for q in range(1, 100):
        write(root / 'state.json', {'stage': 'lemo SQL', 'query': q, 'completed': q - 1})
        prefix = results / f'q{q}-r0'
        sql = (experiment['dataset'] / 'queries' / f'q{q:02}.sql').read_text()
        before = time.time()
        offset = len(reads)
        log_offset = coordinator_log.stat().st_size
        start = time.perf_counter()
        rows, errors, description, _ = client.query(sql)
        elapsed = time.perf_counter() - start
        reads_drained()
        scans = reads[offset:]
        assert all(scan['snapshot'] == layout['snapshot'] and scan['table'] == 'store_sales' for scan in scans)
        with coordinator_log.open() as log:
            log.seek(log_offset)
            events = [json.loads(line) for line in log if line.startswith('{') and line.endswith('\n')]
        manifest_scans = [event for event in events if event.get('event') == 'iceberg_partition_pruning'
                          and event.get('source') == 'managed:bench:store_sales']
        status = 'succeeded' if not errors else 'timeout' if any(e.get('C') == '57014' for e in errors) else 'failed'
        write(Path(str(prefix) + '-timing.json'), {'query': q, 'round': 0, 'status': status,
              'seconds': elapsed, 'begin_epoch': before, 'rows': len(rows), 'errors': errors,
              'store_sales_scans': [{'files': scan['files_selected'], 'partition_pruned': bool(scan['applied']),
                                     'manifests_read': scan['manifests_read']} for scan in manifest_scans]})
        write(Path(str(prefix) + '-actual.json'), rows)
        if description:
            Path(str(prefix) + '-description.hex').write_text(description.hex())
        print(f'Q{q:02} {status} {elapsed:.3f}s', flush=True)
    config = {'main_commit': subprocess.check_output(['git', 'rev-parse', 'HEAD'],
              cwd=experiment['repo'], text=True).strip(), 'mode': 'managed-partition-sf10-single-round',
              'source_sha256': os.environ.get('LEMO_MANAGED_RUN_SOURCE_SHA256') or hashlib.sha256(Path(__file__).read_bytes()).hexdigest()}
    report = assemble_lemo_once(root, config, render_preview=False)
    finalize_nightly(root, experiment, report, layout)


def finalize_nightly(root, experiment, report, layout):
    results, oracle = root / 'results', root / 'oracle'
    history, baseline = experiment['history'], experiment['baseline']
    assert [item['query'] for item in report['queries']] == list(range(1, 100))
    for item in report['queries']:
        q = item['query']
        ref = read(oracle / f'q{q}.json')
        actual = read(results / f'q{q}-r0-actual.json')
        samples, comparisons, comparison_errors = [], [], []
        for r in (1, 2, 3):
            path = baseline / 'spark-results' / f'q{q}-r{r}-timing.json'
            sample = read(path)
            assert sample['query'] == q and sample['round'] == r
            samples.append(sample)
            comparison = {'round': r, 'lemo_spark': None, 'spark_oracle': None}
            comparisons.append(comparison)
            if sample['status'] != 'succeeded' or ref['status'] != 'succeeded':
                continue
            previous = read(baseline / 'spark-results' / f'q{q}-r{r}-actual.json')
            types = ref['types']
            try:
                previous = normalize(previous, types, True)
                ordered, keys = ref.get('ordered', True), ref.get('order_keys')
                comparison['spark_oracle'] = compare(previous, normalize(ref['rows'], types, True),
                                                     ordered, keys, types)
                if item['lemo']['status'] == 'succeeded':
                    comparison['lemo_spark'] = compare(normalize(actual, types, True), previous,
                                                       ordered, keys, types)
            except (ValueError, ArithmeticError) as error:
                comparison_errors.append(str(error))
        item['historical_spark'] = {'samples': samples, 'mean_seconds': statistics.mean(
            s['seconds'] for s in samples) if all(s['status'] == 'succeeded' for s in samples) else None,
            'spark_comparisons': comparisons,
            'all_samples_match': historical_match(comparisons, 'lemo_spark'),
            'oracle_matches': historical_match(comparisons, 'spark_oracle'),
            'comparison_errors': comparison_errors}
    report.update(layout=layout, dataset_manifest_sha256=experiment['manifest_pin'],
                  spark_baseline=str(baseline), spark_time=history['nightly']['time'],
                  cohorts=history['nightly']['cohorts'],
                  oracle_source='Historical same-data DuckDB outputs',
                  resources={'workers': 2, 'slots_per_worker': 2, 'threads_per_worker': 2,
                             'worker_memory_bytes': 3 * 1024**3, 'aqe': True,
                             **json.loads(os.environ.get('LEMO_MANAGED_RUN_RESOURCES', '{}'))})
    write(root / 'managed-partition-single-round.json', report)
    render(root, report, history)
    write(root / 'state.json', {'stage': 'complete', 'completed': 99})


def render(root, report, history):
    rows = []
    for item in report['queries']:
        timing, spark = item['lemo'], item['historical_spark']
        check = item['check']
        rows.append({
            'query': item['query'],
            'lemo': {'success': timing['status'] == 'succeeded', 'seconds': timing['seconds'],
                       'samples': [timing]},
            'spark': {'success': spark['mean_seconds'] is not None, 'seconds': spark['mean_seconds'],
                      'samples': spark['samples']},
            'checks': spark['all_samples_match'],
            'oracle_checks': check['comparison_ok'] if check['status'] == 'compared' else None,
            'spark_oracle_checks': spark['oracle_matches'],
        })
    totals = []
    for count in (65, 91, 99):
        ids = report['cohorts'][str(count)]
        members = [rows[q - 1] for q in ids]
        spark_times = [r['spark']['seconds'] for r in members]
        totals.append({'count': count, 'queries': ids, 'lemo': sum(r['lemo']['seconds'] for r in members),
                       'spark': sum(spark_times) if None not in spark_times else None,
                       'equal_queries': sum(r['checks'] is True for r in members)})
    shanghai = timezone(timedelta(hours=8))
    spark_time = datetime.fromisoformat(report['spark_time']).astimezone(shanghai).isoformat()
    display = {
        'status': '月分区专项 · lemo 单轮 · 历史 Spark',
        'main_commit': report['main_commit'],
        'source_sha256': report['source_sha256'],
        'spark_reused': True,
        'historical_reference_only': True,
        'queries': rows,
        'totals': totals,
        'metadata': {
            '本轮资源': report['resources'],
            '数据': {'scale': 10, '历史原始数据 manifest SHA-256': report['dataset_manifest_sha256'],
                     '月分区表': 'store_sales', '布局': report['layout']},
            '采样': ['原始 99 条 SQL 各执行一次，无独立预热',
                     '其余 23 张表读取 Parquet，24 张表与历史数据的行数和行哈希核对一致',
                     '复用历史同源 DuckDB 结果独立核对 lemo 与 Spark'],
            '历史 Spark': {'时间': spark_time, '版本': history['main_commit'],
                           '目录': report['spark_baseline'], '正式轮': [1, 2, 3],
                           '资源': history['nightly']['resources']},
        },
        'sampling_note': '本轮 lemo 与历史 Spark 的机器、资源、采样与表布局存在差异，'
                         '耗时只作历史参考。历史 Spark 正式轮未全部成功的 SQL 或汇总以 — 表示。'
                         '65/91/99 是固定嵌套清单。oracle 差异与执行失败分别计数。',
    }
    write(root / 'lemo-single-round-report.json', display)
    (root / 'nightly.html').write_text(render_nightly(display))


PRUNING_FACTS = {'store_sales': 'ss_sold_date_sk', 'catalog_sales': 'cs_sold_date_sk',
                 'web_sales': 'ws_sold_date_sk'}


def prepare_pruning_suite(repo, root, fixture):
    from pyarrow.parquet import ParquetFile

    dataset = Path(os.environ['LEMO_TPCDS_SF10_DATASET']).resolve()
    mode = os.environ['LEMO_ICEBERG_PRUNING_BENCHMARK']
    assert mode in ('on', 'off')
    previous = None if fixture == 'prepare' else Path(fixture).resolve()
    if previous:
        assert previous.parent == root.parent and previous.name.startswith('pg-iceberg-')
    manifest_path = repo / 'scripts/nightly/dataset.json'
    manifest = read(manifest_path)
    assert manifest['scale'] == 10 and len(manifest['query_sha256']) == 99
    sources, schemas = {}, {}
    for table in manifest['tables']:
        name = table['name']
        paths = sorted((dataset / name).glob('*.parquet'))
        assert paths and sum(ParquetFile(path).metadata.num_rows for path in paths) == table['rows'], name
        sources[name] = paths
        schemas[name] = table
    digests = manifest['query_sha256']
    assert set(digests) == {f'q{q:02}.sql' for q in range(1, 100)}
    for name, expected in digests.items():
        assert hashlib.sha256((dataset / 'queries' / name).read_bytes()).hexdigest() == expected, name
    if previous:
        for name in PRUNING_FACTS:
            sources.pop(name)
    else:
        staged = root / 'ingest'
        staged.mkdir()
        # Group input by blocks of dates to bound the number of simultaneously
        # open PartitionSpec writers while preserving every row and column.
        with duckdb.connect(config={'threads': '1', 'memory_limit': '3GB',
                                    'temp_directory': str(root / 'data-prep-spill')}) as db:
            for name, key in PRUNING_FACTS.items():
                write(root / 'state.json', {'mode': mode, 'stage': 'prepare daily ingest', 'table': name})
                db.read_parquet(list(map(str, sources.pop(name)))).create_view('raw_' + name)
                db.execute(f"""
                    COPY (
                        SELECT *, {key} // 32 AS ingest_group
                        FROM raw_{name} ORDER BY {key}
                    ) TO {literal(staged / name)}
                    (FORMAT PARQUET, COMPRESSION SNAPPY, PARTITION_BY (ingest_group), WRITE_PARTITION_COLUMNS false)
                """)
                paths = sorted((staged / name).glob('*/*.parquet'))
                assert paths and sum(ParquetFile(path).metadata.num_rows for path in paths) == schemas[name]['rows']
                sources['raw_' + name] = [
                    path.rename(staged / f'{name}-{index:04}.parquet')
                    for index, path in enumerate(paths)
                ]
    return {'sources': sources, 'schemas': schemas, 'dataset': dataset, 'previous': previous,
            'mode': mode, 'manifest_sha256': hashlib.sha256(manifest_path.read_bytes()).hexdigest()}


def execute_pruning_suite(root, experiment, client, query, reads_drained, reads, location):
    from metadata_master_scan_cases import trace_events

    mode, previous = experiment['mode'], experiment['previous']
    query("SET statement_timeout='300s'; SET timezone='UTC'; SET lemo.query_partitions=16")
    query('CREATE SCHEMA bench')
    query('CREATE SCHEMA IF NOT EXISTS business')
    for name in experiment['sources']:
        sql, = query(f"SELECT pg_catalog.lemo_source_ddl('business',{literal(name)},{literal(name)})")[0]
        query(sql)
    layouts = {}
    for name, key in PRUNING_FACTS.items():
        table = experiment['schemas'][name]
        if previous:
            source = f'managed:bench:{name}'
            sql, = query(f"SELECT pg_catalog.lemo_source_ddl('bench',{literal(name)},{literal(source)})")[0]
            query(sql)
        else:
            fields = ', '.join(f"{f['name']} {f['type']}" for f in table['fields'])
            query(f"CREATE TABLE bench.{name} ({fields}) WITH (lemo_partition_by = '{key}')")
            write(root / 'state.json', {'mode': mode, 'stage': 'load Iceberg table', 'table': name})
            query(f'INSERT INTO bench.{name} SELECT * FROM business.raw_{name}')
            reads_drained()
        iceberg = StaticTable.from_metadata(location(name, 'tpcds'))
        files = [task.file for task in iceberg.scan().plan_files()]
        assert [field.name for field in iceberg.spec().fields] == [key]
        assert sum(file.record_count for file in files) == table['rows']
        layouts[name] = {'snapshot': iceberg.current_snapshot().snapshot_id, 'metadata': iceberg.metadata_location,
                         'rows': table['rows'], 'files': len(files), 'partition_key': key,
                         'partitions': len({file.partition[0] for file in files})}
        print(f'{mode} {name}: {len(files)} files, {layouts[name]["partitions"]} partitions', flush=True)
    if previous:
        assert layouts == read(previous / 'pruning-sf10-layout.json')
    write(root / 'pruning-sf10-layout.json', layouts)
    query('SET search_path TO bench,business,pg_catalog,public')
    coordinator, = root.glob('coordinator-*.log')
    workers = sorted(root.glob('worker-*.log'))
    assert len(workers) == 2
    # Keep a stable file-to-table/partition index for the Worker open counters.
    files = {}
    for name, layout in layouts.items():
        iceberg = StaticTable.from_metadata(layout['metadata'])
        for task in iceberg.scan().plan_files():
            files[task.file.file_path.removeprefix('file://')] = (name, task.file.partition[0])

    observations = []
    report = {'mode': mode, 'scale': 10, 'layout': layouts, 'queries': observations,
              'dataset_manifest_sha256': experiment['manifest_sha256'],
              'resources': {'workers': 2, 'slots_per_worker': 2, 'threads_per_worker': 2,
                            'worker_memory_bytes': 3 * 1024**3, 'partitions': 16, 'aqe': True},
              'status': 'running'}
    for q in range(1, 100):
        write(root / 'state.json', {'mode': mode, 'stage': 'SQL', 'query': q, 'completed': q - 1})
        sql = (experiment['dataset'] / 'queries' / f'q{q:02}.sql').read_text()
        read_offset = len(reads)
        log_offset = coordinator.stat().st_size
        worker_offsets = {p: p.stat().st_size for p in workers}
        start = time.perf_counter()
        rows, errors, _, _ = client.query(sql)
        seconds = time.perf_counter() - start
        reads_drained()
        for entry in reads[read_offset:]:
            assert entry['snapshot'] == layouts[entry['table']]['snapshot'], entry
        scans = [e for e in trace_events(coordinator, log_offset) if e.get('event') == 'iceberg_partition_pruning']
        opened = {e['path'].removeprefix('file://') for log, position in worker_offsets.items()
                  for e in trace_events(log, position) if e.get('event') == 'managed_parquet_footer'} & files.keys()
        status = 'succeeded' if not errors else 'timeout' if any(e.get('C') == '57014' for e in errors) else 'failed'
        observations.append({'query': q, 'status': status, 'seconds': seconds, 'rows': len(rows), 'errors': errors,
                             'pruned': any(e.get('applied') for e in scans),
                             'files_opened': len(opened), 'partitions_opened': len({files[path] for path in opened}),
                             'manifest_scans': scans})
        write(root / 'pruning-sf10-report.json', report)
        print(f'{mode} Q{q:02} {status} {seconds:.3f}s {len(opened)} files', flush=True)
    report['status'] = 'complete'
    write(root / 'pruning-sf10-report.json', report)
    write(root / 'state.json', {'mode': mode, 'stage': 'complete', 'completed': 99})
