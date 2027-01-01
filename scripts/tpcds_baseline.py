#!/usr/bin/env python3
"""Pinned DuckDB 1.4.3 TPC-DS queries through the local frontends (DuckDB 2.0.0 data/oracle).

This is a compatibility baseline, not an audited TPC-DS performance result.
"""
import argparse
from collections import Counter
from decimal import Decimal
import getpass
import hashlib
import json
import os
from pathlib import Path
import platform
import re
import shlex
import socket
import struct
import subprocess
import sys
import tempfile
import time

import duckdb
from hdfs_fixture import HdfsFixture
from nightly.order_keys import order_keys
from nightly_compare import compare, normalize
from test_pg_custom_scan import Client

ROOT = Path(__file__).resolve().parents[1]
DEFAULT_TIMEOUT_SECONDS = 60


def literal(value):
    return "'" + str(value).replace("'", "''") + "'"


def identifier(value):
    return '"' + value.replace('"', '""') + '"'


def digest(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def cell(value):
    if value is None:
        return None
    if isinstance(value, bool):
        return 't' if value else 'f'
    if isinstance(value, Decimal):
        return format(value, 'f')
    return str(value)


def oracle(database, sql_path, output, *, duckdb_frontend=False):
    manifest = json.loads((database.parent / 'manifest.json').read_text())
    with duckdb.connect() as db:
        if not duckdb_frontend:
            db.execute("SET default_null_order='NULLS_LAST_ON_ASC_FIRST_ON_DESC'")
        for table in manifest['tables']:
            db.execute('CREATE VIEW ' + identifier(table['name']) + ' AS SELECT * FROM read_parquet(' + literal(database.parent / table['file']) + ')')
        sql = sql_path.read_text()
        threads = db.execute("SELECT current_setting('threads')").fetchone()[0]
        begin = time.perf_counter()
        result = db.execute(sql)
        names = [c[0] for c in result.description]
        types = [str(c[1]) for c in result.description]
        rows = [[cell(v) for v in row] for row in result.fetchall()]
        seconds = time.perf_counter() - begin
        ast = json.loads(db.execute('SELECT json_serialize_sql(?)', [sql]).fetchone()[0])
        node = ast['statements'][0]['node']
        orders = [o for m in node.get('modifiers', []) if m['type'] == 'ORDER_MODIFIER' for o in m.get('orders', [])]
    output.write_text(json.dumps({'types': types, 'rows': rows, 'query_seconds': seconds,
                                 'ordered': bool(orders), 'order_keys': order_keys(node, names, orders),
                                 'source': 'same-file-parquet', 'threads': threads}, ensure_ascii=False) + '\n')


def inventory(dataset, *, duckdb_frontend=False):
    """Independent syntax inventory; never an execution/support claim."""
    result = {}
    with duckdb.connect() as db:
        for path in sorted((dataset / 'queries').glob('*.sql')):
            tree = json.loads(db.execute('SELECT json_serialize_sql(?)', [path.read_text()]).fetchone()[0])
            if tree.get('error'):
                raise RuntimeError(str(tree))
            features = set()

            def sources(node):
                if not isinstance(node, dict):
                    return 0
                if node.get('type') in ('BASE_TABLE', 'SUBQUERY'):
                    return 1
                return sources(node.get('left')) + sources(node.get('right'))

            def visit(node):
                if isinstance(node, list):
                    for value in node:
                        visit(value)
                if not isinstance(node, dict):
                    return
                kind = node.get('type')
                if duckdb_frontend:
                    if kind == 'JOIN' and node.get('ref_type') == 'CROSS':
                        features.add('comma_join' if node.get('is_implicit', True) else 'cross_join')
                    if node.get('class') == 'BETWEEN':
                        features.add('between')
                    if node.get('class') == 'OPERATOR' and kind in ('COMPARE_IN', 'COMPARE_NOT_IN'):
                        features.add('in_list')
                    if node.get('class') == 'FUNCTION' and node.get('function_name'):
                        features.add('function:' + node['function_name'].lower())
                if kind == 'SELECT_NODE':
                    if node.get('cte_map', {}).get('map'):
                        features.add('cte')
                    if len(node.get('group_expressions', [])) > 1:
                        features.add('multiple_group_keys')
                    if sources(node.get('from_table')) > 2:
                        features.add('more_than_two_sources')
                if kind == 'ORDER_MODIFIER' and node.get('orders'):
                    features.add('order_by')
                if kind == 'LIMIT_MODIFIER' and node.get('limit'):
                    features.add('limit')
                if kind in ('SUBQUERY', 'SET_OPERATION_NODE'):
                    features.add(kind.lower())
                if node.get('class') in ('SUBQUERY', 'WINDOW', 'CASE'):
                    features.add(node['class'].lower())
                if node.get('function_name') in ('avg', 'stddev_samp', 'stddev_pop', 'coalesce'):
                    features.add(node['function_name'])
                if node.get('function_name') in ('+', '-', '*', '/'):
                    features.add('arithmetic')
                for value in node.values():
                    visit(value)
            visit(tree)
            result[path.name] = sorted(features)
    return result


def prepare(directory, scale, queries_directory=None):
    directory.mkdir(parents=True, exist_ok=False)
    queries = directory / 'queries'
    queries.mkdir()
    with duckdb.connect(str(directory / 'oracle.duckdb')) as db:
        db.execute('LOAD tpcds')
        extension = db.execute("SELECT install_path,extension_version,installed_from FROM duckdb_extensions() "
                               "WHERE extension_name='tpcds'").fetchone()
        sqls = db.execute('SELECT query_nr,query FROM tpcds_queries() ORDER BY query_nr').fetchall()
        assert [n for n, _ in sqls] == list(range(1, 100))
        for n, sql in sqls:
            target = queries / f'q{n:02}.sql'
            if queries_directory is None:
                target.write_text(sql)
            else:
                source = queries_directory / target.name
                pin = json.loads((ROOT / 'scripts/tpcds/query-manifest.json').read_text())
                assert digest(source) == pin['query_sha256'][target.name], 'original query text changed: ' + target.name
                target.write_bytes(source.read_bytes())
        db.execute('CALL dsdgen(sf=' + str(scale) + ')')
        tables = []
        for (name,) in db.execute('SHOW TABLES').fetchall():
            fields = db.execute('DESCRIBE ' + identifier(name)).fetchall()
            file = directory / (name + '.parquet')
            db.execute('COPY ' + identifier(name) + ' TO ' + literal(file) + ' (FORMAT PARQUET)')
            tables.append({'name': name, 'fields': [{'name': f[0], 'type': f[1]} for f in fields],
                           'rows': db.execute('SELECT COUNT(*) FROM ' + identifier(name)).fetchone()[0],
                           'file': file.name, 'sha256': digest(file)})
    manifest = {'duckdb': duckdb.__version__, 'scale': scale, 'tables': tables,
                'query_sha256': {p.name: digest(p) for p in sorted(queries.glob('*.sql'))},
                'extension': {'path': extension[0], 'version': extension[1], 'repository': extension[2],
                              'sha256': digest(Path(extension[0]))}}
    (directory / 'manifest.json').write_text(json.dumps(manifest, indent=2) + '\n')


def wait_for_measurement_workers(run, binary, endpoint, workers):
    # Worker startup prints its address before the Master can dispatch to it.
    start = time.monotonic()
    deadline = start + DEFAULT_TIMEOUT_SECONDS
    members = []
    while time.monotonic() < deadline:
        lines = run([binary, 'cluster-members', endpoint]).splitlines()
        members = [shlex.split(line) for line in lines[1:]]
        if (time.monotonic() < deadline and len(members) == len(workers)
                and {m[3] for m in members} == set(workers)
                and all(m[4:6] == ['alive', '1'] and m[8:10] == ['0', '0'] for m in members)):
            return {'seconds': time.monotonic() - start, 'ready_unix_ns': time.time_ns(),
                    'workers': [{'endpoint': m[3], 'registration': m[2], 'slots': int(m[5]),
                                 'threads': int(m[6]), 'memory_bytes': int(m[7])} for m in members]}
        time.sleep(.1)
    raise TimeoutError(f'Measurement workers did not become idle: {workers}, last members={members}')


def prepare_ndv(tables, query, log, collect, timeout, progress):
    """Drive production column demand and check publication before measuring."""
    seen = set()
    with log.open() as events:
        for table in tables:
            fields = {i: field['name'] for i, field in enumerate(table['fields'], 1)
                      if field['type'] == 'BIGINT'}
            if not fields:
                continue
            # initialize_parquet_table assigns field IDs in manifest order.
            name = table['name']
            projection = ', '.join(map(identifier, fields.values()))
            rows = query(f'SELECT {projection} FROM business.{identifier(name)} LIMIT 1')
            if len(rows) != 1 or len(rows[0]) != len(fields):
                raise RuntimeError(f'NDV warmup projection failed for {name}')
            missing, published = set(), set()
            table_id = None
            deadline = time.monotonic() + timeout
            while missing != fields.keys() or (collect and published != fields.keys()):
                if time.monotonic() >= deadline:
                    raise TimeoutError(f'NDV warmup {name}: missing={missing}, published={published}')
                offset = events.tell()
                line = events.readline()
                if not line.endswith('\n'):
                    events.seek(offset)
                    time.sleep(.05)
                    continue
                if '"ndv_observation"' not in line and '"ndv_decision"' not in line:
                    continue
                entry = json.loads(line)
                field = int(entry['field_id'])
                table_id = table_id or entry['table_id']
                if table_id != entry['table_id'] or table_id in seen or field not in fields:
                    raise RuntimeError(f'Unexpected NDV identity for {name}: {entry}')
                if entry['event'] == 'ndv_observation' and entry['reason'] == 'missing':
                    missing.add(field)
                elif collect and entry['event'] == 'ndv_decision' and entry['scope'] == 'table':
                    if entry['message'] == 'published':
                        published.add(field)
                    elif entry['message'] not in ('window_exhausted', 'no_maintenance_slot'):
                        raise RuntimeError(f'NDV collection failed for {name}: {entry}')
                else:
                    raise RuntimeError(f'Unexpected NDV warmup event for {name}: {entry}')
            seen.add(table_id)
            progress.append({'table': name, 'table_id': table_id, 'missing': sorted(missing),
                             'published': sorted(published)})


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--duckdb-frontend', action='store_true')
    parser.add_argument('--output', required=True, type=Path)
    parser.add_argument('--dataset', required=True, type=Path, help='create if absent; reuse checked manifest otherwise')
    parser.add_argument('--queries-dir', type=Path, help='read-only original SQL directory; all 99 hashes must match the repository pin')
    parser.add_argument('--scale', type=float, default=.01)
    parser.add_argument('--metadata-binary',type=Path,default=ROOT / '.deps/test-runner/metadata-build/lemo-metadata')
    parser.add_argument('--binary', type=Path, default=ROOT / 'build/test-runner/lemo')
    parser.add_argument('--deps', type=Path, default=ROOT / '.deps/pg-internal')
    parser.add_argument('--module', type=Path, default=ROOT / 'build/test-runner/lemo_pg.so')
    parser.add_argument('--timeout', type=int, default=DEFAULT_TIMEOUT_SECONDS)
    parser.add_argument('--frontend-rpc-timeout-ms', type=int, default=500, help='explicit frontend RPC budget; default unchanged')
    parser.add_argument('--aqe', choices=('on', 'off'), default='on')
    parser.add_argument('--cbo', choices=('on', 'off'))
    parser.add_argument('--cbo-join-reorder', choices=('on', 'off'))
    parser.add_argument('--ndv-warmup', choices=('off', 'control', 'collect'), default='off',
                        help='read all BIGINT fields before measurement, with or without automatic NDV')
    parser.add_argument('--native-optimizer-rule', action='append', default=[], help='Coordinator rule NAME=on|off; retained in report')
    parser.add_argument('--telemetry', action='store_true', help='enable RPC boundary tracing in process logs and retain Worker transport counter snapshots')
    parser.add_argument('--coordinator-timeout-ms', type=int, default=DEFAULT_TIMEOUT_SECONDS * 1000,
                        help='test task and admission timeouts in milliseconds')
    parser.add_argument('--query', type=int, action='append', choices=range(1,100), help='focused development subset; default all 99')
    args = parser.parse_args()
    if args.duckdb_frontend and (args.ndv_warmup != 'off' or args.telemetry):
        parser.error('PG warmup and telemetry are unavailable for the DuckDB frontend')
    assert duckdb.__version__ == '2.0.0', 'pinned DuckDB required'
    assert args.scale > 0 and args.timeout > 0
    assert 0 < args.frontend_rpc_timeout_ms <= 3600000
    assert args.coordinator_timeout_ms is None or 0 < args.coordinator_timeout_ms <= 3600000
    assert os.environ.get('LEMO_PRIVATE_PG_DEBUG') != '1'
    dataset, output = args.dataset.resolve(), args.output.resolve()
    output.mkdir(parents=True, exist_ok=False)
    if not dataset.exists():
        prepare(dataset, args.scale, args.queries_dir)
    manifest = json.loads((dataset / 'manifest.json').read_text())
    pin = json.loads((ROOT / 'scripts/tpcds/query-manifest.json').read_text())
    assert manifest['duckdb'] == duckdb.__version__ and manifest['scale'] == args.scale
    assert len(manifest['tables']) == 24 and len(manifest['query_sha256']) == 99
    selected_names = {f'q{number:02}.sql' for number in (args.query or range(1, 100))}
    assert all(manifest['query_sha256'][name] == pin['query_sha256'][name] for name in selected_names), 'original selected query text changed'
    assert {t['name']: t['fields'] for t in manifest['tables']} == pin['schemas'], 'original source types changed'
    for name, expected in manifest['query_sha256'].items():
        assert digest(dataset / 'queries' / name) == expected
    for table in manifest['tables']:
        assert digest(dataset / table['file']) == table['sha256']
    binary, module = args.binary.resolve(), args.module.resolve()
    report = {'status': 'running', 'platform': platform.platform(), 'topology': 'single_host_two_workers',
              'scale': manifest['scale'],
              'oracle_profile': {'default_null_order': 'NULLS_LAST_ON_ASC_FIRST_ON_DESC', 'collation': 'binary/C'},
              'dataset': str(dataset), 'manifest_sha256': digest(dataset / 'manifest.json'),
              'binary_sha256': digest(binary), 'module_sha256': None if args.duckdb_frontend else digest(module),
              'baseline': subprocess.check_output(['git', 'rev-parse', 'HEAD'], cwd=ROOT, text=True).strip(),
              'runner_sha256': digest(Path(__file__)), 'syntax_inventory': inventory(dataset, duckdb_frontend=args.duckdb_frontend),
              'queries': [], 'limitations': [
                  'Not a performance benchmark; small scale may produce empty answers.',
                  'First rejection masks deeper unsupported features.']}
    if args.duckdb_frontend:
        report['frontend'] = 'duckdb'
        report['oracle_profile']['default_null_order'] = 'NULLS_LAST'
        report['observer_sha256'] = digest(Path(__file__).with_name('tpcds_duckdb.py'))
    else:
        report['source_mapping'] = []
        report['limitations'] += [
            'Explicit foreign DDL preserves generated types even when source_ddl rejects a mapping.',
            'Ordered results use exact sequence equality; mismatches involving unspecified ties need separate diagnosis.']
    report['statement_timeout_seconds'] = args.timeout
    extended_timeout = (args.timeout > DEFAULT_TIMEOUT_SECONDS
                        or args.coordinator_timeout_ms > DEFAULT_TIMEOUT_SECONDS * 1000)
    report['run_purpose'] = 'extended_timeout_diagnostic' if extended_timeout else 'compatibility_observation'
    report['baseline_statement_timeout_seconds'] = DEFAULT_TIMEOUT_SECONDS
    report['frontend_rpc_timeout_ms'] = 15000 if args.duckdb_frontend else args.frontend_rpc_timeout_ms
    report['aqe'] = args.aqe
    report['cbo'] = args.cbo or 'master_default'
    report['cbo_join_reorder'] = args.cbo_join_reorder or 'master_default'
    warmup = args.ndv_warmup != 'off'
    if warmup:
        report['ndv_warmup'] = {'mode': args.ndv_warmup, 'tables': []}
    report['telemetry'] = args.telemetry
    report['native_optimizer_rules'] = args.native_optimizer_rule
    report['coordinator_timeout_ms'] = args.coordinator_timeout_ms
    children, logs, client, started = [], [], None, False
    frontend = output / 'frontend'
    sockets = None if args.duckdb_frontend else Path(tempfile.mkdtemp(prefix='lemo-tpcds-'))
    hdfs = HdfsFixture(output / 'hdfs')
    storage = dict(os.environ, **hdfs.storage_environment())
    storage.pop('LEMO_STORAGE_RESULT_ROOT_URI', None)
    report['storage'] = 'simulated_webhdfs'


    def save():
        (output / 'report.json').write_text(json.dumps(report, ensure_ascii=False, indent=2) + '\n')

    def run(argv):
        result = subprocess.run(list(map(str, argv)), capture_output=True, text=True, timeout=40,
                                env=dict(storage, LEMO_QUERY_TRACE_ENABLED='1' if args.telemetry else '0',
                                         LEMO_FRONTEND_PG_RPC_TIMEOUT_MS=str(args.frontend_rpc_timeout_ms)))
        if result.returncode:
            raise RuntimeError(result.stdout + result.stderr)
        return result.stdout

    def start(argv, label, banner=None):
        path = output / (label + '.log')
        log = path.open('w'); logs.append(log)
        process = subprocess.Popen(list(map(str, argv)), stdout=log, stderr=log,
                                   env=dict(storage, LEMO_WORKER_SLOTS='1',
                                            LEMO_QUERY_TRACE_ENABLED='1' if args.telemetry else '0'))
        children.append(process)
        deadline = time.monotonic() + 20
        while time.monotonic() < deadline:
            assert process.poll() is None, path.read_text()
            for line in path.read_text().splitlines():
                if line.startswith((banner or label.split('-')[0]) + '='):
                    return line.split()[0].split('=', 1)[1]
            time.sleep(.02)
        raise RuntimeError('startup deadline: ' + label)

    def query(sql):
        rows, errors, _, _ = client.query(sql)
        if errors:
            raise RuntimeError(str(errors))
        return rows

    def stop(processes):
        for process in reversed(processes):
            if process.poll() is None:
                process.terminate()
                try:
                    process.wait(timeout=5)
                except subprocess.TimeoutExpired:
                    process.kill(); process.wait(timeout=5)

    def start_cluster(preparing):
        suffix = '-warmup' if preparing else ''
        command = [binary, 'master', '127.0.0.1:0', output / ('master' + suffix),
                   '--master-frontend-role', getpass.getuser(), '--query-aqe-enabled', args.aqe,
                   '--master-metadata-endpoint',catalog,'--master-managed-namespace','business=local.baseline']
        if args.cbo is not None:
            command += ['--query-cbo-enabled', args.cbo]
        if args.cbo_join_reorder is not None:
            command += ['--query-cbo-join-reorder-enabled', args.cbo_join_reorder]
        for rule in args.native_optimizer_rule:
            command += ['--query-optimizer-rule', rule]
        command += ['--task-execution-timeout-ms', str(args.coordinator_timeout_ms), '--task-admission-timeout-ms', str(args.coordinator_timeout_ms)]
        if preparing:
            # Two single-slot workers need one maintenance slot during setup.
            command += ['--master-auto-rewrite-enabled', 'off', '--master-auto-rewrite-resource-percent', '50',
                        '--master-ndv-observation-enabled', 'on', '--master-auto-ndv-window-ms', '1000',
                        '--master-auto-ndv-retry-delay-ms', '100',
                        '--master-auto-ndv-enabled', 'on' if args.ndv_warmup == 'collect' else 'off']
        endpoint = start(command, 'coordinator' + suffix)
        workers = [start([binary, 'worker', endpoint, '127.0.0.1:0', output / f'worker-{i}{suffix}'],
                         f'worker-{i}{suffix}') for i in range(2)]
        return endpoint, workers

    save()
    try:
        warehouse=output/'metastore';warehouse.mkdir()
        subprocess.run([args.metadata_binary.resolve(), 'init', warehouse], check=True, timeout=30, env=storage)
        catalog=start([args.metadata_binary.resolve(),'127.0.0.1:0',warehouse],'metadata')
        cluster_begin = len(children)
        endpoint, workers = start_cluster(warmup)
        from managed_table_fixture import initialize_parquet_table
        run([binary,'metadata-namespace',catalog,'create','local','baseline','baseline-namespace'])
        for table in manifest['tables']:
            initialize_parquet_table(binary,catalog,endpoint,getpass.getuser(),'managed:business:'+table['name'],
                'local.baseline.'+table['name'],'baseline-seed-'+table['name'],[hdfs.stage(dataset/table['file'])],
                [(field['name'],field['type'],True) for field in table['fields']],output,partitions=16,timeout=1800)
        if args.duckdb_frontend:
            from tpcds_duckdb import observe
            os.environ['LEMO_RPC_PYTHON_MODULE_DIRECTORY'] = str(binary.parent / 'generated')
            peer = start([binary, 'frontend', 'serve', '127.0.0.1:0', frontend,
                          '--frontend-duckdb-master-endpoint', endpoint,
                          '--frontend-duckdb-role', getpass.getuser(),
                          '--frontend-duckdb-managed-schema', 'business'], 'duckdb-frontend', 'duckdb-frontend')
            observe(peer, manifest, dataset, output, report, save, args.query or range(1, 100), args.timeout)
            report['worker_stats'] = {ep: json.loads(run([binary, 'worker-stats', ep])) for ep in workers}
            report['status'] = 'completed'
            return
        password = output / 'password'; password.write_text('tpcds-local-fixture\n'); password.chmod(0o600)
        run([sys.executable, ROOT / 'modules/frontend/postgres/runtime/pg_frontend.py', 'init', frontend, '--frontend-pg-dependency-directory', args.deps,
             '--frontend-pg-module-path', module, '--frontend-pg-master-endpoint', endpoint, '--frontend-pg-socket-directory', sockets, '--frontend-pg-port', '55443',
             '--frontend-pg-listen-address', '', '--frontend-pg-password-file', password, '--frontend-pg-local-auth-method', 'trust'])
        run([sys.executable, ROOT / 'modules/frontend/postgres/runtime/pg_frontend.py', 'start', frontend]); started = True
        client = Client(sockets / '.s.PGSQL.55443'); client.socket.settimeout(args.timeout + 10)
        query('SET statement_timeout=' + literal(str(args.timeout * 1000)))
        query('CREATE SCHEMA business; SET search_path TO business,pg_catalog,public')
        ddls = []
        for table in manifest['tables']:
            name = table['name']
            mapping, errors, _, _ = client.query('SELECT pg_catalog.lemo_source_ddl(' +
                                           ','.join(literal(x) for x in ('business', name, 'managed:business:'+name)) + ')')
            report['source_mapping'].append({'table': name, 'status': 'rejected' if errors else 'accepted', 'errors': errors,
                                            'provisioning': 'exact_type_diagnostic' if errors else 'source_ddl'})
            fields = []
            for field in table['fields']:
                typ = 'text' if field['type'] == 'VARCHAR' else field['type']
                fields.append(identifier(field['name']) + ' ' + typ)
            ddl = 'CREATE FOREIGN TABLE business.' + identifier(name) + '(' + ','.join(fields) + \
                  ') SERVER lemo OPTIONS(source ' + literal('managed:business:'+name) + ')'
            if not errors:
                ddl = mapping[0][0]
            query(ddl); ddls.append(ddl + ';')
        (output / 'mapping.sql').write_text('\n'.join(ddls) + '\n')
        if warmup:
            begin = time.monotonic()
            prepare_ndv(manifest['tables'], query, output / 'coordinator-warmup.log',
                        args.ndv_warmup == 'collect', args.timeout, report['ndv_warmup']['tables'])
            report['ndv_warmup']['seconds'] = time.monotonic() - begin
            # Keep only Metadata and PG. No competing maintenance, plan reuse
            # or worker-side state from the projection queries in either arm.
            stop(children[cluster_begin:])
            endpoint, workers = start_cluster(False)
            query('SET lemo.frontend_pg_master_endpoint = ' + literal(endpoint))
            report['measurement_ready'] = wait_for_measurement_workers(run, binary, endpoint, workers)
            save()
        if args.telemetry:
            query('SET trace = on')
        for number in (args.query or range(1, 100)):
            path = dataset / 'queries' / f'q{number:02}.sql'
            sql = path.read_text()
            row = {'query': number, 'sql_sha256': digest(path), 'execution': 'not_run', 'comparison': 'not_run'}
            begin = time.monotonic()
            expected_file = output / f'q{number:02}-oracle.json'
            try:
                reference = subprocess.run([sys.executable, __file__, '--oracle', str(dataset / 'oracle.duckdb'),
                                            str(path), str(expected_file)], capture_output=True, text=True,
                                           timeout=args.timeout)
                row['oracle'] = 'succeeded' if reference.returncode == 0 else 'failed'
                if reference.returncode:
                    row['oracle_error'] = reference.stderr
            except subprocess.TimeoutExpired:
                row['oracle'] = 'timeout'
            compiled, errors, _, _ = client.query('SELECT pg_catalog.lemo_compile(' + literal(sql) + ')')
            if args.telemetry and not errors:
                (output / f'q{number:02}-bound.plan').write_text(compiled[0][0])
            row['compile'] = 'rejected' if errors else 'accepted'
            row['errors'] = errors
            if args.telemetry and not errors:
                explained, explain_errors, _, _ = client.query('EXPLAIN (FORMAT JSON) ' + sql)
                (output / f'q{number:02}-explain.json').write_text(
                    json.dumps({'rows': explained, 'errors': explain_errors}, ensure_ascii=False, indent=2) + '\n')
            if not errors:
                if args.telemetry:
                    row['worker_before'] = {ep: json.loads(run([binary, 'worker-stats', ep])) for ep in workers}
                request_begin = time.monotonic()
                request_epoch_ns = time.time_ns()
                actual, errors, description, _ = client.query(sql)
                row['request_seconds'] = time.monotonic() - request_begin
                if args.telemetry:
                    row['request_begin_unix_ns'] = request_epoch_ns
                    row['request_end_unix_ns'] = request_epoch_ns + round(row['request_seconds'] * 1e9)
                    if warmup and not errors:
                        row['request_id'] = query('SHOW lemo.session_last_query_id')[0][0]
                if args.telemetry:
                    row['worker_after'] = {ep: json.loads(run([binary, 'worker-stats', ep])) for ep in workers}
                row['execution'] = 'failed' if errors else 'succeeded'; row['errors'] = errors
                if not errors:
                    try:
                        if row['oracle'] != 'succeeded':
                            raise RuntimeError('reference did not succeed')
                        reference_result = json.loads(expected_file.read_text())
                        row['oracle_query_seconds'] = reference_result.get('query_seconds')
                        row['oracle_source'] = reference_result.get('source')
                        expected = reference_result['rows']
                        offset = 2
                        oids = []
                        for _ in range(struct.unpack_from('!H', description)[0]):
                            offset = description.index(b'\0', offset) + 1
                            oids.append(struct.unpack_from('!I', description, offset + 6)[0])
                            offset += 18
                        row['result_type_oids'] = oids
                        types = reference_result['types']
                        if len(oids) != len(types):
                            raise RuntimeError(f'PG returned {len(oids)} columns, DuckDB expected {len(types)}')
                        if any(t == 'DOUBLE' and oid != 701 for t, oid in zip(types, oids)):
                            raise RuntimeError('DOUBLE oracle column returned a different PG type')
                        # Keep the local baseline's exact text comparison for all non-DOUBLE columns.
                        kinds = ['DOUBLE' if t == 'DOUBLE' else 'VARCHAR' for t in types]
                        ordered = reference_result['ordered']
                        check = compare(normalize(actual, kinds, True), normalize(expected, kinds, True),
                                        ordered, reference_result['order_keys'], types)
                        row.update(check)
                        row['comparison_profile'] = 'typed_double_ulp' if 'DOUBLE' in types else 'exact_text'
                        row['raw_text_equal'] = actual == expected
                        equal = 'ordered_equal' if ordered else 'bag_equal'
                        mismatch = 'order_or_value_mismatch' if ordered else 'mismatch'
                        row['strict_comparison'] = equal if check['strict_comparison_ok'] else mismatch
                        row['comparison'] = equal if check['comparison_ok'] else mismatch
                        (output / f'q{number:02}-actual.json').write_text(json.dumps(actual, ensure_ascii=False) + '\n')
                    except (subprocess.TimeoutExpired, RuntimeError, ValueError, struct.error) as error:
                        row['comparison'] = 'oracle_failed'; row['oracle_error'] = str(error)
            row['seconds'] = time.monotonic() - begin
            report['queries'].append(row); save()
            print(f"Q{number:02} compile={row['compile']} execute={row['execution']} "
                  f"{errors[0].get('M', '') if errors else row['comparison']}", flush=True)
        report['worker_stats'] = {ep: json.loads(run([binary, 'worker-stats', ep])) for ep in workers}
        report['first_error_counts'] = dict(Counter(row['errors'][0]['M'] for row in report['queries'] if row['errors']))
        report['status'] = 'completed'
    finally:
        if client:
            try:
                client.close()
            except OSError:
                pass
        try:
            if started:
                run([sys.executable, ROOT / 'modules/frontend/postgres/runtime/pg_frontend.py', 'stop', frontend])
        finally:
            try:
                stop(children)
            finally:
                hdfs.close()
                for log in logs:
                    log.close()
                if sockets is not None:
                    sockets.rmdir()
                save()
    print('report=' + str(output / 'report.json'))


if __name__ == '__main__':
    if len(sys.argv) == 5 and sys.argv[1] in ('--oracle', '--duckdb-oracle'):
        oracle(*map(Path, sys.argv[2:]), duckdb_frontend=sys.argv[1] == '--duckdb-oracle')
    else:
        main()
