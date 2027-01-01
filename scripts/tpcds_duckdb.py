"""Observe unmodified TPC-DS SQL through the product DuckDB Frontend client."""
from collections import Counter
import json
from pathlib import Path
import subprocess
import sys
import threading
import time
import uuid

from nightly_compare import compare, normalize

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / 'modules/application/console'))
from duckdb_client import Replicas
from resident import Catalog, messages, result_batches, rpc


def execute(client, sql, row, timeout):
    deadline = time.monotonic() + timeout

    def check():
        if time.monotonic() >= deadline:
            raise TimeoutError('DuckDB Frontend query deadline exceeded')

    row['stage'] = 'submit'
    read = client.execute(sql, threading.Event(), query_partitions=16, explain=False)
    if not read.query_id:
        raise RuntimeError('No query ID, submission not replayed')
    row.update(query_id=read.query_id, stage='execution')
    completed = False
    try:
        client.wait(read.query_id, check)
        row['stage'] = 'fetch'
        m = messages()
        cursor = dict(request_id=read.query_id, cursor_id='tpcds-' + uuid.uuid4().hex)
        limits = m.ResultLimits(rows=1024, bytes=1024 * 1024)
        descriptor = client.resume('OpenResult', m.OpenResultRequest(**cursor, limits=limits))
        try:
            if not descriptor.token or descriptor.limits != limits or len(descriptor.schema) != len(read.schema):
                raise ValueError('invalid result descriptor')
            row['schema'] = Catalog.schema(descriptor.schema)
            for actual, bound in zip(descriptor.schema, read.schema):
                if bound.nullable and not actual.nullable:
                    raise ValueError('result nullability narrowed')
                actual.nullable = bound.nullable
                if actual != bound:
                    raise ValueError('result field differs from binding')
            rows = []
            for batch in result_batches(client.resume, cursor, descriptor):
                check()
                rows.extend([[v.decode() if v is not None else None for v in values] for values in batch])
        finally:
            if client.resume('CloseResult', m.CloseResultRequest(**cursor)).state != 'closed':
                raise ValueError('cursor close not confirmed')
        completed = True
        row['stage'] = 'release'
        return rows
    finally:
        client.release(read.query_id, cancel=not completed)


def rejection_stage(error):
    # Execute includes frontend binding and Master submission. Never infer
    # the failing component from the mere absence of a query ID.
    if 'DuckDB frontend:' in error:
        return 'frontend'
    if 'Parser Error:' in error:
        return 'parser'
    if 'Binder Error:' in error:
        return 'binder'
    return 'submit'


def compare_result(row, actual, expected):
    types = expected['types']
    row.update(oracle_rows=len(expected['rows']), oracle_query_seconds=expected['query_seconds'])
    if len(row['schema']) != len(types):
        row.update(stage='mismatch', comparison='width_mismatch')
    elif any(kind == 'DOUBLE' and field['type'] != 'double' for kind, field in zip(types, row['schema'])):
        row.update(stage='mismatch', comparison='double_type_mismatch')
    else:
        check = compare(normalize(actual, types, True), normalize(expected['rows'], types, True),
                        expected['ordered'], expected['order_keys'], types)
        row.update(check)
        row['stage'] = row['comparison'] = 'matched' if check['comparison_ok'] else 'mismatch'
    if row['stage'] == 'mismatch':
        row['sample'] = {'expected': expected['rows'][:3], 'actual': actual[:3]}


def observe(peer, manifest, dataset, output, report, save, selected, timeout):
    ready = rpc(peer, 'DuckDBFrontend', 'Ready')
    with Replicas([peer], ready.pool) as client:
        table = next(t for t in manifest['tables'] if t['name'] == 'date_dim')
        probe = report['control'] = {}
        rows = execute(client, 'SELECT count(*) FROM date_dim', probe, timeout)
        if rows != [[str(table['rows'])]]:
            raise RuntimeError(f'date_dim control failed: {rows}')
        probe.update(stage='matched', rows=table['rows'])
        save()
        for number in selected:
            name = f'q{number:02}.sql'
            path = dataset / 'queries' / name
            row = dict(query=number, sql_sha256=manifest['query_sha256'][name], comparison='not_run')
            expected_file = output / f'q{number:02}-oracle.json'
            try:
                reference = subprocess.run([sys.executable, Path(__file__).with_name('tpcds_baseline.py'),
                                            '--duckdb-oracle', dataset / 'oracle.duckdb', path, expected_file],
                                           capture_output=True, text=True, timeout=timeout)
                row['oracle'] = 'failed' if reference.returncode else 'succeeded'
                if reference.returncode:
                    row['oracle_error'] = reference.stderr
            except subprocess.TimeoutExpired:
                row['oracle'] = 'timeout'
            begin = time.monotonic()
            try:
                actual = execute(client, path.read_text(), row, timeout)
            except (ValueError, RuntimeError, TimeoutError) as error:
                row['error'] = str(error)
                if row['stage'] == 'submit':
                    row['stage'] = rejection_stage(str(error)) if isinstance(error, ValueError) else 'unknown_submission'
            else:
                row.update(stage='oracle_unavailable', result_rows=len(actual))
                if row['oracle'] == 'succeeded':
                    compare_result(row, actual, json.loads(expected_file.read_text()))
            row['seconds'] = time.monotonic() - begin
            report['queries'].append(row)
            report['stage_counts'] = dict(Counter(item['stage'] for item in report['queries']))
            save()
            print(f"Q{number:02} {row['stage']} {row.get('error', '')}", flush=True)
    report['first_error_counts'] = dict(Counter(q['error'] for q in report['queries'] if 'error' in q))
