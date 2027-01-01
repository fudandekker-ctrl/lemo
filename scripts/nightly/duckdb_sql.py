"""Drive the installed DuckDB Frontend through the one-statement product CLI."""
from contextlib import contextmanager
import json
import os
import re
import selectors
import subprocess


def decode_rows(output, width):
    """Read the CLI's escaped TSV without discarding empty rows or trailing fields."""
    escapes = {'\\': '\\', 't': '\t', 'r': '\r', 'n': '\n', '0': '\0'}

    def cell(value):
        if value == r'\N':
            return None
        return re.sub(r'\\(.)', lambda m: escapes[m[1]], value)

    lines = output.decode('utf-8').split('\n')
    if lines.pop():
        raise ValueError('truncated DuckDB CLI output')
    rows = [[cell(v) for v in line.split('\t')] for line in lines]
    if any(len(row) != width for row in rows):
        raise ValueError('DuckDB CLI row width differs from binding')
    return rows


def binding(stderr):
    records = []
    for line in stderr.splitlines():
        try:
            record = json.loads(line)
        except ValueError:
            continue
        if isinstance(record, dict) and record.get('event') == 'duckdb_query_bound':
            records.append(record)
    if not records:
        return None
    if len(records) != 1 or not records[0].get('query_id') or not records[0].get('types'):
        raise ValueError('invalid DuckDB CLI binding')
    return dict(query_id=records[0]['query_id'], types=records[0]['types'].split('|'))


def execute(binary, endpoint, sql, timeout):
    env = dict(os.environ, LEMO_FRONTEND_DUCKDB_ENDPOINTS=endpoint)
    with subprocess.Popen([binary, 'frontend', '-e', sql], env=env,
                          stdout=subprocess.PIPE, stderr=subprocess.PIPE) as client:
        try:
            output, stderr = client.communicate(timeout=timeout)
        except subprocess.TimeoutExpired:
            # SIGTERM asks the CLI to cancel, close and release by query ID.
            client.terminate()
            try:
                _, stderr = client.communicate(timeout=60)
            except subprocess.TimeoutExpired:
                client.kill()
                client.communicate()
                raise RuntimeError('DuckDB client did not finish cancellation')
            return [], [{'C': '57014', 'M': stderr.decode(errors='replace')}], binding(stderr)
        evidence = binding(stderr)
        if client.returncode < 0:
            raise RuntimeError(f'DuckDB CLI terminated by signal {-client.returncode}')
        if client.returncode:
            return [], [{'M': stderr.decode(errors='replace')}], evidence
        if not evidence:
            raise ValueError('missing DuckDB CLI binding')
        return decode_rows(output, len(evidence['types'])), [], evidence


@contextmanager
def frontend(binary, work, config):
    args = [binary, 'frontend', 'serve', '127.0.0.1:0', work / 'worker/duckdb-frontend',
            '--frontend-duckdb-master-endpoint', config['master_endpoint'],
            '--frontend-duckdb-role', 'bench', '--frontend-duckdb-managed-schema', 'business',
            '--query_partitions', '16']
    with (work / 'logs/duckdb-frontend.log').open('wb') as log, \
            subprocess.Popen(args, stdout=subprocess.PIPE, stderr=log) as service:
        try:
            with selectors.DefaultSelector() as selector:
                selector.register(service.stdout, selectors.EVENT_READ)
                if not selector.select(timeout=90):
                    raise TimeoutError('DuckDB Frontend did not publish its address')
                line = service.stdout.readline().decode().strip()
            if not re.fullmatch(r'duckdb-frontend=127\.0\.0\.1:\d+', line):
                raise RuntimeError('invalid DuckDB Frontend startup: ' + line)
            endpoint = line.split('=', 1)[1]

            def query(sql):
                if service.poll() is not None:
                    raise RuntimeError('DuckDB Frontend exited')
                return execute(binary, endpoint, sql, config['query_timeout_seconds'])

            count = next(t['rows'] for t in config['manifest']['tables'] if t['name'] == 'date_dim')
            rows, errors, _ = query('SELECT count(*) FROM date_dim')
            if errors or rows != [[str(count)]]:
                raise RuntimeError(f'DuckDB Frontend date_dim control failed: {rows}, {errors}')
            yield query
        finally:
            service.terminate()
            try:
                service.wait(timeout=30)
            except subprocess.TimeoutExpired:
                service.kill()
                raise RuntimeError('DuckDB Frontend did not stop')
