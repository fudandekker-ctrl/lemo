"""Container-local SQL clients for the fixed nightly workload."""
import json
import os
from pathlib import Path
import secrets
import subprocess
import sys
import time
import traceback

sys.path.insert(0, '/work/source/scripts')
from test_pg_custom_scan import Client

P = Path('/work')
CONFIG = json.loads((P / 'run.json').read_text())
OUT = P / 'results'
FRONT = P / 'worker/frontend'
BINARY = P / 'release/bin/lemo'
MASTER = CONFIG['master_endpoint']


def command(args):
    result = subprocess.run(list(map(str, args)), capture_output=True, text=True, timeout=90)
    if result.returncode:
        raise RuntimeError(result.stdout + result.stderr)
    return result.stdout


def idle():
    # Auto-rewrite can still hold slots after the final import commits.
    timeout = CONFIG.get('query_timeout_seconds', 300)
    deadline = time.monotonic() + (timeout if timeout > 300 else 60)
    rows = []
    while time.monotonic() < deadline:
        import shlex
        rows = [shlex.split(x) for x in command([BINARY, 'cluster-members', MASTER]).splitlines()[1:]]
        if len(rows) == CONFIG.get('worker_count', 2) and all(x[4] == 'alive' and x[-2:] == ['0', '0'] for x in rows):
            return
        time.sleep(.5)
    raise RuntimeError('Workers did not become idle: ' + str([(r[4], r[-2:]) for r in rows]))


def write(path, data):
    tmp = path.with_suffix(path.suffix + '.tmp')
    tmp.write_text(json.dumps(data, ensure_ascii=False))
    tmp.replace(path)


def collect_explain(client, sql):
    # An auxiliary EXPLAIN has its own SQL status. Preserve it without losing
    # the already recorded timed result or preventing the independent oracle.
    # Transport/driver exceptions still fail the harness normally.
    rows, errors, _, _ = client.query('EXPLAIN ' + sql)
    return {'status': 'failed', 'errors': errors} if errors else rows


def run_queries(client, query, base, queries, *, duckdb=None):
    for round_id in CONFIG.get('rounds', range(4)):
        while base == P and not (base / ('turn-lemo-%d' % round_id)).exists():
            time.sleep(.25)
        for q in queries:
            idle()
            sql = (P / 'dataset/queries' / ('q%02d.sql' % q)).read_text()
            before = time.time()
            profile_begin = time.monotonic_ns() if CONFIG.get('cpu_profile') else None
            start = time.perf_counter()
            description = binding = None
            if duckdb:
                rows, errors, binding = duckdb(sql)
            else:
                rows, errors, description, _ = client.query(sql)
            elapsed = time.perf_counter() - start
            profile_end = time.monotonic_ns() if CONFIG.get('cpu_profile') else None
            status = 'succeeded' if not errors else 'timeout' if any(e.get('C') == '57014' for e in errors) else 'failed'
            prefix = base / 'results' / ('q%d-r%d' % (q, round_id))
            write(Path(str(prefix) + '-timing.json'), {'query': q, 'round': round_id, 'status': status,
                  'seconds': elapsed, 'begin_epoch': before, 'rows': len(rows), 'errors': errors,
                  'profile_begin_ns': profile_begin, 'profile_end_ns': profile_end,
                  'frontend': 'duckdb' if duckdb else 'pg',
                  'query_id': query('SHOW lemo.session_last_query_id')[0][0] if CONFIG.get('trace') else None,
                  **(binding or {})})
            write(Path(str(prefix) + '-actual.json'), rows)
            if description:
                Path(str(prefix) + '-description.hex').write_text(description.hex())
            if CONFIG.get('trace') and not errors:
                write(Path(str(prefix) + '-explain.json'), collect_explain(client, sql))
            print(q, round_id, status, elapsed, flush=True)
        idle()
        if base == P:
            (base / ('lemo-round%d.done' % round_id)).write_text('complete')


def connect():
    client = Client(FRONT / 'tmp/socket/.s.PGSQL.56058')
    timeout = int(CONFIG.get('query_timeout_seconds', 300))
    client.socket.settimeout(timeout + 60)

    def query(sql):
        rows, errors, _, _ = client.query(sql)
        if errors:
            raise RuntimeError(str(errors))
        return rows

    query(f"SET statement_timeout='{timeout}s'; SET timezone='UTC'; SET lemo.query_partitions=16")
    return client, query


def trace_offsets():
    return {path: path.stat().st_size for path in (FRONT / 'logs').glob('pg-*.log')}


def collect_startup(output, offsets):
    records = []
    for path in sorted((FRONT / 'logs').glob('pg-*.log')):
        with path.open('rb') as stream:
            stream.seek(offsets.get(path, 0))
            for line in stream:
                try:
                    record = json.loads(line.decode(errors='replace'))
                except ValueError:
                    continue
                if isinstance(record, dict) and record.get('event') in ('startup_timing', 'startup_cost'):
                    records.append(record)
    write(output / 'frontend-startup.json', records)


def main():
    if len(sys.argv) == 2:
        # Each submission gets a new connection to the installed PG frontend.
        base = P / 'submissions' / sys.argv[1]
        offsets = trace_offsets()
        try:
            client, query = connect()
            query('SET search_path TO business,pg_catalog,public; SET trace = on')
            run_queries(client, query, base, json.loads((base / 'run.json').read_text())['queries'])
            collect_startup(base / 'results', offsets)
        finally:
            (base / 'results/lemo-client-exited').touch()
        return
    front = FRONT
    sock = front/'tmp/socket'
    password = front.parent / 'password'
    password.write_text(secrets.token_urlsafe(24) + '\n')
    password.chmod(0o600)
    script = P / 'release/modules/frontend/postgres/runtime/pg_frontend.py'
    command(['python3', script, 'init', front, '--frontend-pg-master-endpoint', MASTER, '--frontend-pg-dependency-directory', P / 'release/pg',
             '--frontend-pg-module-path', P / 'release/lib/lemo_pg.so', '--frontend-pg-socket-directory', sock,
             '--frontend-pg-port', '56058', '--frontend-pg-listen-address', '', '--frontend-pg-password-file', password, '--frontend-pg-local-auth-method', 'trust'])
    started = False
    try:
        from nightly.trace_services import start_frontend
        start_frontend(['python3', script], front, command, [BINARY, 'cluster-members', MASTER], idle)
        started = True
        idle()
        from nightly.iceberg_sql import initialize
        catalog = CONFIG['metadata_endpoint']
        command([BINARY, 'metadata-catalog', catalog, 'attach', 'external',
                 CONFIG['external_connector'], CONFIG['external_warehouse'], 'nightly-catalog'])
        command([BINARY, 'metadata-namespace', catalog, 'create', 'local', 'nightly', 'nightly-namespace'])
        client, query = connect()
        initialize(client, CONFIG['manifest']['tables'])
        if CONFIG.get('frontend') == 'duckdb':
            from nightly.duckdb_sql import frontend
            client.close()
            command(['python3', script, 'stop', front])
            started = False
            idle()
            with frontend(BINARY, P, CONFIG) as submit:
                idle()
                (P / 'lemo.ready').write_text('duckdb')
                run_queries(None, None, P, CONFIG['queries'], duckdb=submit)
            return
        if CONFIG.get('trace'):
            query('SET trace = on')
        idle()
        (P / 'lemo.ready').write_text('ready')
        if CONFIG.get('reusable_trace'):
            started = False  # PG belongs to the control container until explicit cleanup.
        else:
            run_queries(client, query, P, CONFIG.get('queries', range(1, 100)))
    finally:
        if started:
            command(['python3', script, 'stop', front])
        if CONFIG.get('trace'):
            collect_startup(OUT, {})
        password.unlink(missing_ok=True)


if __name__ == '__main__':
    try:
        main()
    except BaseException:
        if len(sys.argv) == 1:
            (P / 'harness-error').write_text(traceback.format_exc())
        raise
