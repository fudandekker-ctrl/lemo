"""Shared Spark SQL cluster and data setup for E2E cases."""
import os
from pathlib import Path
import subprocess
import time

def wait_for(check):
    deadline = time.monotonic() + 30
    while time.monotonic() < deadline:
        result = check()
        if result:
            return result
        time.sleep(0.05)
    raise AssertionError('Spark SQL slice cluster did not become ready')


def start(binary, root, children, name, *arguments):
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


def load_facts(db):
    db.execute("CREATE TABLE slice_source(user_id BIGINT, amount BIGINT)")
    db.execute("INSERT INTO slice_source VALUES (1, 4), (1, 6), (2, 10), (2, NULL), "
               "(3, NULL), (3, NULL), (4, 12), (4, -1), (NULL, 7), (0, 50)")


def prepare_facts(db, root):
    load_facts(db)
    facts = [root / f'part-{i}.parquet' for i in range(2)]
    for i, path in enumerate(facts):
        db.execute("COPY (SELECT * FROM slice_source WHERE rowid % 2 = ?) TO ? (FORMAT PARQUET)",
                   [i, str(path)])
    return facts


def start_metastore(metadata, root, children):
    warehouse = root / 'warehouse'
    warehouse.mkdir()
    subprocess.run([metadata, 'init', warehouse], check=True, timeout=30)
    return start(metadata, root, children, 'metadata', '127.0.0.1:0', warehouse)


def start_cluster(binary, root, children, extra_sources=(), *, catalog, existing_source=False):
    schema = root / 'source-schema.txt'
    schema.write_text('2 11 "user_id" 0 0 0 1 29 "amount" 0 0 0 1\n')
    part0 = 'showdb.slice_source=local.default.slice_source_part0' in extra_sources
    for table in (('slice_source', 'slice_source_part0') if part0 else ('slice_source',)):
        if existing_source and table == 'slice_source':
            continue
        subprocess.run([str(binary), 'metadata-create', catalog, 'local.default.' + table,
                        'create-' + table, str(schema)], check=True, capture_output=True,
                       text=True, timeout=30)
    master = start(binary, root, children, 'coordinator', 'master', '127.0.0.1:0', root/'master',
                   '--master-frontend-role', 'fixture', '--master-metadata-endpoint', catalog,
                   '--master-internal-table', 'slice_source=local.default.slice_source',
                   *(('--master-internal-table', '__seed_part0=local.default.slice_source_part0') if part0 else ()),
                   *extra_sources)
    for i in range(2):
        start(binary, root, children, 'worker', 'worker', master, '127.0.0.1:0', root/f'worker-{i}', '--worker-heartbeat-interval-ms', '250')

    def members_ready():
        result = subprocess.run([str(binary), 'cluster-members', master], capture_output=True,
                                text=True, check=True, timeout=10)
        return sum(' alive ' in line for line in result.stdout.splitlines()[1:]) == 2

    wait_for(members_ready)
    settings = dict(os.environ, LEMO_SPARK_SQL_MASTER=master,
                    LEMO_SPARK_SQL_ROLE='fixture', LEMO_SPARK_SQL_READ_SOURCES='slice_source')
    seed_settings = dict(settings, LEMO_SPARK_SQL_WRITE_TARGETS='slice_source' + ('\n__seed_part0' if part0 else ''))
    rows = [(1, 4), (1, 6), (2, 10), (2, None), (3, None), (3, None),
            (4, 12), (4, -1), (None, 7), (0, 50)]
    def select_rows(selected):
        return ' UNION ALL '.join('SELECT ' + ', '.join(
            'CAST(' + ('NULL' if value is None else str(value)) + ' AS BIGINT)'
            for value in row) for row in selected)
    seeds = [('slice_source', rows)] + ([('__seed_part0', rows[::2])] if part0 else [])
    for table, selected in seeds:
        result = subprocess.run([str(binary), 'frontend', 'spark-sql', '-e',
                                 'INSERT INTO ' + table + ' ' + select_rows(selected)],
                                env=seed_settings, capture_output=True, text=True, timeout=30)
        assert result.returncode == 0, (result.stdout, result.stderr)
    return settings


def close_cluster(root, children):
    for process in reversed(children):
        if process.poll() is None:
            process.kill()
            process.wait(timeout=10)
    print('evidence=' + str(root), flush=True)


if __name__ == '__main__':
    import sys
    import duckdb

    with duckdb.connect() as connection:
        prepare_facts(connection, Path(sys.argv[1]))
