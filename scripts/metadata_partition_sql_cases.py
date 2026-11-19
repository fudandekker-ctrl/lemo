"""SQL, Worker and TM acceptance for managed identity partitions."""
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from datetime import date, timedelta
from decimal import Decimal
import json
import shlex
import urllib.request
import sqlite3
import time
from urllib.parse import urlsplit
from urllib.error import HTTPError

import pyarrow.parquet as pq

from pyiceberg.table import StaticTable


def check_identity_files(location, table, column, field_type, partition_value):
    native = StaticTable.from_metadata(location(table, 'dates'))
    spec, = native.spec().fields
    assert spec.source_id == native.schema().find_field(column).field_id
    assert str(spec.transform) == 'identity'
    assert str(native.spec().partition_type(native.schema()).fields[0].field_type) == field_type
    observed = Counter()
    for task in native.scan().plan_files():
        file = task.file
        with native.io.new_input(file.file_path).open() as stream:
            rows = pq.ParquetFile(stream).read(columns=[column])[column].to_pylist()
        assert len(rows) == file.record_count
        key = file.partition[0]
        assert set(rows) == {None if key is None else partition_value(key)}
        observed[key] += len(rows)
    return observed


def exercise_date(query, location):
    query('CREATE SCHEMA dates')
    query("CREATE TABLE dates.events (biz_date DATE, v BIGINT) WITH (cspark_partition_by = 'biz_date')")
    query("INSERT INTO dates.events SELECT DATE '1969-12-31', user_id FROM business.input WHERE user_id = 1")
    query("INSERT INTO dates.events SELECT CASE WHEN user_id = 1 THEN DATE '1969-12-31' "
          "WHEN user_id = 2 THEN DATE '1970-01-02' END, user_id FROM business.input")
    observed = check_identity_files(location, 'events', 'biz_date', 'date',
                                    lambda days: date(1970, 1, 1) + timedelta(days=days))
    assert observed == Counter({-1: 2, 1: 1, None: 1}), observed
    assert Counter(map(tuple, query('SELECT biz_date, v FROM dates.events'))) == Counter({
        ('1969-12-31', '1'): 2, ('1970-01-02', '2'): 1, (None, None): 1,
    })


def exercise_integer(query, location):
    query("CREATE TABLE dates.integers (part_key INTEGER, v BIGINT) WITH (cspark_partition_by = 'part_key')")
    query("INSERT INTO dates.integers SELECT '-2147483648'::integer, user_id FROM business.input WHERE user_id = 1")
    query("INSERT INTO dates.integers SELECT CASE WHEN user_id = 1 THEN '-2147483648'::integer "
          "WHEN user_id = 2 THEN 2147483647 END, user_id FROM business.input")
    observed = check_identity_files(location, 'integers', 'part_key', 'int', int)
    assert observed == Counter({-2147483648: 2, 2147483647: 1, None: 1}), observed
    assert Counter(map(tuple, query('SELECT part_key, v FROM dates.integers'))) == Counter({
        ('-2147483648', '1'): 2, ('2147483647', '2'): 1, (None, None): 1,
    })

TEXT_PREFIX = '共同前缀' * 100
TEXT_KEYS = (TEXT_PREFIX + 'a', TEXT_PREFIX + 'b')


def exercise_text(query, location):
    first, second = TEXT_KEYS
    query("CREATE TABLE dates.strings (part_key TEXT, v BIGINT) WITH (cspark_partition_by = 'part_key')")
    query(f"INSERT INTO dates.strings SELECT '{first}'::text, user_id FROM business.input WHERE user_id = 1")
    query(f"INSERT INTO dates.strings SELECT CASE WHEN user_id = 1 THEN '{first}'::text "
          f"WHEN user_id = 2 THEN '{second}'::text END, user_id FROM business.input")
    query("INSERT INTO dates.strings SELECT ''::text, user_id FROM business.input WHERE user_id = 1")
    observed = check_identity_files(location, 'strings', 'part_key', 'string', str)
    assert observed == Counter({first: 2, second: 1, '': 1, None: 1}), observed
    assert Counter(map(tuple, query('SELECT part_key, v FROM dates.strings'))) == Counter({
        (first, '1'): 2, (second, '2'): 1, ('', '1'): 1, (None, None): 1,
    })


DECIMAL_KEYS = ('-90000000000000000000000000000000.000001', '90000000000000000000000000000000.000001')


def exercise_boolean_decimal(query, location):
    query("CREATE TABLE dates.booleans (part_key BOOLEAN, v BIGINT) WITH (cspark_partition_by = 'part_key')")
    query("INSERT INTO dates.booleans SELECT false, user_id FROM business.input WHERE user_id = 1")
    query("INSERT INTO dates.booleans SELECT CASE WHEN user_id = 1 THEN false WHEN user_id = 2 THEN true END, "
          "user_id FROM business.input")
    assert check_identity_files(location, 'booleans', 'part_key', 'boolean', bool) == Counter({
        False: 2, True: 1, None: 1,
    })
    assert Counter(map(tuple, query('SELECT part_key, v FROM dates.booleans'))) == Counter({
        ('f', '1'): 2, ('t', '2'): 1, (None, None): 1,
    })

    cases = [(9, 4, '-99999.9999', '99999.9999'),
             (18, 4, '-99999999999999.9999', '99999999999999.9999'),
             (38, 6, *DECIMAL_KEYS)]
    for width, scale, first, second in cases:
        table = f'decimals{width}'
        sql_type = f'numeric({width},{scale})'
        query(f"CREATE TABLE dates.{table} (part_key {sql_type}, v BIGINT) WITH (cspark_partition_by = 'part_key')")
        query(f"INSERT INTO dates.{table} SELECT '{first}'::{sql_type}, user_id FROM business.input WHERE user_id = 1")
        query(f"INSERT INTO dates.{table} SELECT (CASE WHEN user_id = 1 THEN '{first}'::{sql_type} "
              f"WHEN user_id = 2 THEN '{second}'::{sql_type} END)::{sql_type}, user_id FROM business.input")
        assert check_identity_files(location, table, 'part_key', f'decimal({width}, {scale})', Decimal) == Counter({
            Decimal(first): 2, Decimal(second): 1, None: 1,
        })
        assert Counter(map(tuple, query(f'SELECT part_key, v FROM dates.{table}'))) == Counter({
            (first, '1'): 2, (second, '2'): 1, (None, None): 1,
        })


def exercise(binary, endpoint, store, root, fixture, run, query, client, new_client,
             faults, restart_metadata, workers, replace_worker):
    def sql(statement, args=()):
        with sqlite3.connect(store / 'catalog.db') as db:
            return db.execute(statement, args).fetchall()

    def table(name):
        uri, = sql("SELECT metadata FROM ice_tables WHERE ns='sql_created' AND name=?", (name,))[0]
        return StaticTable.from_metadata(uri)

    def create(name):
        query(f"CREATE TABLE created.{name} (user_id bigint, amount numeric(38,6)) "
              "WITH (cspark_partition_by = 'user_id')")
        native = table(name)
        spec = native.spec()
        assert native.metadata.format_version == 2 and len(spec.fields) == 1
        field, = spec.fields
        assert field.source_id == native.schema().find_field('user_id').field_id
        assert str(field.transform) == 'identity'
        return native.metadata.location

    def insert(name, key='user_id', predicate=''):
        return f'INSERT INTO created.{name} SELECT {key},amount FROM business.input {predicate}'

    def count(name):
        return int(query(f'SELECT COUNT(*) FROM created.{name}')[0][0])

    def check_files(name, expected_rows):
        native = table(name)
        entries = list(native.scan().plan_files())
        assert sum(task.file.record_count for task in entries) == expected_rows
        for task in entries:
            file = task.file
            rows = pq.read_table(fixture.path(file.file_path))['user_id'].to_pylist()
            assert len(rows) == file.record_count
            assert not rows or set(rows) == {file.partition[0]}
        return native

    def opens(location, name, predicate=''):
        start = len(fixture.access)
        actual = int(query(f'SELECT COUNT(*) FROM created.{name} {predicate}')[0][0])
        path = urlsplit(location).path + '/'
        events = [event for event in fixture.access[start:] if event['path'].startswith(path)
                  and event['operation'] == ['OPEN'] and event['redirect']]
        parquet = [event for event in events if event['user'] == ['worker-reader']
                   and event['path'].endswith('.parquet')]
        return actual, {
            'manifests': sum(event['user'] == ['metadata-user'] and event['path'].endswith('.avro')
                             and '/snap-' not in event['path'] for event in events),
            'parquet': len(parquet),
            'parquet_files': len({event['path'] for event in parquet}),
        }

    location = create('pruned')
    for key in (1, 2):
        query(insert('pruned', predicate=f'WHERE user_id={key}'))
    full_count, full = opens(location, 'pruned')
    filtered_count, filtered = opens(location, 'pruned', 'WHERE user_id=2')
    assert (full_count, filtered_count) == (2, 1)
    assert 0 < filtered['manifests'] < full['manifests'], (full, filtered)
    assert 0 < filtered['parquet'] < full['parquet'], (full, filtered)
    assert (full['parquet_files'], filtered['parquet_files']) == (2, 1), (full, filtered)

    expired = table('pruned')
    previous, = sql("SELECT metadata FROM ice_tables WHERE ns='sql_created' AND name='pruned'")[0]
    cutoff = int(time.time() * 1000) + 10000
    run([binary, 'metadata-rpc', endpoint,
         f'expire "local" "sql_created" "pruned" "expire-pruned" "{previous}" {cutoff} 1 2'])
    deadline = time.monotonic() + 10
    while sql("SELECT state FROM ice_maintenance WHERE operation='expire-pruned'") != [('done',)]:
        assert time.monotonic() < deadline
        time.sleep(.05)
    assert table('pruned').current_snapshot().snapshot_id == expired.current_snapshot().snapshot_id
    assert count('pruned') == 2
    query('DROP TABLE created.pruned RESTRICT')
    assert not sql("SELECT 1 FROM ice_tables WHERE ns='sql_created' AND name='pruned'")

    create('partitioned')
    append = insert('partitioned', '-user_id')
    faults['skip_loser_gate'] = True
    faults['lose_closed_attempt'] = True
    try:
        query(append)
    finally:
        faults.pop('skip_loser_gate', None)
        faults.pop('lose_closed_attempt', None)
    loser = faults.pop('closed_loser')
    assert loser.partitioned and len(loser.closed_files) >= 2
    loser_paths = {file.path for file in loser.closed_files}
    assert count('partitioned') == 3
    assert loser_paths.isdisjoint(task.file.file_path for task in check_files('partitioned', 3).scan().plan_files())

    # Restart TM while an append is sealed, then resume exactly that operation.
    faults['fail'] = 'CommitWrite'
    try:
        _, errors, _, _ = client.query(append)
        assert errors and errors[0]['C'] == '08007', errors
    finally:
        faults['fail'] = None
    pending = faults.pop('held_write')
    assert count('partitioned') == 3
    restart_metadata()
    journal = root / 'master/metadata-writes' / pending.operation
    assert 'committed metadata=' in run([binary, 'metadata-resume-job', endpoint, journal])
    assert count('partitioned') == 6
    deadline = time.monotonic() + 10
    while not all(sql("SELECT done FROM ice_aborted_gc WHERE path=?", (uri,)) == [(1,)] for uri in loser_paths):
        assert time.monotonic() < deadline, loser_paths
        time.sleep(.05)

    def concurrent_append(_):
        peer = new_client()
        try:
            _, errors, _, _ = peer.query(append)
            assert not errors, errors
        finally:
            peer.close()

    with ThreadPoolExecutor(max_workers=2) as executor:
        list(executor.map(concurrent_append, range(2)))
    assert count('partitioned') == 12

    faults['drop'] = True
    try:
        query(append)
        assert faults.pop('lost')
    finally:
        faults['drop'] = False
    for uri in loser_paths:
        try:
            fixture.path(uri)
        except HTTPError as error:
            assert error.code == 404, (uri, error)
        else:
            raise AssertionError(('closed loser still exists', uri))

    fixture.fail_after_create_suffix = '-file-1.parquet'
    fixture.fail_after_create = True
    try:
        query(append)
    finally:
        fixture.fail_after_create = False
        fixture.fail_after_create_suffix = None
    assert fixture.uncertain_path and fixture.uncertain_path.endswith('-file-1.parquet')
    native = check_files('partitioned', 18)
    assert all(urlsplit(task.file.file_path).path != fixture.uncertain_path for task in native.scan().plan_files())
    expected = Counter((None if row['user_id'] is None else -row['user_id'],row['amount'])
                       for row in pq.read_table(root / 'source.parquet').to_pylist())
    expected = Counter({row: copies * 6 for row,copies in expected.items()})
    assert Counter((row['user_id'],row['amount']) for row in native.scan().to_arrow().to_pylist()) == expected
    assert Counter((None if key is None else int(key),None if value is None else Decimal(value))
                   for key,value in query('SELECT user_id,amount FROM created.partitioned')) == expected
    # The proxy holds the second real DataNode request with an incomplete body.
    # The first file already received CREATE 201. Kill the registered Worker.
    recovery_access_begin = len(fixture.access)
    fixture.pause_partial_upload = True
    faults['upload_intents'] = {}
    with ThreadPoolExecutor(max_workers=1) as executor:
        future = executor.submit(concurrent_append, None)
        try:
            assert fixture.partial_upload_entered.wait(10), 'second upload did not enter the gate'
            second_path = fixture.partial_upload_path
            first_path = second_path.removesuffix('-file-1.parquet') + '-file-0.parquet'
            first_uri = 'hdfs://warehouse' + first_path
            second_uri = 'hdfs://warehouse' + second_path
            assert any(event['path'] == first_path and event['delivered_status'] == 201 for event in fixture.access)
            deadline = time.monotonic() + 5
            while True:
                try:
                    url = (fixture.upstream + '/webhdfs/v1' + second_path +
                           '?op=GET_BLOCK_LOCATIONS&offset=0&length=1&user.name=metadata-user')
                    with urllib.request.urlopen(url, timeout=3) as response:
                        assert json.load(response)['LocatedBlocks']['isUnderConstruction']
                    break
                except HTTPError as error:
                    assert error.code == 404 and time.monotonic() < deadline
                    time.sleep(.05)
            assert sql("SELECT count(*) FROM ice_partition_uploads WHERE root=?", (first_uri,)) == [(3,)]
            worker_endpoint = shlex.split(faults['upload_intents'][first_uri])[0]
            fixture.pause_gc_path = first_path
            worker = workers[worker_endpoint]
            worker.kill()
            worker.wait(timeout=10)
        finally:
            fixture.partial_upload_release.set()
            fixture.pause_partial_upload = False
        # Install a new incarnation at the same endpoint. The Registry fences
        # the dead one on registration without waiting for its membership lease.
        replace_worker(worker_endpoint)
        future.result()
    assert fixture.gc_read_entered.wait(10), 'recovery did not reach the first file'
    # Stop in the verification phase, then lose the first successful DELETE
    # reply. Recovery must confirm absence using the durable inode receipt.
    fixture.reject_delete_once_path = first_path
    fixture.fail_delete_path = first_path
    try:
        restart_metadata(hard=True)
    finally:
        fixture.gc_read_release.set()
    deadline = time.monotonic() + 10
    while sql("SELECT done FROM ice_partition_uploads WHERE path=? AND verified!=''", (first_uri,)) != [(1,)]:
        assert time.monotonic() < deadline, first_uri
        time.sleep(.05)
    recovered = fixture.access[recovery_access_begin:]
    assert any(event['path'] == first_path and event['method'] == 'DELETE'
               and event['upstream_status'] == 200 and event['delivered_status'] == 503 for event in recovered)
    assert any(event['path'] == first_path and event['operation'] == ['OPEN']
               and event['upstream_status'] == 200 and event['delivered_status'] == 404 for event in recovered)
    assert any(event['path'] == first_path and event['operation'] == ['GETFILESTATUS']
               and event['upstream_status'] == 404 for event in recovered)
    assert not any(operation in ('LISTSTATUS','LISTSTATUS_BATCH') for event in recovered
                   for operation in event['operation'])
    assert sql("SELECT done,verified FROM ice_partition_uploads WHERE path=?", (second_uri,)) == [(0, '')]
    assert count('partitioned') == 21
    native = check_files('partitioned', 21)
    assert {first_uri, second_uri}.isdisjoint(task.file.file_path for task in native.scan().plan_files())
    del faults['upload_intents']
    evidence = {'full_scan': full, 'filtered_scan': filtered, 'rows': 21, 'loser_files': len(loser_paths),
                'partial_attempt_retry': True, 'worker_crash_upload_recovered': True}
    (root / 'identity-partition.json').write_text(json.dumps(evidence, indent=2) + '\n')
    return evidence
