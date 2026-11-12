"""SQL, Worker and TM acceptance for a managed BIGINT identity partition."""
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from decimal import Decimal
import json
import sqlite3
import time
from urllib.parse import urlsplit
from urllib.error import HTTPError

import pyarrow.parquet as pq

from pyiceberg.table import StaticTable


def exercise(binary, endpoint, store, root, fixture, run, query, client, new_client,
             faults, restart_metadata):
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
    assert 'committed metadata=' in run([binary, 'metadata-resume', endpoint, journal])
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
    evidence = {'full_scan': full, 'filtered_scan': filtered, 'rows': 18, 'loser_files': len(loser_paths),
                'partial_attempt_retry': True}
    (root / 'identity-partition.json').write_text(json.dumps(evidence, indent=2) + '\n')
    return evidence
