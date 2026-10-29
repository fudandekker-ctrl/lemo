#!/usr/bin/env python3
"""Independent PyIceberg/PyArrow verification of the C++ writer capability probe."""
import json
from decimal import Decimal
import pathlib
import subprocess
import sys
import tempfile
import time
import shutil
import sqlite3
import hashlib
import fcntl
from catalog_fault_proxy import CommitFaultProxy
import pyarrow.parquet as pq
from pyiceberg.table import StaticTable
import duckdb
from pyiceberg.avro.file import AvroFile
from pyiceberg.io.pyarrow import PyArrowFileIO

with tempfile.TemporaryDirectory(prefix='cspark-encoding-') as temp:
    root = pathlib.Path(temp) / "output quoted' path"
    subprocess.run([sys.argv[1], sys.argv[2], str(root)], check=True)
    typed = pq.read_table(root / 'typed.parquet')
    assert typed.to_pydict() == {'key"id': [-9223372036854775808, 7],
        'money': [Decimal('12345678901234567890.123456789'), Decimal('-0.000000001')],
        'flag': [True, None], 'label': ["a'b", None]}
    assert pq.read_table(root / 'typed-empty.parquet').num_rows == 0
    assert (root / 'imported.parquet').read_bytes() == (root / 'typed.parquet').read_bytes()
    assert pq.read_table(root / 'imported.parquet').equals(typed)
    assert pq.read_table(root / 'imported-empty.parquet').num_rows == 0
    with AvroFile(PyArrowFileIO().new_input(str(root / 'imported-manifest.avro'))) as imported_manifest:
        imported_entries = list(imported_manifest)
        assert [entry[4][1] for entry in imported_entries] == [str(root / 'imported.parquet'), str(root / 'imported-empty.parquet')]
        assert [entry[4][4] for entry in imported_entries] == [2, 0]

    for field, field_id in zip(typed.schema, (10, 20, 30, 40)):
        assert field.metadata[b'PARQUET:field_id'] == str(field_id).encode()
    with AvroFile(PyArrowFileIO().new_input(str(root / 'typed-manifest.avro'))) as typed_manifest:
        assert typed_manifest.header.meta['schema-id'] == '7'
        assert typed_manifest.header.meta['partition-spec-id'] == '3'
        schema_fields = json.loads(typed_manifest.header.meta['schema'])['fields']
        assert [field['type'] for field in schema_fields] == ['long', 'decimal(38,9)', 'boolean', 'string']
        assert [field['required'] for field in schema_fields] == [True, True, False, False]
        entries = list(typed_manifest)
        assert len(entries) == 2
        assert [entry[4][4] for entry in entries] == [2, 0]
        for entry in entries:
            assert entry[4][5] == pathlib.Path(entry[4][1]).stat().st_size
    with AvroFile(PyArrowFileIO().new_input(str(root / 'typed-replacement.avro'))) as replacement:
        entries = list(replacement)
        assert len(entries) == 2
        assert entries[0][0] == 1 and entries[0][2] is None and entries[0][3] is None
        assert entries[1][0] == 2 and entries[1][1] == 100
        assert entries[1][2] == 0 and entries[1][3] == 1
        assert entries[1][4][1] == str(root / 'typed.parquet')
    table = pq.read_table(root / 'data.parquet')
    assert table.to_pydict() == {'user_id': [1, None], 'amount': [10, None]}
    for field, field_id in zip(table.schema, (1, 2)):
        assert field.metadata[b'PARQUET:field_id'] == str(field_id).encode()
    with AvroFile(PyArrowFileIO().new_input(str(root / 'manifest.avro'))) as manifest:
        assert manifest.header.meta['format-version'] == '2'
        assert manifest.header.meta['partition-spec'] == '[]'
        assert manifest.header.meta['content'] == 'data'
        assert json.loads(manifest.header.meta['schema'])['fields'][0]['id'] == 1
        assert manifest.schema.find_field(0).required
        assert manifest.schema.find_field(100).name == 'file_path'
        assert manifest.schema.find_field(102).field_type.fields == ()
        records = list(manifest)
        assert len(records) == 1
        assert records[0][0] == 1 and records[0][1] == 42
        assert records[0][2] is None and records[0][3] is None
        data = records[0][4]
        assert data[0] == 0 and data[1] == str(root / 'data.parquet') and data[2] == 'PARQUET'
        assert data[4] == 2 and data[5] == (root / 'data.parquet').stat().st_size
    with AvroFile(PyArrowFileIO().new_input(str(root / 'empty-list.avro'))) as empty:
        assert list(empty) == []
        assert empty.header.meta['snapshot-id'] == '44'
    first_doc = json.loads((root / 'table.metadata.json').read_text())
    second_doc = json.loads((root / 'table-2.metadata.json').read_text())
    for key in ('table-uuid', 'location', 'schemas', 'partition-specs', 'properties', 'sort-orders', 'x-cspark-test'):
        assert second_doc[key] == first_doc[key], key
    assert second_doc['refs']['audit'] == first_doc['refs']['audit']
    assert second_doc['refs']['main']['min-snapshots-to-keep'] == 2
    assert second_doc['metadata-log'] == [{'timestamp-ms': 1700000000000, 'metadata-file': str(root / 'table.metadata.json')}]
    assert second_doc['snapshots'][0] == first_doc['snapshots'][0]
    assert second_doc['snapshot-log'][0] == first_doc['snapshot-log'][0]
    empty_table = StaticTable.from_metadata(str(root / 'initial-empty.metadata.json'))
    assert empty_table.scan().to_arrow().num_rows == 0
    assert empty_table.current_snapshot().parent_snapshot_id is None
    assert empty_table.current_snapshot().sequence_number == 1
    first = StaticTable.from_metadata(str(root / 'table.metadata.json'))
    second = StaticTable.from_metadata(str(root / 'table-2.metadata.json'))
    assert first.scan().to_arrow().to_pydict() == {'user_id': [1, None], 'amount': [10, None]}
    expected = {'user_id': [1, None, 1, None], 'amount': [10, None, 10, None]}
    assert second.scan().to_arrow().to_pydict() == expected
    assert second.scan(snapshot_id=42).to_arrow().to_pydict() == first.scan().to_arrow().to_pydict()
    assert second.current_snapshot().parent_snapshot_id == 42
    manifests = second.current_snapshot().manifests(second.io)
    assert [(m.sequence_number, m.min_sequence_number, m.added_snapshot_id) for m in manifests] == [(1, 1, 42), (2, 2, 43)]
    for manifest in manifests:
        entries = manifest.fetch_manifest_entry(second.io)
        assert len(entries) == 1
        assert entries[0].sequence_number == manifest.sequence_number
        assert entries[0].file_sequence_number == manifest.sequence_number
    with AvroFile(PyArrowFileIO().new_input(str(root / 'list-2.avro'))) as manifest_list:
        assert manifest_list.header.meta['parent-snapshot-id'] == '42'
        assert manifest_list.header.meta['sequence-number'] == '2'
        for field_id in (500, 501, 502, 517, 515, 516, 503, 504, 505, 506, 512, 513, 514):
            assert manifest_list.schema.find_field(field_id).required
    with duckdb.connect() as connection:
        connection.execute('SET autoinstall_known_extensions=false')
        connection.execute('SET autoload_known_extensions=false')
        for extension in ('avro', 'httpfs', 'iceberg'):
            location = str(pathlib.Path(sys.argv[2]) / (extension + '.duckdb_extension')).replace("'", "''")
            connection.execute("LOAD '" + location + "'")
        for metadata, repetitions in (('table.metadata.json', 1), ('table-2.metadata.json', 2)):
            rows = connection.execute('SELECT * FROM iceberg_scan(?) ORDER BY user_id NULLS LAST', [str(root / metadata)]).fetchall()
            assert rows == [(1, 10)] * repetitions + [(None, None)] * repetitions
    print('PASS two real v2 snapshots, append retention, inherited sequences, pinned reads and independent PyIceberg/DuckDB scans')

    # Exercise additive migration from the previous size-only receipt schema.
    with sqlite3.connect(root / 'catalog.sqlite') as db:
        db.execute('DROP TABLE published_files')
        db.execute('CREATE TABLE published_files(uri TEXT PRIMARY KEY,bytes INTEGER NOT NULL CHECK(bytes>=0))')
    def expected_references(metadata_path):
        result, visited = set(), set()
        def path(uri):
            return uri[7:] if uri.startswith('file://') else uri
        def walk(location):
            location = path(location)
            result.add(location)
            if location in visited:
                return
            visited.add(location)
            raw = json.loads(pathlib.Path(location).read_text())
            table = StaticTable.from_metadata(location)
            for snapshot in table.metadata.snapshots:
                result.add(path(snapshot.manifest_list))
                for manifest in snapshot.manifests(table.io):
                    result.add(path(manifest.manifest_path))
                    for entry in manifest.fetch_manifest_entry(table.io, discard_deleted=False):
                        result.add(path(entry.data_file.file_path))
            for old in raw.get('metadata-log', []):
                walk(old['metadata-file'])
            for field in ('statistics', 'partition-statistics'):
                for stats in raw.get(field, []):
                    result.add(path(stats['statistics-path']))
        walk(str(metadata_path))
        return result
    def check_references(request_id, directory):
        with sqlite3.connect(root / 'catalog.sqlite') as db:
            assert db.execute('SELECT COUNT(*) FROM reference_sets WHERE request_id=?', (request_id,)).fetchone()[0] == 1
            actual = {row[0] for row in db.execute('SELECT uri FROM write_references WHERE request_id=?', (request_id,))}
        assert actual == expected_references(directory / 'table.metadata.json'), (request_id, actual)
        with sqlite3.connect(root / 'catalog.sqlite') as db:
            table_id, revision = db.execute('SELECT table_id,revision FROM commits WHERE request_id=?', (request_id,)).fetchone()
            assert db.execute('SELECT COUNT(*) FROM snapshot_reference_sets WHERE table_id=? AND revision=?', (table_id, revision)).fetchone()[0] == 1
            indexed = {row[0] for row in db.execute('SELECT uri FROM snapshot_references WHERE table_id=? AND revision=?', (table_id, revision))}
        assert indexed == actual
    # Real CLI writer against a separate Catalog process, retaining existing snapshots.
    source = root / 'append-source.parquet'
    shutil.copyfile(root / 'data.parquet', source)
    query = root / 'append.sql'
    query_text = "SELECT * FROM read_parquet('" + str(source).replace("'", "''") + "')"
    query.write_text(query_text)
    output = root / 'cli-write'
    def start_catalog(session):
        process = subprocess.Popen([sys.argv[3], 'catalog-serve', '127.0.0.1:0', str(root / 'catalog.sqlite'), str(session)],
            stdout=subprocess.DEVNULL, stderr=subprocess.PIPE)
        try:
            for _ in range(500):
                if process.poll() is not None:
                    raise RuntimeError('Catalog startup failed: ' + process.stderr.read().decode())
                if (session / 'endpoint').exists():
                    return process, (session / 'endpoint').read_text().split()[0]
                time.sleep(.01)
            raise RuntimeError('Catalog startup timeout')
        except BaseException:
            process.kill(); process.wait(); raise
    def append_args(endpoint, request_id='cli-append', directory=output):
        return [sys.argv[3], 'append-local', endpoint, 'orders', '2', request_id, '44', '1700000000002',
                str(query), str(directory), sys.argv[2]]
    process, endpoint = start_catalog(root / 'catalog-service')
    try:
        for revision, metadata in ((1, 'table.metadata.json'), (2, 'table-2.metadata.json')):
            backfill = [sys.argv[3], 'catalog-backfill-references', endpoint, 'orders', str(revision), sys.argv[2]]
            subprocess.run(backfill, check=True)
            subprocess.run(backfill, check=True)
            with sqlite3.connect(root / 'catalog.sqlite') as db:
                actual = {row[0] for row in db.execute('SELECT uri FROM snapshot_references WHERE revision=?', (revision,))}
                assert actual == expected_references(root / metadata)
                assert db.execute("SELECT revision FROM tables WHERE name='orders'").fetchone()[0] == 2

        subprocess.run(append_args(endpoint), check=True)
        check_references('cli-append', output)
        third = StaticTable.from_metadata(str(output / 'table.metadata.json'))
        assert third.scan().to_arrow().num_rows == 6
        assert third.current_snapshot().parent_snapshot_id == 43
        assert third.scan(snapshot_id=42).to_arrow().num_rows == 2
        assert third.scan(snapshot_id=43).to_arrow().num_rows == 4
        source.unlink()  # Replay must not execute the SELECT again.
        subprocess.run(append_args(endpoint), check=True)
        query.write_text('SELECT 100::BIGINT AS user_id, 200::BIGINT AS amount')
        changed = subprocess.run(append_args(endpoint), capture_output=True, text=True)
        assert changed.returncode != 0 and 'parameters changed' in changed.stderr
        query.write_text(query_text)
        stale = subprocess.run(append_args(endpoint, 'stale-write', root / 'stale-write'), capture_output=True, text=True)
        assert stale.returncode != 0
        assert not (root / 'stale-write' / 'data.parquet').exists()
        query.write_text('SELECT 1::INTEGER AS user_id, 2::BIGINT AS amount')
        partial_args = append_args(endpoint, 'partial-write', root / 'partial-write')
        partial_args[4] = '3'; partial_args[6] = '45'; partial_args[7] = '1700000000003'
        partial = subprocess.run(partial_args, capture_output=True, text=True)
        assert partial.returncode != 0 and 'schema mismatch' in partial.stderr
        assert not (root / 'partial-write' / 'table.metadata.json').exists()
        again = subprocess.run(partial_args, capture_output=True, text=True)
        assert again.returncode != 0 and 'incomplete file generation' in again.stderr
        query.write_text(query_text)
    finally:
        process.kill(); process.wait(); process.stderr.close()
    process, endpoint = start_catalog(root / 'catalog-restarted')
    try:
        subprocess.run(append_args(endpoint), check=True)
    finally:
        process.kill(); process.wait(); process.stderr.close()
    print('PASS independent Catalog CLI append, stale revision, changed payload and restart replay without source')
    for case, (after_commit, publication_ack) in enumerate(((False, False), (True, False), (False, True))):
        revision = 3 + case
        request_id = 'commit-loss-' + str(case)
        directory = root / request_id
        shutil.copyfile(root / 'data.parquet', source)
        query.write_text(query_text)
        process, endpoint = start_catalog(root / ('loss-service-' + str(case)))
        try:
            with CommitFaultProxy(endpoint, after_commit, publication_ack=publication_ack) as proxy:
                args = append_args(proxy.endpoint, request_id, directory)
                args[4] = str(revision); args[6] = str(50 + case); args[7] = str(1700000000010 + case)
                failed = subprocess.run(args, capture_output=True, text=True, timeout=20)
                assert failed.returncode != 0 and ('injected request loss before commit' in failed.stderr or 'injected response loss after commit' in failed.stderr), failed.stderr
                assert proxy.dropped
                assert (proxy.commit_reply is not None) == after_commit
            assert (directory / 'table.metadata.json').exists()
            objects = ['operation.txt', 'data.parquet', 'manifest.avro', 'list.avro', 'table.metadata.json']
            digests = {name: hashlib.sha256((directory / name).read_bytes()).digest() for name in objects}
            with sqlite3.connect(root / 'catalog.sqlite') as db:
                assert db.execute('SELECT state FROM write_intents WHERE request_id=?', (request_id,)).fetchone()[0] == (
                    'committed' if after_commit else 'prepared')
                assert db.execute('SELECT COUNT(*) FROM commits WHERE request_id=?', (request_id,)).fetchone()[0] == int(after_commit)
                assert db.execute("SELECT revision FROM tables WHERE name='orders'").fetchone()[0] == revision + int(after_commit)
                recorded = db.execute('SELECT p.uri,p.bytes FROM published_files p JOIN write_files w ON p.uri=w.uri WHERE w.request_id=?', (request_id,)).fetchall()
                assert {uri: size for uri, size in recorded} == {str(directory / name): (directory / name).stat().st_size for name in objects if not (publication_ack and name == "table.metadata.json")}
                digest_rows = db.execute('SELECT p.uri,p.sha256 FROM published_files p JOIN write_files w ON p.uri=w.uri WHERE w.request_id=?', (request_id,)).fetchall()
                assert dict(digest_rows) == {str(directory / name): digest.hex() for name, digest in digests.items() if not (publication_ack and name == 'table.metadata.json')}
            source.unlink()
        finally:
            process.kill(); process.wait(); process.stderr.close()
        # Both outcomes must survive loss of the Catalog process before reconciliation.
        process, endpoint = start_catalog(root / ('loss-restarted-' + str(case)))
        try:
            args[2] = endpoint
            if case == 0:
                damaged = directory / 'data.parquet'
                original = damaged.read_bytes()
                altered = original.replace(b'DuckDB', b'duckdb')
                assert altered != original and len(altered) == len(original)
                damaged.chmod(0o644); damaged.write_bytes(altered); damaged.chmod(0o444)
                assert pq.read_table(damaged).num_rows == 2
                rejected = subprocess.run(args, capture_output=True, text=True, timeout=20)
                assert rejected.returncode != 0 and 'publication receipt changed' in rejected.stderr, rejected.stderr
                with sqlite3.connect(root / 'catalog.sqlite') as db:
                    assert db.execute('SELECT COUNT(*) FROM commits WHERE request_id=?', (request_id,)).fetchone()[0] == 0
                damaged.chmod(0o644); damaged.write_bytes(original); damaged.chmod(0o444)
            recovered = subprocess.run(args, capture_output=True, text=True, check=True, timeout=20)
            assert 'committed revision=' + str(revision + 1) in recovered.stdout
            subprocess.run(args, check=True, timeout=20)
            with sqlite3.connect(root / 'catalog.sqlite') as db:
                assert db.execute('SELECT COUNT(*) FROM commits WHERE request_id=?', (request_id,)).fetchone()[0] == 1
                assert db.execute("SELECT revision FROM tables WHERE name='orders'").fetchone()[0] == revision + 1
                assert db.execute('SELECT state FROM write_intents WHERE request_id=?', (request_id,)).fetchone()[0] == 'committed'
                assert db.execute('SELECT COUNT(*) FROM published_files p JOIN write_files w ON p.uri=w.uri WHERE w.request_id=?', (request_id,)).fetchone()[0] == 5
            assert digests == {name: hashlib.sha256((directory / name).read_bytes()).digest() for name in objects}
            check_references(request_id, directory)
            recovered_table = StaticTable.from_metadata(str(directory / 'table.metadata.json'))
            assert recovered_table.scan().to_arrow().num_rows == 2 * (revision + 1)
            assert recovered_table.scan(snapshot_id=44).to_arrow().num_rows == 6
        finally:
            process.kill(); process.wait(); process.stderr.close()
    print('PASS commit request/reply loss, durable outcome inspection, restart reconciliation and unchanged files without SELECT source')


    # Reclaim a fully generated but uncommitted append, never a committed snapshot.
    shutil.copyfile(root / 'data.parquet', source)
    query.write_text(query_text)
    process, endpoint = start_catalog(root / 'reclaim-service')
    orphan = root / 'reclaim-write'
    try:
        with CommitFaultProxy(endpoint, False) as proxy:
            args = append_args(proxy.endpoint, 'reclaim-write', orphan)
            args[4] = '6'; args[6] = '80'; args[7] = '1700000000020'
            failed = subprocess.run(args, capture_output=True, text=True, timeout=20)
            assert failed.returncode != 0 and proxy.dropped
        reclaim = [sys.argv[3], 'reclaim-local', endpoint, 'reclaim-write', str(orphan)]
        with (orphan / 'operation.lock').open('r+') as lock:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
            blocked = subprocess.run(reclaim, capture_output=True, text=True)
            assert blocked.returncode != 0 and 'operation already running' in blocked.stderr
            with sqlite3.connect(root / 'catalog.sqlite') as db:
                assert db.execute("SELECT state FROM write_intents WHERE request_id='reclaim-write'").fetchone()[0] == 'prepared'
        data = orphan / 'data.parquet'
        original = data.read_bytes()
        data.chmod(0o644); data.write_bytes(original.replace(b'DuckDB', b'duckdb')); data.chmod(0o444)
        rejected = subprocess.run(reclaim, capture_output=True, text=True)
        assert rejected.returncode != 0 and 'content differs' in rejected.stderr
        assert all((orphan / name).exists() for name in ('data.parquet', 'manifest.avro', 'list.avro', 'table.metadata.json'))
        data.chmod(0o644); data.write_bytes(original); data.chmod(0o444)
        alias = orphan / 'linked-data'
        alias.hardlink_to(data)
        rejected = subprocess.run(reclaim, capture_output=True, text=True)
        assert rejected.returncode != 0 and 'shared-inode' in rejected.stderr
        alias.unlink()
        data.unlink(); data.symlink_to(root / 'data.parquet')
        rejected = subprocess.run(reclaim, capture_output=True, text=True)
        assert rejected.returncode != 0 and 'symlink/nonregular' in rejected.stderr
        data.unlink(); data.write_bytes(original); data.chmod(0o444)
        # Simulate a retry after one fenced object is already absent.
        (orphan / 'list.avro').unlink()
        extra = orphan / 'unconfirmed.bin'; extra.write_bytes(b'keep')
        finished = subprocess.run(reclaim, capture_output=True, text=True, check=True)
        assert 'removed=3 already_absent=1 retained_reservations=1' in finished.stdout
        repeated = subprocess.run(reclaim, capture_output=True, text=True, check=True)
        assert 'removed=0 already_absent=4 retained_reservations=1' in repeated.stdout
        assert (orphan / 'operation.txt').exists() and extra.read_bytes() == b'keep'
        assert (orphan / 'staging').is_dir()
        committed_reclaim = subprocess.run([sys.argv[3], 'reclaim-local', endpoint, 'cli-append', str(output)], capture_output=True, text=True)
        assert committed_reclaim.returncode != 0 and 'committed write cannot be reclaimed' in committed_reclaim.stderr
        assert StaticTable.from_metadata(str(output / 'table.metadata.json')).scan().to_arrow().num_rows == 6
        args[2] = endpoint
        late = subprocess.run(args, capture_output=True, text=True)
        assert late.returncode != 0 and 'aborted' in late.stderr
        with sqlite3.connect(root / 'catalog.sqlite') as db:
            assert db.execute("SELECT revision FROM tables WHERE name='orders'").fetchone()[0] == 6
            latest = db.execute("SELECT metadata_uri FROM snapshots WHERE revision=6").fetchone()[0]
        assert StaticTable.from_metadata(latest).scan().to_arrow().num_rows == 12
    finally:
        process.kill(); process.wait(); process.stderr.close()
    process, endpoint = start_catalog(root / 'reclaim-restarted')
    try:
        reclaim[2] = endpoint
        repeated = subprocess.run(reclaim, capture_output=True, text=True, check=True)
        assert 'removed=0 already_absent=4' in repeated.stdout
    finally:
        process.kill(); process.wait(); process.stderr.close()
    print('PASS local reclamation lock, abort, digest/alias protection, missing-file retry, restart and committed snapshot preservation')

    # Full replacement writes ADDED + DELETED entries in one new data manifest;
    # the old files and all historical snapshot metadata remain immutable.
    from pyiceberg.manifest import ManifestEntryStatus
    base = StaticTable.from_metadata(latest)
    old_digests = {path: hashlib.sha256(pathlib.Path(path).read_bytes()).hexdigest()
                   for path in expected_references(pathlib.Path(latest)) if pathlib.Path(path).is_file()}
    parent_id = base.current_snapshot().snapshot_id
    previous = base
    for case, after_commit in enumerate((False, True)):
        revision = 6 + case
        snapshot_id = 90 + case
        directory = root / ('overwrite-' + str(case))
        request_id = 'overwrite-' + str(case)
        shutil.copyfile(root / 'data.parquet', source)
        selection = "SELECT CASE WHEN user_id IS NULL THEN NULL ELSE '-9223372036854775808'::BIGINT END AS user_id, amount FROM read_parquet('" + str(source).replace("'", "''") + "')"
        query.write_text(selection + (' UNION ALL ' + selection if case == 0 else ' WHERE false'))
        live = {entry.data_file.file_path: (entry.sequence_number, entry.file_sequence_number, entry.data_file.record_count)
                for manifest in previous.current_snapshot().manifests(previous.io)
                for entry in manifest.fetch_manifest_entry(previous.io, discard_deleted=True)}
        old_rows = previous.scan().to_arrow().num_rows
        process, endpoint = start_catalog(root / ('overwrite-service-' + str(case)))
        try:
            with CommitFaultProxy(endpoint, after_commit) as proxy:
                args = append_args(proxy.endpoint, request_id, directory)
                args[1] = 'overwrite-local'; args[4] = str(revision)
                args[6] = str(snapshot_id); args[7] = str(1700000000030 + case)
                failed = subprocess.run(args, capture_output=True, text=True, timeout=20)
                assert failed.returncode != 0 and proxy.dropped, failed.stderr
            with sqlite3.connect(root / 'catalog.sqlite') as db:
                assert db.execute("SELECT revision FROM tables WHERE name='orders'").fetchone()[0] == revision + int(after_commit)
            source.unlink()
        finally:
            process.kill(); process.wait(); process.stderr.close()
        process, endpoint = start_catalog(root / ('overwrite-restart-' + str(case)))
        try:
            args[2] = endpoint
            wrong_mode = args.copy(); wrong_mode[1] = 'append-local'
            rejected = subprocess.run(wrong_mode, capture_output=True, text=True)
            assert rejected.returncode != 0 and 'operation parameters changed' in rejected.stderr
            subprocess.run(args, check=True, timeout=20)
            subprocess.run(args, check=True, timeout=20)
            check_references(request_id, directory)
            current = StaticTable.from_metadata(str(directory / 'table.metadata.json'))
            snapshot = current.current_snapshot()
            assert snapshot.parent_snapshot_id == parent_id
            assert str(snapshot.summary.operation.value) == 'overwrite'
            assert snapshot.summary.additional_properties['deleted-data-files'] == str(len(live))
            assert snapshot.summary.additional_properties['deleted-records'] == str(old_rows)
            assert current.scan().to_arrow().num_rows == (4 if case == 0 else 0)
            assert current.scan(snapshot_id=parent_id).to_arrow().num_rows == old_rows
            assert current.scan(snapshot_id=42).to_arrow().num_rows == 2
            doc = json.loads((directory / 'table.metadata.json').read_text())
            assert doc['refs']['audit'] == first_doc['refs']['audit']
            assert doc['refs']['main']['min-snapshots-to-keep'] == 2
            new_manifests = snapshot.manifests(current.io)
            assert len(new_manifests) == 1
            manifest = new_manifests[0]
            assert manifest.added_files_count == 1 and manifest.deleted_files_count == len(live)
            assert manifest.deleted_rows_count == old_rows
            entries = manifest.fetch_manifest_entry(current.io, discard_deleted=False)
            removed = {entry.data_file.file_path: (entry.sequence_number, entry.file_sequence_number, entry.data_file.record_count)
                       for entry in entries if entry.status == ManifestEntryStatus.DELETED}
            assert removed == live
            assert all(entry.snapshot_id == snapshot_id for entry in entries)
            assert sum(entry.status == ManifestEntryStatus.ADDED for entry in entries) == 1
            with duckdb.connect() as connection:
                connection.execute('SET autoinstall_known_extensions=false')
                connection.execute('SET autoload_known_extensions=false')
                for extension in ('avro', 'httpfs', 'iceberg'):
                    location = str(pathlib.Path(sys.argv[2]) / (extension + '.duckdb_extension')).replace("'", "''")
                    connection.execute("LOAD '" + location + "'")
                rows = connection.execute('SELECT * FROM iceberg_scan(?) ORDER BY user_id NULLS LAST', [str(directory / 'table.metadata.json')]).fetchall()
                assert rows == ([(-9223372036854775808, 10)] * 2 + [(None, None)] * 2 if case == 0 else [])
            stale = args.copy(); stale[5] = request_id + '-stale'; stale[9] = str(root / (request_id + '-stale'))
            rejected = subprocess.run(stale, capture_output=True, text=True)
            assert rejected.returncode != 0 and 'revision conflict' in rejected.stderr, rejected.stderr
            assert not (pathlib.Path(stale[9]) / 'data.parquet').exists()
            with sqlite3.connect(root / 'catalog.sqlite') as db:
                assert db.execute('SELECT COUNT(*) FROM commits WHERE request_id=?', (request_id,)).fetchone()[0] == 1
            previous = current
            parent_id = snapshot_id
        finally:
            process.kill(); process.wait(); process.stderr.close()

    # An append after an empty overwrite must never resurrect the deleted data.
    shutil.copyfile(root / 'data.parquet', source)
    query.write_text(query_text)
    process, endpoint = start_catalog(root / 'post-overwrite-service')
    try:
        directory = root / 'post-overwrite-append'
        args = append_args(endpoint, 'post-overwrite-append', directory)
        args[4] = '8'; args[6] = '92'; args[7] = '1700000000032'
        subprocess.run(args, check=True, timeout=20)
        check_references('post-overwrite-append', directory)
        current = StaticTable.from_metadata(str(directory / 'table.metadata.json'))
        assert current.scan().to_arrow().to_pydict() == {'user_id': [1, None], 'amount': [10, None]}
        assert current.scan(snapshot_id=91).to_arrow().num_rows == 0
        assert current.scan(snapshot_id=90).to_arrow().num_rows == 4
        assert current.scan(snapshot_id=52).to_arrow().num_rows == 12
        wrong_mode = args.copy(); wrong_mode[1] = 'overwrite-local'
        rejected = subprocess.run(wrong_mode, capture_output=True, text=True)
        assert rejected.returncode != 0 and 'operation parameters changed' in rejected.stderr
        # Reclaim a prepared overwrite: only its own new outputs are removed.
        orphan = root / 'orphan-overwrite'
        with CommitFaultProxy(endpoint, False) as proxy:
            args = append_args(proxy.endpoint, 'orphan-overwrite', orphan)
            args[1] = 'overwrite-local'; args[4] = '9'; args[6] = '93'; args[7] = '1700000000033'
            failed = subprocess.run(args, capture_output=True, text=True, timeout=20)
            assert failed.returncode != 0 and proxy.dropped, failed.stderr
        reclaimed = subprocess.run([sys.argv[3], 'reclaim-local', endpoint, 'orphan-overwrite', str(orphan)],
                                   capture_output=True, text=True, check=True)
        assert 'removed=4 already_absent=0 retained_reservations=1' in reclaimed.stdout
        assert current.scan().to_arrow().num_rows == 2
        assert old_digests == {path: hashlib.sha256(pathlib.Path(path).read_bytes()).hexdigest() for path in old_digests}
    finally:
        process.kill(); process.wait(); process.stderr.close()
    print('PASS full/empty overwrite, original deletion sequences, NULL/duplicates/BIGINT, historical refs, both uncertain outcomes, mode identity, later append and safe reclamation')
