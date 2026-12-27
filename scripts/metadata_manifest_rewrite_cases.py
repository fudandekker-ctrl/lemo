"""Real WebHDFS manifest rewrite, concurrent publication and crash recovery."""
from collections import Counter
import subprocess
import hashlib
from http.client import HTTPConnection
import json
import shlex
import sqlite3
import statistics
import time
from urllib.parse import urlsplit

import pyarrow as pa
import pyarrow.parquet as pq
from pyiceberg.table import StaticTable


def exercise(binary, metadata, root, schema, source, fixture, env, start, run, *, case=None):
    if case not in (None, 'manifest_rewrite_concurrent_publication', 'manifest_rewrite_planning_comparison', 'manifest_rewrite_crash_before_publication', 'manifest_rewrite_crash_after_publication'):
        raise ValueError(f'Unknown manifest rewrite case: {case}')
    store = root / 'manifest-rewrite-store' / 'data'
    table = '"local" "default" "orders"'
    payload = 'LEMO_REWRITE_MANIFESTS'
    disabled = dict(env, LEMO_METADATA_MANIFEST_REWRITE_MIN_COUNT='0')
    enabled = dict(env, LEMO_METADATA_MANIFEST_REWRITE_MIN_COUNT='5')
    recovery = dict(env, LEMO_METADATA_MANIFEST_REWRITE_MIN_COUNT='2')
    subprocess.run([metadata, 'init', store.parent], check=True, timeout=30, env=disabled)
    service, endpoint = start([metadata, '127.0.0.1:0', store], 'metadata', disabled)

    def rpc(action, args):
        return run([binary, 'metadata-rpc', endpoint, f'{action} {args}']).strip()

    def sql(statement, args=()):
        with sqlite3.connect(store / 'catalog.db') as db:
            return db.execute(statement, args).fetchall()

    def head():
        return sql("SELECT metadata FROM ice_tables WHERE name='orders'")[0][0]

    def jobs():
        return sql("SELECT operation,base,state,after FROM ice_maintenance WHERE payload=? ORDER BY rowid", (payload,))

    def wait_for(check, label):
        deadline = time.monotonic() + 15
        while time.monotonic() < deadline:
            result = check()
            if result:
                return result
            time.sleep(.05)
        raise AssertionError((label, jobs()))

    def restart(settings, mode=None):
        nonlocal service, endpoint
        if service.poll() is None:
            service.terminate()
            service.wait(timeout=10)
        args = [metadata.parent / 'metadata_fault_worker', store.parent, mode] if mode else [metadata, '127.0.0.1:0', store]
        service, endpoint = start(args, 'metadata', settings)

    def http(method, uri, data=None):
        parsed = urlsplit(uri)
        connection = HTTPConnection(parsed.hostname, parsed.port, timeout=20)
        try:
            connection.request(method, parsed.path + '?' + parsed.query, body=data)
            reply = connection.getresponse()
            reply.read()
            return reply.status, reply.getheader('Location')
        finally:
            connection.close()

    def manifests(location):
        native = StaticTable.from_metadata(location)
        return native, native.current_snapshot().manifests(native.io)

    def prepare_write(op):
        description = shlex.split(run([binary, 'metadata-describe', endpoint, 'local.default.orders']))
        fields = description[11:]
        metadata_json = json.loads(fixture.path(description[6]).read_text())
        encoded = [fields[0]]
        for index in range(int(fields[0])):
            column = fields[1 + index * 6:7 + index * 6]
            encoded.extend([column[0], json.dumps(column[1]), *column[2:]])
        request = table + ' ' + ' '.join(json.dumps(v) for v in (op, op + '-query', description[3], description[6]))
        request += f' 0 {metadata_json["current-schema-id"]} ' + ' '.join(encoded)
        rpc('begin', request)
        path = f'{metadata_json["location"]}/data/{op}/stage-0-task-0-attempt-0.parquet'
        uri = fixture.endpoint + '/webhdfs/v1' + urlsplit(path).path + '?op=CREATE&overwrite=false&user.name=rewrite-test'
        status, redirect = http('PUT', uri)
        assert status == 307 and redirect
        values = pq.read_table(source)
        arrow_schema = pa.schema([field.with_metadata({b'PARQUET:field_id': fields[1 + index * 6].encode()})
                                  for index, field in enumerate(values.schema)])
        fixture_file = root / 'manifest-rewrite-input.parquet'
        pq.write_table(pa.Table.from_arrays(values.columns, schema=arrow_schema), fixture_file)
        data = fixture_file.read_bytes()
        assert http('PUT', redirect, data)[0] == 201
        digest = hashlib.sha256(data).hexdigest()
        rpc('seal', request + f' 1 "{op}-query" 0 0 0 "{path}" {values.num_rows} {len(data)} "{digest}"')
        return request

    def read(read_id, revision):
        return shlex.split(rpc('begin-read', f'{table} "{read_id}" {revision} "{table_id}"'))

    def entry_ids(native, listed):
        return Counter((entry.data_file.file_path, entry.snapshot_id, entry.sequence_number, entry.file_sequence_number)
                       for manifest in listed for entry in manifest.fetch_manifest_entry(native.io, discard_deleted=True))

    def compacted(base):
        return next((job for job in jobs() if job[1] == base and job[2] == 'done'), None)

    try:
        run([binary, 'metadata-create', endpoint, 'local.default.orders', 'rewrite-create', schema])
        table_id = sql("SELECT table_id FROM ice_tables WHERE name='orders'")[0][0]
        if case in (None, 'manifest_rewrite_concurrent_publication'):
            for index in range(5):
                rpc('commit', prepare_write(f'rewrite-append-{index}'))
            before = head()
            old_read = read('rewrite-held', 0)
            assert old_read[5] == before and len(manifests(before)[1]) == 5 and not jobs()
            competing = prepare_write('rewrite-racing-append')

            fixture.metadata_create_entered.clear()
            fixture.metadata_create_release.clear()
            fixture.pause_metadata_prefix = urlsplit(before).path.rsplit('/', 1)[0] + '/'
            try:
                restart(enabled)
                assert fixture.metadata_create_entered.wait(5), jobs()
                assert head() == before and jobs()[0][2] == 'queued'
                # The foreground same-table append publishes while the rewrite is
                # parked after its HDFS metadata close and before the table CAS.
                rpc('commit', competing)
                raced_head = head()
                assert raced_head != before and not fixture.metadata_create_release.is_set()
            finally:
                fixture.pause_metadata_prefix = None
                fixture.metadata_create_release.set()
            _, _, _, after = wait_for(lambda: compacted(raced_head), 'replan after foreground CAS')
            assert jobs()[0][1:3] == (before, 'failed') and head() == after
            assert read('rewrite-held', 0) == old_read
            rpc('commit-read', f'{table} "rewrite-held"')

        elif case == 'manifest_rewrite_planning_comparison':
            for index in range(6):
                rpc('commit', prepare_write(f'rewrite-append-{index}'))
            raced_head = head()
            restart(enabled)
            _, _, _, after = wait_for(lambda: compacted(raced_head), 'rewrite before planning comparison')
            assert head() == after
        else:
            rpc('commit', prepare_write('rewrite-crash-seed'))

        if case in (None, 'manifest_rewrite_concurrent_publication', 'manifest_rewrite_planning_comparison'):
            original, original_manifests = manifests(raced_head)
            rewritten, rewritten_manifests = manifests(after)
            assert len(original_manifests) == 6 and len(rewritten_manifests) == 1
            assert rewritten.current_snapshot().parent_snapshot_id == original.current_snapshot().snapshot_id
            assert rewritten.current_snapshot().summary.operation.value == 'replace'
            original_entries = entry_ids(original, original_manifests)
            assert original_entries == entry_ids(rewritten, rewritten_manifests)
            assert all(entry.status.name == 'EXISTING' for manifest in rewritten_manifests
                       for entry in manifest.fetch_manifest_entry(rewritten.io, discard_deleted=True))
            assert Counter(tuple(row.items()) for row in original.scan().to_arrow().to_pylist()) == \
                   Counter(tuple(row.items()) for row in rewritten.scan().to_arrow().to_pylist())

        samples = {}
        if case in (None, 'manifest_rewrite_planning_comparison'):
            revision = sql("SELECT count(*) FROM ice_commits WHERE table_id=? AND rowid <= "
                           "(SELECT rowid FROM ice_commits WHERE metadata=?)", (table_id, raced_head))[0][0]
            samples = {'before': [], 'after': []}
            for index in range(3):
                for label, selected, listing in [('before', revision, original_manifests), ('after', 0, rewritten_manifests)]:
                    read_id = f'rewrite-measure-{label}-{index}'
                    start_index = len(fixture.access)
                    result = read(read_id, selected)
                    assert result[5] == (raced_head if label == 'before' else after)
                    file_offset = 10 + 6 * int(result[9])
                    assert int(result[file_offset]) == len(result[file_offset + 1:])
                    assert Counter(result[file_offset + 1:]) == Counter({item[0]: count for item, count in original_entries.items()})
                    paths = {urlsplit(manifest.manifest_path).path for manifest in listing}
                    opens = Counter(access['path'] for access in fixture.access[start_index:]
                                    if access['path'] in paths and access['operation'] == ['OPEN']
                                    and access['user'] == ['metadata-user'] and access['redirect'])
                    assert set(opens) == paths and sum(opens.values()) == len(paths), opens
                    phases = wait_for(lambda: [line for log in root.glob('metadata-*.log')
                                               for line in log.read_text().splitlines()
                                               if 'plan_files' in line and read_id in line], 'planning trace')
                    assert len(phases) == 1, phases
                    phase = json.loads(phases[0])
                    samples[label].append({'manifest_opens': sum(opens.values()), 'planning_ns': int(phase['duration_ns'])})
                    rpc('commit-read', f'{table} "{read_id}"')

        # Both crash boundaries are driven by the production SQLite publication
        # observer. No HDFS object or table head is synthesized in the test.
        for mode in ('before', 'after'):
            if case not in (None, f'manifest_rewrite_crash_{mode}_publication'):
                continue
            restart(disabled)
            rpc('commit', prepare_write(f'rewrite-crash-{mode}'))
            crash_base = head()
            restart(recovery, mode)
            assert service.wait(timeout=10) == 74
            crashed_job = next(job for job in jobs() if job[1] == crash_base)
            if mode == 'before':
                assert head() == crash_base and crashed_job[2] == 'queued'
                abandoned = sql('SELECT path FROM ice_objects WHERE operation=? AND bytes>=0', (crashed_job[0],))
                assert len(abandoned) == 3, abandoned
            else:
                assert head() == crashed_job[3] and crashed_job[2] == 'done'
            restart(recovery)
            job = wait_for(lambda: compacted(crash_base), f'{mode} recovery')
            assert job[0] == crashed_job[0] and head() == job[3]
            assert sql('SELECT count(*) FROM ice_commits WHERE operation=?', (job[0],)) == [(1,)]
            base_table, base_manifests = manifests(crash_base)
            recovered_table, recovered_manifests = manifests(job[3])
            assert len(recovered_manifests) == 1
            assert entry_ids(base_table, base_manifests) == entry_ids(recovered_table, recovered_manifests)
            if mode == 'before':
                wait_for(lambda: all(sql('SELECT done FROM ice_aborted_gc WHERE path=?', (path,)) == [(1,)]
                                     for path, in abandoned), 'abandoned rewrite generation GC')
            else:
                assert job == crashed_job
        evidence = {label: {'samples': values, 'median_planning_ns': int(statistics.median(
                    sample['planning_ns'] for sample in values))} for label, values in samples.items()}
        (root / 'manifest-rewrite.json').write_text(json.dumps(evidence, indent=2) + '\n')
        return evidence
    finally:
        if service.poll() is None:
            service.terminate()
            service.wait(timeout=10)
