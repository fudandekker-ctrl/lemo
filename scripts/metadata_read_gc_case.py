"""Exercise a real interrupted PG read across Master restart and snapshot GC."""

import json
import shlex
import signal
import sqlite3
import time
from urllib.parse import unquote, urlsplit

from grpc_transport import call, channel, message_class, method_descriptor
from test_pg_custom_scan import packet


def read_record(path):
    import hashlib
    header, checksum, data = path.read_bytes().split(b'\n', 2)
    assert header == b'LEMO_RESULT_METADATA 1' and hashlib.sha256(data).hexdigest().encode() == checksum
    return message_class(method_descriptor('Metadata', 'SaveReadScope').input_type).FromString(data)


def exercise(*, root, store, fixture, workers, reader, master_endpoint,
             restart_master, publish_replacement, rpc, table, old_metadata, old_data, exists):
    def eventually(observe, label):
        deadline = time.monotonic() + 20
        while True:
            if result := observe():
                return result
            assert time.monotonic() < deadline, label
            time.sleep(.05)

    def active_scope():
        for path in (store / 'read-scopes').glob('*/*.read'):
            scope = read_record(path).snapshot
            if any([r.table.catalog, r.table.ns, r.table.name] == shlex.split(table) for r in scope.sources):
                assert scope.desired == -1 and not scope.local_drained and scope.query
                assert scope.participants and all(not p.closed for p in scope.participants)
                assert len(scope.sources) == 1
                return path, scope.query, scope.sources[0].transaction_id
        return None

    operation = 'gc-read-restart-expire'

    def progress(read_id):
        with sqlite3.connect(store / 'catalog.db') as db:
            read = db.execute("SELECT t.state,i.metadata,r.metadata FROM ice_read_transactions t "
                              "JOIN ice_read_identity i USING(catalog,transaction_id) "
                              "LEFT JOIN ice_reads r ON r.catalog=t.catalog AND r.read_id=t.pin_id "
                              "WHERE t.transaction_id=?", (read_id,)).fetchone()
            job = db.execute("SELECT state,after FROM ice_maintenance WHERE operation=?", (operation,)).fetchone()
            item = db.execute("SELECT g.done FROM ice_gc_items g JOIN ice_maintenance m "
                              "ON m.catalog=g.catalog AND m.operation=g.operation AND m.after=g.metadata "
                              "WHERE g.operation=? AND g.path=?", (operation, old_data)).fetchone()
            cursor = db.execute("SELECT p.path FROM ice_gc_progress p JOIN ice_maintenance m "
                                "ON m.catalog=p.catalog AND m.operation=p.operation AND m.after=p.metadata "
                                "WHERE p.operation=?", (operation,)).fetchone()
            return read, job, item, cursor

    assert fixture.pause_gc_path is None
    previous_operation = fixture.pause_gc_operation
    fixture.gc_read_entered.clear()
    fixture.gc_read_release.clear()
    fixture.pause_gc_operation = 'OPEN'
    old_path = unquote(urlsplit(old_data).path)
    fixture.pause_gc_path = old_path
    access_start = len(fixture.access)
    paused = []
    try:
        reader.socket.sendall(packet(b'Q', b'SELECT SUM(user_id) FROM business.gc_orders\0'))
        assert fixture.gc_read_entered.wait(10), 'real Worker did not open the old data file'
        journal, query_id, read_id = eventually(active_scope, 'no active durable PG read scope')
        assert progress(read_id)[0] == ('active', old_metadata, old_metadata)
        for worker in workers:
            assert worker.poll() is None, 'fixture Worker exited before restart'
            worker.send_signal(signal.SIGSTOP)
            paused.append(worker)
        # The process stop now holds the reader; the HDFS gate only proves it
        # reached the old file and need not wait for Master startup.
        fixture.gc_read_release.set()
        restart_master()
        eventually(lambda: any(event['path'] == old_path and event['operation'] == ['OPEN']
                               and event['user'] == ['worker-reader'] and event['upstream_status'] in (200, 307)
                               for event in fixture.access[access_start:]),
                   'the HDFS gate did not observe a successful Worker OPEN of the old file')
        with channel(master_endpoint) as connection:
            assert not call(connection, 'Cluster', 'Members').members, 'a paused Worker registered after restart'

        replacement = publish_replacement()
        cutoff = int(time.time() * 1000) + 10000
        rpc(f'expire {table} "{operation}" {json.dumps(replacement[2])} {cutoff} 1 2')

        def protected_pass():
            read, job, item, cursor = progress(read_id)
            assert read == ('active', old_metadata, old_metadata), read
            assert journal.is_file() and exists(old_data), 'unconfirmed read lost its protection'
            if job and job[0] == 'published' and item == (0,) and cursor and cursor[0] >= old_data:
                recovered = read_record(journal).snapshot
                assert recovered.query == query_id and recovered.desired == 0 and recovered.local_drained
                return job[1]
            return None

        published = eventually(protected_pass, 'GC did not process the published plan with the Worker unavailable')
    finally:
        fixture.pause_gc_path = None
        fixture.pause_gc_operation = previous_operation
        fixture.gc_read_release.set()
        for worker in paused:
            worker.send_signal(signal.SIGCONT)

    def reclaimed():
        read, job, item, cursor = progress(read_id)
        return (read == ('aborted', old_metadata, None) and job == ('done', published) and item == (1,)
                and not cursor and not journal.exists() and not exists(old_data))

    eventually(reclaimed, 'original close did not release the pin and permit reclamation')
    assert exists(replacement[3]), 'GC deleted the current snapshot file'
    (root / 'read-restart-gc.json').write_text(json.dumps({
        'query': query_id, 'read_transaction': read_id, 'old_metadata': old_metadata,
        'old_data': old_data, 'gc_operation': operation, 'published_metadata': published,
        'protected_without_worker_proof': True, 'original_read_aborted': True, 'old_data_reclaimed': True,
    }, indent=2) + '\n')
    return replacement
