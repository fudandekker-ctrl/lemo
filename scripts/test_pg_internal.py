#!/usr/bin/env python3
"""Resident PG -> owned INSERT/SELECT -> master/Workers -> native transaction."""
import argparse
from collections import Counter
import getpass
import hashlib
import json
import os
from pathlib import Path
from test_fixture_cleanup import cleanup_frontend
import shlex
import shutil
import signal
import sqlite3
import struct
import subprocess
import sys
import tempfile
import time
import threading
import duckdb
import pyarrow as pa
import pyarrow.parquet as pq
from catalog_fault_proxy import CommitFaultProxy
from test_pg_custom_scan import Client, packet
from test_pg_resident_catalog import Proxy
from test_worker_resources import rpc
from pg_internal_read_cases import (run_grouped_source_reads, run_read_only_explain,
    run_unsupported_write_syntax, run_explicit_transaction_rejection)
from resident_shared_cases import SHARED_INTERNAL_CASES

ROOT = Path(__file__).resolve().parents[1]


def assert_native_table_handoff(master):
    history = master / 'logs/query-history.log'
    deadline = time.monotonic() + 5
    events = []
    while time.monotonic() < deadline:
        events = [json.loads(line) for line in (history.read_text() if history.exists() else '').split('\n')[:-1]
                  if line.startswith('{')]
        if any(event.get('event') == 'native_table_job_handed_off' for event in events):
            return
        time.sleep(.02)
    raise AssertionError(('default write did not complete its native Spark table action', events[-20:]))


class TaggedClient(Client):
    def read_until(self, terminal):
        rows, errors, description = [], [], None
        self.tags = []
        while True:
            kind = self.receive(1)
            data = self.receive(struct.unpack('!I', self.receive(4))[0] - 4)
            if kind == b'K':
                self.key = struct.unpack('!II', data)
            elif kind == b'E':
                errors.append(dict((f[:1].decode(), f[1:].decode()) for f in data.split(b'\0') if f))
            elif kind == b'T':
                description = data
            elif kind == b'C':
                self.tags.append(data.rstrip(b'\0').decode())
            elif kind == b'D':
                count = struct.unpack('!H', data[:2])[0]
                offset, row = 2, []
                for _ in range(count):
                    size = struct.unpack('!i', data[offset:offset + 4])[0]
                    offset += 4
                    row.append(None if size < 0 else data[offset:offset + size].decode())
                    offset += max(size, 0)
                rows.append(row)
            if kind == terminal or (terminal == b's' and kind in (b'C', b'E')):
                return rows, errors, description, kind


WRITE_CASES = (
    'grouped_source_reads',
    'explain_is_read_only',
    'write_probe_and_describe',
    'publish_and_readback',
    'prepared_write_operation_identity',
    'limit_zero_publication',
    'portal_reexecute_commits_once',
    'join_source_publication',
    'join_overflow_preserves_snapshot',
    'scalar_overflow_preserves_snapshot',
    'self_insert_reads_pinned_input',
    'source_planning_and_worker_usage',
    'unsupported_write_syntax',
    'constraint_and_trigger_rejection',
    'explicit_transaction_rejection',
    'writer_and_reader_permissions',
    'lost_submit_keeps_durable_identity',
    'lost_wait_reply',
    'lost_write_result_reply',
    'catalog_commit_reply_loss',
    'cancel_without_workers',
    'cancel_after_pointer_commit',
    'backend_death_after_pointer_commit',
    'native_read_result_types',
)


def main():
    p = argparse.ArgumentParser()
    p.add_argument('binary', type=Path)
    p.add_argument('deps', type=Path)
    p.add_argument('module', type=Path)
    p.add_argument('--native-planning', action='store_true')
    p.add_argument('--case', choices=WRITE_CASES)
    p.add_argument('--shared-read-cases',action='store_true',help=argparse.SUPPRESS)
    a = p.parse_args()
    if a.shared_read_cases and a.case is not None:
        p.error('Shared Internal fixture requires per-case read requests')
    if a.case == 'native_read_result_types' and not a.native_planning:
        p.error('native_read_result_types requires --native-planning')
    assert os.environ.get('LEMO_PRIVATE_PG_DEBUG') != '1'
    binary, deps, module = a.binary.resolve(), a.deps.resolve(), a.module.resolve()
    root = Path(tempfile.mkdtemp(prefix='pg-internal-', dir=ROOT / 'runs'))
    sockets = Path(tempfile.mkdtemp(prefix='lemo-t02-', dir='/tmp'))
    frontend, warehouse = root / 'frontend', root / 'warehouse'
    print('artifacts=' + str(root), flush=True)
    from e2e_shared_environment import FixtureTimings, announce_fixture_root, serve_shared_cases, catalog_fixture_snapshot
    timings=FixtureTimings(root) if a.shared_read_cases else None
    if a.shared_read_cases:announce_fixture_root(root)
    children, logs = [], []
    shared_workers=[]
    client = None
    master_proxy = None
    pg_started = False

    def connect_client():
        connected = TaggedClient(sockets / '.s.PGSQL.55441')
        try:
            connected.socket.settimeout(15)
            return connected
        except BaseException:
            connected.socket.close()
            raise

    def run(command):
        result = subprocess.run(list(map(str, command)), text=True, capture_output=True, timeout=40)
        assert result.returncode == 0, (command, result.stdout, result.stderr)
        return result.stdout

    def start(command, label, env=None):
        log = (root / f'{label}-{len(children)}.log').open('w')
        logs.append(log)
        process = subprocess.Popen(list(map(str, command)), stdout=log, stderr=log, env=env)
        children.append(process)
        for _ in range(750):
            assert process.poll() is None, Path(log.name).read_text()
            for line in Path(log.name).read_text().splitlines():
                if line.startswith(label + '='):
                    address=line.split()[0].split('=',1)[1]
                    if a.shared_read_cases and label=='worker':
                        incarnation=next(word.split('=',1)[1] for word in line.split() if word.startswith('incarnation='))
                        shared_workers.append((address,incarnation))
                    return process,address
            time.sleep(.02)
        raise RuntimeError('startup deadline ' + str(log.name))

    def head():
        with sqlite3.connect(root / 'catalog.sqlite') as db:
            return db.execute("SELECT revision FROM tables WHERE name='orders'").fetchone()[0]

    def snapshot_files():
        with sqlite3.connect(root / 'catalog.sqlite') as db:
            path = db.execute("SELECT metadata_uri FROM snapshots WHERE name='orders' ORDER BY revision DESC LIMIT 1").fetchone()[0]
        def data_files(metadata_path):
            words = shlex.split(Path(metadata_path).read_text())
            assert words[0] == 'LEMO_INTERNAL_TABLE' and words[1] in ('1', '2')
            offset = 8 + int(words[7]) * 6
            count = int(words[offset]); offset += 1
            files = []
            for _ in range(count):
                if words[1] == '1':
                    assert words[offset] == 'parquet'; files.append(words[offset + 1]); offset += 5
                else:
                    kind, uri, size, digest, file_count, expected_rows, expected_bytes = words[offset:offset + 7]
                    raw = Path(uri).read_bytes()
                    assert len(raw) == int(size) and hashlib.sha256(raw).hexdigest() == digest
                    if kind == 'legacy-v1':
                        items = data_files(uri)
                    else:
                        manifest = shlex.split(raw.decode())
                        assert kind == 'manifest' and manifest[:2] == ['LEMO_INTERNAL_MANIFEST', '1']
                        assert manifest[2] == words[2] and int(manifest[3]) == int(file_count)
                        assert len(manifest) == 4 + 5 * int(file_count)
                        assert sum(int(manifest[i + 2]) for i in range(4, len(manifest), 5)) == int(expected_rows)
                        assert sum(int(manifest[i + 3]) for i in range(4, len(manifest), 5)) == int(expected_bytes)
                        items = [manifest[i + 1] for i in range(4, len(manifest), 5)]
                    assert len(items) == int(file_count); files += items; offset += 7
            assert offset == len(words) and len(files) == len(set(files))
            return files
        return data_files(path)

    def oracle():
        rows = []
        for file in snapshot_files():
            rows += pq.read_table(file).to_pylist()
        return Counter((row['user_id'], row['amount']) for row in rows)

    try:
        session = root / 'catalog'
        session.mkdir()
        log = (session / 'log').open('w')
        logs.append(log)
        catalog = subprocess.Popen([str(binary), 'catalog-serve', '127.0.0.1:0', str(root / 'catalog.sqlite'), str(session)], stdout=log, stderr=log)
        children.append(catalog)
        for _ in range(500):
            assert catalog.poll() is None
            if (session / 'endpoint').exists():
                catalog_ep = (session / 'endpoint').read_text().split()[0]
                break
            time.sleep(.02)
        else:
            raise RuntimeError('Catalog startup deadline')
        schema = root / 'schema.txt'
        schema.write_text('2 11 "user_id" 0 0 0 1 29 "amount" 0 0 0 1\n')
        run([binary, 'internal-create', catalog_ep, warehouse, 'orders', 'create-orders', schema])
        source = root / 'source.parquet'
        source_second = root / 'source-second.parquet'
        pq.write_table(pa.table({'user_id': pa.array([1, 2], pa.int64()),
                                'amount': pa.array([10, None], pa.int64())}), source)
        pq.write_table(pa.table({'user_id': pa.array([None], pa.int64()),
                                'amount': pa.array([30], pa.int64())}), source_second)
        source_bag = Counter([(1, 10), (2, None), (None, 30)])
        with CommitFaultProxy(catalog_ep, after_commit=True) as native_proxy:
            native_proxy.dropped = True  # Arm only the specific native commit fault below.
            _, endpoint = start([binary, 'master', '127.0.0.1:0', root / 'master',
                                 '--catalog', native_proxy.endpoint, '--internal-warehouse', warehouse,
                                 '--internal-table', 'orders=orders', '--shared-table', 'input=' + str(source), '--shared-table', 'other=' + str(source),
                                 '--shared-table', 'input=' + str(source_second), '--shared-table', 'other=' + str(source_second),
                                 '--aqe-rule', 'coalesce=off',
                                 '--frontend-role', getpass.getuser(), '--frontend-role', 'native_writer',
                                 '--frontend-role', 'native_reader', '--consumer-lease-ms', '2500'], 'coordinator')
            # One slot per Worker and two fixed source-file partitions make both nodes
            # eligible in the same TaskSet, even for this deliberately tiny bag.
            # Keep both Exchange consumers: AQE coalescing would legitimately
            # let only one Worker consume this tiny Shuffle.
            worker_env = dict(os.environ, LEMO_WORKER_SLOTS='1')
            worker, worker_endpoint = start([binary, 'worker', endpoint, '127.0.0.1:0', root / 'worker'], 'worker', worker_env)
            second_worker, second_endpoint = start([binary, 'worker', endpoint, '127.0.0.1:0', root / 'worker-second'], 'worker', worker_env)
            assert worker.pid != second_worker.pid and worker_endpoint != second_endpoint
            for _ in range(350):
                members = run([binary, 'cluster-members', endpoint]).splitlines()[1:]
                if len(members) == 2 and all(shlex.split(row)[4] == 'alive' for row in members):
                    break
                time.sleep(.02)
            else:
                raise AssertionError('two Workers did not register')
            master_proxy = Proxy(endpoint)
            password = root / 'password'
            password.write_text('native-test-password\n')
            password.chmod(0o600)
            run([sys.executable, ROOT / 'modules/frontend/postgres/runtime/pg_frontend.py', 'init', frontend, '--deps', deps,
                 '--module', module, '--master', master_proxy.endpoint, '--port', '55441',
                 '--socket-dir', sockets, '--listen', '', '--password-file', password, '--auth-local', 'trust'])
            run([sys.executable, ROOT / 'modules/frontend/postgres/runtime/pg_frontend.py', 'start', frontend])
            pg_started = True
            for name in ['orders', 'input', 'other']:
                run([sys.executable, ROOT / 'modules/frontend/postgres/runtime/pg_frontend.py', 'bind', frontend,
                     '--schema', 'business', '--relation', name, '--source', name])
            client = connect_client()

            def query(sql):
                rows, errors, _, _ = client.query(sql)
                assert not errors, (sql, errors, (frontend / 'postgres.log').read_text()[-4000:])
                return rows

            def failed(sql, state):
                rows, errors, _, _ = client.query(sql)
                assert errors and errors[0]['C'] == state, (sql, errors, rows)

            def empty_registry():
                for _ in range(350):
                    if 'LEMO_QUERIES 1 0' in rpc(endpoint, 6, 'LEMO_CLUSTER 1 diagnostics').splitlines():
                        return
                    time.sleep(.02)
                raise AssertionError('query consumption cleanup did not finish')

            query('SET lemo.query_result_batch_rows=1')
            def check_native_read_types():
                sum_sql = 'SELECT SUM(amount)+1 FROM business.input'
                rows, errors, description, _ = client.query(sum_sql)
                assert not errors and rows == [['41']], (sum_sql, rows, errors)
                assert description and struct.unpack_from('!H', description)[0] == 1, description
                field_offset = description.index(b'\0', 2) + 1
                _, _, type_oid, _, typmod, _ = struct.unpack_from('!IhIhih', description, field_offset)
                assert (type_oid, typmod) == (1700, (38 << 16) + 4), (type_oid, typmod)
                for sql, expected_rows in [
                    ('SELECT SUM(amount) FROM business.input WHERE false', [[None]]),
                    ('SELECT SUM(amount) FROM business.input WHERE user_id=2', [[None]]),
                    ('SELECT s+1 FROM (SELECT SUM(amount) AS s FROM business.input) q', [['41']]),
                    ('SELECT s FROM (SELECT SUM(amount) AS s FROM business.input) q', [['40']]),
                    ('SELECT s+1 FROM (SELECT s FROM (SELECT SUM(amount) AS s FROM business.input) q) q2', [['41']]),
                    ('SELECT s+1 FROM (SELECT SUM(amount) AS s FROM business.input WHERE false) q', [[None]]),
                    ('SELECT (SELECT SUM(amount) FROM business.input)', [['40']]),
                    ('SELECT SUM(amount) OVER()+1 FROM business.input', [['41'], ['41'], ['41']]),
                ]:
                    assert query(sql) == expected_rows, sql
                assert Counter(map(tuple, query('SELECT user_id,SUM(amount)+1 FROM business.input '
                                                'GROUP BY user_id HAVING SUM(amount)>0'))) == Counter([
                    ('1', '11'), (None, '31')])
            insert = 'INSERT INTO business.orders SELECT user_id,amount FROM business.input'
            show_write_operation = 'SHOW lemo.session_last_write_operation'

            expected = Counter()
            if a.shared_read_cases:
                client.close()
                def drained():
                    empty_registry()
                    assert len(shared_workers)==2 and all(p.poll() is None for p in children), 'Internal shared service unavailable'
                    assert native_proxy.dropped, 'Commit fault is armed'
                    with master_proxy.lock:
                        assert not master_proxy.errors and not any(master_proxy.drops.values()) and master_proxy.callback is None
                    deadline=time.monotonic()+10
                    while True:
                        capacities=[list(map(int,rpc(address,7,json.dumps(incarnation)).split())) for address,incarnation in shared_workers]
                        if all(running==queued==0 for _,running,queued in capacities):return
                        assert time.monotonic()<deadline,capacities
                        time.sleep(.02)
                drained()
                baseline=catalog_fixture_snapshot(root/'catalog.sqlite',warehouse)
                def execute_read(case):
                    nonlocal client
                    peer=None;passed=False;phases={};phase='case_preparation';began=time.monotonic()
                    def mark(next_phase):
                        nonlocal phase,began
                        now=time.monotonic();phases[phase]=phases.get(phase,0.0)+now-began;phase,began=next_phase,now
                    try:
                        drained()
                        assert catalog_fixture_snapshot(root/'catalog.sqlite',warehouse)==baseline, 'Internal fixture changed'
                        peer=connect_client();client=peer
                        query('SET lemo.query_result_batch_rows=1')
                        mark('case_execution')
                        if case=='grouped_source_reads':run_grouped_source_reads(query=query,source=source,source_second=source_second)
                        elif case=='explain_is_read_only':run_read_only_explain(query=query,show_write_operation=show_write_operation,head=head,insert=insert,empty_registry=empty_registry,failed=failed)
                        elif case=='unsupported_write_syntax':run_unsupported_write_syntax(case=case,head=head,failed=failed,insert=insert,oracle=oracle,expected=Counter(),client=peer)
                        elif case=='explicit_transaction_rejection':run_explicit_transaction_rejection(case=case,head=head,query=query,failed=failed,insert=insert,revision=None)
                        elif case=='native_read_result_types':
                            assert a.native_planning
                            check_native_read_types()
                        stats=query('SELECT pg_catalog.lemo_execution_stats()')[0][0]
                        assert 'executor_entries=0' in stats and 'custom_scan_plans=0' in stats,stats
                        assert not master_proxy.errors,master_proxy.errors
                        mark('case_cleanup')
                        peer.close();peer=None
                        drained()
                        assert catalog_fixture_snapshot(root/'catalog.sqlite',warehouse)==baseline, 'Read/rejection changed Catalog or warehouse'
                        passed=True
                        return phases
                    finally:
                        mark('finished')
                        if peer is not None:peer.close()
                        directory=root/'shared-cases';directory.mkdir(exist_ok=True)
                        (directory/(case+'.json')).write_text(json.dumps({'case':case,'passed':passed,'seconds_by_phase':phases},indent=2)+'\n')
                timings.switch('shared_environment')
                serve_shared_cases(root,execute_read,SHARED_INTERNAL_CASES)
                return

            if a.case in (None, 'grouped_source_reads'):
                run_grouped_source_reads(query=query, source=source, source_second=source_second)

            if a.case in (None, 'explain_is_read_only'):
                run_read_only_explain(query=query, show_write_operation=show_write_operation, head=head, insert=insert, empty_registry=empty_registry, failed=failed)

            if a.case in (None, 'write_probe_and_describe'):
                probe = root / 'portal-probe'
                probe.mkdir()
                shutil.copy2(ROOT / 'modules/frontend/postgres/tests/pg_portal_probe.c', probe / 'lemo_portal_probe.c')
                (probe / 'Makefile').write_text('MODULES = lemo_portal_probe\nPGXS := $(shell $(PG_CONFIG) --pgxs)\ninclude $(PGXS)\n')
                run(['make', '-C', probe, 'PG_CONFIG=' + str(deps / 'install/bin/pg_config')])
                quote = lambda value: "'" + str(value).replace("'", "''") + "'"
                query('CREATE FUNCTION pg_catalog.lemo_insert_probe(text,boolean) RETURNS boolean AS ' +
                      quote(probe / 'lemo_portal_probe') + ",'lemo_portal_probe' LANGUAGE C STRICT")
                assert query('SELECT pg_catalog.lemo_insert_probe(' + quote(insert) + ',false)') == [['t']]
                query('DROP FUNCTION pg_catalog.lemo_insert_probe(text,boolean)')
                assert query('SELECT COUNT(*) FROM business.orders') == [['0']]
                revision = head()
                query('EXPLAIN ' + insert)
                assert head() == revision
                failed('EXPLAIN ANALYZE ' + insert, '0A000')
                # Bind/Describe a write Portal, then close it: no Task or transaction.
                client.socket.sendall(packet(b'P', b'pending\0' + insert.encode() + b'\0' + struct.pack('!H', 0)) +
                                      packet(b'B', b'pending_portal\0pending\0' + struct.pack('!HHH', 0, 0, 0)) +
                                      packet(b'D', b'Ppending_portal\0') + packet(b'S'))
                rows, errors, description, _ = client.read_until(b'Z')
                assert not errors and not rows and description is None, errors
                assert head() == revision
                empty_registry()
                client.socket.sendall(packet(b'C', b'Ppending_portal\0') + packet(b'S'))
                client.read_until(b'Z')
                assert query(show_write_operation) == [['']]

            if a.case in (None, 'publish_and_readback'):
                if a.case:
                    revision = head()
                query(insert)
                assert client.tags == ['INSERT 0 3'], client.tags
                first_operation = query(show_write_operation)[0][0]
                assert first_operation.startswith('pg-'), first_operation
                # The production compiler must produce the Spark
                # compiler and complete its native table action before TM commit.
                assert_native_table_handoff(root / 'master')
                assert query('SHOW lemo.session_last_query_id')[0][0].startswith('q-')
                assert head() == revision + 1 and oracle() == source_bag
                assert query('SELECT COUNT(*) FROM business.orders') == [['3']]
                assert query(show_write_operation) == [[first_operation]]
                expected = source_bag.copy()

            if a.case in (None, 'prepared_write_operation_identity'):
                if a.case:
                    query(insert)
                    first_operation = query(show_write_operation)[0][0]
                query('PREPARE filtered(bigint) AS ' + insert + ' WHERE user_id>$1')
                query('EXECUTE filtered(1)')
                assert client.tags == ['INSERT 0 1']
                next_operation = query(show_write_operation)[0][0]
                assert next_operation.startswith('pg-') and next_operation != first_operation, next_operation
                expected = source_bag + Counter([(2, None)])
                assert oracle() == expected
                query('EXECUTE filtered(100)')
                assert client.tags == ['INSERT 0 0'] and oracle() == expected

            if a.case in (None, 'limit_zero_publication'):
                before_empty = head()
                before_files = set(snapshot_files())
                rows, errors, _, _ = client.query(insert + ' LIMIT 0')
                empty_registry()
                assert oracle() == expected
                if errors:
                    assert head() == before_empty, (before_empty, head(), errors)
                assert not errors and not rows and client.tags == ['INSERT 0 0'], (rows, errors, client.tags)
                assert head() == before_empty + 1, (before_empty, head())
                after_files = set(snapshot_files())
                new_files = after_files - before_files
                assert before_files <= after_files and len(new_files) == 1, (before_files, after_files)
                assert pq.ParquetFile(next(iter(new_files))).metadata.num_rows == 0, new_files
                print('PASS native internal INSERT LIMIT 0, empty result and catalog commit', flush=True)

            if a.case in (None, 'lost_submit_keeps_durable_identity'):
                before = head()
                def committed_submit():
                    deadline = time.monotonic() + 10
                    while head() == before:
                        assert time.monotonic() < deadline, 'accepted write did not publish'
                        time.sleep(.02)
                    assert head() == before + 1
                with master_proxy.lock:
                    master_proxy.callback_kind = 'submit_write_plan'
                    master_proxy.callback = committed_submit
                mark = master_proxy.arm('submit_write_plan')
                failed(insert, '08007')
                operation = query('SHOW lemo.session_last_write_operation')[0][0]
                assert operation.startswith('pg-')
                empty_registry()
                assert len(master_proxy.matching(mark, 'submit_write_plan')) == 1
                assert 'committed' in run([binary, 'internal-status', catalog_ep, warehouse, operation])
                expected += source_bag
                assert head() == before + 1 and oracle() == expected

            if a.case in (None, 'lost_wait_reply', 'lost_write_result_reply'):
                replies = {'lost_wait_reply': 'wait_query', 'lost_write_result_reply': 'write_result'}
                commands = (replies[a.case],) if a.case else replies.values()
                for command in commands:
                    master_proxy.drops[command] = 1
                    before = head()
                    query(insert)
                    assert client.tags == ['INSERT 0 3']
                    assert head() == before + 1
                    expected += source_bag
                    assert oracle() == expected

            if a.case in (None, 'catalog_commit_reply_loss'):
                native_proxy.dropped = False
                before = head()
                query(insert)
                assert native_proxy.dropped and head() == before + 1
                expected += source_bag
                assert oracle() == expected

            if a.case in (None, 'join_source_publication'):
                joined_input = ('SELECT l.user_id,r.amount FROM business.input l '
                                'INNER JOIN business.other r ON l.user_id=r.user_id')
                assert Counter(map(tuple, query(joined_input))) == Counter([('1', '10'), ('2', None)])
                print('PASS native internal INSERT JOIN source as standalone SELECT', flush=True)
                before = head()
                joined_rows, joined_errors, _, _ = client.query('INSERT INTO business.orders ' + joined_input)
                if joined_errors:
                    empty_registry()
                    assert head() == before and oracle() == expected, joined_errors
                assert not joined_errors and not joined_rows, (joined_rows, joined_errors)
                assert client.tags == ['INSERT 0 2']
                expected += Counter([(1, 10), (2, None)])
                assert head() == before + 1 and oracle() == expected
                print('PASS native internal INSERT JOIN commits two rows and one table version', flush=True)

            if a.case in (None, 'join_overflow_preserves_snapshot'):
                if a.case:
                    joined_input = ('SELECT l.user_id,r.amount FROM business.input l '
                                    'INNER JOIN business.other r ON l.user_id=r.user_id')
                before = head()
                failing_join = joined_input.replace('r.amount', 'r.amount+9223372036854775807::bigint', 1)
                rows, errors, _, _ = client.query('INSERT INTO business.orders ' + failing_join)
                assert not rows and len(errors) == 1 and 'overflow' in errors[0]['M'].lower(), (rows, errors)
                empty_registry()
                assert head() == before and oracle() == expected
                print('PASS native internal INSERT JOIN failure leaves the table unchanged', flush=True)

            if a.case in (None, 'scalar_overflow_preserves_snapshot'):
                before = head()
                rows, errors, _, _ = client.query(
                    'INSERT INTO business.orders SELECT user_id, '
                    'CASE WHEN user_id=1 THEN amount+9223372036854775807::bigint ELSE amount END '
                    'FROM business.input')
                assert not rows and len(errors) == 1 and 'overflow' in errors[0]['M'].lower(), (rows, errors)
                empty_registry()
                assert head() == before and oracle() == expected

            if a.case in (None, 'self_insert_reads_pinned_input'):
                if a.case:
                    query(insert)
                    expected = source_bag.copy()
                self_input = Counter({pair: count for pair, count in expected.items() if pair[0] == 1})
                query('INSERT INTO business.orders SELECT user_id,amount FROM business.orders WHERE user_id=1')
                assert client.tags == ['INSERT 0 ' + str(sum(self_input.values()))]
                expected += self_input
                assert oracle() == expected

            if a.case in (None, 'portal_reexecute_commits_once'):
                before = head()
                client.socket.sendall(packet(b'P', b'once\0' + insert.encode() + b'\0' + struct.pack('!H', 0)) +
                                      packet(b'B', b'once_portal\0once\0' + struct.pack('!HHH', 0, 0, 0)) +
                                      packet(b'E', b'once_portal\0' + struct.pack('!I', 1)) + packet(b'H'))
                rows, errors, _, terminal = client.read_until(b's')
                assert not errors and not rows and terminal == b'C' and client.tags == ['INSERT 0 3'], (errors, terminal, client.tags)
                assert head() == before + 1
                client.socket.sendall(packet(b'E', b'once_portal\0' + struct.pack('!I', 0)) + packet(b'H'))
                _, errors, _, terminal = client.read_until(b's')
                assert not errors and terminal == b'C' and head() == before + 1, (errors, terminal)
                client.socket.sendall(packet(b'S'))
                client.read_until(b'Z')
                expected += source_bag
                assert oracle() == expected

            if a.case in (None, 'unsupported_write_syntax'):
                revision = run_unsupported_write_syntax(case=a.case, head=head, failed=failed, insert=insert, oracle=oracle, expected=expected, client=client)

            if a.case in (None, 'constraint_and_trigger_rejection'):
                if a.case:
                    revision = head()
                query('ALTER FOREIGN TABLE business.orders ADD CONSTRAINT positive_amount CHECK (amount>0)')
                failed(insert, '0A000')
                query('ALTER FOREIGN TABLE business.orders DROP CONSTRAINT positive_amount')
                query("CREATE FUNCTION public.reject_native_trigger() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'must never run'; END $$")
                query('CREATE TRIGGER native_guard BEFORE INSERT ON business.orders FOR EACH ROW EXECUTE FUNCTION public.reject_native_trigger()')
                failed(insert, '0A000')
                query('DROP TRIGGER native_guard ON business.orders; DROP FUNCTION public.reject_native_trigger()')
                assert head() == revision

            if a.case in (None, 'explicit_transaction_rejection'):
                run_explicit_transaction_rejection(case=a.case, head=head, query=query, failed=failed, insert=insert, revision=(None if a.case else revision))

            if a.case in (None, 'writer_and_reader_permissions'):
                query('CREATE ROLE native_writer; CREATE ROLE native_reader')
                query('GRANT USAGE ON SCHEMA business TO native_writer,native_reader')
                query('GRANT SELECT ON business.input TO native_writer,native_reader')
                query('GRANT SELECT ON business.orders TO native_reader')
                query('GRANT INSERT ON business.orders TO native_writer')
                query('SET ROLE native_reader')
                failed(insert, '42501')
                assert client.tags == [], (insert, client.tags)
                assert query('SELECT COUNT(*) FROM business.orders') == [[str(sum(expected.values()))]]
                query('RESET ROLE; SET ROLE native_writer')
                query(insert)
                assert client.tags == ['INSERT 0 3']
                expected += source_bag
                query('PREPARE revoked AS ' + insert)
                query('RESET ROLE; REVOKE INSERT ON business.orders FROM native_writer; SET ROLE native_writer')
                failed('EXECUTE revoked', '42501')
                assert client.tags == [], ('EXECUTE revoked', client.tags)
                query('RESET ROLE')
                assert oracle() == expected
                acl_head = head()
                acl_insert = ('INSERT INTO business.orders (user_id,amount) '
                              'SELECT user_id,amount FROM business.input WHERE user_id>100')
                query('GRANT INSERT (user_id) ON business.orders TO native_writer')
                query('SET ROLE native_writer')
                failed(acl_insert, '42501')
                assert client.tags == [], (acl_insert, client.tags)
                assert head() == acl_head
                query('RESET ROLE; GRANT INSERT (amount) ON business.orders TO native_writer')
                query('SET ROLE native_writer')
                query(acl_insert)
                assert client.tags == ['INSERT 0 0'], client.tags
                acl_head = head()
                query('RESET ROLE; REVOKE SELECT ON business.input FROM native_writer')
                query('SET ROLE native_writer')
                failed(acl_insert, '42501')
                assert client.tags == [], (acl_insert, client.tags)
                query('RESET ROLE')
                assert head() == acl_head and oracle() == expected

            if a.case in (None, 'source_planning_and_worker_usage'):
                if a.case:
                    # Drive a real shuffle before checking both Workers' transfer counters.
                    distribution = query(
                        'SELECT l.user_id,COUNT(*) FROM business.input l '
                        'JOIN business.other r ON l.user_id=r.user_id GROUP BY l.user_id')
                    assert Counter(map(tuple, distribution)) == Counter([('1', '1'), ('2', '1')])
                query(insert + ' ORDER BY amount NULLS LAST,user_id NULLS LAST')
                assert client.tags == ['INSERT 0 3']
                expected += source_bag
                query('INSERT INTO business.orders SELECT user_id,(SELECT MAX(amount) FROM business.input) '
                      'FROM business.input WHERE user_id=1')
                assert client.tags == ['INSERT 0 1']
                expected += Counter([(1, 30)])
                assert oracle() == expected
                empty_registry()
                # Native PG, table publication and Shuffle must actually use both
                # independent Workers, rather than merely registering a spare one.
                worker_stats = {ep: json.loads(run([binary, 'worker-stats', ep]))
                                for ep in (worker_endpoint, second_endpoint)}
                for ep, counters in worker_stats.items():
                    assert all(counters[key] > 0 for key in
                               ('executions', 'bytes_sent')), (ep, counters)
                # Query cleanup and the latest heartbeat inventory are independent.
                # Require both Workers to converge, rather than treating a stale
                # activity snapshot as an immediate resource leak.
                for _ in range(350):
                    members = [shlex.split(row) for row in
                               run([binary, 'cluster-members', endpoint]).splitlines()[1:]]
                    if len(members) == 2 and all(fields[4] == 'alive' and fields[8:10] == ['0', '0']
                                                 for fields in members):
                        break
                    time.sleep(.02)
                else:
                    raise AssertionError(('Worker occupancy did not drain', members))
                (root / 'multiprocess.json').write_text(json.dumps({
                    'topology': 'single_host_loopback', 'physical_multi_host': False,
                    'native_planning': a.native_planning,
                    'worker_pids': [worker.pid, second_worker.pid],
                    'worker_directories': [str(root / 'worker'), str(root / 'worker-second')],
                    'worker_stats': worker_stats,
                    'checks': ['native PG reads and INSERT SELECT', 'NULL and duplicate bag oracle',
                               'both Workers execute and fetch source/exchange files',
                               'table read after commit', 'empty query registry and zero reservations'],
                    'limitations': ['shared host and filesystem; no OS access isolation',
                                    'exchange_bytes measures logical consumption, not peer-only wire bytes']
                }, indent=2) + '\n')

            if a.case in (None, 'cancel_without_workers'):
                second_worker.kill()
                second_worker.wait(timeout=10)
                worker.kill()
                worker.wait(timeout=10)
                time.sleep(.15)
                before = head()
                accepted, release = threading.Event(), threading.Event()
                def hold_submit():
                    accepted.set()
                    assert release.wait(10), 'write cancellation fixture did not release Submit'
                with master_proxy.lock:
                    master_proxy.callback_kind = 'submit_write_plan'
                    master_proxy.callback = hold_submit
                client.socket.sendall(packet(b'Q', insert.encode() + b'\0'))
                assert accepted.wait(10), 'write did not reach accepted remote Submit'
                try:
                    client.cancel()
                    _, errors, _, _ = client.read_until(b'Z')
                finally:
                    release.set()
                assert errors and errors[0]['C'] == '08007', errors
                assert query('SHOW lemo.session_last_write_operation')[0][0].startswith('pg-')
                empty_registry()
                assert head() == before and oracle() == expected
                worker, _ = start([binary, 'worker', endpoint, '127.0.0.1:0', root / 'replacement'], 'worker')

            if a.case in (None, 'cancel_after_pointer_commit'):
                before = head()
                native_proxy.dropped = False
                native_proxy.hold_reply = True
                client.socket.sendall(packet(b'Q', insert.encode() + b'\0'))
                assert native_proxy.reply_ready.wait(20), 'native INSERT did not reach durable publication'
                assert head() == before + 1
                client.cancel()
                _, errors, _, _ = client.read_until(b'Z')
                assert errors and errors[0]['C'] == '08007' and 'operation=' in errors[0]['M'], errors
                operation = query('SHOW lemo.session_last_write_operation')[0][0]
                native_proxy.release_reply.set()
                assert native_proxy.reply_released.wait(5)
                empty_registry()
                expected += source_bag
                assert head() == before + 1 and oracle() == expected
                assert 'committed' in run([binary, 'internal-status', catalog_ep, warehouse, operation])

            if a.case in (None, 'backend_death_after_pointer_commit'):
                native_proxy.hold_reply = True
                native_proxy.reply_ready.clear()
                native_proxy.reply_released.clear()
                native_proxy.release_reply.clear()
                native_proxy.dropped = False
                before = head()
                client.socket.sendall(packet(b'Q', insert.encode() + b'\0'))
                assert native_proxy.reply_ready.wait(20)
                assert head() == before + 1
                os.kill(client.key[0], signal.SIGKILL)
                client.socket.close()
                client = None
                native_proxy.release_reply.set()
                assert native_proxy.reply_released.wait(5)
                empty_registry()
                expected += source_bag
                assert head() == before + 1 and oracle() == expected
                deadline = time.monotonic() + 15
                while client is None:
                    try:
                        client = connect_client()
                    except (OSError, RuntimeError):
                        assert time.monotonic() < deadline, 'PG did not recover after backend SIGKILL'
                        time.sleep(.05)
                assert query('SELECT COUNT(*) FROM business.orders') == [[str(sum(expected.values()))]]

            stats = query('SELECT pg_catalog.lemo_execution_stats()')[0][0]
            assert 'executor_entries=0' in stats and 'custom_scan_plans=0' in stats, stats
            assert not master_proxy.errors, master_proxy.errors

            if a.native_planning and a.case in (None, 'native_read_result_types'):
                check_native_read_types()

            print('PASS resident PG write scenario', a.case or 'complete workflow', root)
    finally:
        body_ok = sys.exc_info()[0] is None
        cleanup_ok=False
        try:
            if timings:timings.switch('environment_cleanup')
            if client:
                try:
                    client.close()
                except OSError:
                    pass
            if pg_started:
                run([sys.executable, ROOT / 'modules/frontend/postgres/runtime/pg_frontend.py', 'stop', frontend])
            if master_proxy:
                master_proxy.close()
            for process in children:
                if process.poll() is None:
                    process.kill()
                    process.wait(timeout=10)
            for log in logs:
                log.close()
            cleanup_frontend(root, frontend, succeeded=body_ok)
            cleanup_ok=True
        finally:
            if a.shared_read_cases:
                (root/'environment-cleanup.json').write_text(json.dumps({'cleanup_confirmed':cleanup_ok,'body_passed':body_ok})+'\n')
            if timings:timings.finish('passed' if body_ok and cleanup_ok else 'failed')


if __name__ == '__main__':
    main()
