"""Validate recovery of native HDFS CREATE inodes after an interrupted upload."""
from contextlib import ExitStack
import hashlib
import json
import os
from pathlib import Path
import selectors
import sqlite3
import subprocess
import sys
import tempfile
import time
from urllib.parse import quote, urlsplit

from grpc_transport import call, channel
from hdfs_real_fixture import RealHdfsFixture
from test_iceberg_partition_overwrite_hdfs import (
    create_partitioned_table, http, request, rpc, start, stop, version,
)


def wait_for(probe, expected, timeout=25):
    deadline = time.monotonic() + timeout
    while True:
        observed = probe()
        if observed == expected:
            return
        assert time.monotonic() < deadline, (observed, expected)
        time.sleep(.15)


def read_line(process, log):
    with selectors.DefaultSelector() as ready:
        ready.register(process.stdout, selectors.EVENT_READ)
        assert ready.select(20), log.read_text()
        value = process.stdout.readline().strip()
        assert value, log.read_text()
        return value


def exercise(binary, writer_binary, root, fixture, stack, evidence, lease_experiment=False):
    active_tm = os.environ.get('LEMO_TEST_TM_ACTIVE_LEASE') == '1'
    if active_tm:
        # Run the official Hadoop client inside the owned NameNode container.
        # The TM still owns invocation, URI selection, retries and timeout.
        client = root / 'hdfs-lease-client'
        client.write_text(f"""#!{sys.executable}
import json
import sys
from pathlib import Path
sys.path.insert(0, {str(Path(__file__).resolve().parent)!r})
from nightly_remote import Remote, site_config
with open({str(root / 'lease-calls.jsonl')!r}, 'a') as log:
    log.write(json.dumps(sys.argv[1:]) + '\\n')
if sys.argv[1] == 'dfs' and Path({str(root / 'reject-probe')!r}).exists():
    sys.exit(1)
if sys.argv[1] == 'dfs' and Path({str(root / 'hold-probe')!r}).exists():
    import time
    time.sleep(8)
    sys.exit(1)
result = Remote(site_config({json.loads(Path(os.environ['LEMO_HDFS_ICEBERG_REAL_CONFIG']).read_text())['site']!r})).run(
    ['docker', 'exec', '-e', 'HADOOP_USER_NAME=partition-fixture', {fixture.nn!r},
     '/hadoop/bin/hdfs', *sys.argv[1:]], timeout=9, check=sys.argv[1] == 'dfs')
""")
        client.chmod(0o700)
        os.environ['LEMO_METADATA_HDFS_LEASE_CLIENT_PATH'] = str(client)
        os.environ['LEMO_STORAGE_HDFS_RPC_ENDPOINT'] = f'{fixture.host}:{fixture.ports[0]}'
    tm, endpoint = start(binary, root, fixture, stack)
    peer = stack.enter_context(channel(endpoint))
    table = dict(catalog='local', ns='default', name='upload_inode')
    create_partitioned_table(peer, table)
    definition = rpc(peer, 'DescribeTable', **table).table
    hdfs_endpoint = f'hdfs://{fixture.host}:{fixture.ports[0]}'
    payload = b'x' * (128 * 1024)

    def restart(label):
        nonlocal tm, peer
        stop(tm)
        peer.close()
        tm, address = start(binary, root, fixture, stack, endpoint, label)
        peer = stack.enter_context(channel(address))

    def web(path, operation, method='GET', options=''):
        return http(method, fixture.upstream + '/webhdfs/v1' + quote(path, safe='/') +
                    f'?op={operation}&user.name=partition-fixture' + options)

    def status(path):
        code, _, body = web(path, 'GETFILESTATUS')
        if code == 404:
            return None
        assert code == 200, (path, code, body)
        return json.loads(body)['FileStatus']

    def under_construction(path):
        code, _, body = web(path, 'GET_BLOCK_LOCATIONS', options='&offset=0&length=1')
        assert code == 200, (path, code, body)
        return json.loads(body)['LocatedBlocks']['isUnderConstruction']

    def progress(uri):
        with sqlite3.connect((root / 'store/data/catalog.db').as_uri() + '?mode=ro', uri=True) as db:
            return db.execute('SELECT u.done,u.tries,i.inode FROM ice_partition_uploads u '
                              'JOIN ice_partition_upload_inodes i USING (catalog,path) WHERE u.path=?',
                              (uri,)).fetchone()

    def native_create(path, name):
        log = root / f'writer-{name}.log'
        with log.open('w') as stderr:
            child = subprocess.Popen([writer_binary, hdfs_endpoint, path], stdin=subprocess.PIPE,
                                     stdout=subprocess.PIPE, stderr=stderr, text=True)
        stack.callback(child.stdout.close)
        stack.callback(child.stdin.close)
        stack.callback(stop, child)
        inode = int(read_line(child, log))
        assert inode > 16384 and status(path)['fileId'] == inode, (path, inode)
        return child, log, inode

    def send(child, command):
        child.stdin.write(command)
        child.stdin.flush()

    def interrupt(operation):
        write = request('BeginWrite', table=table, operation=operation, query=operation,
                        table_id=definition.table_id, base_metadata=definition.metadata,
                        schema_id=definition.schema_id, schema=definition.schema)
        call(peer, 'Metadata', 'BeginWrite', write)
        uri = definition.location + f'/data/{operation}/stage-0-task-0-attempt-0-file-0.parquet'
        path = urlsplit(uri).path
        attempt = dict(query=operation, path=uri)
        owner = dict(worker='native-upload-fixture', partitioned=True, write=write, file=attempt)
        rpc(peer, 'RecordWriteAttempt', **owner)
        planned = payload + b'missing suffix'
        file = dict(**attempt, bytes=len(planned), rows=1, sha256=hashlib.sha256(planned).hexdigest())
        rpc(peer, 'RegisterAttemptUploads', root=uri, worker=owner['worker'], files=[file])
        child, log, inode = native_create(path, operation)
        rpc(peer, 'BindAttemptUploadInode', root=uri, worker=owner['worker'], path=uri, file_id=inode)
        send(child, 'w')
        assert read_line(child, log) == 'written'
        assert under_construction(path)
        assert progress(uri) == (0, 0, str(inode))
        stop(child)
        assert under_construction(path), 'SIGKILL unexpectedly closed the native upload'
        return write, uri, path, inode

    def recover_lease(path, wait_for_close=True):
        output = fixture.remote.run(['docker', 'exec', '-e', 'HADOOP_USER_NAME=partition-fixture',
                                     fixture.nn, '/hadoop/bin/hdfs', 'debug', 'recoverLease',
                                     '-path', path, '-retries', '8' if wait_for_close else '1'],
                                    timeout=40, check=wait_for_close)
        if wait_for_close:
            assert 'recoverLease SUCCEEDED' in output, output

    def abort(write):
        assert call(peer, 'Metadata', 'AbortWrite', write).state == 'aborted'

    def attempted(uri):
        return progress(uri)[1] > 0

    if lease_experiment:
        for active in ((True,) if active_tm else (False, True)):
            label = 'active' if active else 'automatic'
            write, uri, path, inode = interrupt('lease-' + label)
            started = time.monotonic()
            alias = f'/.reserved/.inodes/{inode}'
            abort(write)
            if active and not active_tm:
                # A successful delete can race the CLI's confirmation retry.
                fixture.remote.run(['docker', 'exec', '-e', 'HADOOP_USER_NAME=partition-fixture',
                                    fixture.nn, '/hadoop/bin/hdfs', 'debug', 'recoverLease',
                                    '-path', alias, '-retries', '1'], timeout=25, check=False)
            wait_for(lambda: progress(uri)[0], 1, timeout=75)
            elapsed = time.monotonic() - started
            assert status(path) is None and status(alias) is None
            assert any(event['method'] == 'DELETE' and event['path'] == alias
                       and event['upstream_status'] == 200 for event in fixture.access)
            evidence[label] = dict(seconds_to_reclaim=elapsed, inode=inode)

        write, uri, path, inode = interrupt('lease-replacement')
        alias = f'/.reserved/.inodes/{inode}'
        moved = path + '.moved'
        code, _, body = web(path, 'RENAME', 'PUT', '&destination=' + quote(moved, safe='/'))
        assert code == 200 and json.loads(body)['boolean'], (code, body)
        replacement, log, new_inode = native_create(path, 'lease-replacement')
        assert new_inode != inode and under_construction(alias)
        send(replacement, 'w')
        assert read_line(replacement, log) == 'written'
        if active_tm:
            assert not any(alias in line for line in (root / 'lease-calls.jsonl').read_text().splitlines())
            abort(write)
            wait_for(lambda: under_construction(alias), False, timeout=25)
        else:
            recover_lease(alias)
        assert not under_construction(alias) and under_construction(path)
        assert status(moved)['fileId'] == inode and status(path)['fileId'] == new_inode
        send(replacement, 'c')
        assert replacement.wait(timeout=20) == 0, log.read_text()
        assert fixture.path('hdfs://warehouse' + path).read_bytes() == payload
        if not active_tm:
            abort(write)
        wait_for(lambda: attempted(uri), True)
        assert progress(uri)[0] == 0 and status(alias)['fileId'] == inode
        assert not any(event['method'] == 'DELETE' and event['path'] in (alias, path)
                       for event in fixture.access)
        if active_tm:
            calls = [args for line in (root / 'lease-calls.jsonl').read_text().splitlines()
                     if (args := json.loads(line))[0] == 'debug']
            assert {urlsplit(args[3]).path for args in calls} == {
                f"/.reserved/.inodes/{evidence['active']['inode']}", alias}
            evidence['tm_lease_calls'] = calls
        evidence['replacement'] = dict(old_inode=inode, new_inode=new_inode, bytes=len(payload))
        if active_tm:
            log_path = root / 'lease-calls.jsonl'

            def lease_calls():
                return [json.loads(line) for line in log_path.read_text().splitlines()]

            def count_recoveries():
                return sum(args[0] == 'debug' for args in lease_calls())

            before = count_recoveries()
            rejected = root / 'reject-probe'
            rejected.touch()
            write, uri, path, inode = interrupt('lease-wrong-namespace')
            alias = f'/.reserved/.inodes/{inode}'
            abort(write)
            wait_for(lambda: 'HDFS lease RPC endpoint cannot see the warehouse marker'
                     in (root / 'tm-initial.log').read_text(), True)
            assert count_recoveries() == before and under_construction(alias)
            recover_lease(alias, wait_for_close=False)
            wait_for(lambda: progress(uri)[0], 1)
            assert status(alias) is None
            rejected.unlink()
            evidence['namespace_probe_rejected'] = dict(inode=inode, passive_reclaim=True)

            # Crash while the real probe exists and the native check is held.
            hold = root / 'hold-probe'
            hold.touch()
            record = root / 'store/data/hdfs-lease-probe'
            prior_calls = len(lease_calls())
            write, uri, path, inode = interrupt('lease-probe-crash')
            alias = f'/.reserved/.inodes/{inode}'
            abort(write)
            wait_for(lambda: len(lease_calls()) > prior_calls, True)
            probe = urlsplit(lease_calls()[-1][-1]).path
            assert record.is_file()
            stop(tm)
            assert record.is_file() and status(probe) is not None
            hold.unlink()
            os.environ.pop('LEMO_METADATA_HDFS_LEASE_CLIENT_PATH')
            # Settle the interrupted upload independently, keeping the genuine
            # crash record aside until the queue has no eligible open inode.
            saved = root / 'saved-lease-probe'
            record.rename(saved)
            recover_lease(alias)
            restart('lease-disabled-drain')
            wait_for(lambda: progress(uri)[0], 1)
            stop(tm)
            saved.rename(record)
            restart('lease-disabled-probe-cleanup')
            wait_for(lambda: record.exists(), False)
            assert status(probe) is None and count_recoveries() == before
            evidence['probe_crash_cleanup'] = dict(probe=probe, active_recovery_disabled=True)
        return

    write, uri, path, inode = interrupt('interrupted-native')
    alias = f'/.reserved/.inodes/{inode}'
    abort(write)
    wait_for(lambda: attempted(uri), True)
    assert progress(uri)[0] == 0 and under_construction(alias)
    assert not any(event['path'] == alias and event['method'] == 'DELETE' for event in fixture.access)
    restart('inode-pending')
    assert progress(uri)[0] == 0 and under_construction(alias)

    # Pause after the real DELETE and suppress its reply. Restart must resolve
    # the pending row from the missing old inode.
    stop(tm)
    recover_lease(path)
    closed = status(alias)
    assert closed['fileId'] == inode and 0 < closed['length'] <= len(payload)
    assert not under_construction(alias)
    fixture.pause_delete_path = alias
    fixture.fail_delete_path = alias
    try:
        restart('inode-closed')
        assert fixture.delete_entered.wait(15), 'closed inode was not sent to HDFS DELETE'
        assert status(alias) is None and status(path) is None
        assert progress(uri)[0] == 0
        restart('inode-delete-replay')
    finally:
        fixture.delete_release.set()
    wait_for(lambda: progress(uri)[0], 1)
    wait_for(lambda: any(event['path'] == alias and event['method'] == 'DELETE'
                         and event['upstream_status'] == 200 and event['delivered_status'] == 503
                         for event in fixture.access), True)
    evidence['interrupted_upload_reclaimed'] = dict(inode=inode, path=path, alias=alias,
                                                    lost_delete_reply=True, interrupted_bytes=closed['length'])

    write, uri, path, old_inode = interrupt('replaced-native')
    old_alias = f'/.reserved/.inodes/{old_inode}'
    recover_lease(path)
    moved = path + '.moved'
    code, _, body = web(path, 'RENAME', 'PUT', '&destination=' + quote(moved, safe='/'))
    assert code == 200 and json.loads(body)['boolean'], (code, body)
    replacement, log, new_inode = native_create(path, 'replacement')
    assert new_inode != old_inode
    send(replacement, 'w')
    assert read_line(replacement, log) == 'written'
    send(replacement, 'c')
    assert replacement.wait(timeout=20) == 0, log.read_text()
    abort(write)
    wait_for(lambda: attempted(uri), True)
    assert progress(uri)[0] == 0 and status(old_alias)['fileId'] == old_inode
    moved_status = status(moved)
    assert moved_status['fileId'] == old_inode and 0 < moved_status['length'] <= len(payload), moved_status
    restart('inode-path-replaced')
    previous = progress(uri)[1]
    wait_for(lambda: progress(uri)[1] > previous, True)
    assert progress(uri)[0] == 0
    assert status(path)['fileId'] == new_inode and status(old_alias)['fileId'] == old_inode
    assert fixture.path('hdfs://warehouse' + path).read_bytes() == payload
    assert not any(event['method'] == 'DELETE' and event['path'] in (path, old_alias)
                   for event in fixture.access)
    assert version(rpc(peer, 'DescribeTable', **table).table) == version(definition)
    evidence['replacement_protected'] = dict(path=path, old_inode=old_inode, new_inode=new_inode,
                                             interrupted_bytes=moved_status['length'])


def main():
    binary, writer_binary = (Path(arg).resolve() for arg in sys.argv[1:])
    active_tm = os.environ.get('LEMO_TEST_TM_ACTIVE_LEASE') == '1'
    lease_experiment = active_tm or os.environ.get('LEMO_HDFS_LEASE_EXPERIMENT') == '1'
    os.environ['LEMO_RPC_PYTHON_MODULE_DIRECTORY'] = str(binary.parent / 'generated')
    runs = Path(__file__).resolve().parents[1] / 'runs'
    root = Path(tempfile.mkdtemp(prefix='iceberg-upload-inode-hdfs-', dir=runs))
    print(f'artifacts={root}', flush=True)
    evidence = {}
    try:
        with ExitStack() as stack:
            fixture = RealHdfsFixture(root / 'hdfs', ready_timeout=100, lease_experiment=lease_experiment and not active_tm)
            stack.callback(fixture.close)
            exercise(binary, writer_binary, root, fixture, stack, evidence, lease_experiment)
        evidence['status'] = 'passed'
    except Exception as error:
        evidence.update(status='failed', error=str(error))
        raise
    finally:
        (root / 'result.json').write_text(json.dumps(evidence, indent=2) + '\n')


if __name__ == '__main__':
    main()
