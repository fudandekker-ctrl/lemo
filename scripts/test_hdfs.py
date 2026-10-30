#!/usr/bin/env python3
"""Contract test for native WebHDFS reads; this is not an HDFS cluster."""
import http.server
import json
import os
import time
import pathlib
import tempfile
import subprocess
import sys
import threading
import urllib.parse

payload = bytes(range(256)) * 32
requests = []
objects = {}
worker_short = False
worker_stall = False
worker_user = "worker-direct-reader"
user = 'reader &测试=1'
modified = 123
stall_marker = None
stall_release = threading.Event()
class Node(http.server.BaseHTTPRequestHandler):
    def log_message(self, *args):
        pass
    def respond(self, code, data=b'', location=None):
        self.send_response(code)
        self.send_header('Content-Length', str(len(data)))
        if location:
            self.send_header('Location', location)
        self.end_headers()
        try:
            self.wfile.write(data)
        except (BrokenPipeError, ConnectionResetError):
            pass
    def do_GET(self):
        global modified
        parsed = urllib.parse.urlsplit(self.path)
        path = urllib.parse.unquote(parsed.path)
        query = urllib.parse.parse_qs(parsed.query)
        requests.append((self.server.kind, path, query))
        assert query.get('user.name') in ([user], [worker_user])
        assert path.startswith('/webhdfs/v1/')
        mode = path.rsplit('/', 1)[-1]
        file_bytes = objects.get(path, payload)
        if mode == 'missing':
            return self.respond(404, b'not found')
        if mode == 'denied':
            return self.respond(403, b'denied')
        if mode == 'loop':
            return self.respond(307, location=f'http://127.0.0.1:{nn.server_port}' + self.path)
        if mode == 'bad-redirect':
            return self.respond(307, location='file:///nonexistent/cspark-hdfs-test')
        if mode == 'stall-status':
            pathlib.Path(stall_marker).write_text('started')
            stall_release.wait(5)
        if query['op'] == ['GETFILESTATUS']:
            status = {'type': 'FILE', 'length': len(file_bytes), 'modificationTime': modified, 'fileId': 99}
            if mode in ('directory', 'symlink'):
                status['type'] = mode.upper()
            if mode == 'oversize-metadata':
                status['length'] = 8388609
            if mode == 'empty-metadata':
                status['length'] = 0
            if mode == 'negative':
                status['length'] = -1
            if mode == 'string-length':
                status['length'] = str(len(payload))
            if mode == 'bad-id':
                status['fileId'] = '99'
            data = json.dumps({'FileStatus': status}).encode()
            if mode == 'duplicate':
                data = data.replace(b'"length":', b'"length": 0, "length":')
            return self.respond(200, b'x' * 1048577 if mode == 'huge' else data)
        assert query['op'] == ['OPEN']
        if self.server.kind == 'namenode':
            return self.respond(307, location=f'http://127.0.0.1:{dn.server_port}' + self.path)
        if mode == 'stall-range' or (worker_stall and mode.endswith('.parquet') and query['user.name'] == [worker_user]):
            pathlib.Path(stall_marker).write_text('started')
            stall_release.wait(5)
        offset, length = int(query['offset'][0]), int(query['length'][0])
        data = file_bytes[offset:offset + length]
        if mode == 'short' or (worker_short and mode.endswith('.parquet') and query['user.name'] == [worker_user]):
            data = data[:-1]
        elif mode == 'overlong':
            data += b'x'
        if mode == 'changed':
            modified += 1
        self.respond(200, data)

def server(kind):
    node = http.server.ThreadingHTTPServer(('127.0.0.1', 0), Node)
    node.kind = kind
    thread = threading.Thread(target=node.serve_forever, daemon=True)
    thread.start()
    return node, thread

nn, nn_thread = server('namenode')
dn, dn_thread = server('datanode')
endpoint = f'http://127.0.0.1:{nn.server_port}'
def run(uri='hdfs://cluster/file', offset=7, length=1024, operation='read', success=True, address=endpoint, authority='cluster'):
    result = subprocess.run([sys.argv[1], address, authority, uri, user, operation, str(offset), str(length)], capture_output=True, timeout=10)
    assert (result.returncode == 0) == success, (result.returncode, result.stderr)
    if not success:
        assert user.encode() not in result.stderr and b'nonexistent' not in result.stderr
    return result.stdout
try:
    if len(sys.argv) == 2:
        assert run(operation='fileio-metadata') == payload
        for mode in ('oversize-metadata', 'empty-metadata', 'directory', 'duplicate'):
            before = len(requests)
            run('hdfs://cluster/' + mode, operation='fileio-metadata', success=False)
            assert not any(q['op'] == ['OPEN'] for _, _, q in requests[before:]), 'invalid metadata was downloaded'
        for mode in ('changed', 'short'):
            run('hdfs://cluster/' + mode, operation='fileio-metadata', success=False)
        before = len(requests)
        run('hdfs://other/file', operation='fileio-metadata', success=False)
        assert len(requests) == before, 'cross-namespace metadata was requested'
        for name in ['file', "quoted' space", '中文', '%2F-literal']:
            assert run('hdfs://cluster/' + name) == payload[7:1031]
            assert requests[-1][1] == '/webhdfs/v1/' + name
            assert requests[-2][0] == 'namenode' and requests[-1][0] == 'datanode'
        assert run(offset=len(payload) - 1, length=1) == payload[-1:]
        assert json.loads(run(operation='status'))['FileStatus']['length'] == len(payload)
        for mode in ('missing', 'denied', 'short', 'overlong', 'loop', 'bad-redirect'):
            run('hdfs://cluster/' + mode, success=False)
        run('hdfs://cluster/huge', operation='status', success=False)
        count = len(requests)
        for uri in ['hdfs://other/file', 'hdfs://cluster/', 'hdfs://cluster/a/../b', 'hdfs://cluster/a//b',
                    'hdfs://cluster/a?op=DELETE', 'hdfs://user@cluster/file', 'hdfs://cluster:0/file',
                    'hdfs://cluster/a#b', 'hdfs://cluster/*', 'file:///tmp/file']:
            run(uri, success=False)
        for address in ['file:///tmp/a', endpoint + '/path', endpoint + '?x=y', 'http://user@localhost:123']:
            run(address=address, success=False)
        for offset, length in [(0, 0), (0, 8388609), (9223372036854775807, 1)]:
            run(offset=offset, length=length, success=False)
        assert len(requests) == count, 'invalid config/range dispatched request'
        with tempfile.TemporaryDirectory(prefix='cspark-hdfs-cancel-') as temp:
            for operation, path in [('cancel-range', 'stall-range'), ('cancel-status', 'stall-status')]:
                stall_marker = str(pathlib.Path(temp) / operation)
                stall_release = threading.Event()
                before = len(requests)
                try:
                    cancelled = subprocess.run([sys.argv[1], endpoint, 'cluster', 'hdfs://cluster/' + path, user,
                        operation, stall_marker, temp], capture_output=True, timeout=10)
                    assert cancelled.returncode == 0, cancelled.stderr
                    assert pathlib.Path(stall_marker).exists(), 'cancellation did not exercise active I/O'
                    assert len(requests) - before == (2 if operation == 'cancel-range' else 1), 'stopped copy sent a request'
                finally:
                    stall_release.set()

    if len(sys.argv) > 2:
        with tempfile.TemporaryDirectory(prefix='cspark-hdfs-bridge-') as temp:
            root = pathlib.Path(temp)
            fixture = root / 'fixture.parquet'
            subprocess.run([sys.argv[1], endpoint, 'cluster', 'hdfs://cluster/file', user, 'fixture', str(fixture), temp], check=True)
            payload = fixture.read_bytes()
            before = len(requests)
            result = subprocess.run([sys.argv[1], endpoint, 'cluster', 'hdfs://cluster/file', user, 'parquet',
                sys.argv[2], temp], capture_output=True, timeout=20)
            assert result.returncode == 0, result.stderr
            opens = [query for kind, path, query in requests[before:] if kind == 'datanode' and query['op'] == ['OPEN']]
            assert opens and any(int(query['offset'][0]) > 0 for query in opens), 'DuckDB did not issue range reads'
            assert all(int(query['length'][0]) <= 8388608 for query in opens)
            fileio = subprocess.run([sys.argv[1], endpoint, 'cluster', 'hdfs://cluster/file', user, 'fileio-parquet',
                sys.argv[2], str(root / 'fileio')], capture_output=True, timeout=20)
            assert fileio.returncode == 0, fileio.stderr
            for mode in ('directory', 'symlink', 'negative', 'string-length', 'bad-id', 'duplicate', 'changed', 'short'):
                modified = 123
                failed = subprocess.run([sys.argv[1], endpoint, 'cluster', 'hdfs://cluster/' + mode, user, 'parquet',
                    sys.argv[2], str(root / mode)],
                    capture_output=True, timeout=10)
                assert failed.returncode != 0, f'{mode} accepted as stable Parquet file'

            task = subprocess.run([sys.argv[1], endpoint, 'cluster', 'hdfs://cluster/file', user,
                'task', sys.argv[2], str(root / 'task')], capture_output=True, timeout=20)
            assert task.returncode == 0, task.stderr
            task_root = root / 'cancel-task'
            task_root.mkdir()
            stall_marker = str(task_root / 'cancel.started')
            stall_release = threading.Event()
            try:
                task = subprocess.run([sys.argv[1], endpoint, 'cluster', 'hdfs://cluster/stall-range', user,
                    'cancel-task', sys.argv[2], str(task_root)], capture_output=True, timeout=10)
                assert task.returncode == 0, task.stderr
                assert pathlib.Path(stall_marker).exists()
            finally:
                stall_release.set()

            stall_marker = str(root / 'cancel.started')
            stall_release = threading.Event()
            try:
                cancelled = subprocess.run([sys.argv[1], endpoint, 'cluster', 'hdfs://cluster/stall-range', user,
                    'cancel-bridge', sys.argv[2], str(root)], capture_output=True, timeout=10)
                assert cancelled.returncode == 0, cancelled.stderr
                assert pathlib.Path(stall_marker).exists()
            finally:
                stall_release.set()
    if len(sys.argv) > 2:
        with tempfile.TemporaryDirectory(prefix='cspark-hdfs-cli-') as temp:
            root = pathlib.Path(temp)
            payload = json.dumps({'format-version': 2, 'table-uuid': 'hdfs-table', 'current-schema-id': 0,
                'schemas': [{'schema-id': 0, 'type': 'struct', 'fields': [
                    {'id': 1, 'name': 'user_id', 'type': 'long', 'required': False},
                    {'id': 2, 'name': 'amount', 'type': 'long', 'required': False}]}], 'snapshots': []}).encode()
            uri = 'hdfs://cluster/table.metadata.json'
            helper = [sys.argv[1], endpoint, 'cluster', uri, user]
            subprocess.run(helper + ['catalog-fixture', sys.argv[2], temp], check=True, capture_output=True)
            executable = str(pathlib.Path(sys.argv[1]).parent / 'cspark')
            env = dict(os.environ, CSPARK_HDFS_ENDPOINT=endpoint, CSPARK_HDFS_AUTHORITY='cluster',
                CSPARK_HDFS_USER=user, CSPARK_EXTENSION_DIRECTORY=sys.argv[2])
            processes = []
            try:
                for name, args in [('catalog', ['catalog-serve', '127.0.0.1:0', str(root / 'catalog.sqlite')]),
                                   ('worker', ['serve', '127.0.0.1', '0'])]:
                    work = root / name
                    proc = subprocess.Popen([executable] + args + [str(work)],
                        env=dict(env, CSPARK_HDFS_USER=worker_user) if name == 'worker' else env,
                        stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
                    processes.append(proc)
                    deadline = time.monotonic() + 5
                    while not (work / 'endpoint').exists():
                        assert proc.poll() is None and time.monotonic() < deadline, f'{name} did not start'
                        time.sleep(.01)
                catalog = (root / 'catalog/endpoint').read_text().split()[0]
                worker = (root / 'worker/endpoint').read_text().split()[0]
                bound = root / 'storage-source.bound'
                bound.write_bytes(subprocess.run([executable, 'catalog-export', catalog, 'orders', 'hdfs', sys.argv[2], 'orders'], env=env, capture_output=True, check=True).stdout)
                count_plan = root / 'count.bound'
                subprocess.run([sys.argv[3], 'count-all', str(bound), str(count_plan)], env=env, check=True, capture_output=True)
                common = ['--catalog', catalog, '--catalog-table', 'orders', '--storage', 'hdfs',
                    '--extensions', sys.argv[2], '--historical-bound-plan', str(count_plan)]
                for command in ([executable, 'explain'] + common,
                                [executable, 'sql', str(root / 'query')] + common + ['--worker', worker],
                                [executable, 'catalog-backfill-references', catalog, 'orders', '1', sys.argv[2]]):
                    result = subprocess.run(command, env=env, capture_output=True, timeout=15)
                    assert result.returncode == 0, result.stderr
                subprocess.run(helper + ['check-empty-query', sys.argv[2], temp], check=True, capture_output=True)
                # Preserve revision 1's metadata while advancing the Catalog to a nonempty snapshot.
                objects['/webhdfs/v1/table.metadata.json'] = payload
                subprocess.run(helper + ['nonempty-fixture', sys.argv[2], temp], check=True, capture_output=True)
                metadata = json.loads(payload)
                metadata['current-snapshot-id'] = 42
                metadata['snapshots'] = [{'snapshot-id': 42, 'sequence-number': 1,
                    'timestamp-ms': 1700000000000, 'manifest-list': 'hdfs://cluster/list.avro', 'schema-id': 0}]
                objects['/webhdfs/v1/table2.metadata.json'] = json.dumps(metadata).encode()
                for name in ('data-0.parquet', 'data-1.parquet', 'manifest.avro', 'list.avro'):
                    objects['/webhdfs/v1/' + name] = (root / name).read_bytes()
                before = len(requests)
                current_bound = root / 'nonempty.bound'
                current_bound.write_bytes(subprocess.run([executable, 'catalog-export', catalog, 'orders', 'hdfs', sys.argv[2], 'orders'], env=env, capture_output=True, check=True).stdout)
                command = [executable, 'sql', str(root / 'nonempty')] + common[:-1] + [
                    str(current_bound), '--worker', worker]
                result = subprocess.run(command, env=env, capture_output=True, timeout=15)
                assert result.returncode == 0, result.stderr
                worker_opens = {path for kind, path, q in requests[before:]
                    if kind == 'datanode' and q['op'] == ['OPEN'] and q['user.name'] == [worker_user]}
                assert worker_opens == {'/webhdfs/v1/data-0.parquet', '/webhdfs/v1/data-1.parquet'}, worker_opens
                backfill = subprocess.run([executable, 'catalog-backfill-references', catalog, 'orders', '2', sys.argv[2]],
                    env=env, capture_output=True, timeout=15)
                assert backfill.returncode == 0, backfill.stderr
                subprocess.run(helper + ['check-nonempty-query', sys.argv[2], temp], check=True, capture_output=True)
                worker_short = True
                before = len(requests)
                try:
                    failed_command = command.copy(); failed_command[2] = str(root / 'failed-query')
                    failed = subprocess.run(failed_command, env=env, capture_output=True, timeout=15)
                    assert failed.returncode != 0 and not (root / 'failed-query/result.parquet').exists(), failed.stdout
                    assert any(q['user.name'] == [worker_user] and q['op'] == ['OPEN']
                        for _, _, q in requests[before:]), 'failure never reached Worker storage read'
                finally:
                    worker_short = False
                stall_marker = str(root / 'cancel-rpc.started')
                stall_release = threading.Event()
                worker_stall = True
                try:
                    rpc = subprocess.run([sys.argv[1], endpoint, 'cluster', 'hdfs://cluster/data-0.parquet', user,
                        'cancel-rpc', worker, temp], capture_output=True, timeout=10)
                    assert rpc.returncode == 0, rpc.stderr
                    assert pathlib.Path(stall_marker).exists()
                finally:
                    worker_stall = False
                    stall_release.set()
                recovered_command = command.copy(); recovered_command[2] = str(root / 'recovered')
                recovered = subprocess.run(recovered_command, env=env, capture_output=True, timeout=15)
                assert recovered.returncode == 0, recovered.stderr
                subprocess.run(helper + ['check-recovered-query', sys.argv[2], temp], check=True, capture_output=True)
                before = len(requests)
                rejected = subprocess.run([executable, 'insert', str(root / 'unsupported'), '--storage', 'hdfs'],
                    env=env, capture_output=True, timeout=5)
                assert rejected.returncode != 0 and b'HDFS INSERT is not supported' in rejected.stderr
                assert len(requests) == before and not (root / 'unsupported').exists()
            finally:
                for proc in processes:
                    proc.terminate()
                for proc in processes:
                    try:
                        proc.wait(timeout=5)
                    except subprocess.TimeoutExpired:
                        proc.kill(); proc.wait()
    print('PASS WebHDFS range bridge and Parquet fault checks' if len(sys.argv) > 2 else 'PASS native WebHDFS transport and failure handling')
finally:
    for node, thread in [(nn, nn_thread), (dn, dn_thread)]:
        node.shutdown(); node.server_close(); thread.join()
