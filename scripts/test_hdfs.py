#!/usr/bin/env python3
"""Contract test for native WebHDFS reads; this is not an HDFS cluster."""
import http.server
import json
import pathlib
import tempfile
import subprocess
import sys
import threading
import urllib.parse
import os
import time

# This fixture qualifies the retained WebHDFS upload compatibility path.
os.environ["CSPARK_HDFS_RESULT_WRITE"] = "webhdfs"
payload = bytes(range(256)) * 32
requests = []
connections = []
objects = {}
worker_short = False
worker_stall = False
worker_user = "worker-direct-reader"
user = 'reader &测试=1'
modified = 123
stall_marker = None
stall_release = threading.Event()
result_marker = None
result_release = None
master_delay_done = False
class Node(http.server.BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"
    def setup(self):
        super().setup()
        import socket
        self.connection.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        connections.append(self.server.kind)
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
        if path.startswith('/webhdfs/v1/query-results/') and path not in objects:
            return self.respond(404)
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
            status = {'type': 'FILE', 'length': len(file_bytes), 'modificationTime': 123 if mode == 'changed-id' else modified, 'fileId': modified if mode == 'changed-id' else 99}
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
            if mode == 'no-id':
                del status['fileId']
            if mode == 'null-id':
                status['fileId'] = None
            if mode == 'float-length':
                status['length'] = float(len(payload))
            if mode == 'overflow-length':
                status['length'] = 9223372036854775808
            if mode == 'missing-time':
                del status['modificationTime']
            if mode == 'negative-time':
                status['modificationTime'] = -1
            data = json.dumps({'FileStatus': status}).encode()
            if mode == 'duplicate':
                data = data.replace(b'"length":', ('"length": %d, "length":' % len(file_bytes)).encode())
            if mode == 'duplicate-root':
                data = b'{"FileStatus":' + json.dumps(status).encode() + b',' + data[1:]
            if mode == 'duplicate-escaped':
                data = data.replace(b'"length":', ('"l\\u0065ngth": %d, "length":' % len(file_bytes)).encode())
            if mode == 'trailing-json':
                data += b'{}'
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
        if mode in ('changed', 'changed-id'):
            modified += 1
        self.respond(200, data)
    def do_PUT(self):
        global master_delay_done
        parsed = urllib.parse.urlsplit(self.path)
        path = urllib.parse.unquote(parsed.path)
        query = urllib.parse.parse_qs(parsed.query)
        assert query['op'] == ['CREATE'] and query['overwrite'] == ['false']
        if self.server.kind == 'namenode':
            return self.respond(307, location=f'http://127.0.0.1:{dn.server_port}' + self.path)
        if path in objects:
            return self.respond(403)
        data = self.rfile.read(int(self.headers['Content-Length']))
        if '/query-results/' in path and ('q' + b'remote-result-'.hex()) not in path and not master_delay_done:
            master_delay_done = True
            time.sleep(3.2)
        if ('q' + b'remote-result-cancel'.hex()) in path:
            pathlib.Path(result_marker).touch()
            pathlib.Path(result_marker + '.' + path.rsplit('/', 1)[-1]).touch()
            deadline = time.monotonic() + 8
            while not pathlib.Path(result_release).exists() and time.monotonic() < deadline:
                time.sleep(0.01)
        objects[path] = data
        if path.endswith('/stall-create'):
            pathlib.Path(stall_marker).touch()
            stall_release.wait(5)
        return self.respond(201)
    def do_DELETE(self):
        parsed = urllib.parse.urlsplit(self.path)
        path = urllib.parse.unquote(parsed.path)
        query = urllib.parse.parse_qs(parsed.query)
        assert query['op'] == ['DELETE'] and query['recursive'] == ['false']
        if path.endswith('/deny-delete'):
            return self.respond(403)
        existed = objects.pop(path, None) is not None
        return self.respond(200, json.dumps({'boolean': existed}).encode())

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
    with tempfile.TemporaryDirectory(prefix='cspark-hdfs-results-') as directory:
        source = pathlib.Path(directory) / 'source'
        source.write_bytes(payload)
        def result_operation(operation, name, expected=True, marker='unused'):
            result = subprocess.run([sys.argv[1], endpoint, 'cluster', 'hdfs://cluster/' + name, user,
                                     operation, str(source), marker], capture_output=True, timeout=10)
            assert (result.returncode == 0) == expected, result.stderr
        result_operation('result-create', 'created')
        assert objects['/webhdfs/v1/created'] == payload
        result_operation('result-create', 'created', False)
        assert objects['/webhdfs/v1/created'] == payload
        result_operation('result-delete', 'created')
        assert '/webhdfs/v1/created' not in objects
        objects['/webhdfs/v1/deny-delete'] = payload
        result_operation('result-delete', 'deny-delete', False)
        assert objects.pop('/webhdfs/v1/deny-delete') == payload
        stall_marker = str(pathlib.Path(directory) / 'create.started')
        stall_release = threading.Event()
        try:
            result_operation('cancel-result-create', 'stall-create', marker=stall_marker)
            assert pathlib.Path(stall_marker).exists()
        finally:
            stall_release.set()
        objects.pop('/webhdfs/v1/stall-create', None)
        result_marker = str(pathlib.Path(directory) / 'result.started')
        result_release = str(pathlib.Path(directory) / 'result.release')
        result_env = dict(os.environ, CSPARK_STORAGE_MODE='cluster', CSPARK_RESULT_ROOT='hdfs://cluster/query-results',
                          CSPARK_HDFS_ENDPOINT=endpoint, CSPARK_HDFS_AUTHORITY='cluster', CSPARK_HDFS_USER=user,
                          CSPARK_TEST_RESULT_MARKER=result_marker, CSPARK_TEST_RESULT_RELEASE=result_release)
        result = subprocess.run([sys.argv[1], endpoint, 'cluster', 'hdfs://cluster/result', user,
                                 'query-result', 'unused', directory], env=result_env, capture_output=True, timeout=20)
        assert result.returncode == 0, result.stderr
        assert not any('/query-results/' in path for path in objects), 'HDFS result files leaked'
    if len(sys.argv) == 2:
        assert run(operation='fileio-metadata') == payload
        for mode in ('oversize-metadata', 'empty-metadata', 'directory', 'duplicate', 'duplicate-root', 'duplicate-escaped', 'null-id', 'float-length', 'overflow-length', 'missing-time', 'negative-time', 'trailing-json'):
            before = len(requests)
            run('hdfs://cluster/' + mode, operation='fileio-metadata', success=False)
            assert not any(q['op'] == ['OPEN'] for _, _, q in requests[before:]), 'invalid metadata was downloaded'
        for mode in ('changed', 'changed-id', 'short'):
            run('hdfs://cluster/' + mode, operation='fileio-metadata', success=False)
        before = len(requests)
        run('hdfs://other/file', operation='fileio-metadata', success=False)
        assert len(requests) == before, 'cross-namespace metadata was requested'
        for name in ['file', "quoted' space", '中文', '%2F-literal']:
            assert run('hdfs://cluster/' + name) == payload[7:1031]
            assert requests[-1][1] == '/webhdfs/v1/' + name
            assert requests[-2][0] == 'namenode' and requests[-1][0] == 'datanode'
        assert run(offset=len(payload) - 1, length=1) == payload[-1:]
        before_connections = len(connections)
        before_requests = len(requests)
        assert run(operation='reuse-session') == b'PASS reused read session\n'
        assert len(requests) - before_requests == 41
        assert len(connections) - before_connections == 3, 'shared session or independent NN connection not reused'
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
                    assert len(requests) - before == (3 if operation == 'cancel-range' else 2), 'cancelled/queued copy dispatched beyond the independent control request'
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
            no_id = subprocess.run([sys.argv[1], endpoint, 'cluster', 'hdfs://cluster/no-id', user, 'parquet',
                sys.argv[2], str(root / 'no-id')], capture_output=True, timeout=10)
            assert no_id.returncode == 0, no_id.stderr
            fileio = subprocess.run([sys.argv[1], endpoint, 'cluster', 'hdfs://cluster/file', user, 'fileio-parquet',
                sys.argv[2], str(root / 'fileio')], capture_output=True, timeout=20)
            assert fileio.returncode == 0, fileio.stderr
            for mode in ('directory', 'symlink', 'negative', 'string-length', 'bad-id', 'duplicate', 'changed', 'changed-id', 'short'):
                modified = 123
                failed = subprocess.run([sys.argv[1], endpoint, 'cluster', 'hdfs://cluster/' + mode, user, 'parquet',
                    sys.argv[2], str(root / mode)],
                    capture_output=True, timeout=10)
                assert failed.returncode != 0, f'{mode} accepted as stable Parquet file'

            native = subprocess.run([sys.argv[1], endpoint, 'cluster', 'hdfs://cluster/file', user,
                'native-parquet', sys.argv[2], str(root / 'native')], capture_output=True, timeout=20)
            assert native.returncode == 0, native.stderr
            for mode in ('directory', 'symlink', 'negative', 'string-length', 'bad-id', 'duplicate', 'duplicate-root',
                         'duplicate-escaped', 'null-id', 'float-length', 'overflow-length', 'missing-time',
                         'negative-time', 'trailing-json', 'changed', 'changed-id', 'short'):
                modified = 123
                native = subprocess.run([sys.argv[1], endpoint, 'cluster', 'hdfs://cluster/' + mode, user,
                    'native-parquet', sys.argv[2], str(root / ('native-' + mode))], capture_output=True, timeout=10)
                assert native.returncode != 0, f'{mode} accepted by native HDFS filesystem'
            modified = 123
            native_root = root / 'native-cancel'
            native_root.mkdir()
            stall_marker = str(native_root / 'cancel.started')
            stall_release = threading.Event()
            try:
                native = subprocess.run([sys.argv[1], endpoint, 'cluster', 'hdfs://cluster/stall-range', user,
                    'native-cancel', sys.argv[2], str(native_root)], capture_output=True, timeout=15)
                assert native.returncode == 0, native.stderr
                assert pathlib.Path(stall_marker).exists()
            finally:
                stall_release.set()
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
    print('PASS WebHDFS range bridge and Parquet fault checks' if len(sys.argv) > 2 else 'PASS native WebHDFS transport and failure handling')
finally:
    for node, thread in [(nn, nn_thread), (dn, dn_thread)]:
        node.shutdown(); node.server_close(); thread.join()
