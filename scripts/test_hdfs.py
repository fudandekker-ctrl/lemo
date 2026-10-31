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

            task = subprocess.run([sys.argv[1], endpoint, 'cluster', 'hdfs://cluster/file', user,
                'native-task', sys.argv[2], str(root / 'native-task')], capture_output=True, timeout=20)
            assert task.returncode == 0, task.stderr
            task_root = root / 'cancel-native-task'
            task_root.mkdir()
            stall_marker = str(task_root / 'cancel.started')
            stall_release = threading.Event()
            try:
                task = subprocess.run([sys.argv[1], endpoint, 'cluster', 'hdfs://cluster/stall-range', user,
                    'cancel-native-task', sys.argv[2], str(task_root)], capture_output=True, timeout=10)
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
