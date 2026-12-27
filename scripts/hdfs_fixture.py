"""Test-only WebHDFS byte service; no Hadoop cluster or production client code."""
import http.server
from unittest.mock import patch
import os
import hashlib
import json
from pathlib import Path
import threading
import urllib.parse


def fixture_path(root, uri):
    parsed = urllib.parse.urlsplit(uri)
    assert parsed.scheme == 'hdfs' and parsed.netloc == 'warehouse'
    relative = Path(parsed.path.lstrip('/'))
    assert '..' not in relative.parts
    return root / relative


def configure_hdfs_oracle(resolve):
    from pyiceberg.io.pyarrow import PyArrowFileIO
    original_parse = PyArrowFileIO.parse_location

    def parse_location(uri, properties={}):
        if uri.startswith('hdfs://'):
            return 'file', '', str(resolve(uri))
        return original_parse(uri, properties)

    # Only the test transport mapping changes; PyIceberg parses the actual
    # unchanged standard metadata/Avro and Parquet with canonical HDFS URIs.
    PyArrowFileIO.parse_location = staticmethod(parse_location)


class HdfsFixture:
    def __init__(self, root):
        self.root = Path(root)
        self.root.mkdir()
        self.requests = []
        self.pause_create = False
        self.create_entered = threading.Event()
        self.create_release = threading.Event()
        self.fail_after_create = False
        self.fail_after_delete = False
        self.unconfirmed_missing = None
        self.fail_status_path = None
        self.failed_status_paths = []
        self.metadata_parquet_footer_offsets = {}
        self.pause_gc_path = None
        self.gc_read_entered = threading.Event()
        self.gc_read_release = threading.Event()
        self.uncertain_path = None
        self.metadata_fault = None
        self.metadata_fault_paths = []
        fixture = self

        class Handler(http.server.BaseHTTPRequestHandler):
            protocol_version = 'HTTP/1.1'
            # Header and small body are separate writes; avoid artificial delayed-ACK stalls.
            disable_nagle_algorithm = True

            def log_message(self, *_):
                pass

            def parse(self):
                url = urllib.parse.urlsplit(self.path)
                query = urllib.parse.parse_qs(url.query)
                path = urllib.parse.unquote(url.path)
                assert path.startswith('/webhdfs/v1/')
                logical = path[len('/webhdfs/v1'):]
                assert '..' not in logical.split('/')
                fixture.requests.append((self.command, logical, query))
                return fixture.root / logical.lstrip('/'), logical, query

            def reply(self, status, body=b'', location=None):
                self.send_response(status)
                self.send_header('Content-Length', str(len(body)))
                if location:
                    self.send_header('Location', location)
                self.end_headers()
                try:
                    self.wfile.write(body)
                except (BrokenPipeError, ConnectionResetError):
                    pass

            def do_GET(self):
                path, logical, query = self.parse()
                if query.get('op') == ['GETFILESTATUS'] and logical == fixture.fail_status_path:
                    fixture.fail_status_path = None
                    fixture.failed_status_paths.append(logical)
                    return self.reply(503)
                if query.get('op') == ['OPEN'] and logical == fixture.pause_gc_path:
                    fixture.pause_gc_path = None
                    fixture.gc_read_entered.set()
                    assert fixture.gc_read_release.wait(10), 'GC read isolation gate timeout'
                if query.get('op') == ['LISTSTATUS'] and path.is_dir():
                    entries = [{'pathSuffix': p.name, 'type': 'DIRECTORY' if p.is_dir() else 'FILE'}
                               for p in path.iterdir()]
                    return self.reply(200, json.dumps({'FileStatuses': {'FileStatus': entries}}).encode())
                if not path.is_file():
                    if logical == fixture.unconfirmed_missing:
                        return self.reply(404)
                    return self.reply(404, b'{"RemoteException":{"javaClassName":"java.io.FileNotFoundException"}}')
                if query['op'] == ['GETFILESTATUS']:
                    info = path.stat()
                    # This byte fixture has no Hadoop inode namespace. Use the
                    # unbound size/SHA path; real HDFS exercises inode deletion.
                    return self.reply(200, json.dumps({'FileStatus': {'type': 'FILE', 'length': info.st_size,
                        'modificationTime': info.st_mtime_ns // 1000000}}).encode())
                assert query['op'] == ['OPEN']
                with path.open('rb') as source:
                    if query.get('user.name') == ['metadata-user'] and '/data/' in logical:
                        # Keep validation evidence even when later table maintenance removes this file.
                        size = source.seek(0, 2)
                        if size >= 12:
                            source.seek(-8, 2)
                            trailer = source.read(8)
                            footer_begin = size - 8 - int.from_bytes(trailer[:4], 'little')
                            if trailer[4:] == b'PAR1' and footer_begin >= 4:
                                fixture.metadata_parquet_footer_offsets[logical] = footer_begin
                    source.seek(int(query.get('offset', ['0'])[0]))
                    data = source.read(int(query.get('length', [str(path.stat().st_size)])[0]))
                self.reply(200, data)

            def do_PUT(self):
                path, logical, query = self.parse()
                assert query['op'] == ['CREATE'] and query['overwrite'] == ['false']
                if query.get('data') != ['1']:
                    return self.reply(307, location=fixture.endpoint + self.path + '&data=1')
                data = self.rfile.read(int(self.headers['Content-Length']))
                path.parent.mkdir(parents=True, exist_ok=True)
                metadata_fault = fixture.metadata_fault if '/metadata/' in logical else None
                if metadata_fault:
                    fixture.metadata_fault_paths.append(logical)
                if metadata_fault == 'exists':
                    # Simulate another creator winning the atomic CREATE race.
                    with path.open('xb') as out:
                        out.write(b'existing immutable object')
                try:
                    with path.open('xb') as out:
                        out.write(data[:len(data)//2] if metadata_fault == 'close' else data)
                except FileExistsError:
                    return self.reply(409)
                if metadata_fault == 'close':
                    return self.reply(500)  # Failed stream close cannot acknowledge the object.
                if metadata_fault == 'lost':
                    return self.reply(503)  # Stored and closed, but no successful response delivered.
                lose_reply = fixture.fail_after_create and logical.endswith('.parquet')
                if lose_reply: fixture.fail_after_create = False
                if (fixture.pause_create and logical.endswith('.parquet')
                        and getattr(fixture, 'pause_create_path_fragment', '') in logical):
                    fixture.create_entered.set()
                    assert fixture.create_release.wait(25), "CREATE cancellation gate timeout"
                if lose_reply:
                    fixture.uncertain_path = logical
                    return self.reply(503)
                self.reply(201)

            def do_DELETE(self):
                path, _, query = self.parse()
                assert query['op'] == ['DELETE'] and query['recursive'] == ['false']
                existed = path.is_file()
                if existed:
                    path.unlink()
                if fixture.fail_after_delete and existed:
                    fixture.fail_after_delete = False
                    return self.reply(503)
                self.reply(200, json.dumps({'boolean': existed}).encode())

        self.server = http.server.ThreadingHTTPServer(('127.0.0.1', 0), Handler)
        self.server.daemon_threads = True
        self.endpoint = 'http://127.0.0.1:' + str(self.server.server_port)
        # shutdown() waits for the accept loop's next poll when the fixture is idle.
        self.thread = threading.Thread(
            target=self.server.serve_forever, kwargs={'poll_interval': 0.05}, daemon=True,
        )
        self.thread.start()

    def storage_environment(self):
        return dict(LEMO_METADATA_WAREHOUSE_URI='hdfs://warehouse/tables',
                    LEMO_STORAGE_HDFS_AUTHORITY='warehouse', LEMO_STORAGE_HDFS_USER='fixture',
                    LEMO_STORAGE_HDFS_WEB_ENDPOINT=self.endpoint,
                    LEMO_STORAGE_HDFS_READ_BACKEND='webhdfs',
                    LEMO_STORAGE_HDFS_RESULT_WRITE_BACKEND='webhdfs',
                    LEMO_STORAGE_HDFS_TABLE_WRITE_BACKEND='webhdfs')

    def stage(self, source):
        source = Path(source)
        prefix = hashlib.sha256(str(source.resolve().parent).encode()).hexdigest()
        uri = f'hdfs://warehouse/input/{prefix}/{source.name}'
        path = self.path(uri)
        path.parent.mkdir(exist_ok=True, parents=True)
        path.write_bytes(source.read_bytes())
        return uri

    def path(self, uri):
        return fixture_path(self.root, uri)

    def close(self):
        self.create_release.set()
        self.gc_read_release.set()
        self.server.shutdown()
        self.server.server_close()
        self.thread.join()


def install_warehouse(stack, root):
    fixture = HdfsFixture(root / 'internal-hdfs')
    stack.callback(fixture.close)
    stack.enter_context(patch.dict(os.environ, fixture.storage_environment()))
    return fixture


if __name__ == '__main__':
    import subprocess
    import sys
    import tempfile

    # Native test writers and the independent DuckDB oracle own the fixture
    # bytes. Metadata, Master and Worker see only the WebHDFS endpoint.
    with tempfile.TemporaryDirectory(prefix='lemo-ndv-hdfs-') as directory:
        warehouse = HdfsFixture(Path(directory) / 'hdfs')
        try:
            result = subprocess.run(sys.argv[1:], env=dict(os.environ, **warehouse.storage_environment(),
                                                          LEMO_TEST_HDFS_ROOT=str(warehouse.root)))
        finally:
            warehouse.close()
        sys.exit(result.returncode)
