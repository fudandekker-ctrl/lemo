#!/usr/bin/env python3
"""Fixed-snapshot planning with a gated WebHDFS peer; no HDFS cluster claim."""
import contextlib
import http.server
import json
import pathlib
import subprocess
import sys
import tempfile
import threading
import time
import urllib.parse

UUID = '11111111-1111-1111-1111-111111111111'


def number(value):
    # Avro fixture primitives, confined to these fixed schemas.
    value = (value << 1) ^ (value >> 63)
    result = bytearray()
    while value > 127:
        result.append((value & 127) | 128)
        value >>= 7
    return bytes(result + bytes([value]))


def text(value):
    value = value.encode()
    return number(len(value)) + value


def avro(schema, records):
    sync = b'lemo-fixture-001'
    assert len(sync) == 16
    metadata = {'avro.schema': json.dumps(schema), 'avro.codec': 'null'}
    header = b'Obj\x01' + number(len(metadata))
    for key, value in metadata.items():
        header += text(key) + text(value)
    header += number(0) + sync
    return header + (number(len(records)) + number(sum(map(len, records))) + b''.join(records) + sync if records else b'')


def fixtures(prefix):
    fields = [{'id': 1, 'name': 'value', 'type': 'long', 'required': False}]
    def metadata(location, snapshots):
        return json.dumps({'format-version': 2, 'table-uuid': UUID, 'location': location,
                           'current-schema-id': 1, 'schemas': [{'schema-id': 1, 'fields': fields}],
                           'partition-specs': [{'spec-id': 0, 'fields': []}], 'default-spec-id': 0,
                           'current-snapshot-id': 11 if snapshots else -1, 'snapshots': snapshots}).encode()
    list_schema = {'type': 'record', 'name': 'manifest_list', 'fields': [
        {'name': 'manifest_path', 'type': 'string'}, {'name': 'content', 'type': 'int'}]}
    entry_schema = {'type': 'record', 'name': 'manifest_entry', 'fields': [
        {'name': 'status', 'type': 'int'}, {'name': 'data_file', 'type': {
            'type': 'record', 'name': 'data_file', 'fields': [
                {'name': 'content', 'type': 'int'}, {'name': 'file_path', 'type': 'string'},
                {'name': 'file_format', 'type': 'string'}, {'name': 'file_size_in_bytes', 'type': 'long'},
                {'name': 'record_count', 'type': 'long'}]}}]}
    return {
        '/table/metadata/v1.json': metadata(prefix + '/table', [
            {'snapshot-id': 11, 'manifest-list': prefix + '/table/metadata/list.avro'}]),
        '/independent/metadata/v1.json': metadata(prefix + '/independent', []),
        '/table/metadata/list.avro': avro(list_schema, [text(prefix + '/table/metadata/' + name) + number(0)
                                                     for name in ('a.avro', 'b.avro')]),
        '/table/metadata/a.avro': avro(entry_schema, [number(1) + number(0) +
            text(prefix + '/table/data/data.parquet') + text('PARQUET') + number(123) + number(7)]),
        '/table/metadata/b.avro': avro(entry_schema, []),
    }


class Server(http.server.ThreadingHTTPServer):
    daemon_threads = True


def run_case(binary, extensions, root, stage):
    objects = fixtures('hdfs://cluster')
    local = root / 'local'
    for name, body in fixtures('file://' + str(local)).items():
        path = local / name.lstrip('/')
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(body)
    requests = []
    class Handler(http.server.BaseHTTPRequestHandler):
        protocol_version = 'HTTP/1.1'
        def log_message(self, *args):
            pass
        def respond(self, code, body=b'', location=None):
            self.send_response(code)
            self.send_header('Content-Length', str(len(body)))
            if location:
                self.send_header('Location', location)
            self.end_headers()
            with contextlib.suppress(BrokenPipeError, ConnectionResetError):
                self.wfile.write(body)
        def do_GET(self):
            parsed = urllib.parse.urlsplit(self.path)
            query = urllib.parse.parse_qs(parsed.query)
            data = parsed.path.startswith('/data/')
            path = parsed.path.removeprefix('/data') if data else parsed.path.removeprefix('/webhdfs/v1')
            op = query.get('op', [''])[0]
            normal = (root / "normal").exists()
            requests.append((path, op, data, normal))
            if query.get('user.name') != ['reader'] or path not in objects:
                return self.respond(404)
            blocked = ((stage == 'metadata-stat' and path.endswith('table/metadata/v1.json') and op == 'GETFILESTATUS') or
                       (stage == 'metadata-read' and path.endswith('table/metadata/v1.json') and data) or
                       (stage == 'manifest-list' and path.endswith('/list.avro') and data) or
                       (stage == 'manifest-entry' and path.endswith('/a.avro') and data))
            if blocked and not normal:
                (root / 'entered').write_text('entered')
                until = time.monotonic() + 15
                while not (root / 'backend-release').exists() and time.monotonic() < until:
                    time.sleep(.005)
            if op == 'GETFILESTATUS':
                return self.respond(200, json.dumps({'FileStatus': {'type': 'FILE', 'length': len(objects[path]),
                    'modificationTime': 123, 'fileId': 99}}).encode())
            if op != 'OPEN':
                return self.respond(400)
            if not data:
                return self.respond(307, location=f'http://127.0.0.1:{self.server.server_port}/data{path}?{parsed.query}')
            offset, length = int(query['offset'][0]), int(query['length'][0])
            self.respond(200, objects[path][offset:offset + length])
    server = Server(('127.0.0.1', 0), Handler)
    worker = threading.Thread(target=server.serve_forever, daemon=True)
    worker.start()
    try:
        result = subprocess.run([binary, f'http://127.0.0.1:{server.server_port}', extensions, str(root)],
                                capture_output=True, text=True, timeout=20)
        assert result.returncode == 0, f'{stage}: {result.stdout}\n{result.stderr}'
        assert (root / 'entered').exists(), f'{stage}: stalled IO was not exercised'
        assert not any(path.endswith('/b.avro') for path, _, _, normal in requests if not normal), 'cancelled scan opened a later manifest'
        if stage in ('metadata-stat', 'metadata-read'):
            assert not any(path.endswith('.avro') for path, _, _, normal in requests if not normal), 'cancelled metadata read continued to manifest list'
        print(f'PASS {stage}: client exited with backend held; independent scan and read cleanup completed')
    finally:
        (root / 'backend-release').write_text('release')
        server.shutdown()
        server.server_close()
        worker.join()


def main():
    assert len(sys.argv) == 3, 'expected binary extensions'
    with tempfile.TemporaryDirectory(prefix='lemo-manifest-cancel-') as directory:
        for stage in ('metadata-stat', 'metadata-read', 'manifest-list', 'manifest-entry'):
            root = pathlib.Path(directory).resolve() / stage
            root.mkdir()
            run_case(sys.argv[1], sys.argv[2], root, stage)


if __name__ == '__main__':
    main()
