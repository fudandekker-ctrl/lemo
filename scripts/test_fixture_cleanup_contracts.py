import threading
"""Successful test cleanup and preservation boundaries; no database required."""
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from test_fixture_cleanup import cleanup_frontend


class CleanupContracts(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name).resolve()
        self.frontend = self.root / 'frontend'
        self.data = self.frontend / 'data'
        self.modules = self.frontend / 'modules'
        self.data.mkdir(parents=True)
        self.modules.mkdir()
        (self.data / 'PG_VERSION').write_text('17\n')
        (self.data / 'postgresql.conf').write_text('port=55432\n')
        (self.data / 'rows').write_bytes(b'test rows')
        (self.modules / 'cspark_pg.so').write_bytes(b'module')
        (self.frontend / 'postgres.log').write_text('diagnostic\n')
        (self.root / 'result.json').write_text('{"status":"passed"}')

    def clean(self, succeeded=True):
        cleanup_frontend(self.root, self.frontend, succeeded=succeeded)

    def test_success_removes_bulk_and_preserves_diagnostics(self):
        self.clean()
        self.assertFalse(self.data.exists())
        self.assertFalse(self.modules.exists())
        self.assertEqual((self.frontend / 'retained-config/postgresql.conf').read_text(), 'port=55432\n')
        self.assertEqual((self.frontend / 'postgres.log').read_text(), 'diagnostic\n')
        self.assertTrue((self.root / 'result.json').is_file())
        self.assertTrue(json.loads((self.frontend / 'fixture-cleanup.json').read_text())['complete'])

    def test_failure_keeps_complete_scene(self):
        self.clean(False)
        self.assertTrue((self.data / 'rows').is_file())
        self.assertTrue((self.modules / 'cspark_pg.so').is_file())
        self.assertFalse((self.frontend / 'fixture-cleanup.json').exists())

    def test_postmaster_marker_prevents_deletion(self):
        (self.data / 'postmaster.pid').write_text('123\n')
        with self.assertRaises(RuntimeError):
            self.clean()
        self.assertTrue((self.data / 'rows').is_file())
        self.assertTrue(self.modules.exists())

    def test_outside_frontend_is_rejected(self):
        with self.assertRaises(ValueError):
            cleanup_frontend(self.root / 'other', self.frontend, succeeded=True)
        self.assertTrue(self.data.exists())

    def test_symlink_data_is_rejected(self):
        saved = self.frontend / 'saved-data'
        self.data.rename(saved)
        self.data.symlink_to(saved, target_is_directory=True)
        with self.assertRaises(ValueError):
            self.clean()
        self.assertTrue((saved / 'rows').is_file())

    def test_missing_pg_identity_keeps_data(self):
        (self.data / 'PG_VERSION').unlink()
        with self.assertRaises(ValueError):
            self.clean()
        self.assertTrue((self.data / 'rows').is_file())

    def test_deletion_error_stops_and_records_incomplete_cleanup(self):
        with patch('test_fixture_cleanup.shutil.rmtree', side_effect=OSError('busy')):
            with self.assertRaises(OSError):
                self.clean()
        self.assertTrue(self.data.exists())
        self.assertTrue(self.modules.exists())
        self.assertFalse(json.loads((self.frontend / 'fixture-cleanup.json').read_text())['complete'])

    def test_real_hdfs_log_failure_does_not_skip_owned_container_cleanup(self):
        from hdfs_real_fixture import RealHdfsFixture
        fixture = RealHdfsFixture.__new__(RealHdfsFixture)
        fixture.root, fixture.owner = self.root, 'owned-test'
        fixture.closed, fixture.server = False, None
        fixture.create_release = threading.Event()
        fixture.gc_read_release = threading.Event()
        fixture.created, fixture.requests, fixture.report = ['owned-nn', 'owned-dn'], [], {}
        fixture.guard_before = 'unchanged'
        fixture.inspect_guards = lambda: 'unchanged'
        calls = []
        class Remote:
            def run(self, args, **kwargs):
                calls.append(args)
                if args[1] == 'inspect':
                    return 'owned-test\n'
                if args[1] == 'logs':
                    raise TimeoutError('injected log collection timeout')
                return ''
        fixture.remote = Remote()
        with self.assertRaises(AssertionError):
            fixture.close()
        self.assertEqual([c[3] for c in calls if c[1] == 'rm'], ['owned-dn', 'owned-nn'])
        self.assertEqual(len(fixture.report['cleanup_errors']), 2)

    def test_real_hdfs_cleanup_never_removes_foreign_owner(self):
        from hdfs_real_fixture import RealHdfsFixture
        fixture = RealHdfsFixture.__new__(RealHdfsFixture)
        fixture.root, fixture.owner = self.root, 'owned-test'
        fixture.closed, fixture.server = False, None
        fixture.create_release = threading.Event()
        fixture.gc_read_release = threading.Event()
        fixture.created, fixture.requests, fixture.report = ['replaced-nn'], [], {}
        fixture.guard_before = 'unchanged'
        fixture.inspect_guards = lambda: 'unchanged'
        calls = []
        class Remote:
            def run(self, args, **kwargs):
                calls.append(args)
                return 'foreign-test\n'
        fixture.remote = Remote()
        with self.assertRaises(AssertionError):
            fixture.close()
        self.assertEqual([c for c in calls if c[1] == 'rm'], [])


class UpstreamConnectionContracts(unittest.TestCase):
    def test_reuse_close_and_unknown_write_are_not_replayed(self):
        import http.client
        import http.server
        import urllib.parse
        from hdfs_real_fixture import _UpstreamConnections
        seen = []
        class Handler(http.server.BaseHTTPRequestHandler):
            protocol_version = 'HTTP/1.1'
            disable_nagle_algorithm = True

            def log_message(self, *_):
                pass

            def serve(self):
                body = self.rfile.read(int(self.headers.get('Content-Length', '0')))
                seen.append((self.command, self.path, self.client_address, body))
                if self.path.startswith('/lost'):
                    self.close_connection = True
                    return
                data = self.path.encode() + body
                self.send_response(200)
                self.send_header('Content-Length', str(len(data)))
                if self.path.startswith('/close'):
                    self.send_header('Connection', 'close')
                self.end_headers()
                self.wfile.write(data)

            do_GET = do_PUT = serve

        server = http.server.ThreadingHTTPServer(('127.0.0.1', 0), Handler)
        server.daemon_threads = True
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        pool = _UpstreamConnections()
        try:
            def request(path, method='GET', body=b''):
                return pool.request(urllib.parse.urlsplit(
                    f'http://127.0.0.1:{server.server_port}' + path), method, body)
            self.assertEqual(request('/first')[2], b'/first?')
            self.assertFalse(pool.reused)
            self.assertEqual(request('/second', 'PUT', b'payload')[2], b'/second?payload')
            self.assertTrue(pool.reused)
            self.assertEqual(seen[0][2], seen[1][2])
            request('/close')
            request('/fresh')
            self.assertFalse(pool.reused)
            self.assertNotEqual(seen[2][2], seen[3][2])
            with self.assertRaises(http.client.RemoteDisconnected):
                request('/lost', 'PUT', b'only-once')
            self.assertEqual(sum(item[1].startswith('/lost') for item in seen), 1)
            self.assertEqual(request('/recovered')[2], b'/recovered?')
            self.assertFalse(pool.reused)
            self.assertNotEqual(seen[-2][2], seen[-1][2])
        finally:
            pool.close()
            server.shutdown()
            server.server_close()
            thread.join()
        self.assertEqual(pool.connections, {})


if __name__ == '__main__':
    unittest.main()
