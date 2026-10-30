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


if __name__ == '__main__':
    unittest.main()
