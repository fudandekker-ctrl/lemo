"""Explicit operator-owned S3 cancellation experiment; never part of default suites."""
import json
import os
from pathlib import Path
import subprocess
import sys
import unittest

ROOT = Path(__file__).resolve().parents[1]


class RemoteS3Cancellation(unittest.TestCase):
    def test_stalled_backend(self):
        config = json.loads(Path(os.environ['LEMO_S3_CANCEL_REMOTE_CONFIG']).read_text())
        directory = (ROOT / config['output']).resolve()
        self.assertTrue(directory.is_relative_to((ROOT / 'runs').resolve()))
        driver = (directory / config['driver']).resolve()
        self.assertTrue(driver.is_relative_to(directory))
        subprocess.run([os.environ.get('LEMO_REMOTE_E2E_DRIVER_PYTHON', sys.executable), str(driver)], cwd=ROOT, check=True)
        report = json.loads((directory / 'comparison.json').read_text())
        self.assertEqual(report['status'], 'complete')
        self.assertEqual(report['source_sha256'], config['source_sha256'])
        self.assertTrue(report['backend_still_paused_at_slot_release'])
        self.assertTrue(report['survivor_correct'])
        self.assertTrue(report['same_worker'])
        self.assertTrue(report['all_slots_returned'])
        self.assertEqual(report['scratch_files'], [])
        self.assertTrue(report['owned_containers_removed'])
        self.assertTrue((directory / 'report.html').is_file())
