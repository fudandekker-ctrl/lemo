"""Explicit private HDFS result-write experiment; excluded from default suites."""
import json
import os
from pathlib import Path
import subprocess
import sys
import unittest

ROOT=Path(__file__).resolve().parents[1]

class RemoteHdfsResults(unittest.TestCase):
    def test_direct_results_and_lifecycle(self):
        config=json.loads(Path(os.environ['CSPARK_HDFS_RESULTS_REMOTE_CONFIG']).read_text())
        self.assertTrue(config['private_instance'])
        from run_tests import source_fingerprint
        self.assertEqual(config['source_sha256'],source_fingerprint(ROOT))
        directory=(ROOT/config['output']).resolve()
        self.assertTrue(directory.is_relative_to((ROOT/'runs').resolve()))
        driver=(directory/config['driver']).resolve()
        self.assertTrue(driver.is_relative_to(directory))
        subprocess.run([sys.executable,str(driver)],cwd=ROOT,check=True)
        report=json.loads((directory/'comparison.json').read_text())
        self.assertEqual(report['status'],'complete')
        self.assertEqual(report['source_sha256'],config['source_sha256'])
        for name in ('select_correct','empty_correct','null_unicode_correct','no_local_result_payload',
                     'shuffle_stays_local','no_overwrite','backend_still_paused_at_slot_release',
                     'survivor_correct','same_worker','reader_pins_result','delete_failure_retains_owner',
                     'owned_containers_removed','foreign_services_unchanged'):
            self.assertTrue(report[name],name)
        self.assertTrue(report['close_cancel_backend_paused'])
        self.assertTrue(report['close_cancel_survivor_correct'])
        self.assertEqual(report['close_cancel_capacity']['running'],0)
        self.assertTrue(report['close_cancel_late_cleanup'])
        self.assertEqual(report['lost_create_reply']['create_dispatches'],1)
        self.assertTrue(report['lost_create_reply']['unknown_owner_retained'])
        self.assertTrue((directory/'report.html').is_file())
