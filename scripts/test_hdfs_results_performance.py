"""Explicit private HDFS old/new result-write comparison, not a default suite."""
import json
import os
from pathlib import Path
import subprocess
import sys
import unittest
ROOT=Path(__file__).resolve().parents[1]
class HdfsResultPerformance(unittest.TestCase):
    def test_paired_result_sizes(self):
        config=json.loads(Path(os.environ['LEMO_HDFS_RESULTS_PERFORMANCE_CONFIG']).read_text())
        from run_tests import source_fingerprint
        self.assertTrue(config['private_instance'])
        self.assertEqual(config['source_sha256'],source_fingerprint(ROOT))
        directory=(ROOT/config['output']).resolve()
        self.assertTrue(directory.is_relative_to((ROOT/'runs').resolve()))
        driver=(directory/config['driver']).resolve()
        self.assertTrue(driver.is_relative_to(directory))
        subprocess.run([os.environ.get('LEMO_REMOTE_E2E_DRIVER_PYTHON', sys.executable),str(driver)],cwd=ROOT,check=True)
        report=json.loads((directory/'comparison.json').read_text())
        self.assertEqual(report['status'],'complete')
        self.assertEqual(report['source_sha256'],config['source_sha256'])
        self.assertTrue(report['owned_containers_removed'])
        self.assertTrue(report['foreign_services_unchanged'])
        samples=report['samples']
        self.assertEqual(len(samples),36)
        self.assertTrue(report['exclusive'])
        for size in ('small','medium','large'):
            pair=[s for s in samples if s['size']==size]
            self.assertEqual({s['sql_sha256'] for s in pair}, {pair[0]['sql_sha256']})
            self.assertEqual({s['result_sha256'] for s in pair}, {pair[0]['result_sha256']})
            for mode in ('webhdfs','native'):
                selected=[s for s in pair if s['mode']==mode]
                self.assertEqual(sorted(s['round'] for s in selected),list(range(6)))
                self.assertTrue(all(s['correct'] and s['rows']==report['sizes'][size] for s in selected))
                self.assertTrue(all(s['seconds']>0 for s in selected))
        self.assertTrue((directory/'report.html').is_file())
