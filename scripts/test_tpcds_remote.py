"""Explicit opt-in entry for an operator-owned remote TPC-DS observation.

The supplied driver owns deployment and evidence collection. Passing this entry
means the observation completed, not that both engines returned equal results.
"""
import json
import os
from pathlib import Path
import subprocess
import sys
import unittest

ROOT = Path(__file__).resolve().parents[1]


class RemoteTpcds(unittest.TestCase):
    def test_observation(self):
        self.assertIn('CSPARK_TPCDS_REMOTE_CONFIG', os.environ,
                      'explicit remote configuration required')
        config = json.loads(Path(os.environ['CSPARK_TPCDS_REMOTE_CONFIG']).read_text())
        engines = config.get('engines', ['cspark', 'spark'])
        self.assertTrue(engines and len(engines) == len(set(engines)) and set(engines) <= {'cspark', 'spark'})
        directory = (ROOT / config['output']).resolve()
        self.assertTrue(directory.is_relative_to((ROOT / 'runs').resolve()))
        driver = (directory / config['driver']).resolve()
        self.assertTrue(driver.is_relative_to(directory))
        subprocess.run([sys.executable, str(driver)], cwd=ROOT, check=True)
        report = json.loads((directory / 'comparison.json').read_text())
        self.assertEqual(report['status'], 'complete')
        self.assertEqual(report['main_commit'], config['main_commit'])
        items = report['groups']['tpcds_sf10']
        self.assertEqual([item['query'] for item in items], config['queries'])
        rounds = set(config['rounds'])
        for item in items:
            for engine in engines:
                self.assertEqual({row['round'] for row in item[engine]}, rounds)
        self.assertTrue((directory / 'report.html').is_file())
