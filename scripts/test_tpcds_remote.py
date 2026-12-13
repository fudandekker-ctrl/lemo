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
        self.assertIn('LEMO_TPCDS_REMOTE_CONFIG', os.environ,
                      'explicit remote configuration required')
        config = json.loads(Path(os.environ['LEMO_TPCDS_REMOTE_CONFIG']).read_text())
        engines = config.get('engines', ['lemo', 'spark'])
        self.assertTrue(engines and len(engines) == len(set(engines)) and set(engines) <= {'lemo', 'spark'})
        directory = (ROOT / config['output']).resolve()
        self.assertTrue(directory.is_relative_to((ROOT / 'runs').resolve()))
        driver = (directory / config['driver']).resolve()
        self.assertTrue(driver.is_relative_to(directory))
        if os.environ.get('LEMO_NIGHTLY_PREVIEW') == '1':
            from nightly_report import validate_config
            validate_config(config)
            self.assertFalse((directory / 'comparison.json').exists(), 'nightly output must be fresh')
        subprocess.run([os.environ.get('LEMO_REMOTE_E2E_DRIVER_PYTHON', sys.executable), str(driver)], cwd=ROOT, check=True)
        report = json.loads((directory / 'comparison.json').read_text())
        self.assertEqual(report['status'], 'complete')
        self.assertEqual(report['main_commit'], config['main_commit'])
        scale = config.get('scale_factor', 10)
        self.assertIs(type(scale), int)
        self.assertGreater(scale, 0)
        items = report['groups']['tpcds_sf%d' % scale]
        self.assertEqual([item['query'] for item in items], config['queries'])
        rounds = set(config['rounds'])
        for item in items:
            for engine in engines:
                self.assertEqual({row['round'] for row in item[engine]}, rounds)
        self.assertTrue((directory / 'report.html').is_file())

        if os.environ.get('LEMO_NIGHTLY_PREVIEW') == '1':
            from nightly_report import preview, write
            write(directory / 'nightly-config.json', config)
            preview(directory, config)
