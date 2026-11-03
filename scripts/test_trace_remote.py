"""Explicit resource-capped remote trace smoke; never selected implicitly."""
import json
import os
import re
from pathlib import Path
import subprocess
import sys
import tarfile
from collections import Counter
import unittest

ROOT = Path(__file__).resolve().parents[1]


class RemoteTrace(unittest.TestCase):
    def test_smoke(self):
        config = json.loads(Path(os.environ['CSPARK_TRACE_REMOTE_CONFIG']).read_text())
        output = (ROOT / config['output']).resolve()
        self.assertTrue(output.is_relative_to((ROOT / 'runs').resolve()))
        driver = output / 'driver.py'
        if not config.get("verify_only", False):
            subprocess.run([sys.executable, str(driver)], cwd=ROOT, check=True)
        report = json.loads((output / 'report.json').read_text())
        self.assertEqual(report['status'], 'passed')
        self.assertTrue(report['cleanup_confirmed'])
        container = json.loads((output / 'container.json').read_text())
        self.assertEqual(container['Config']['Labels']['cspark.trace-smoke'], report['name'])
        self.assertEqual(container['HostConfig']['NanoCpus'], 2_000_000_000)
        self.assertEqual(container['HostConfig']['Memory'], 8 * 1024**3)
        self.assertEqual(container['State']['ExitCode'], 0)
        self.assertFalse(container['State']['OOMKilled'])
        for mount in container['Mounts']:
            if mount['Destination'].startswith('/prior-'):
                self.assertFalse(mount['RW'])
        counts = Counter()
        worker_intervals = 0
        proof = None
        disabled_fixture = None
        with tarfile.open(output / 'evidence.tar.gz') as archive:
            candidates=[]
            for member in archive.getmembers():
                if member.isfile() and '/test-runner/' in member.name and member.name.endswith('/report.json'):
                    value=json.load(archive.extractfile(member))
                    if value.get('case')=='duplicate-labels' and value.get('status')=='passed':candidates.append(member.name)
            self.assertTrue(candidates,'disabled run report absent')
            parent=str(Path(max(candidates)).parent)+'/'
            for member in archive.getmembers():
                if member.isfile() and member.name.startswith(parent) and member.name.endswith('.log'):
                    match=re.search(r'artifacts=/work/src/runs/(pg-resident-[^\s]+)',archive.extractfile(member).read().decode(errors='replace'))
                    if match:disabled_fixture='src/runs/'+match.group(1)+'/'
            self.assertIsNotNone(disabled_fixture,'disabled fixture identity absent')
            for member in archive.getmembers():
                if not member.isfile():
                    continue
                parts = Path(member.name).parts
                if member.name.startswith(disabled_fixture) and member.name.endswith('.intervals'):
                    self.fail('disabled Worker exported intervals: '+member.name)
                if parts and parts[0] == 'trace-0':
                    self.fail('disabled trace exported a diagnostic: ' + member.name)
                if parts and parts[0] == 'trace-1':
                    counts[parts[-1]] += 1
                if member.name=='trace-1/trace-contract-verification.json':
                    proof=json.load(archive.extractfile(member))
                if member.name.endswith('.intervals'):
                    worker_intervals += 1
        for name in ['gateway-timings.json', 'query-service-timings.json',
                     'coordinator-intervals.json', 'control-intervals.json']:
            self.assertGreater(counts[name], 0, 'enabled trace missing ' + name)
        self.assertGreater(worker_intervals, 0, 'enabled Worker intervals absent')
        self.assertIsNotNone(proof,'end-to-end trace acceptance absent')
        self.assertTrue(proof['end_to_end_complete'])
        self.assertFalse(proof['findings'])
        summary = dict(status='passed', scope='server_trace_contract', disabled_exported_files=0,
                       enabled_files=dict(counts), worker_interval_files=worker_intervals,
                       end_to_end_complete=True, disabled_worker_interval_files=0, acceptance=proof)
        report['end_to_end_complete']=True
        (output/'report.json').write_text(json.dumps(report,indent=2)+'\n')
        (output / 'trace-verification.json').write_text(json.dumps(summary, indent=2)+'\n')
