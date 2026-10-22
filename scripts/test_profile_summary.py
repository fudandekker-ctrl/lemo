#!/usr/bin/env python3
import json
import pathlib
import tempfile
import unittest
from summarize_profiles import summarize_job


class ProfileSummaryTest(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = pathlib.Path(self.temp.name)
        (self.root / 'tasks').mkdir()
        (self.root / 'profiles').mkdir()

    def add(self, attempt=0, timing=2):
        name = f'stage-0-task-0-attempt-{attempt}'
        (self.root / 'tasks' / (name + '.selected')).touch()
        node = {'operator_type': 'TABLE_SCAN', 'operator_timing': timing,
                'operator_rows_scanned': 5, 'cpu_time': 100, 'children': []}
        raw = {'query_name': 'CREATE TEMP TABLE computed AS SELECT * FROM input', 'latency': 3,
               'total_bytes_read': 7, 'system_peak_buffer_memory': 11, 'cpu_time': 200,
               'children': [node]}
        (self.root / 'profiles' / (name + '.json')).write_text(json.dumps(raw))
        return name

    def test_non_cumulative_metrics(self):
        self.add()
        result = summarize_job(self.root)
        self.assertTrue(result['coverage_complete'])
        self.assertEqual(result['operators']['TABLE_SCAN']['operator_seconds_sum'], 2)
        self.assertEqual(result['max_attempt_buffer_bytes'], 11)

    def test_invalidated_attempt_excluded(self):
        old = self.add()
        (self.root / 'tasks' / (old + '.invalidated')).touch()
        self.add(1, 4)
        self.assertEqual(summarize_job(self.root)['operators']['TABLE_SCAN']['operator_seconds_sum'], 4)

    def test_missing_not_zero(self):
        name = self.add()
        (self.root / 'profiles' / (name + '.json')).unlink()
        result = summarize_job(self.root)
        self.assertFalse(result['coverage_complete'])
        self.assertEqual(result['missing_profiles'], [name])

    def test_ambiguous_selection_rejected(self):
        self.add(); self.add(1)
        with self.assertRaises(ValueError):
            summarize_job(self.root)

    def test_nonfinite_rejected(self):
        self.add(timing=float('nan'))
        with self.assertRaises(ValueError):
            summarize_job(self.root)


if __name__ == '__main__':
    unittest.main()
