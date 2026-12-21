"""Single-Exchange diagnostics must fail closed on ambiguous observations."""
import unittest

from shuffle_estimate_comparison import compare, summarize


class ShuffleEstimateComparison(unittest.TestCase):
    def setUp(self):
        self.request = dict(trace_parent='execution', query_id='q', state='succeeded')
        self.group = dict(event='partial_group_rows', trace_parent='execution', scan_tasks=4,
                          column_id=3, upper_rows=1028, reason='bound', estimate_ns=12)
        self.layout = dict(self.group, event='partial_shuffle_bytes', shuffle_id=0, buckets=2,
                           key_plain_width=4, state_plain_width=24, plain_bytes_at_row_cap=28784,
                           nonempty_blocks_upper=8, estimate_ns=5)
        self.output = dict(event='selected_hash_exchange', trace_parent='execution', query_id='q',
                           stage_id=3, exchange_id=7, output_port=1, buckets=2, shuffle_id=0,
                           generation=4, selected_maps=4, rows=1000, stored_bytes=20000, reason='selected')
        self.events = [self.output, self.layout, self.group]

    def compare(self):
        return compare(self.request, 3, self.events, False)

    def test_selected_generation_and_calibration_exclude_explain_and_other_queries(self):
        self.events.extend([dict(self.layout, trace_parent='explain'), dict(self.output, query_id='another')])
        result = self.compare()
        self.assertEqual((result['generation'], result['exchange_id'], result['output_port']), (4, 7, 1))
        self.assertEqual(result['row_slack'], 28)
        self.assertNotIn('row_error', result)
        self.assertEqual(result['scenario_error'], dict(delta=-1572, absolute=1572, relative=-1572 / 20000))
        self.assertEqual(result['estimate_ns'], 17)

    def test_duplicate_generation_records_never_choose_latest(self):
        self.events.append(dict(self.output, generation=5))
        self.assertEqual(self.compare(), dict(reason='ambiguous-selection'))
        self.events.reverse()
        self.assertEqual(self.compare(), dict(reason='ambiguous-selection'))

    def test_missing_or_mismatched_evidence_excluded(self):
        for fields, reason in ((dict(generation=0), 'missing-generation'), (dict(stage_id=8), 'different-execution'),
                               (dict(trace_parent='other'), 'different-execution'), (dict(shuffle_id=1), 'different-shuffle'),
                               (dict(buckets=4), 'different-shuffle'), (dict(selected_maps=3), 'different-map-domain'),
                               (dict(reason='overflow'), 'overflow')):
            with self.subTest(fields=fields):
                self.events[0] = dict(self.output, **fields)
                self.assertEqual(self.compare(), dict(reason=reason))
        self.events.pop(0)
        self.assertEqual(self.compare(), dict(reason='missing-selection'))

    def test_zero_actual_has_no_relative_error_and_missing_model_stays_unknown(self):
        for event in (self.group, self.layout):
            event.update(upper_rows=0, exact_rows=0, reason='exact')
        self.layout.update(plain_bytes_at_row_cap=0, nonempty_blocks_upper=0)
        self.output.update(rows=0, stored_bytes=0)
        zero = self.compare()
        self.assertEqual(zero['row_error'], dict(delta=0, absolute=0, relative=None))
        self.assertIsNone(zero['scenario_error']['relative'])
        self.layout.pop('plain_bytes_at_row_cap')
        self.layout['layout_reason'] = 'unsupported-carrier'
        summary = summarize([zero, self.compare(), dict(reason='missing-plan')])
        self.assertEqual((summary['matched'], summary['requests']), (2, 3))
        self.assertEqual(summary['scenario_error']['covered'], 1)
        self.assertEqual(summary['scenario_error']['relative_samples'], 0)
        self.assertEqual(summary['scenario_fallbacks'], {'unsupported-carrier': 1})

    def test_estimate_is_distinct_from_cap_and_exact(self):
        for event in (self.group, self.layout):
            event.update(estimated_rows=900, reason='ndv')
        result = self.compare()
        self.assertEqual(result['row_kind'], 'estimated')
        self.assertEqual(result['row_error']['relative'], -0.1)
        self.group['estimated_rows'] = 800
        self.assertEqual(self.compare(), dict(reason='different-group'))
        self.events.append(self.layout)
        self.assertEqual(self.compare(), dict(reason='ambiguous-plan'))
