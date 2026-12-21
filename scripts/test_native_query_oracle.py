"""Mutation contracts for native numeric oracles and query descriptions."""
from decimal import Decimal
from pathlib import Path
from unittest.mock import Mock, patch
import unittest
import shlex

from pg_native_query_checks import assert_native_numeric_bag, make_checks
from pg_native_query_counts import check_count_arities
from pg_resident_values import _check_projections, _check_single_row, check_basic_typed_comparisons
from resident_shared_cases import COUNT_ARITY_BATCHES, can_share_native_case
from metadata_scan_evidence import assert_hash_join_plan, assert_hash_join_routes


class ResidentProjectionTests(unittest.TestCase):
    def test_all_numeric_comparison_pairs_keep_each_operator(self):
        kinds = ('SMALLINT', 'INTEGER', 'BIGINT', 'NUMERIC(12,2)', 'REAL', 'DOUBLE PRECISION')
        operators = ('=', '<>', '!=', '<', '<=', '>', '>=', 'IS DISTINCT FROM', 'IS NOT DISTINCT FROM')
        with patch('pg_resident_values._check_projections') as check:
            check_basic_typed_comparisons(Mock())
        actual = [expr for call in check.call_args_list for expr, _ in call.args[2]
                  if expr.startswith('CAST(amount AS ')]
        self.assertCountEqual(actual, [
            f'CAST(amount AS {left}) {operator} CAST(2 AS {right})'
            for left in kinds for right in kinds for operator in operators
        ])

    def test_projection_rejects_missing_extra_reordered_and_null_results(self):
        cases = [('a', ['x', None]), ('b', [None, 'y'])]
        _check_projections(Mock(return_value=[['x', None], [None, 'y']]), 't ORDER BY id', cases)
        for rows in ([], [['x', None]], [['x'], [None]], [['x', None, None], [None, 'y', None]],
                     [[None, 'y'], ['x', None]], [['x', None], [None, None]]):
            with self.subTest(rows=rows), self.assertRaises(AssertionError):
                _check_projections(Mock(return_value=rows), 't ORDER BY id', cases)

    def test_decimal_batch_checks_the_partial_last_group(self):
        cases = [(str(i), Decimal(i)) for i in range(17)]
        first = [[str(i) + '.00' for i in range(16)]]
        for last in ('16.01', None):
            with self.subTest(last=last), self.assertRaises(AssertionError):
                _check_single_row(Mock(side_effect=[first, [[last]]]), 't', cases, convert=Decimal)
        _check_single_row(Mock(side_effect=[first, [['16.00']]]), 't', cases, convert=Decimal)


class CountArityTests(unittest.TestCase):
    def test_runner_can_select_each_registered_range(self):
        from e2e_case_selection import declared_workflow_cases
        from run_tests import source_tests
        commands, _ = source_tests(Path(__file__).resolve().parents[1])
        for kind in ('aggregate', 'window', 'distinct'):
            command = commands['pg_native_query_counts_arity_' + kind]
            selected = declared_workflow_cases(shlex.split(command))
            expected = [case for case, (family, _) in COUNT_ARITY_BATCHES.items() if family == kind]
            self.assertCountEqual(selected, expected)

    def test_batches_cover_each_signature_once(self):
        seen = {'aggregate': [], 'window': [], 'distinct': []}
        for case, (kind, arities) in COUNT_ARITY_BATCHES.items():
            with self.subTest(case=case):
                self.assertEqual(case, f'{kind}_arity_{arities[0]}_to_{arities[-1]}')
                self.assertTrue(can_share_native_case('native-query-counts', case))
                seen[kind].extend(arities)
                distinct = kind == 'distinct'
                window = kind == 'window'
                query = Mock(return_value=[['3' if distinct else '4'] * len(arities)] * (6 if window else 1))
                self.assertTrue(check_count_arities(None, query, case))
                query.assert_called_once()
                sql = query.call_args.args[0]
                self.assertEqual(sql.count('COUNT('), len(arities))
                self.assertEqual(sql.count('business.native_values'), 1)
                for n in arities:
                    pair = ['user_id', 'key_amount' if distinct else 'amount']
                    args = ','.join((pair * 50)[:n])
                    if distinct:
                        self.assertIn(f'COUNT(DISTINCT {args}) AS d{n}', sql)
                    else:
                        suffix = ' OVER ()' if window else ''
                        self.assertIn(f'COUNT({args}){suffix} AS n{n}', sql)
        self.assertEqual(seen['aggregate'], list(range(4, 100)))
        self.assertEqual(seen['distinct'], list(range(4, 100)))
        self.assertEqual(seen['window'], list(range(2, 101)))

    def test_batches_reject_missing_or_wrong_results(self):
        for case, rows in (
            ('window_arity_98_to_100', [['4'] * 3] * 5),
            ('window_arity_98_to_100', [['4'] * 3] * 5 + [['4', '4', None]]),
            ('aggregate_arity_4_to_7', [['4'] * 3]),
            ('distinct_arity_96_to_99', [['3', '4', '3', '3']]),
        ):
            with self.subTest(case=case, rows=rows), self.assertRaises(AssertionError):
                check_count_arities(None, Mock(return_value=rows), case)


class MetadataHashJoinEvidenceTests(unittest.TestCase):
    def plan(self, shared):
        lines = ['stage 0 native_fragment', 'exchange 1 output_port 0 kind 0 buckets 3 keys 1']
        if not shared:
            lines += ['stage 1 native_fragment', 'exchange 2 output_port 0 kind 0 buckets 3 keys 1']
        lines += ['stage 2 native_fragment',
                  'input_summary port 1 kind 2 exchange 1 producer_stage_id 0 output_port 0',
                  f'input_summary port 2 kind 2 exchange {1 if shared else 2} producer_stage_id {0 if shared else 1} output_port 0']
        return lines

    def test_hash_plan_authenticates_both_shared_and_independent_producers(self):
        for shared in (False, True):
            plan = self.plan(shared)
            self.assertEqual(assert_hash_join_plan(plan), 1 if shared else 2)
            for old, new in [('port 2 kind', 'port 1 kind'), ('buckets 3', 'buckets 2'),
                             ('producer_stage_id 0', 'producer_stage_id 9')]:
                with self.subTest(shared=shared, mutation=old), self.assertRaises(AssertionError):
                    assert_hash_join_plan([line.replace(old, new) for line in plan])
            with self.assertRaises(AssertionError):
                assert_hash_join_plan(plan[:-1])

    def routes(self, mapping, shared):
        inputs, blocks = [], []
        for port in (1, 2):
            producer = 0 if shared else port
            for bucket, task in enumerate(mapping):
                path = f'{producer}/{bucket}'
                inputs.append(dict(task_id=task, input_path=path, input_port=port))
                blocks.append(dict(task_id=task, input_path=path, producer_stage=producer, bucket=bucket))
        return inputs, blocks

    def test_hash_routes_keep_complete_aligned_bucket_ownership_after_coalescing(self):
        for mapping in ([0, 1, 2], [0, 0, 0], [0, 1, 1]):
            for shared in (False, True):
                inputs, blocks = self.routes(mapping, shared)
                self.assertEqual(assert_hash_join_routes(inputs, blocks), set(mapping))

    def test_hash_routes_reject_omissions_and_cross_port_misalignment(self):
        inputs, blocks = self.routes([0, 1, 2], False)
        with self.assertRaises(AssertionError):
            assert_hash_join_routes(inputs, blocks[:-1])
        wrong = [dict(event) for event in blocks]
        wrong[-1]['bucket'] = 0
        with self.assertRaises(AssertionError):
            assert_hash_join_routes(inputs, wrong)
        with self.assertRaises(AssertionError):
            assert_hash_join_routes(inputs + [dict(task_id=9, input_path='2/0', input_port=2)],
                                    blocks + [dict(task_id=9, input_path='2/0', producer_stage=2, bucket=0)])

    def test_hash_routes_require_selected_zero_row_evidence_for_unread_buckets(self):
        inputs, blocks = self.routes([0, 0, 0], True)
        inputs = [event for event in inputs if event['input_path'] != '0/1']
        blocks = [event for event in blocks if event['bucket'] != 1]
        self.assertEqual(assert_hash_join_routes(inputs, blocks, partition_rows={0: {0: 2, 1: 0, 2: 3}}), {0})
        with self.assertRaises(AssertionError):
            assert_hash_join_routes(inputs, blocks, partition_rows={0: {0: 2, 1: 1, 2: 3}})
        with self.assertRaises(AssertionError):
            assert_hash_join_routes(inputs, blocks, partition_rows={0: {0: 2, 2: 3}})

    def test_hash_routes_align_common_buckets_with_asymmetric_empty_inputs(self):
        inputs, blocks = self.routes([0, 1, 2], False)
        inputs = [event for event in inputs if event['input_path'] not in ('1/0', '2/2')]
        blocks = [event for event in blocks if event['input_path'] not in ('1/0', '2/2')]
        self.assertEqual(assert_hash_join_routes(inputs, blocks,
            partition_rows={1: {0: 0, 1: 2, 2: 3}, 2: {0: 4, 1: 2, 2: 0}}), {0, 1, 2})


class NativeNumericOracleTests(unittest.TestCase):
    def accepts(self, actual, expected, types):
        assert_native_numeric_bag(actual, expected, types)

    def rejects(self, actual, expected, types):
        with self.assertRaises(AssertionError):
            assert_native_numeric_bag(actual, expected, types)

    def test_exact_integer_mutations(self):
        for kind, maximum in [('BIGINT', 2**63-1), ('UBIGINT', 2**64-1),
                              ('HUGEINT', 2**127-1), ('UHUGEINT', 2**128-1)]:
            for value in (10**12, 2**53+1, maximum):
                with self.subTest(kind=kind, value=value):
                    self.accepts([[str(value)]], [(value,)], [kind])
                    self.rejects([[str(value-1)]], [(value,)], [kind])
        self.rejects([['9007199254740992'], ['9007199254740992']],
                     [(9007199254740992,), (9007199254740993,)], ['BIGINT'])

    def test_decimal_precision_and_representation(self):
        value = Decimal('1.000000000000000001')
        self.rejects([['1.000000000000000002']], [(value,)], ['DECIMAL(38,18)'])
        self.accepts([['1.0000'], ['-0.00']], [(Decimal('0'),), (Decimal('1.00'),)], ['DECIMAL(38,18)'])
        self.rejects([['NaN']], [(value,)], ['DECIMAL(38,18)'])

    def test_nan_null_infinity_and_bag_multiplicity(self):
        types = ['DOUBLE']
        expected = [(None,), (float('nan'),), (float('inf'),), (-float('inf'),), (0.0,), (1.0,), (1.0,)]
        actual = [['1'], ['NaN'], ['-Infinity'], ['0'], [None], ['Infinity'], ['1']]
        self.accepts(actual, expected, types)
        self.rejects(actual[:-1], expected, types)
        changed = [row[:] for row in actual]
        changed[-1] = ['NaN']
        self.rejects(changed, expected, types)
        self.rejects([['Infinity']], [(-float('inf'),)], types)
        self.rejects([['NaN']], [(None,)], types)
        self.accepts([['-0.0']], [(0.0,)], types)

    def test_only_floating_columns_use_tolerance(self):
        self.accepts([['1.0000000001', '9007199254740993']],
                     [(1.0, 9007199254740993)], ['DOUBLE', 'BIGINT'])
        self.rejects([['1.0000000001', '9007199254740992']],
                     [(1.0, 9007199254740993)], ['DOUBLE', 'BIGINT'])
        self.rejects([['1.00001']], [(1.0,)], ['FLOAT'])
        self.accepts([['t', None], ['f', '0']], [(False, 0), (True, None)], ['BOOLEAN', 'BIGINT'])
        self.rejects([['1']], [(True,)], ['BOOLEAN'])

    def test_tolerance_matching_requires_reassignment(self):
        # 0 can match either reference; the positive value can only match 0.
        # Greedy matching or exact-row cancellation would reject this bag.
        self.accepts([['0'], ['0.000000000075']], [(0.0,), (-0.000000000075,)], ['DOUBLE'])
        # Sorting by a nearly equal float must not pair different exact keys.
        self.accepts([['1.000000000002', '1'], ['0.999999999999', '2']],
                     [(1.0, 1), (1.000000000001, 2)], ['DOUBLE', 'INTEGER'])
        self.rejects([['0'], ['0']], [(0.0,), (0.01,)], ['DOUBLE'])

    def test_multiple_float_columns_and_row_multiplicity(self):
        self.accepts([['NaN', '1.0000000001'], ['0', '2']],
                     [(0.0, 2.0), (float('nan'), 1.0)], ['DOUBLE', 'DOUBLE'])
        self.rejects([['0', '1'], ['0', '1']], [(0.0, 1.0), (0.0, 2.0)], ['DOUBLE', 'DOUBLE'])

    def test_shape_and_invalid_cells(self):
        self.accepts([], [], ['DECIMAL(38,18)'])
        self.rejects([[None]], [], ['DOUBLE'])
        self.rejects([['1', '2']], [(1,)], ['INTEGER'])
        self.rejects([['1.5']], [(1,)], ['INTEGER'])
        self.rejects([['bad']], [(1.0,)], ['DOUBLE'])
        self.rejects([], [], ['VARCHAR'])

    def test_orders_join_reference_is_lazy_and_local_to_one_case(self):
        def reference(db):
            return make_checks(query=None, db=db, file='/orders.parquet', native_files={},
                               root=Path('/unused'), explain_native=None, literal=repr)[-1]

        db = Mock()
        db.execute.return_value.fetchall.side_effect = [[(1, None), (1, None)], [(2, 3)]]
        first = reference(db)
        db.execute.assert_not_called()
        self.assertEqual(first(), [['1', None], ['1', None]])
        self.assertEqual(first(), [['1', None], ['1', None]])
        db.execute.assert_called_once()
        self.assertEqual(db.execute.call_args.args[0].count("read_parquet('/orders.parquet')"), 2)
        self.assertEqual(reference(db)(), [['2', '3']])
        self.assertEqual(db.execute.call_count, 2)

    def test_factory_preserves_reference_types_and_parameters(self):
        class Reference:
            description = [('value', 'DECIMAL(38,18)')]
            def fetchall(self):
                return [(Decimal('1.000000000000000001'),)]
        class Database:
            def __init__(self):
                self.calls = []
            def execute(self, body, values=None):
                self.calls.append((body, values))
                return Reference()
        db = Database()
        query_calls = []
        checks = make_checks(query=lambda body: query_calls.append(body), db=db, file='/orders.parquet',
                             native_files={'values': '/values.parquet'}, root=Path('/unused'),
                             explain_native=None, literal=lambda value: "'"+str(value)+"'")
        advanced = checks[6]
        body = 'SELECT amount FROM business.values WHERE id=$1'
        with self.assertRaises(AssertionError):
            advanced(body, [7], [['1.000000000000000002']])
        self.assertEqual(db.calls[-1], ("SELECT amount FROM read_parquet('/values.parquet') WHERE id=$1", [7]))
        self.assertEqual(query_calls, [])
        advanced(body, [7], [['1.000000000000000001']])

    def test_composition_envelope_has_one_current_layout(self):
        class Database:
            def execute(self, body):
                return self
            def fetchall(self):
                return []
        check=make_checks(query=None,db=Database(),file='/unused',native_files={},
                          root=Path('/unused'),explain_native=None,literal=repr)[0]
        # Only the structural assertion's headers are under test here. This
        # fixture does not claim to be a semantically qualified native query.
        payload=('LEMO_NATIVE_COMPOSITION\nrelations 0\nblocks 1 1\n'
                 'block 0 0 0 0 0 0\ninputs 0\nprojections 0\nend')
        wire='LEMO_NATIVE_QUERY '+shlex.quote(payload)
        self.assertEqual(check(wire),payload.splitlines())
        for invalid in [wire+' trailing',
                        wire.replace('LEMO_NATIVE_QUERY','UNKNOWN_NATIVE_QUERY'),
                        'LEMO_NATIVE_QUERY '+shlex.quote(payload.replace('LEMO_NATIVE_COMPOSITION','UNKNOWN_NATIVE_COMPOSITION')),
                        'LEMO_NATIVE_QUERY '+shlex.quote(''),
                        'LEMO_NATIVE_QUERY '+shlex.quote(payload.replace('blocks 1 1','blocks 1 2'))]:
            with self.subTest(invalid=invalid):
                with self.assertRaises(AssertionError):
                    check(invalid)
