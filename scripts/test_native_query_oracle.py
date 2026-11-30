"""Mutation contracts for native numeric oracles and query descriptions."""
from decimal import Decimal
from pathlib import Path
import unittest
import shlex

from pg_native_query_checks import assert_native_numeric_bag, make_checks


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

    def test_composition_envelope_tracks_scoped_query_versions(self):
        class Database:
            def execute(self, body):
                return self
            def fetchall(self):
                return []
        check=make_checks(query=None,db=Database(),file='/unused',native_files={},
                          root=Path('/unused'),explain_native=None,literal=repr)[0]
        # Only the structural assertion's headers are under test here. This
        # fixture does not claim to be a semantically qualified native query.
        payload=('LEMO_NATIVE_COMPOSITION 12\nrelations 0\nblocks 1 1\n'
                 'block 0 0 0 0 0 0\ninputs 0\nprojections 0\nend')
        wire='LEMO_NATIVE_QUERY 20 '+shlex.quote(payload)
        self.assertEqual(check(wire),payload.splitlines())
        for version,composition in [(9,1),(18,10),(19,11),(21,13),(22,14),(23,15),(24,16),(25,17),(26,18)]:
            with self.subTest(version=version):
                updated=payload.replace('COMPOSITION 12','COMPOSITION '+str(composition))
                self.assertEqual(check('LEMO_NATIVE_QUERY '+str(version)+' '+shlex.quote(updated)),updated.splitlines())
        for invalid in [wire.replace('QUERY 20','QUERY 19'),
                        wire.replace('QUERY 20','QUERY 27'),
                        wire.replace('QUERY 20','QUERY 8'),
                        wire.replace('LEMO_NATIVE_QUERY','CSPARK_NATIVE_QUERY'),
                        'LEMO_NATIVE_QUERY 20 '+shlex.quote(payload.replace('LEMO_NATIVE_COMPOSITION','CSPARK_NATIVE_COMPOSITION')),
                        'LEMO_NATIVE_QUERY 20 '+shlex.quote(''),
                        'LEMO_NATIVE_QUERY 20 '+shlex.quote(payload.replace('blocks 1 1','blocks 1 2'))]:
            with self.subTest(invalid=invalid):
                with self.assertRaises(AssertionError):
                    check(invalid)
