#!/usr/bin/env python3
"""Check real PG test-session isolation, source identity, rejection and recovery."""
import os
from pathlib import Path
import sys
import tempfile

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / 'tools/pg_frontend'))
from query import compile_query


def main():
    deps = Path(sys.argv[1])
    with tempfile.TemporaryDirectory(prefix='planner-session-check-') as directory:
        root = Path(directory)
        seed, sql = root / 'seed', root / 'query.sql'

        def compile(source, name, kind, identity, statement, valid=True):
            seed.write_text('CSPARK_BOUND_PLAN 1\nsemantics 1\nsource "' + source +
                            '"\nsnapshot 1 "' + identity + '" 7 "file:///fixed" 11\nschema 1\nfield 1 "' +
                            name + '" ' + str(kind) + ' 0 0 1\n')
            sql.write_text(statement)
            try:
                wire = compile_query(seed, sql, deps, root / 'unused')
            except ValueError:
                assert not valid, statement
                return
            assert valid, statement
            assert identity in wire, 'fixed source identity was reused'
            return wire

        first = compile('orders', 'amount', 0, 'first-source', 'SELECT amount AS first_alias FROM orders')
        assert 'first_alias' in first
        compile('orders', 'amount', 0, 'first-source', 'SELECT missing FROM orders', False)
        second = compile('orders', 'label', 3, 'second-source', 'SELECT label AS second_alias FROM orders')
        assert 'second_alias' in second and first != second
        compile('orders', 'label', 3, 'second-source', 'SELECT amount FROM orders', False)
        compile('replacement', 'label', 3, 'third-source', 'SELECT label FROM orders', False)
        expected = compile('replacement', 'label', 3, 'third-source', 'SELECT label FROM replacement')
        test_socket = os.environ.pop('CSPARK_PRIVATE_PG_TEST_SOCKET')
        try:
            assert compile_query(seed, sql, deps, root / 'standalone') == expected, 'standalone/session wire differs'
        finally:
            os.environ['CSPARK_PRIVATE_PG_TEST_SOCKET'] = test_socket
        sql.write_text('SELECT label FROM replacement')
        try:
            compile_query(seed, sql, deps / 'wrong-dependency', root / 'unused')
            raise AssertionError('mismatched dependency accepted')
        except ValueError as error:
            assert 'dependency mismatch' in str(error)
        original = os.environ.pop('CSPARK_PRIVATE_PG_DEBUG')
        try:
            try:
                compile_query(seed, sql, deps, root / 'unused')
                raise AssertionError('test session accepted outside private debug mode')
            except ValueError as error:
                assert 'requires private PG debug mode' in str(error)
        finally:
            os.environ['CSPARK_PRIVATE_PG_DEBUG'] = original
    print('PASS real PG session mapping/type/source isolation, rejection recovery and debug gate')


if __name__ == '__main__':
    main()
