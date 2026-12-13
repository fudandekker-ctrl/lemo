"""Unmodified read-only Catalog assertions shared by isolated and pooled paths."""
from collections import Counter
import shlex
import struct


def run_catalog_read_case(case, client, query, first_uri, root):
    if case in (None, 'row_description'):
        sql = 'SELECT amount,key,label FROM business.lake'
        rows, errors, description, _ = client.query(sql)
        assert not errors and description, (sql, errors)
        assert Counter(map(tuple, rows)) == Counter([('10', '1', '你好'), ('20', '2', 'two'), (None, None, 'null')]), rows
        columns = []
        offset = 2
        for _ in range(struct.unpack_from('!H', description)[0]):
            end = description.index(b'\0', offset)
            columns.append((description[offset:end].decode(), struct.unpack_from('!I', description, end + 7)[0]))
            offset = end + 19
        assert columns == [('amount', 20), ('key', 23), ('label', 25)], columns

    if case == 'projection_aliases':
        rows = query('SELECT amount,key,label FROM business.lake')

    if case in (None, 'projection_aliases'):
        sql = 'SELECT label AS "显示名", key AS "Key" FROM business.lake ORDER BY key NULLS LAST'
        aliased_rows, errors, description, _ = client.query(sql)
        assert not errors and description, (sql, errors)
        assert aliased_rows == [['你好', '1'], ['two', '2'], ['null', None]], (sql, aliased_rows)
        assert struct.unpack_from('!H', description)[0] == 2, description
        offset = 2
        for name, oid in (('显示名', 25), ('Key', 23)):
            end = description.index(b'\0', offset)
            assert description[offset:end].decode() == name, (sql, description)
            assert struct.unpack_from('!I', description, end + 7)[0] == oid, (sql, description)
            offset = end + 19
        assert Counter(map(tuple, query('SELECT * FROM business.lake'))) == Counter(map(tuple, rows))
        sql = 'SELECT l.* FROM business.lake AS l(a,k,t) ORDER BY l.k NULLS LAST'
        expanded, errors, description, _ = client.query(sql)
        assert not errors and description, (sql, errors)
        assert expanded == [['10', '1', '你好'], ['20', '2', 'two'], [None, None, 'null']], (sql, expanded)
        assert struct.unpack_from('!H', description)[0] == 3, description
        offset = 2
        for name, oid in ((b'a', 20), (b'k', 23), (b't', 25)):
            end = description.index(b'\0', offset)
            assert description[offset:end] == name, (sql, description)
            assert struct.unpack_from('!I', description, end + 7)[0] == oid, (sql, description)
            offset = end + 19

    if case in (None, 'bound_column_reads'):
        assert Counter(map(tuple, query('SELECT label,amount FROM business.lake'))) == Counter([
            ('你好', '10'), ('two', '20'), ('null', None),
        ])
        _, errors, _, _ = client.query('SELECT discard FROM business.lake')
        assert errors and errors[0]['C'] == '42703', errors
        for sql, expected in (
            ('SELECT COUNT(*) FROM business.lake', [['3']]),
            ('SELECT COUNT(key) FROM business.lake', [['2']]),
            ('SELECT label FROM business.lake WHERE key=1', [['你好']]),
            ('SELECT amount FROM business.lake WHERE key IS NULL', [[None]]),
            ('SELECT amount FROM business.lake WHERE key=99', []),
            ('SELECT key FROM business.lake ORDER BY key NULLS LAST', [['1'], ['2'], [None]]),
        ):
            actual = query(sql)
            assert actual == expected, (sql, actual, expected)

    if case in (None, 'compiled_source_identity'):
        wire=query("SELECT pg_catalog.lemo_compile('SELECT SUM(amount) AS total FROM business.lake')")[0][0]
        envelope = shlex.split(wire)
        assert len(envelope) == 2 and envelope[0] == 'LEMO_NATIVE_QUERY', wire
        composition = envelope[1]
        assert composition.splitlines()[0] == 'LEMO_NATIVE_COMPOSITION', wire
        assert 'field 2 "amount"' in composition and 'field 3 "key"' in composition and 'field 4 "label"' in composition and first_uri in composition
        (root/'compiled-fixed.bound').write_text(wire)

