"""Adopted group-cast captures against the fixed DuckDB 2.0.0 oracle."""
import json
import struct
import duckdb


def run(client, db, typed, root):
    version = db.execute('SELECT version()').fetchone()[0]
    assert version.lstrip('v') == '2.0.0', ('group capture oracle version', version)
    single = ('SELECT CAST(a.v AS INTEGER) AS c,'
              '(SELECT COUNT(*) FROM business.items b '
              'WHERE b.id=CAST(a.v AS INTEGER) GROUP BY b.id) AS n,'
              'COUNT(*) AS outer_n,GROUPING(CAST(a.v AS INTEGER)) AS mask '
              'FROM (SELECT id/2 AS v FROM business.items) a GROUP BY ')
    multiple = ('SELECT CAST(a.v AS INTEGER) AS c,CAST(a.v/2 AS BIGINT) AS d,'
                '(SELECT COUNT(*) FROM business.items b '
                'WHERE b.id=CAST(a.v AS INTEGER) '
                'OR b.id=CAST(a.v/2 AS BIGINT)) AS n,COUNT(*) AS outer_n,'
                'GROUPING(CAST(a.v AS INTEGER),CAST(a.v/2 AS BIGINT)) AS mask '
                'FROM (SELECT id/2 AS v FROM business.items) a GROUP BY ')
    cases = [
        ('plain', single + 'CAST(a.v AS INTEGER)'),
        ('rollup', single + 'ROLLUP(CAST(a.v AS INTEGER))'),
        ('sets', single + 'GROUPING SETS ((CAST(a.v AS INTEGER)),())'),
        ('repeated_sets', single + 'GROUPING SETS '
         '((CAST(a.v AS INTEGER)),(CAST(a.v AS INTEGER)),())'),
        ('multi_plain', multiple + 'CAST(a.v AS INTEGER),CAST(a.v/2 AS BIGINT)'),
        ('multi_rollup', multiple + 'ROLLUP(CAST(a.v AS INTEGER),CAST(a.v/2 AS BIGINT))'),
        ('multi_sets', multiple + 'GROUPING SETS '
         '((CAST(a.v AS INTEGER)),(CAST(a.v/2 AS BIGINT)),())'),
    ]
    relation = "read_parquet('" + str(typed).replace("'", "''") + "')"
    evidence, failures = [], []
    for name, statement in cases:
        order = ' ORDER BY mask,c NULLS LAST'
        if name.startswith('multi_'):
            order += ',d NULLS LAST'
        sql = statement + order
        # The original spelling reaches DuckDB's computed outer-group binding
        # boundary. Check that exact SQL/error, then also execute the named-key
        # equivalent against the same engine, including every result and type.
        try:
            db.execute(sql.replace('business.items', relation)).fetchall()
        except duckdb.BinderException as error:
            assert 'must appear in the GROUP BY clause' in str(error),(sql,str(error))
        else:
            raise AssertionError(('pinned Binder boundary changed',sql))
        original_rows,original_errors,_,_=client.query(sql)
        assert not original_rows and original_errors and original_errors[0]['C']=='XX000' and 'must appear in the GROUP BY clause' in original_errors[0]['M'],(sql,original_rows,original_errors)
        source = '(SELECT id/2 AS v FROM business.items) a'
        columns = 'CAST(id/2 AS INTEGER) AS c'
        if name.startswith('multi_'):
            columns += ',CAST((id/2)/2 AS BIGINT) AS d'
        oracle_sql = sql.replace('CAST(a.v/2 AS BIGINT)', 'a.d')
        oracle_sql = oracle_sql.replace('CAST(a.v AS INTEGER)', 'a.c')
        oracle_sql = oracle_sql.replace(source, '(SELECT ' + columns + ' FROM business.items) a')
        named_sql=oracle_sql
        oracle_sql = oracle_sql.replace('business.items', relation)
        expected = db.execute(oracle_sql).fetchall();native_types=[str(field[1]) for field in db.description]
        rows, errors, description, _ = client.query(named_sql)
        actual = [tuple(None if value is None else int(value) for value in row)
                  for row in rows]
        fields=[];offset=2
        if description is not None:
            for _ in range(struct.unpack_from('!H',description)[0]):
                end=description.index(b'\0',offset);label=description[offset:end].decode();offset=end+1
                _,_,oid,_,typmod,_=struct.unpack_from('!IhIhiH',description,offset);offset+=18;fields.append((label,oid,typmod))
        expected_oids=[23 if label=='mask' or kind=='INTEGER' else 20 for (label,_,_),kind in zip(fields,native_types)]
        matched = not errors and actual == expected and len(fields)==len(native_types) and [field[1] for field in fields]==expected_oids
        evidence.append({'name': name, 'sql': sql, 'oracle_sql': oracle_sql, 'expected': expected,
                         'original_errors':original_errors,'named_sql':named_sql,'fields':fields,'native_types':native_types,
                         'actual': actual, 'errors': errors, 'matched': matched})
        if not matched:
            failures.append(name)
    artifact = root / 'group-capture-cases.json'
    artifact.write_text(json.dumps({'oracle': version, 'cases': evidence}, indent=2) + '\n')
    assert not failures, ('group capture cases', failures, str(artifact))
    return evidence
