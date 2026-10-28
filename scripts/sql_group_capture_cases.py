"""Adopted group-cast captures against the fixed DuckDB 2.0.0 oracle."""
import json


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
        # DuckDB's binder also requires computed outer grouping operands to
        # be named before correlation. This oracle spells out those columns;
        # DuckDB still evaluates all casts, grouping sets and scalar queries.
        source = '(SELECT id/2 AS v FROM business.items) a'
        columns = 'CAST(id/2 AS INTEGER) AS c'
        if name.startswith('multi_'):
            columns += ',CAST((id/2)/2 AS BIGINT) AS d'
        oracle_sql = sql.replace('CAST(a.v/2 AS BIGINT)', 'a.d')
        oracle_sql = oracle_sql.replace('CAST(a.v AS INTEGER)', 'a.c')
        oracle_sql = oracle_sql.replace(source, '(SELECT ' + columns + ' FROM business.items) a')
        oracle_sql = oracle_sql.replace('business.items', relation)
        expected = db.execute(oracle_sql).fetchall()
        rows, errors, _, _ = client.query(sql)
        actual = [tuple(None if value is None else int(value) for value in row)
                  for row in rows]
        matched = not errors and actual == expected
        evidence.append({'name': name, 'sql': sql, 'oracle_sql': oracle_sql, 'expected': expected,
                         'actual': actual, 'errors': errors, 'matched': matched})
        if not matched:
            failures.append(name)
    artifact = root / 'group-capture-cases.json'
    artifact.write_text(json.dumps({'oracle': version, 'cases': evidence}, indent=2) + '\n')
    assert not failures, ('group capture cases', failures, str(artifact))
    return evidence
