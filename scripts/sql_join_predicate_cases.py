"""Matched-row demand for correlated scalar consumers in inner Join predicates."""
import json
import duckdb


def run(client, db, typed, root):
    relation = "read_parquet('" + str(typed).replace("'", "''") + "')"
    base = ('SELECT a.id,c.id FROM business.items a JOIN business.items c '
            'ON c.id=a.id AND c.amount>')
    average = (base + '(SELECT avg(b.amount) FROM business.items b '
               'WHERE b.active=a.active) ORDER BY a.id')
    scalar = (base + '(SELECT b.amount FROM business.items b '
              'WHERE b.active=a.active)')
    cases = [('average', average, False),
             ('unmatched', scalar + ' WHERE a.id>=2 AND c.id<2', False),
             ('demanded', scalar + ' WHERE a.id=2', True)]
    evidence = []
    for name, sql, cardinality_error in cases:
        rows, errors, _, _ = client.query(sql)
        if cardinality_error:
            try:db.execute(sql.replace('business.items', relation)).fetchall()
            except duckdb.InvalidInputException as error:assert 'more than one row' in str(error).lower(),str(error)
            else:raise AssertionError(('native cardinality oracle did not fail',sql))
            assert errors and not rows and any(
                error['C']=='XX000' and 'more than one row' in str(error).lower() for error in errors), (name, rows, errors)
            expected = None
        else:
            # The unmatched case deliberately retains a multirow producer:
            # no matched pair consumes its scalar cardinality contract.
            expected = ([] if name == 'unmatched' else
                        db.execute(sql.replace('business.items', relation)).fetchall())
            actual = [tuple(None if value is None else int(value) for value in row)
                      for row in rows]
            assert not errors and actual == expected, (name, actual, expected, errors)
        evidence.append({'name': name, 'sql': sql, 'rows': rows,
                         'expected': expected, 'errors': errors})
    (root / 'join-predicate-cases.json').write_text(
        json.dumps(evidence, indent=2, default=str) + '\n')
    return evidence
