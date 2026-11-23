"""Explicit Spark read-profile PG integration, using the resident fixture owners."""
from collections import Counter
import json
import struct

from plan_description import task_counts, source_stages


def run_spark_read(*, client, query, db, source_files, root, literal, failed):
    assert len(source_files) == 3 and source_files[0] == source_files[2], source_files
    scan = 'read_parquet([' + ','.join(literal(path) for path in source_files) + '])'
    evidence = []
    queries = [
        'SELECT user_id,amount FROM business.orders',
        'SELECT user_id,amount FROM business.orders WHERE amount IS NULL',
        'SELECT amount AS "Value",user_id AS "Key",user_id AS repeated_key '
        'FROM business.orders WHERE user_id IS NOT NULL',
        'SELECT user_id,amount FROM business.orders WHERE amount IS NULL AND user_id IS NULL',
    ]
    query('SET cspark.partitions=3')
    for index, sql in enumerate(queries, 1):
        reference = db.execute(sql.replace('business.orders', scan)).fetchall()
        expected = [[None if value is None else str(value) for value in row] for row in reference]
        observed, errors, description, _ = client.query(sql)
        assert not errors, (sql, errors)
        assert Counter(map(tuple, observed)) == Counter(map(tuple, expected)), (sql, observed, expected)
        assert description and struct.unpack('!H', description[:2])[0] == (3 if 'repeated_key' in sql else 2), description
        if 'repeated_key' in sql:
            assert all(name + b'\0' in description for name in (b'Value', b'Key', b'repeated_key')), description
        explained = json.loads(query('EXPLAIN (FORMAT JSON) ' + sql)[0][0])[0]
        assert explained['Planning Path'] == 'native' and explained['Fallback'].startswith('disabled'), explained
        physical = explained['Distributed Plan']
        assert 'Spark SQLExecutionRDD' in physical, physical
        counts = task_counts(physical)
        assert len(counts) == 1 and sum(counts.values()) == 3 and source_stages(physical) == set(counts), physical
        # Runner stdout is retained even when the standard successful-fixture
        # cleanup removes the private PG environment. Keep bounded plan proof,
        # case identity and counts, without storing original result rows.
        print(f'SPARK_READ_PLAN case={index} rows={len(observed)}\n{physical}', flush=True)
        wire = query('SELECT pg_catalog.cspark_compile(' + literal(sql) + ')')[0][0]
        assert wire.startswith('CSPARK_NATIVE_QUERY '), wire[:100]
        evidence.append({'sql': sql, 'rows': len(observed), 'public_columns': 3 if 'repeated_key' in sql else 2,
                         'tasks': counts, 'distributed_plan': physical})
    aggregate_queries = [
        ('SELECT count(*) AS row_count FROM business.orders', False, 1),
        ('SELECT count(*) AS row_count FROM business.orders '
         'WHERE amount IS NULL AND user_id IS NULL', False, 1),
        ('SELECT count(amount) AS nonnull_count,count(*) AS row_count FROM business.orders', False, 2),
        ('SELECT user_id,count(amount) AS nonnull_count,count(*) AS row_count '
         'FROM business.orders GROUP BY user_id', True, 3),
        ('SELECT count(amount) AS nonnull_count,count(*) AS row_count FROM business.orders '
         'WHERE amount IS NULL AND user_id IS NULL', False, 2),
        ('SELECT user_id,count(amount) AS nonnull_count,count(*) AS row_count FROM business.orders '
         'WHERE amount IS NULL AND user_id IS NULL GROUP BY user_id', True, 3),
        ('SELECT count(amount) AS duplicate,count(*) AS duplicate,count(amount) AS duplicate '
         'FROM business.orders', False, 3),
        ('SELECT user_id,count(*) AS row_count FROM business.orders GROUP BY user_id', True, 2),
    ]
    for index, (sql, grouped, columns) in enumerate(aggregate_queries, 1):
        reference = db.execute(sql.replace('business.orders', scan)).fetchall()
        expected = [[None if value is None else str(value) for value in row] for row in reference]
        observed, errors, description, _ = client.query(sql)
        assert not errors, (sql, errors)
        assert Counter(map(tuple, observed)) == Counter(map(tuple, expected)), (sql, observed, expected)
        assert description and struct.unpack('!H', description[:2])[0] == columns, description
        if 'AS duplicate' in sql:
            assert description.count(b'duplicate\0') == 3, description
        if 'WHERE amount IS NULL AND user_id IS NULL' in sql:
            assert observed == ([] if grouped else [['0'] * columns]), (sql, observed)
        explained = json.loads(query('EXPLAIN (FORMAT JSON) ' + sql)[0][0])[0]
        assert explained['Planning Path'] == 'native' and explained['Fallback'].startswith('disabled'), explained
        physical = explained['Distributed Plan']
        assert 'Spark SQLExecutionRDD' in physical, physical
        counts, sources = task_counts(physical), source_stages(physical)
        assert len(counts) == 2 and len(sources) == 1, physical
        assert sum(counts[stage] for stage in sources) == 3, physical
        assert sum(value for stage, value in counts.items() if stage not in sources) == (3 if grouped else 1), physical
        print(f'SPARK_AGGREGATE_PLAN case={index} rows={len(observed)}\n{physical}', flush=True)
        wire = query('SELECT pg_catalog.cspark_compile(' + literal(sql) + ')')[0][0]
        assert wire.startswith('CSPARK_NATIVE_QUERY '), wire[:100]
        evidence.append({'sql': sql, 'rows': len(observed), 'public_columns': columns, 'tasks': counts,
                         'distributed_plan': physical, 'aggregate': True, 'grouped': grouped})
    # SQL order is observable: compare the complete published sequence. Equal
    # key ties in this fixture have identical complete payloads. In the renamed
    # case labels deliberately disagree with source values; PG's resolved source
    # column identity, rather than an output name, must bind the requested order.
    terminal_queries = [
        ('SELECT user_id,amount FROM business.orders '
         'ORDER BY user_id ASC NULLS FIRST,amount ASC NULLS LAST LIMIT 4 OFFSET 1',
         ['user_id', 'amount'], True, None),
        ('SELECT amount AS user_id,user_id AS amount,user_id AS user_id '
         'FROM business.orders o ORDER BY o.user_id DESC NULLS LAST,'
         'o.amount ASC NULLS FIRST LIMIT 5 OFFSET 2',
         ['user_id', 'amount', 'user_id'], True, None),
        ('SELECT user_id,amount FROM business.orders WHERE amount IS NULL '
         'ORDER BY user_id ASC NULLS LAST,amount DESC NULLS FIRST LIMIT 2 OFFSET 1',
         ['user_id', 'amount'], True, None),
        ('SELECT amount AS "Value",user_id AS "Key" FROM business.orders LIMIT 4 OFFSET 2',
         ['Value', 'Key'], False,
         'SELECT amount AS "Value",user_id AS "Key" FROM business.orders'),
    ]
    for index, (sql, labels, ordered, membership_sql) in enumerate(terminal_queries, 1):
        reference = db.execute(sql.replace('business.orders', scan)).fetchall()
        expected = [[None if value is None else str(value) for value in row] for row in reference]
        observed, errors, description, _ = client.query(sql)
        assert not errors, (sql, errors)
        if ordered:
            assert observed == expected, ('terminal ordered sequence', sql, observed, expected)
        else:
            # Without ORDER BY, any count-correct subbag is legal. Do not make
            # the single-engine oracle's arbitrary first rows into a contract.
            available = db.execute(membership_sql.replace('business.orders', scan)).fetchall()
            available = Counter(tuple(None if value is None else str(value) for value in row)
                                for row in available)
            assert len(observed) == len(expected) == 4 and not Counter(map(tuple, observed)) - available, (
                'terminal unordered row domain', sql, observed)
        assert description and struct.unpack('!H', description[:2])[0] == len(labels), description
        offset, actual_labels = 2, []
        for _ in labels:
            end = description.index(b'\0', offset)
            actual_labels.append(description[offset:end].decode())
            offset = end + 19
        assert actual_labels == labels, (sql, actual_labels, labels)
        explained = json.loads(query('EXPLAIN (FORMAT JSON) ' + sql)[0][0])[0]
        assert explained['Planning Path'] == 'native' and explained['Fallback'].startswith('disabled'), explained
        physical = explained['Distributed Plan']
        assert 'Spark SQLExecutionRDD' in physical, physical
        counts, sources = task_counts(physical), source_stages(physical)
        assert len(counts) == 2 and len(sources) == 1, physical
        assert sum(counts[stage] for stage in sources) == 3, physical
        assert sum(value for stage, value in counts.items() if stage not in sources) == 1, physical
        print(f'SPARK_TERMINAL_PLAN case={index} ordered={ordered} rows={len(observed)}\n{physical}', flush=True)
        wire = query('SELECT pg_catalog.cspark_compile(' + literal(sql) + ')')[0][0]
        assert wire.startswith('CSPARK_NATIVE_QUERY '), wire[:100]
        evidence.append({'sql': sql, 'rows': len(observed), 'public_columns': len(labels),
                         'public_labels': actual_labels, 'tasks': counts, 'distributed_plan': physical,
                         'terminal': True, 'ordered_sequence': ordered,
                         'slice_semantics': 'ordered' if ordered else 'unordered'})
    # These failures stay within ordinary business-table SQL. They must refuse
    # the uninstalled native families rather than invoke the old whole-query path.
    unsupported = [
        'SELECT user_id,amount FROM business.orders WHERE user_id=999999',
        'SELECT count(1) FROM business.orders',
        'SELECT sum(amount) FROM business.orders',
        'SELECT l.user_id FROM business.orders l JOIN business.orders r ON l.user_id=r.user_id',
        'SELECT amount FROM business.orders ORDER BY user_id LIMIT 2',
        'SELECT user_id,amount FROM business.orders ORDER BY user_id+amount LIMIT 2',
        'SELECT user_id,amount FROM business.orders ORDER BY user_id FETCH FIRST 2 ROWS WITH TIES',
    ]
    for sql in unsupported:
        failed(sql, '0A000')
        observed = query(queries[2])
        reference = db.execute(queries[2].replace('business.orders', scan)).fetchall()
        expected = [[None if value is None else str(value) for value in row] for row in reference]
        assert Counter(map(tuple, observed)) == Counter(map(tuple, expected)), ('read after rejected family', sql, observed)
    recovery_sql = terminal_queries[0][0]
    recovery = query(recovery_sql)
    reference = db.execute(recovery_sql.replace('business.orders', scan)).fetchall()
    expected = [[None if value is None else str(value) for value in row] for row in reference]
    assert recovery == expected, ('terminal read after rejected families', recovery)
    (root / 'spark-read-acceptance.json').write_text(json.dumps({
        'planning_engine': 'spark', 'source_occurrences': [str(path) for path in source_files],
        'queries': evidence, 'rejected_sqlstate': '0A000', 'rejected_queries': unsupported,
        'scope': 'PG wire -> NativeQuery -> native Spark application -> actual RDD -> validated EP -> original Worker',
    }, indent=2) + '\n')
    print('PASS explicit Spark PG read profile: real Scan/Filter/Project and ordinary COUNT Aggregate, '
          'ordered LIMIT/OFFSET and unordered Collect slices, NULL/duplicate/empty-result, '
          'actual map/reducer domains, public labels and unsupported-family refusal', flush=True)
