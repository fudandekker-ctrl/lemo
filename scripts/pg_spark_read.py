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
    # These failures stay within ordinary business-table SQL. They must refuse
    # the uninstalled native families rather than invoke the old whole-query path.
    unsupported = [
        'SELECT user_id,amount FROM business.orders WHERE user_id=999999',
        'SELECT count(*) FROM business.orders',
        'SELECT l.user_id FROM business.orders l JOIN business.orders r ON l.user_id=r.user_id',
    ]
    for sql in unsupported:
        failed(sql, '0A000')
        observed = query(queries[2])
        reference = db.execute(queries[2].replace('business.orders', scan)).fetchall()
        expected = [[None if value is None else str(value) for value in row] for row in reference]
        assert Counter(map(tuple, observed)) == Counter(map(tuple, expected)), ('read after rejected family', sql, observed)
    (root / 'spark-read-acceptance.json').write_text(json.dumps({
        'planning_engine': 'spark', 'source_occurrences': [str(path) for path in source_files],
        'queries': evidence, 'rejected_sqlstate': '0A000', 'rejected_queries': unsupported,
        'scope': 'PG wire -> NativeQuery -> native Spark application -> actual RDD -> validated EP -> original Worker',
    }, indent=2) + '\n')
    print('PASS explicit Spark PG read profile: real Scan/Filter/Project, NULL/duplicate/empty-result, '
          'three source partitions, public labels and unsupported-family refusal', flush=True)
