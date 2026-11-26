"""Explicit Spark read-profile PG integration, using the resident fixture owners."""
from collections import Counter
import json
import re
import struct

from plan_description import task_counts, source_stages, stage_sections, input_summaries
from test_pg_custom_scan import packet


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
    query('SET lemo.query_partitions=3')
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
        wire = query('SELECT pg_catalog.lemo_compile(' + literal(sql) + ')')[0][0]
        assert wire.startswith('LEMO_NATIVE_QUERY '), wire[:100]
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
        wire = query('SELECT pg_catalog.lemo_compile(' + literal(sql) + ')')[0][0]
        assert wire.startswith('LEMO_NATIVE_QUERY '), wire[:100]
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
        ('SELECT amount FROM business.orders ORDER BY user_id LIMIT 2',
         ['amount'], False,
         'SELECT amount FROM business.orders WHERE user_id IS NOT DISTINCT FROM '
         '(SELECT min(user_id) FROM business.orders)'),
    ]
    for index, (sql, labels, ordered, membership_sql) in enumerate(terminal_queries, 1):
        reference = db.execute(sql.replace('business.orders', scan)).fetchall()
        expected = [[None if value is None else str(value) for value in row] for row in reference]
        observed, errors, description, _ = client.query(sql)
        assert not errors, (sql, errors)
        if ordered:
            assert observed == expected, ('terminal ordered sequence', sql, observed, expected)
        else:
            # Unordered slices and this fixture's tied minimum-key prefix
            # permit any count-correct subbag of the independently eligible
            # rows. The oracle's arbitrary tie order is not a SQL contract.
            available = db.execute(membership_sql.replace('business.orders', scan)).fetchall()
            available = Counter(tuple(None if value is None else str(value) for value in row)
                                for row in available)
            assert len(observed) == len(expected) and not Counter(map(tuple, observed)) - available, (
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
        wire = query('SELECT pg_catalog.lemo_compile(' + literal(sql) + ')')[0][0]
        assert wire.startswith('LEMO_NATIVE_QUERY '), wire[:100]
        evidence.append({'sql': sql, 'rows': len(observed), 'public_columns': len(labels),
                         'public_labels': actual_labels, 'tasks': counts, 'distributed_plan': physical,
                         'terminal': True, 'ordered_sequence': ordered,
                         'slice_semantics': 'ordered' if ordered else ('tied-prefix' if 'ORDER BY' in sql else 'unordered')})
    # Original fixed-source occurrences and NULL/repeated rows remain unchanged.
    # row_number uses the full public payload as its key. Remaining ties are
    # identical rows, so a bag comparison never prescribes a tie-to-payload
    # assignment or claims a terminal SQL ordering contract.
    full_window_order = 'ORDER BY user_id ASC NULLS FIRST,amount ASC NULLS LAST'
    rows_frame = ' ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW'
    range_frame = ' RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW'
    window_queries = [
        ('derived-ranking',
         'SELECT rank() OVER (ORDER BY user_id) FROM (SELECT user_id FROM business.orders) s',
         ['rank']),
        ('default-row-number',
         'SELECT user_id,amount,row_number() OVER (' + full_window_order + ') AS rn FROM business.orders',
         ['user_id', 'amount', 'rn']),
        ('default-rank',
         'SELECT user_id,amount,rank() OVER (ORDER BY user_id ASC NULLS FIRST) AS ranking FROM business.orders',
         ['user_id', 'amount', 'ranking']),
        ('default-dense-rank',
         'SELECT user_id,amount,dense_rank() OVER (ORDER BY user_id DESC NULLS LAST) AS dense FROM business.orders',
         ['user_id', 'amount', 'dense']),
        ('explicit-rows',
         'SELECT user_id,amount,row_number() OVER (' + full_window_order + rows_frame + ') AS rn FROM business.orders',
         ['user_id', 'amount', 'rn']),
        ('explicit-equivalent-range',
         'SELECT user_id,amount,rank() OVER (ORDER BY user_id ASC NULLS FIRST' + range_frame + ') AS ranking FROM business.orders',
         ['user_id', 'amount', 'ranking']),
        ('shared-three-ranking',
         'SELECT user_id,amount,row_number() OVER (' + full_window_order + ') AS rn,'
         'rank() OVER (' + full_window_order + ') AS ranking,'
         'dense_rank() OVER (' + full_window_order + ') AS dense FROM business.orders',
         ['user_id', 'amount', 'rn', 'ranking', 'dense']),
        ('hidden-order-duplicate-labels-and-slots',
         'SELECT user_id AS duplicate,rank() OVER (ORDER BY amount DESC NULLS FIRST) AS duplicate,'
         'rank() OVER (ORDER BY amount DESC NULLS FIRST) AS duplicate FROM business.orders WHERE user_id IS NOT NULL',
         ['duplicate', 'duplicate', 'duplicate']),
        ('empty-filter-positive-single',
         'SELECT user_id,amount,dense_rank() OVER (' + full_window_order + rows_frame + ') AS dense '
         'FROM business.orders WHERE amount IS NULL AND user_id IS NULL',
         ['user_id', 'amount', 'dense']),
    ]

    # PARTITION BY uses actual fixed input identities. Hash domains do not
    # promise a terminal SQL sequence; the independent oracle remains a bag.
    hash_window_queries = [
        ('hash-default-row-number',
         'SELECT user_id,amount,row_number() OVER (PARTITION BY user_id ORDER BY amount ASC NULLS FIRST) AS rn '
         'FROM business.orders', ['user_id', 'amount', 'rn'], 1),
        ('hash-default-rank-hidden-columns',
         'SELECT rank() OVER (PARTITION BY user_id ORDER BY amount) FROM business.orders', ['rank'], 1),
        ('hash-desc-dense-rank',
         'SELECT user_id,amount,dense_rank() OVER (PARTITION BY user_id ORDER BY amount DESC NULLS FIRST) AS dense '
         'FROM business.orders', ['user_id', 'amount', 'dense'], 1),
        ('hash-tuple-rank',
         'SELECT user_id,amount,rank() OVER (PARTITION BY amount,user_id ORDER BY user_id ASC NULLS FIRST' +
         rows_frame + ') AS ranking FROM business.orders', ['user_id', 'amount', 'ranking'], 2),
        ('hash-tuple-shared-three-ranking',
         'SELECT user_id,amount,row_number() OVER (PARTITION BY user_id,amount ORDER BY user_id ASC NULLS FIRST,amount DESC NULLS LAST) AS rn,'
         'rank() OVER (PARTITION BY user_id,amount ORDER BY user_id ASC NULLS FIRST,amount DESC NULLS LAST) AS ranking,'
         'dense_rank() OVER (PARTITION BY user_id,amount ORDER BY user_id ASC NULLS FIRST,amount DESC NULLS LAST) AS dense '
         'FROM business.orders', ['user_id', 'amount', 'rn', 'ranking', 'dense'], 2),
        ('hash-hidden-partition-duplicate-labels-and-slots',
         'SELECT amount AS duplicate,rank() OVER (PARTITION BY user_id ORDER BY amount DESC NULLS FIRST) AS duplicate,'
         'rank() OVER (PARTITION BY user_id ORDER BY amount DESC NULLS FIRST) AS duplicate '
         'FROM business.orders WHERE amount IS NOT NULL', ['duplicate', 'duplicate', 'duplicate'], 1),
        ('hash-empty-filter-positive-domains',
         'SELECT user_id,amount,dense_rank() OVER (PARTITION BY user_id,amount ORDER BY amount ASC NULLS LAST' +
         rows_frame + ') AS dense FROM business.orders WHERE amount IS NULL AND user_id IS NULL',
         ['user_id', 'amount', 'dense'], 2),
        ('hash-null-partition-hidden-payload',
         'SELECT row_number() OVER (PARTITION BY user_id ORDER BY amount DESC NULLS LAST) AS rn '
         'FROM business.orders WHERE user_id IS NULL', ['rn'], 1),
    ]
    # The coordinator copies the actual PG partition setting into the original
    # Spark requirements options. Do not guess the engine's default bucket count.
    hash_reducers = int(query('SHOW lemo.query_partitions')[0][0])
    assert hash_reducers > 1, hash_reducers

    def hash_window_domain(physical, counts, sources, key_count):
        sections = {int(section.split()[0]): section for section in stage_sections(physical)}
        source = next(iter(sources))
        reducer = next(iter(set(counts) - sources))
        assert 'exchanges_omitted ' not in sections[source] and 'output_summary_records_omitted ' not in sections[source], physical
        exchanges = re.findall(r'^exchange (\d+) output_port (\d+) kind 0 buckets (\d+) key_field \d+ keys (\d+(?:,\d+)*)$',
                               sections[source], re.MULTILINE)
        assert len(exchanges) == 1, physical
        exchange, port, buckets, keys = exchanges[0]
        key_fields = [int(field) for field in keys.split(',')]
        assert int(buckets) == hash_reducers and len(key_fields) == len(set(key_fields)) == key_count, physical
        # Real PlanText enums: ExchangeKind::Hash=0, OutputLayout::Hash=1,
        # PartitionReadKind::Shuffle=2. These are the bounded owner summaries,
        # not an invented HashBucket label or a sample of the first few Tasks.
        layouts = re.findall(r'^output_summary port (\d+) layout 1 buckets (\d+) partition \d+ task_occurrences (\d+) keys (\d+(?:,\d+)*)$',
                             sections[source], re.MULTILINE)
        assert layouts == [(port, buckets, str(len(source_files)), keys)], physical
        assert 'input_summary_records_omitted ' not in sections[reducer], physical
        reads = list(input_summaries(sections[reducer]))
        assert len(reads) == 1 and int(reads[0]['kind']) == 2 and int(reads[0]['exchange']) == int(exchange), physical
        assert int(reads[0]['producer_stage_id']) == source and int(reads[0]['output_port']) == int(port), physical
        assert int(reads[0]['source_records']) == 0 and int(reads[0]['records']) > 0, physical
        return {'hash_exchange': int(exchange), 'hash_buckets': int(buckets), 'hash_key_fields': key_fields,
                'source_stage': source, 'window_stage': reducer}

    def window_description(description, labels):
        assert description and struct.unpack_from('!H', description)[0] == len(labels), description
        offset, actual_labels, oids = 2, [], []
        for _ in labels:
            end = description.index(b'\0', offset)
            actual_labels.append(description[offset:end].decode())
            # Field metadata after name: table OID(4), attribute(2), type OID(4),
            # length(2), typmod(4), format(2). All fixture public fields are int8.
            oids.append(struct.unpack_from('!I', description, end + 7)[0])
            offset = end + 19
        assert offset == len(description), description
        assert actual_labels == labels and oids == [20] * len(labels), (actual_labels, labels, oids)
        return actual_labels, oids

    all_window_queries = [(name, sql, labels, 0) for name, sql, labels in window_queries] + hash_window_queries
    for index, (name, sql, labels, partition_keys) in enumerate(all_window_queries, 1):
        reference = db.execute(sql.replace('business.orders', scan)).fetchall()
        expected = [[None if value is None else str(value) for value in row] for row in reference]
        observed, errors, description, _ = client.query(sql)
        assert not errors, (name, sql, errors)
        assert Counter(map(tuple, observed)) == Counter(map(tuple, expected)), (name, sql, observed, expected)
        actual_labels, oids = window_description(description, labels)
        if name in ('empty-filter-positive-single', 'hash-empty-filter-positive-domains'):
            assert not observed, (name, observed)
        # Actual extended-protocol statement Describe verifies public labels and
        # BIGINT before execution; reuse the resident protocol helper and socket.
        statement = ('spark_window_describe_' + str(index)).encode()
        client.socket.sendall(packet(b'P', statement + b'\0' + sql.encode() + b'\0' + struct.pack('!H', 0)) +
                              packet(b'D', b'S' + statement + b'\0') + packet(b'S'))
        _, describe_errors, described, _ = client.read_until(b'Z')
        assert not describe_errors, (name, describe_errors)
        assert window_description(described, labels) == (actual_labels, oids), (name, described)
        client.socket.sendall(packet(b'C', b'S' + statement + b'\0') + packet(b'S'))
        _, close_errors, _, _ = client.read_until(b'Z')
        assert not close_errors, (name, close_errors)
        explained = json.loads(query('EXPLAIN (FORMAT JSON) ' + sql)[0][0])[0]
        assert explained['Planning Path'] == 'native' and explained['Fallback'].startswith('disabled'), explained
        physical = explained['Distributed Plan']
        assert 'Spark SQLExecutionRDD' in physical, physical
        counts, sources = task_counts(physical), source_stages(physical)
        assert len(counts) == 2 and len(sources) == 1, physical
        assert sum(counts[stage] for stage in sources) == len(source_files), physical
        assert sum(value for stage, value in counts.items() if stage not in sources) == (hash_reducers if partition_keys else 1), physical
        hash_domain = hash_window_domain(physical, counts, sources, partition_keys) if partition_keys else None
        print(f'SPARK_WINDOW_PLAN case={name} partition_keys={partition_keys} rows={len(observed)}\n{physical}', flush=True)
        wire = query('SELECT pg_catalog.lemo_compile(' + literal(sql) + ')')[0][0]
        assert wire.startswith('LEMO_NATIVE_QUERY '), wire[:100]
        evidence.append({'sql': sql, 'case': name, 'rows': len(observed), 'window': True,
                         'public_columns': len(labels), 'public_labels': actual_labels, 'public_type_oids': oids,
                         'statement_describe': True, 'tasks': counts, 'distributed_plan': physical,
                         'partition_key_count': partition_keys, 'hash_domain': hash_domain,
                         'result_comparison': 'bag; full-payload keys for row_number'})
    # These failures stay within ordinary business-table SQL. They must refuse
    # the uninstalled native families rather than invoke the old whole-query path.
    unsupported = [
        'SELECT user_id,amount FROM business.orders WHERE user_id=999999',
        'SELECT count(1) FROM business.orders',
        'SELECT sum(amount) FROM business.orders',
        'SELECT l.user_id FROM business.orders l JOIN business.orders r ON l.user_id=r.user_id',
        'SELECT user_id,amount FROM business.orders ORDER BY user_id+amount LIMIT 2',
        'SELECT user_id,amount FROM business.orders ORDER BY user_id FETCH FIRST 2 ROWS WITH TIES',
    ]
    # SQLSTATE is checked at the real boundary that rejects each query. Some
    # shapes can fail existing PG admission before reaching the new adapter;
    # these cases do not assert an unobserved downstream rejection mechanism.
    window_unsupported = [
        'SELECT rank() OVER (PARTITION BY user_id+amount ORDER BY amount) FROM business.orders',
        'SELECT rank() OVER () FROM business.orders',
        'SELECT rank() OVER (ORDER BY user_id),dense_rank() OVER (ORDER BY amount) FROM business.orders',
        'SELECT lag(amount) OVER (ORDER BY user_id) FROM business.orders',
        'SELECT percent_rank() OVER (ORDER BY user_id) FROM business.orders',
        'SELECT rank() OVER (ORDER BY user_id ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) FROM business.orders',
        'SELECT rank() OVER (ORDER BY user_id ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW EXCLUDE CURRENT ROW) FROM business.orders',
        'SELECT rank() OVER (ORDER BY user_id GROUPS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) FROM business.orders',
        'SELECT rank() OVER (ORDER BY user_id+amount) FROM business.orders',
        'SELECT count(*),rank() OVER (ORDER BY user_id) FROM business.orders GROUP BY user_id',
        'SELECT rank() OVER (ORDER BY l.user_id) FROM business.orders l JOIN business.orders r ON l.user_id=r.user_id',
        'SELECT DISTINCT user_id,rank() OVER (ORDER BY user_id) FROM business.orders',
        'SELECT user_id,rank() OVER (ORDER BY user_id) FROM business.orders ORDER BY user_id',
        'SELECT user_id,rank() OVER (ORDER BY user_id) FROM business.orders LIMIT 2',
        'SELECT user_id,rank() OVER (ORDER BY user_id) FROM business.orders OFFSET 1',
    ]
    unsupported.extend(window_unsupported)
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
          'ordered LIMIT/OFFSET and unordered Collect slices, global and direct-partition ranking Window, NULL/duplicate/empty-result, '
          'actual map/reducer domains, public labels and unsupported-family refusal', flush=True)
