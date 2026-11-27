"""Spark source AQE through actual PG Portals, registered Workers and SQL oracle."""
from collections import Counter
import json
import re
import struct
import time

from plan_description import task_counts, source_stages
from rpc_fixture import observe_queries
from test_pg_custom_scan import packet


def check_ordered_region(client, db, scan, endpoint, root, shared, grouped=False, branches=False, recovery=False, cancel=False):
    aggregates = 'count(*),count(r.amount)' if shared else 'count(*)'
    sql = (f'SELECT l.amount,{aggregates} FROM business.orders l JOIN business.orders r '
           'ON l.user_id=r.user_id ' + ('' if shared else 'WHERE r.amount IS NOT NULL ') +
           'GROUP BY l.amount')
    if grouped:
        sql = ('WITH grouped AS NOT MATERIALIZED (SELECT user_id,amount FROM business.orders '
               'GROUP BY user_id,amount) SELECT l.amount,count(*),count(r.amount) '
               'FROM grouped l JOIN grouped r ON l.user_id=r.user_id GROUP BY l.amount')
    if branches:
        sql = ('SELECT l.amount,count(*),count(r.amount) FROM business.orders l '
               'JOIN business.orders r ON l.user_id=r.user_id GROUP BY l.amount '
               'UNION ALL SELECT r.amount,count(*),count(l.amount) FROM business.orders l '
               'JOIN business.orders r ON l.user_id=r.user_id GROUP BY r.amount')
    reference = [[None if value is None else str(value) for value in row]
                 for row in db.execute(sql.replace('business.orders', scan)).fetchall()]
    assert reference, sql
    previous = set(observe_queries(endpoint))
    portal = b'shared_graph'
    parse = b'shared_graph\0' + sql.encode() + b'\0' + struct.pack('!H', 0)
    bind = portal + b'\0shared_graph\0' + struct.pack('!HHH', 0, 0, 0)
    client.socket.sendall(packet(b'P', parse) + packet(b'B', bind) +
                          packet(b'E', portal + b'\0' + struct.pack('!I', 0)) + packet(b'H'))
    if cancel:
        deadline = time.monotonic() + 20
        log = root / 'coordinator.log'

        def wait_for(predicate):
            while not predicate():
                assert time.monotonic() < deadline, log.read_text()
                time.sleep(.02)

        wait_for((root / 'aqe-install-ready').is_file)
        try:
            client.cancel()
            wait_for(lambda: '"event":"query_cancel_requested"' in log.read_text())
        finally:
            (root / 'aqe-install-release').touch()
        rows, errors, _, kind = client.read_until(b's')
        assert not rows and kind == b'E' and [error['C'] for error in errors] == ['57014'], (rows, kind, errors)
        client.socket.sendall(packet(b'S'))
        assert not client.read_until(b'Z')[1]
        wait_for(lambda: 'PG_SHARED_GRAPH_INSTALL_CANCELLED dispatch_past_gate=0 retries=0' in log.read_text())
        assert '"event":"adaptive_source_revision"' not in log.read_text()
        rows, errors, _, _ = client.query('SELECT 1')
        assert rows == [['1']] and not errors
        print('PASS PG cancelled before graph write: SQLSTATE 57014, no post-gate dispatch or retry, no result', flush=True)
        return
    rows, errors, _, kind = client.read_until(b's')
    assert not errors and kind == b'C', (sql, errors, kind)
    assert Counter(map(tuple, rows)) == Counter(map(tuple, reference)), (sql, rows, reference)
    observations = observe_queries(endpoint)
    added = set(observations) - previous
    assert len(added) == 1, added
    observation = observations[added.pop()]
    plan = observation.execution_plan
    assert 'Spark SQLExecutionRDD' in plan, plan
    assert any(stage.startswith('format 26 ') and
               '\nrequired_task_protocol 86\n' in stage
               for stage in plan.split(' native_fragment\n')[1:]), plan
    if recovery:
        assert 'PG_SHARED_GRAPH_RECOVERY map_retries=1 selected_branches=2' in (root / 'coordinator.log').read_text()
        print('PASS PG shared Shuffle graph recovery: one map retry, both branches selected, DuckDB row bags match', flush=True)
    elif shared:
        joins = [stage for stage in plan.split(' native_fragment\n')[1:]
                 if '\nrequired_task_protocol 86\n' in stage]
        if branches:
            assert len(joins) == 2, plan
            readers = [set(re.findall(r'(?m)^input_summary port \d+ kind 2 exchange (\d+) producer_stage_id (\d+)', stage))
                       for stage in joins]
            assert readers[0] & readers[1], plan
            print('PASS PG distinct Join stages share one Shuffle: ' + str(readers), flush=True)
        else:
            assert len(joins) == 1, plan
            inputs = re.findall(r'^input_summary port (\d+) kind 2 exchange (\d+) producer_stage_id (\d+)',
                                joins[0], re.MULTILINE)
            assert len(inputs) == 2 and len({port for port, _, _ in inputs}) == 2, plan
            assert len({(exchange, producer) for _, exchange, producer in inputs}) == 1, plan
        deadline = time.monotonic() + 5
        admissions = []
        while not admissions and time.monotonic() < deadline:
            for line in (root / 'coordinator.log').read_text().splitlines():
                if '"event":"source_shared_hash_aqe_admitted"' in line:
                    admissions.append(json.loads(line))
            if not admissions:
                time.sleep(.02)
        assert len(admissions) == 1 and admissions[0]['stages'] == len(task_counts(plan)), admissions
        if not branches: print('PASS PG shared Hash Shuffle: two input ports, one producer ' + str(inputs), flush=True)
    client.socket.sendall(packet(b'S'))
    _, errors, _, _ = client.read_until(b'Z')
    assert not errors, errors
    if not recovery:
        print('PASS PG ordered Inner Join inside Region (Task86); DuckDB row bags match', flush=True)


def run_spark_aqe(*, client, query, db, source_files, root, literal, endpoint, case):
    assert len(source_files) == 3 and source_files[0] == source_files[2], source_files
    enabled = case == 'spark-aqe'
    scan = 'read_parquet([' + ','.join(literal(path) for path in source_files) + '])'
    query('SET lemo.query_partitions=3')
    if case == 'spark-shared-branches-install-cancel':
        return check_ordered_region(client, db, scan, endpoint, root, True, branches=True, cancel=True)
    if case == 'spark-shared-branches-install-abort':
        check_ordered_region(client, db, scan, endpoint, root, True, branches=True)
        assert 'PG_SHARED_GRAPH_INSTALL_ABORT rejected=1 original_tasks_selected=1 retries=0' in (root / 'coordinator.log').read_text()
        print('PASS PG pre-write graph abort: both original branches selected, zero retries, DuckDB row bags match', flush=True)
        return
    if case == 'spark-shared-branches-rejection':
        check_ordered_region(client, db, scan, endpoint, root, True, branches=True)
        assert 'PG_SHARED_GRAPH_REJECTION rejected=1 original_tasks_selected=1 retries=0' in (root / 'coordinator.log').read_text()
        print('PASS PG rejected graph: both original branches selected, zero retries, DuckDB row bags match', flush=True)
        return
    if case == 'spark-shared-branches-recovery':
        return check_ordered_region(client, db, scan, endpoint, root, True, branches=True, recovery=True)
    if case in ('spark-ordered-region', 'spark-shared-shuffle', 'spark-shared-grouping', 'spark-shared-branches'):
        return check_ordered_region(client, db, scan, endpoint, root, case != 'spark-ordered-region', grouped=case == 'spark-shared-grouping', branches=case == 'spark-shared-branches')
    evidence = []

    def expected(sql):
        result = db.execute(sql.replace('business.orders', scan))
        # PG 17.4 pg_proc: SUM(int8) returns numeric; MIN/MAX/count return int8.
        # DuckDB's independently bound HUGEINT sum therefore maps to NUMERIC OID.
        oids = [{'BIGINT': 20, 'HUGEINT': 1700}[str(column[1])] for column in result.description]
        return [[None if value is None else str(value) for value in row]
                for row in result.fetchall()], oids

    queries = [
        'SELECT user_id,count(*) AS n FROM business.orders GROUP BY user_id',
        'SELECT user_id,count(amount) AS nonnull_count,count(*) AS n '
        'FROM business.orders GROUP BY user_id',
        'SELECT amount,count(*) AS n FROM business.orders GROUP BY amount',
        'SELECT user_id,count(*) AS n FROM business.orders '
        'WHERE amount IS NULL GROUP BY user_id',
        # Each aggregate and their mixed state layout must survive the same
        # source coalescing path, including a NULL grouping key and repeated files.
        'SELECT user_id,sum(amount) AS total FROM business.orders GROUP BY user_id',
        'SELECT user_id,min(amount) AS smallest FROM business.orders GROUP BY user_id',
        'SELECT user_id,max(amount) AS largest FROM business.orders GROUP BY user_id',
        'SELECT user_id,sum(amount) AS total,min(amount) AS smallest,max(amount) AS largest,'
        'count(amount) AS nonnull_count,count(*) AS n FROM business.orders GROUP BY user_id',
        'SELECT user_id,sum(amount) AS total,min(amount) AS smallest,max(amount) AS largest,'
        'count(amount) AS nonnull_count,count(*) AS n FROM business.orders '
        'WHERE amount IS NULL GROUP BY user_id',
        # Repeated execution gets a fresh controller and retains the fixed input bag.
        'SELECT user_id,count(*) AS n FROM business.orders GROUP BY user_id',
        # Runtime emptiness must travel through the same source graph installer.
        'SELECT user_id,count(*) AS n FROM business.orders WHERE user_id=987654321::bigint GROUP BY user_id',
        'SELECT user_id,sum(amount),min(amount),max(amount),count(*) '
        'FROM business.orders WHERE user_id=987654321::bigint GROUP BY user_id',
    ]
    for index, sql in enumerate(queries):
        reference, expected_oids = expected(sql)
        empty = not reference
        assert empty or len(reference) > 1, (sql, reference)
        previous = set(observe_queries(endpoint))
        statement = ('spark_aqe_' + str(index)).encode()
        portal = statement + b'_portal'
        parse = statement + b'\0' + sql.encode() + b'\0' + struct.pack('!H', 0)
        bind = portal + b'\0' + statement + b'\0' + struct.pack('!HHH', 0, 0, 0)

        def execute(limit):
            return packet(b'E', portal + b'\0' + struct.pack('!I', limit))

        client.socket.sendall(packet(b'P', parse) + packet(b'B', bind) +
                              packet(b'D', b'P' + portal + b'\0') + execute(1) + packet(b'H'))
        first, errors, description, kind = client.read_until(b's')
        assert not errors and kind == (b'C' if empty else b's') and len(first) == (0 if empty else 1), (sql, errors, kind, first)
        assert description and struct.unpack('!H', description[:2])[0] == len(expected_oids), (sql, description)
        offset = 2
        public_oids = []
        for _ in expected_oids:
            offset = description.index(b'\0', offset) + 1
            _, _, oid, _, _, form = struct.unpack('!IhIhiH', description[offset:offset + 18])
            offset += 18
            assert form == 0, (sql, form)
            public_oids.append(oid)
        assert offset == len(description) and public_oids == expected_oids, (sql, public_oids, expected_oids)
        observed = observe_queries(endpoint)
        added = set(observed) - previous
        assert len(added) == 1, added
        query_id = next(iter(added))
        observation = observed[query_id]
        original = task_counts(observation.execution_plan)
        sources = source_stages(observation.execution_plan)
        assert 'Spark SQLExecutionRDD' in observation.execution_plan, observation.execution_plan
        assert len(original) == 2 and len(sources) == 1, observation.execution_plan
        producer = next(iter(sources))
        consumer = next(iter(set(original) - sources))
        assert original == {producer: 3, consumer: 3}, original
        # The live Portal retains the result and its advisory published statistics.
        # Statistics are observation only; they never authorize replay or revision.
        selected = {}
        stage = None
        for line in observation.stage_statistics.splitlines():
            if line.startswith('stage '):
                stage = int(line.split()[1])
                selected[stage] = []
            elif line.startswith('selected '):
                selected[stage].append(tuple(map(int, line.split()[1:])))
        effective = {stage: len(attempts) for stage, attempts in selected.items()}
        expected_consumers = (0 if empty else 1) if enabled else 3
        assert effective == {producer: 3, consumer: expected_consumers}, (sql, original, effective)
        assert all(len({attempt[0] for attempt in attempts}) == len(attempts)
                   for attempts in selected.values()), selected
        # Only the actual source-controller installation branch emits this event.
        deadline = time.monotonic() + 5
        while True:
            events = []
            for line in observation.events.splitlines():
                try:
                    record = json.loads(line)
                except ValueError:
                    continue
                if record.get('event') == 'adaptive_source_revision':
                    events.append(record)
            if events or not enabled or time.monotonic() >= deadline:
                break
            time.sleep(.02)
            observation = observe_queries(endpoint)[query_id]
        assert bool(events) == enabled, (sql, enabled, observation.events)
        if enabled:
            assert len(events) == 1 and events[0]['stage_id'] == consumer, events
            assert events[0]['tasks_before'] == 3 and events[0]['tasks_after'] == expected_consumers, events
            assert bool(events[0].get('graph_replacement')) == empty, events
        rest = []
        if not empty:
            client.socket.sendall(execute(0) + packet(b'H'))
            rest, errors, _, kind = client.read_until(b's')
            assert not errors and kind == b'C', (sql, errors, kind)
        assert Counter(map(tuple, first + rest)) == Counter(map(tuple, reference)), (sql, first + rest, reference)
        client.socket.sendall(packet(b'C', b'P' + portal + b'\0') +
                              packet(b'C', b'S' + statement + b'\0') + packet(b'S'))
        _, errors, _, _ = client.read_until(b'Z')
        assert not errors, errors
        item = {'sql': sql, 'query_id': query_id, 'rows': len(reference),
                'original_tasks': original, 'effective_tasks': effective, 'public_oids': public_oids,
                'source_revision_events': events, 'selected': selected}
        evidence.append(item)
        print('SPARK_PG_AQE ' + json.dumps(item, sort_keys=True), flush=True)

    # Plans outside this single Hash domain keep their original executable path.
    for sql in [
        'SELECT user_id,amount FROM business.orders',
        'SELECT count(*) FROM business.orders',
        'SELECT user_id,count(*) FROM business.orders WHERE user_id IS NULL AND amount IS NULL GROUP BY user_id',
        'SELECT sum(amount),min(amount),max(amount) FROM business.orders WHERE 1=0',
        'SELECT user_id,sum(amount),min(amount),max(amount) FROM business.orders WHERE 1=0 GROUP BY user_id',
        'SELECT count(total) FROM (SELECT user_id,sum(amount) AS total FROM business.orders GROUP BY user_id) s',
        'SELECT count(total) FROM (SELECT user_id,sum(amount) AS total FROM business.orders WHERE amount IS NULL GROUP BY user_id) s',
    ]:
        actual = query(sql)
        reference, expected_oids = expected(sql)
        assert Counter(map(tuple, actual)) == Counter(map(tuple, reference)), (sql, actual, reference)
    (root / 'spark-aqe-acceptance.json').write_text(json.dumps({
        'case': case, 'planning_engine': 'spark', 'source_aqe_enabled': enabled,
        'queries': evidence, 'scope': 'PG Portal -> native Spark source AQE -> registered Workers -> oracle bag',
    }, indent=2) + '\n')
    print('PASS Spark PG source AQE ' + case + ': complete NULL/duplicate bags, live Portal, '
          'source revision provenance and selected Task domains', flush=True)
