"""Spark source AQE through actual PG Portals, registered Workers and SQL oracle."""
from collections import Counter
import hashlib
import json
import re
import shlex
import struct
import threading
import time

from plan_description import input_summaries, producer_stages, stage_sections, task_counts, source_stages
from rpc_fixture import observe_queries
from test_pg_custom_scan import packet


class LateCompletionGate:
    """Hold one real Worker success until PG cancellation has been accepted."""

    def __init__(self, endpoint, root, delayed_branch=None):
        from grpc_transport import ProxyServer

        self.ready = root / 'aqe-post-install-ready'
        self.delayed_branch = delayed_branch
        self.held = threading.Event()
        self.lock = threading.Lock()
        self.request = None
        self.proxy = ProxyServer(endpoint, self.handle)
        self.proxy.start()

    def handle(self, request, context, connection):
        from grpc_transport import RpcCall, forward, message_class, method_descriptor

        if request.method != 'TaskStatusUpdates' or not self.ready.is_file():
            return forward(connection, request)
        query, _, *branches = self.ready.read_text().split()
        stages = set(map(int, branches if self.delayed_branch is None else [branches[self.delayed_branch]]))
        updates = request.message.updates
        intercepted = False
        with self.lock:
            for index, update in enumerate(updates):
                if self.request is not None:
                    held = self.request.message.updates[0]
                    if (request.message.registration != self.request.message.registration or
                            update.identity != held.identity or update.sequence != held.sequence):
                        continue
                else:
                    if (update.state != 'succeeded' or update.identity.query_id != query or
                            update.identity.stage_id not in stages):
                        continue
                    message = type(request.message)(
                        worker_id=request.message.worker_id, incarnation=request.message.incarnation,
                        registration=request.message.registration, updates=[update])
                    self.request = RpcCall(request.service, request.method, message)
                del updates[index]
                intercepted = True
                break
        if updates or not intercepted:
            ack = forward(connection, request)
        else:
            method = method_descriptor(request.service, request.method)
            ack = message_class(method.output_type)(state='accepted')
        if intercepted:
            self.held.set()
        return ack

    def release(self):
        from grpc_transport import forward

        assert self.held.is_set()
        assert forward(self.proxy.connection, self.request).state == 'accepted'


def _query_events(path, query_id):
    if not path.is_file():
        return []
    complete, _, _ = path.read_text().rpartition('\n')
    records = (json.loads(line) for line in complete.splitlines() if line.startswith('{'))
    return [record for record in records if record.get('query_id') == query_id]

def _wait_for(read, label):
    deadline = time.monotonic() + 20
    while True:
        value = read()
        if value:
            return value
        assert time.monotonic() < deadline, label
        time.sleep(.02)

def _cancel_after_install(client, endpoint, root, gate):
    from grpc_transport import call, channel

    assert gate.held.wait(20), 'no successful Worker notification for an installed branch'
    query, producer, *branches = gate.ready.read_text().split()
    notice = gate.request.message
    completion = notice.updates[0]
    identity = completion.identity
    assert identity.query_id == query and str(identity.stage_id) in branches
    assert completion.state == 'succeeded'
    log = root / 'coordinator.log'
    log_dir = root / 'master' / 'logs'
    attempts_log = log_dir / 'query-history.log'
    schedule_log = log_dir / 'scheduling.log'
    identity_fields = ('stage_id', 'task_id', 'attempt_id')
    task = tuple(getattr(identity, field) for field in identity_fields)

    def dispatches():
        return [event for event in _query_events(schedule_log, query) if event['event'] == 'dispatch']

    def matches_task(event):
        return tuple(event.get(field) for field in identity_fields) == task

    _wait_for(lambda: any(matches_task(event) and event['worker_id'] == notice.worker_id
                         and event['registration'] == notice.registration for event in dispatches()),
             'new branch task was not dispatched to the Worker that reported success')
    client.cancel()
    cancelled = _wait_for(lambda: next((event for event in _query_events(log, query)
                                       if event['event'] == 'query_cancel_requested'), None),
                         'Master did not accept cancellation for the installed graph')
    # Dispatch timestamps are recorded at the scheduler, before the records
    # reach the log file. Keep the replay in a later clock tick than acceptance.
    _wait_for(lambda: time.time_ns() // 1_000_000 > cancelled['timestamp_ms'],
             'clock did not advance past cancellation acceptance')
    gate.release()
    rows, errors, _, kind = client.read_until(b's')
    assert not rows and kind == b'E' and [error['C'] for error in errors] == ['57014'], (rows, kind, errors)
    client.socket.sendall(packet(b'S'))
    assert not client.read_until(b'Z')[1]

    with channel(endpoint) as connection:
        def workers_drained():
            members = call(connection, 'Cluster', 'Members').members
            return len(members) == 2 and all(member.state == 'alive' and not member.occupied and
                                             not member.reserved for member in members)

        _wait_for(workers_drained, 'Worker occupancy or reservations did not drain')
    attempt_pattern = 'session-*/tasks/q' + query.encode().hex() + '-*'
    _wait_for(lambda: not any(path for worker in ('worker', 'native-worker')
                             for path in (root / worker).glob(attempt_pattern)),
             'cancelled query left Worker attempt artifacts')
    history = _wait_for(lambda: [event for event in _query_events(attempts_log, query)
                                if event['event'] == 'query_state' and event['state'] == 'cancelled'],
                       'Master did not record terminal cancellation')
    assert history[-1]['sqlstate'] == '57014', history
    records = _query_events(attempts_log, query)
    assert not any(event.get('state') == 'selected' and matches_task(event) for event in records), records
    assert not any(event['event'] == 'result_cursor_opened' or
                   (event['event'] == 'query_state' and event['state'] == 'succeeded')
                   for event in records), records
    final_dispatches = dispatches()
    assert all(event['timestamp_ms'] <= cancelled['timestamp_ms'] for event in final_dispatches), final_dispatches
    assert all(event['attempt_id'] == 0 for event in final_dispatches), final_dispatches
    # Dispatch diagnostics include placements rejected before Worker admission.
    # Count actual producer outputs by Task identity across both Workers.
    map_tasks = {event['task_id'] for event in final_dispatches if event['stage_id'] == int(producer)}
    map_outputs = [event for worker_log in ('worker.log', 'worker-native.log')
                   for event in _query_events(root / worker_log, query)
                   if event['event'] == 'candidate_output_published' and event['stage_id'] == int(producer)]
    assert map_tasks and Counter(event['task_id'] for event in map_outputs) == Counter(map_tasks), map_outputs
    rows, errors, _, _ = client.query('SELECT 1')
    assert rows == [['1']] and not errors
    (root / 'aqe-post-install-cancel.json').write_text(json.dumps({
        'query': query, 'shared_shuffle_stage': int(producer), 'replacement_branches': list(map(int, branches)),
        'late_success': task, 'worker_id': notice.worker_id, 'status_sequence': completion.sequence,
        'acknowledged_after_cancel': True, 'sqlstate': '57014', 'rows': 0,
        'dispatches_before_cancel': len(final_dispatches), 'dispatches_after_cancel': 0, 'shuffle_recomputations': 0,
        'late_success_selected': False, 'workers_drained': True,
    }, indent=2) + '\n')
    print('PASS PG post-install cancellation: 57014, no result, Workers drained, late success ignored, zero dispatches or Shuffle recomputations after cancellation', flush=True)


def _check_source_adoption_failure(client, endpoint, root):
    from grpc_transport import call, channel

    rows, errors, _, kind = client.read_until(b's')
    assert not rows and kind == b'E' and [error['C'] for error in errors] == ['XX000'], (rows, kind, errors)
    assert 'fixture injected source adoption failure' in errors[0]['M'], errors
    client.socket.sendall(packet(b'S'))
    assert not client.read_until(b'Z')[1]

    query, producer, *branches = (root / 'aqe-post-install-ready').read_text().split()
    assert len(branches) == 2
    log = root / 'coordinator.log'
    _wait_for(lambda: f'PG_SHARED_GRAPH_SOURCE_ADOPTION_FAILED query={query}' in log.read_text(),
              'Coordinator did not settle the failed source adoption')
    with channel(endpoint) as connection:
        def workers_drained():
            members = call(connection, 'Cluster', 'Members').members
            return len(members) == 2 and all(member.state == 'alive' and not member.occupied and
                                             not member.reserved for member in members)

        _wait_for(workers_drained, 'Worker occupancy or reservations did not drain')
    attempt_pattern = 'session-*/tasks/q' + query.encode().hex() + '-*'
    _wait_for(lambda: not any(path for worker in ('worker', 'native-worker')
                              for path in (root / worker).glob(attempt_pattern)),
              'failed source adoption left Worker attempt artifacts')

    schedule_log = root / 'master' / 'logs' / 'scheduling.log'
    dispatches = [event for event in _query_events(schedule_log, query) if event['event'] == 'dispatch']
    assert any(str(event['stage_id']) == producer for event in dispatches), dispatches
    assert all(str(event['stage_id']) not in branches and event['attempt_id'] == 0 for event in dispatches), dispatches
    rows, errors, _, _ = client.query('SELECT 1')
    assert rows == [['1']] and not errors
    print('PASS PG source adoption failure: original error, no replacement dispatch or retry, Workers drained', flush=True)


def _release_sibling(root, gate):
    assert gate.held.wait(20), 'no successful Worker notice from the delayed branch'
    query_id, producer, *branches = gate.ready.read_text().split()
    assert len(branches) == 2, branches
    held = int(branches[gate.delayed_branch])
    leader = int(branches[1 - gate.delayed_branch])
    assert gate.request.message.updates[0].identity.stage_id == held
    history = root / 'master' / 'logs' / 'query-history.log'

    def states():
        complete, _, _ = history.read_text().rpartition('\n')
        return [record for record in map(json.loads, complete.splitlines())
                if record.get('query_id') == query_id and record['event'] == 'stage_state']

    deadline = time.monotonic() + 20
    while True:
        events = states()
        assert not any(event['stage_id'] == held and event['state'] == 'completed' for event in events), events
        running = {event['stage_id'] for event in events if event['state'] == 'running'}
        if {leader, held} <= running and any(event['stage_id'] == leader and event['state'] == 'completed'
                                               for event in events):
            first_completion = next(i for i, event in enumerate(events)
                                    if event['stage_id'] == leader and event['state'] == 'completed')
            assert {leader, held} <= {event['stage_id'] for event in events[:first_completion]
                                     if event['state'] == 'running'}, events
            break
        assert time.monotonic() < deadline, events
        time.sleep(.02)
    gate.release()
    return query_id, int(producer), leader, held, states


def _assert_sibling_order(root, endpoint, proof, rows):
    query_id, producer, leader, held, states = proof
    log = (root / 'coordinator.log').read_text()
    result = re.search(rf'^PG_SHARED_GRAPH_SIBLING_ORDER query={query_id} result_stage=(\d+) '
                       r'preparations=([1-9]\d*) selected_tasks=(\d+)$', log, re.MULTILINE)
    assert result, log
    result_stage = int(result[1])
    dispatch_log = root / 'master' / 'logs' / 'scheduling.log'
    deadline = time.monotonic() + 5
    while True:
        completed = [event for event in states() if event['state'] == 'completed']
        complete, _, _ = dispatch_log.read_text().rpartition('\n')
        dispatches = [record for record in map(json.loads, complete.splitlines())
                      if record.get('query_id') == query_id and record['event'] == 'dispatch']
        if any(event['stage_id'] == result_stage for event in dispatches) and len(completed) >= 4:
            break
        assert time.monotonic() < deadline, (completed, dispatches)
        time.sleep(.02)
    assert [event['stage_id'] for event in completed] == [producer, leader, held, result_stage], completed
    shared = [record for record in dispatches if record['stage_id'] == producer]
    first_branch = min(record['sequence'] for record in dispatches if record['stage_id'] in (leader, held))
    # A placement rejected before admission can select another Worker for
    # Attempt 0. The installed branches must never redispatch the producer.
    assert len({record['task_id'] for record in shared}) == completed[0]['round_selected_tasks'], shared
    assert all(record['attempt_id'] == 0 and record['sequence'] < first_branch for record in shared), shared
    executions = _worker_executions(endpoint)
    assert sum(executions.values()) == int(result[3]), executions
    print(f'PASS PG sibling completion order {leader}, {held}: both materializations observed before '
          f'Result AQE prepare, each Stage completed once, {len(rows)} rows match DuckDB', flush=True)


def _worker_executions(endpoint):
    from grpc_transport import call, channel

    with channel(endpoint) as connection:
        members = call(connection, 'Cluster', 'Members').members
    assert len(members) == 2 and all(member.state == 'alive' for member in members), members
    totals = {}
    for member in members:
        with channel(f'{member.endpoint.host}:{member.endpoint.port}') as connection:
            assert call(connection, 'Transport', 'Health').incarnation == member.incarnation
            totals[member.incarnation] = call(connection, 'Transport', 'Stats').executions
    return totals


def _check_result_read_loss(client, db, root, endpoint, previous, execute, reference):
    rows, errors, _, kind = client.read_until(b's')
    assert not errors and kind == b's' and len(rows) == 1, (rows, errors, kind)
    manifests = list((root / 'result-diagnostics').glob('*/result-remote.txt'))
    assert len(manifests) == 1, manifests
    header, identity, *entries = manifests[0].read_text().splitlines()
    query_id, count = shlex.split(identity)
    assert header == 'LEMO_REMOTE_RESULT 1' and len(entries) == int(count) >= 2
    result_stage = None
    paths = []
    task_outputs = set()
    for entry in entries:
        stage, task, attempt, output, _, incarnation, key, size, digest = shlex.split(entry)
        if result_stage is None:
            result_stage = stage
        assert stage == result_stage and attempt == '0', entry
        assert (task, output) not in task_outputs, (entry, entries)
        task_outputs.add((task, output))
        assert re.fullmatch(r'[a-zA-Z0-9-]+', key) and re.fullmatch(r'[a-zA-Z0-9-]+', incarnation), entry
        # The PG fixture publishes through WebHDFS. The Worker drops its
        # private link once the remote object has been confirmed.
        path = root / 'hdfs' / 'tables-query-results' / incarnation / (key + '.parquet')
        assert path.is_file() and path.stat().st_size == int(size), path
        assert hashlib.sha256(path.read_bytes()).hexdigest() == digest, path
        paths.append(path)
    assert len(set(paths)) == len(paths), paths

    first_partition = [[None if value is None else str(value) for value in row]
                       for row in db.execute('SELECT * FROM read_parquet(?)', [str(paths[0])]).fetchall()]
    assert first_partition and Counter(map(tuple, first_partition)) <= Counter(map(tuple, reference))
    if len(first_partition) > 1:
        client.socket.sendall(execute(len(first_partition) - 1) + packet(b'H'))
        remaining, errors, _, kind = client.read_until(b's')
        assert not errors and kind == b's', (remaining, errors, kind)
        rows.extend(remaining)
    assert Counter(map(tuple, rows)) == Counter(map(tuple, first_partition)), rows

    def query_events(path):
        complete, _, _ = path.read_text().rpartition('\n')
        records = (json.loads(line) for line in complete.splitlines() if line.startswith('{'))
        return [event for event in records if event.get('query_id') == query_id]

    def dispatches():
        return [event for event in query_events(root / 'master' / 'logs' / 'scheduling.log')
                if event['event'] == 'dispatch']

    log = root / 'coordinator.log'
    proof = re.search(rf'^PG_SHARED_GRAPH_RESULT_READ query={query_id} result_stage={result_stage} '
                      r'shuffle_stage=\d+ selected_tasks=(\d+)$', log.read_text(), re.MULTILINE)
    assert proof, log.read_text()
    selected_count = int(proof[1])
    deadline = time.monotonic() + 5
    while True:
        initial_dispatches = dispatches()
        identities = {(event['stage_id'], event['task_id'], event['attempt_id']) for event in initial_dispatches}
        if len(identities) == selected_count:
            break
        assert time.monotonic() < deadline, (selected_count, identities)
        time.sleep(.02)
    initial_executions = _worker_executions(endpoint)

    # The committed journal outlives this consumer, even on a failed read.
    # Corrupt the next object in place without changing its length.
    with paths[1].open('r+b') as output:
        first = output.read(1)
        output.seek(0)
        output.write(bytes([first[0] ^ 1]))
    retained = [hashlib.sha256(path.read_bytes()).digest() for path in paths]
    client.socket.sendall(execute(0) + packet(b'H'))
    repeated, errors, _, kind = client.read_until(b's')
    assert not repeated and kind == b'E' and len(errors) == 1 and errors[0]['C'] == '08006', (repeated, errors, kind)
    assert 'remote result fingerprint differs' in errors[0]['M'], errors
    client.socket.sendall(packet(b'S'))
    trailing, sync_errors, _, kind = client.read_until(b'Z')
    assert not trailing and not sync_errors and kind == b'Z', (trailing, sync_errors, kind)

    deadline = time.monotonic() + 20
    while True:
        events = query_events(log)
        if any(event['event'] == 'result_consumer_detached' for event in events):
            break
        assert time.monotonic() < deadline, events
        time.sleep(.02)

    assert [hashlib.sha256(path.read_bytes()).digest() for path in paths] == retained
    assert not any(event['event'] == 'query_released' for event in events), events
    lifecycle = ['result_cursor_opened', 'result_fetch_failed', 'result_cursor_closed', 'result_consumer_detached']
    observed_lifecycle = [event['event'] for event in events if event['event'] in lifecycle]
    assert observed_lifecycle == lifecycle, (observed_lifecycle, events)
    assert not any(event['event'] == 'result_eof' for event in events), events
    assert not any(event['event'] == 'remote_result_release_unconfirmed' for event in events), events
    published = [event for event in events if event['event'] == 'query_state' and event['state'] == 'succeeded']
    assert len(published) == 1, events
    assert next(event for event in events if event['event'] == 'result_fetch_failed')['sqlstate'] == '08006'
    final_dispatches = dispatches()
    assert final_dispatches == initial_dispatches, (initial_dispatches, final_dispatches)
    assert _worker_executions(endpoint) == initial_executions, initial_executions
    observed = set(observe_queries(endpoint)) - previous
    assert observed == {manifests[0].parent.name}, observed
    assert client.query('SELECT 1')[:2] == ([['1']], [])
    print(f'PASS PG Result read loss: {len(rows)} rows before failure, SQLSTATE 08006, '
          f'no replay or task retries, cursor closed and {len(paths)} journal objects retained', flush=True)


def _sync_after_result(client):
    # The first CommandComplete has already been read.
    client.socket.sendall(packet(b'S'))
    while True:
        kind = client.receive(1)
        size = struct.unpack('!I', client.receive(4))[0] - 4
        payload = client.receive(size)
        assert kind not in (b'C', b'D', b'E', b's'), (kind, payload)
        if kind == b'Z':
            return


def _has_fragment(stage, kind):
    return bool(re.search(r'(?m)^(?:format ' + str(kind) + r' scope |region_fragment node \d+ format ' + str(kind) + r'$)', stage))


def _check_join_branches(client, db, scan, endpoint, root, reuse_enabled):
    # Grouping on two keys requires a fresh Hash exchange on user_id after Final.
    def branch(left_filter, threshold):
        return ('SELECT l.amount,r.user_id,r.amount,r.n FROM business.orders l JOIN '
                '(SELECT user_id,amount,count(*) AS n FROM business.orders '
                f'GROUP BY user_id,amount HAVING count(*)>{threshold}) r '
                f'ON l.user_id=r.user_id WHERE {left_filter}')

    def scan_branch(left_filter, right_filter):
        return ('SELECT l.amount,r.user_id,r.amount FROM business.orders l JOIN business.orders r '
                f'ON l.user_id=r.user_id WHERE {left_filter}{right_filter}')

    def check(sql, name, *, grouped=False, share_left=False, share_right=False, materialized=False):
        reference = Counter(tuple(None if v is None else str(v) for v in row)
                            for row in db.execute(sql.replace('business.orders', scan)).fetchall())
        assert any(None in row for row in reference) and max(reference.values()) > 1, reference
        previous = set(observe_queries(endpoint))
        rows, errors, _, _ = client.query(sql)
        assert not errors and Counter(map(tuple, rows)) == reference, (sql, errors, rows, reference)
        observed = observe_queries(endpoint)
        query_id, = set(observed) - previous
        observation = observed[query_id]
        plan = observation.execution_plan
        (root / f'{name}.plan').write_text(plan)
        # UNION ALL can place both joins in a single stage. Count input
        # domains by port, including both sets of reads on a shared domain.
        ports = [row for stage in stage_sections(plan) if _has_fragment(stage, 65)
                 for row in input_summaries(stage) if row['kind'] == '2']
        domains = [{(row['exchange'], int(row['producer_stage_id']))
                    for row in ports if row['port'] == port} for port in ('1', '2')]
        left, right = domains
        assert len(left) == (1 if materialized or (reuse_enabled and share_left) else 2), (name, ports)
        assert len(right) == (1 if materialized or (reuse_enabled and share_right) else 2), (name, ports)
        assert left.isdisjoint(right), (name, ports)
        reads = Counter()
        for row in ports:
            reads[row['port']] += int(row['shared_reads'])
        assert reads['1'] == reads['2'] > 0, ports
        expected = task_counts(plan)
        selected = Counter()
        for line in observation.stage_statistics.splitlines():
            if line.startswith('stage '):
                stage_id = int(line.split()[1])
            elif line.startswith('selected '):
                selected[stage_id] += 1
        # AQE can replace downstream joins. Check each actual scan producer,
        # looking through the Final exchange only for the grouped variant.
        sources = (set().union(*(producer_stages(plan, s) for _, s in right))
                   if grouped else {s for _, s in right})
        sources.update(s for _, s in left)
        assert len(sources) == len(left) + len(right) and sources <= source_stages(plan), (sources, ports)
        assert all(selected[s] == expected[s] > 0 for s in sources), (sources, selected, expected)
        if reuse_enabled:  # AQE off, all planned stages must actually run.
            assert selected == expected, (selected, expected)
        print(f'PASS {name}, {len(rows)} rows, {len(left)} left and {len(right)} right producers, '
              f'{sum(selected[s] for s in sources)} selected source tasks', flush=True)

    for name, different in [('same', False), ('different', True)]:
        grouped = (branch('l.amount IS NOT NULL', 0) + ' UNION ALL ' +
                   branch('l.amount IS NULL', int(different)))
        fixed = (scan_branch('l.amount IS NOT NULL', '') + ' UNION ALL ' +
                 scan_branch('l.amount IS NULL', ' AND r.amount > 10' if different else ''))
        for kind, sql in [('grouped', grouped), ('scan', fixed)]:
            check(sql, f'{kind}-right-{name}', grouped=kind == 'grouped', share_right=not different)

        # Only y is filtered differently unless the second reader also filters x.
        body = ('WITH pairs AS (SELECT l.user_id AS k,l.amount AS x,r.amount AS y '
                'FROM business.orders l JOIN business.orders r ON l.user_id=r.user_id) '
                'SELECT k,x,y FROM pairs WHERE y IS NOT NULL UNION ALL '
                'SELECT k,x,y FROM pairs WHERE y IS NULL')
        check(body + (' AND x > 10' if different else ''), f'cte-left-{name}', share_left=not different)

    # Both inputs remain identical across readers, but are different from
    # one another. The two consumer projections must retain their own aliases.
    pairs = ('(SELECT l.user_id AS k,l.amount AS x,r.amount AS y '
             'FROM business.orders l JOIN business.orders r ON l.user_id=r.user_id '
             'WHERE l.amount IS NOT NULL) '
             'SELECT k,x,y FROM pairs UNION ALL SELECT k,y,x FROM pairs')
    check('WITH pairs AS ' + pairs, 'cte-both', share_left=True, share_right=True)
    check('WITH pairs AS MATERIALIZED ' + pairs, 'cte-materialized', materialized=True)

    # Regroup by a different key. Both branches need the very same scan
    # columns even if the aggregate argument changes.
    def grouped_join(value):
        return (f'SELECT a.amount AS k,count({value}) AS n,max(b.amount) AS m FROM business.orders a '
                'JOIN business.orders b ON a.user_id=b.user_id GROUP BY a.amount')

    for different in (False, True):
        sql = grouped_join('b.amount') + ' UNION ALL ' + grouped_join('a.amount' if different else 'b.amount')
        expected = Counter(tuple(None if v is None else str(v) for v in row)
                           for row in db.execute(sql.replace('business.orders', scan)).fetchall())
        previous = set(observe_queries(endpoint))
        rows, errors, _, _ = client.query(sql)
        assert expected and not errors and Counter(map(tuple, rows)) == expected, (sql, errors, rows, expected)
        observed = observe_queries(endpoint)
        query_id, = set(observed) - previous
        plan = observed[query_id].execution_plan
        joins = [stage for stage in stage_sections(plan) if _has_fragment(stage, 65)]
        assert len(joins) == (1 if reuse_enabled and not different else 2), (different, len(joins), plan)
        print(f'PASS regrouped join, reuse={reuse_enabled}, different={different}, {len(joins)} producers', flush=True)

    # Same physical table on both sides, different required columns and
    # filters. With reuse disabled both readers must keep independent scans.
    sql = ('WITH g AS (SELECT a.amount AS k,b.amount AS part,count(a.user_id) AS n '
           'FROM business.orders a,business.orders b WHERE a.user_id=b.user_id AND a.amount IS NOT NULL '
           'GROUP BY a.amount,b.amount) '
           'SELECT l.k,l.part,r.part,l.n,r.n FROM g l,g r WHERE l.k=r.k AND l.part=10 AND r.part=11')
    reference = Counter(tuple(str(v) for v in row) for row in db.execute(sql.replace('business.orders', scan)).fetchall())
    previous = set(observe_queries(endpoint))
    rows, errors, _, _ = client.query(sql)
    assert reference and not errors and Counter(map(tuple, rows)) == reference, (sql, errors, rows, reference)
    observed = observe_queries(endpoint)
    query_id, = set(observed) - previous
    plan = observed[query_id].execution_plan
    assert len(source_stages(plan)) == (2 if reuse_enabled else 4), (source_stages(plan), plan)
    print(f'PASS grouped self join, reuse={reuse_enabled}, {len(rows)} rows match DuckDB', flush=True)

    # The scalar runs as a preparation Job. Only identical fixed scan inputs
    # can use its selected Shuffle outputs again in the main Job.
    for different in (False, True):
        sql = ('WITH pairs AS (SELECT l.user_id AS k,l.amount AS x,r.amount AS y '
               'FROM business.orders l JOIN business.orders r ON l.user_id=r.user_id '
               'WHERE l.amount IS NOT NULL) '
               'SELECT k,x,y,(SELECT count(x)+count(y) FROM pairs' +
               (' WHERE y IS NULL' if different else '') + ') FROM pairs ORDER BY k,x,y')
        reference = Counter(tuple(None if v is None else str(v) for v in row)
                            for row in db.execute(sql.replace('business.orders', scan)).fetchall())
        previous = set(observe_queries(endpoint))
        rows, errors, _, _ = client.query(sql)
        assert reference and not errors and Counter(map(tuple, rows)) == reference, (sql, errors, rows, reference)
        observed = observe_queries(endpoint)
        query_id, = set(observed) - previous
        plan = observed[query_id].execution_plan
        sources = source_stages(plan)
        assert len(sources) == 2, plan
        history = root / 'master' / 'logs' / 'query-history.log'

        def completed_history():
            if not history.is_file():
                return None
            records = list(map(json.loads, history.read_text().rpartition('\n')[0].splitlines()))
            eof = next((r for r in records if r.get('request_id') == query_id and r['event'] == 'result_eof'), None)
            if eof:
                return [r for r in records if r.get('query_id') == eof['query_id']]

        events = _wait_for(completed_history, f'missing scalar result EOF for {query_id}')
        assert any(r['event'] == 'planning_job_started' for r in events), events
        end = next(i for i, r in enumerate(events) if r['event'] == 'native_job_closed')
        # Re-adopting an already available Stage completes a zero-task round.
        completed = [(i, r['stage_id']) for i, r in enumerate(events)
                     if r['event'] == 'stage_state' and r['state'] == 'completed' and r['round_selected_tasks']]
        shared = {s for i, s in completed if i < end} & sources
        assert len(shared) == (2 - int(different) if reuse_enabled else 0), (sources, completed, end)
        assert Counter(s for _, s in completed if s in sources) == Counter(sources), completed
        print(f'PASS scalar preparation reused {len(shared)} fixed scan stages, different={different}', flush=True)


def _assert_branch_switches(observation, reuse_enabled):
    plan = observation.execution_plan
    joins = {int(stage.split()[0]): stage for stage in stage_sections(plan)
             if _has_fragment(stage, 65)}
    assert len(joins) == 2, plan
    readers = []
    for join in joins.values():
        inputs = re.findall(r'(?m)^input_summary port (\d+) kind 2 exchange (\d+) producer_stage_id (\d+)', join)
        assert len(inputs) == len({port for port, _, _ in inputs}) == 2, join
        readers.append({(int(exchange), int(producer)) for _, exchange, producer in inputs})

    producers = [{stage for _, stage in branch} for branch in readers]
    original = task_counts(plan)
    selected = {}
    for line in observation.stage_statistics.splitlines():
        if line.startswith('stage '):
            stage = int(line.split()[1])
            selected[stage] = 0
        elif line.startswith('selected '):
            selected[stage] += 1
    required = producers[0] | producers[1] | joins.keys()
    # AQE can retire the initial Join stages. Source cuts remain authenticated
    # and must execute completely even when their consumer stages are replaced.
    executed = required if reuse_enabled else producers[0] | producers[1]
    assert all(selected.get(stage) == original[stage] > 0 for stage in executed), selected
    result = re.search(r'(?m)^result_stage (\d+)$', plan)
    assert result, plan
    reachable = {int(result[1])}
    pending = list(reachable)
    while pending:
        for parent in producer_stages(plan, pending.pop()) - reachable:
            pending.append(parent)
            reachable.add(parent)
    assert required <= reachable, (required, reachable, plan)
    if reuse_enabled:
        assert len(readers[0]) == 1 and readers[0] == readers[1], readers
        assert selected == original, (original, selected)
        assert '"event":"adaptive_source_revision"' not in observation.events, observation.events
        assert '"event":"adaptive_decision"' not in observation.events, observation.events
    else:
        assert all(len(branch) == 2 for branch in producers), readers
        assert producers[0].isdisjoint(producers[1]), readers


def check_ordered_region(client, db, scan, endpoint, root, shared, grouped=False, branches=False, recovery=False, cancel=False, completion_gate=None, result_retention=False, result_read_loss=False, reuse_switch=None, source_adoption_failure=False):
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
    def execute(rows):
        return packet(b'E', portal + b'\0' + struct.pack('!I', rows))

    client.socket.sendall(packet(b'P', parse) + packet(b'B', bind) +
                          execute(1 if result_read_loss else 0) + packet(b'H'))
    if source_adoption_failure:
        return _check_source_adoption_failure(client, endpoint, root)
    if result_read_loss:
        return _check_result_read_loss(client, db, root, endpoint, previous, execute, reference)
    sibling_proof = None
    if completion_gate is not None:
        if completion_gate.delayed_branch is None:
            return _cancel_after_install(client, endpoint, root, completion_gate)
        sibling_proof = _release_sibling(root, completion_gate)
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
               '\nrequired_task_protocol 3\n' in stage
               for stage in plan.split(' native_fragment\n')[1:]), plan
    if reuse_switch is not None:
        _assert_branch_switches(observation, reuse_switch)
        _sync_after_result(client)
        _check_join_branches(client, db, scan, endpoint, root, reuse_switch)
        mode = 'AQE off, Exchange reuse on' if reuse_switch else 'AQE on, Exchange reuse off'
        print(f'PASS PG dual branches ({mode}): {len(rows)} rows match DuckDB', flush=True)
        return
    if sibling_proof is not None:
        _sync_after_result(client)
        _assert_sibling_order(root, endpoint, sibling_proof, rows)
        return
    if result_retention:
        _sync_after_result(client)
        log = (root / 'coordinator.log').read_text()
        recovery_line = re.search(r'^PG_SHARED_GRAPH_RESULT_RETENTION result_retries=1 branches=2 shuffle_retries=0 '
                                  r'stage=(\d+) task=(\d+) query=(\w+)$', log, re.MULTILINE)
        assert recovery_line, log
        stage, task, query_id = recovery_line.groups()
        deadline = time.monotonic() + 5
        while True:
            complete, _, _ = (root / 'coordinator.log').read_text().rpartition('\n')
            records = [json.loads(line) for line in complete.splitlines() if line.startswith('{')]
            events = [event for event in records if event.get('query_id') == query_id]
            publications = [event for event in events
                            if event['event'] == 'query_state' and event['state'] == 'succeeded']
            cursors = [event for event in events if event['event'] == 'result_cursor_opened']
            assert len(publications) <= 1 and len(cursors) <= 1, events
            if publications and cursors:
                break
            assert time.monotonic() < deadline, events
            time.sleep(.02)
        print(f'PASS PG Result retention: stage={stage} task={task} retried once, one publication, '
              f'{len(rows)} rows match DuckDB, both branches and shared Shuffle retained', flush=True)
        return
    if recovery:
        assert 'PG_SHARED_GRAPH_RECOVERY map_retries=1 selected_branches=2 stale_invalidations_replayed=1' in (root / 'coordinator.log').read_text()
        print('PASS PG shared Shuffle graph recovery: one map retry, stale invalidation ignored, both branches selected, DuckDB row bags match', flush=True)
    elif shared:
        joins = [stage for stage in plan.split(' native_fragment\n')[1:]
                 if _has_fragment(stage, 65)]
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
        print('PASS PG ordered Inner Join inside Region; DuckDB row bags match', flush=True)


def _check_direct_join(client, db, scan, root, endpoint):
    sql = ('SELECT * FROM business.orders l JOIN business.orders r '
           'ON l.user_id=r.user_id')
    expected = [[None if value is None else str(value) for value in row]
                for row in db.execute(sql.replace('business.orders', scan)).fetchall()]
    assert expected
    (root / 'direct-join-inject-failure').touch()
    failed_rows, failed_errors, _, _ = client.query(sql)
    assert not failed_rows and len(failed_errors) == 1, (failed_rows, failed_errors)
    assert failed_errors[0]['C'] == 'XX000' and 'fixture injected candidate failure' in failed_errors[0]['M'], failed_errors
    previous = set(observe_queries(endpoint))
    parse = b'direct_join\0' + sql.encode() + b'\0' + struct.pack('!H', 0)
    bind = b'direct_join\0direct_join\0' + struct.pack('!HHH', 0, 0, 0)
    client.socket.sendall(packet(b'P', parse) + packet(b'B', bind) +
                          packet(b'E', b'direct_join\0' + struct.pack('!I', 0)) + packet(b'H'))
    rows, errors, _, kind = client.read_until(b's')
    assert not errors and kind == b'C', (sql, errors, kind)
    assert Counter(map(tuple, rows)) == Counter(map(tuple, expected)), (rows, expected)
    observations = observe_queries(endpoint)
    added = set(observations) - previous
    assert len(added) == 1, added
    observation = observations[added.pop()]
    proof = re.search(r'^PG_DIRECT_JOIN_AQE query=(\w+) result_stage=(\d+) original=([a-f0-9]+) '
                      r'effective=([a-f0-9]+) installed=([01]) result_tasks=(\d+)$', (root / 'coordinator.log').read_text(), re.MULTILINE)
    assert proof, (root / 'coordinator.log').read_text()
    query_id, result_stage, digest, effective, installed, result_tasks = proof.groups()
    assert any(record.get('query_id') == query_id for record in
               (json.loads(line) for line in observation.events.splitlines() if line.startswith('{'))), observation.events
    result_stage, result_tasks = int(result_stage), int(result_tasks)
    plan = observation.execution_plan
    result = next(stage for stage in stage_sections(plan) if int(stage.split()[0]) == result_stage)
    assert _has_fragment(result, 65), plan
    revisions = [json.loads(line) for line in observation.events.splitlines()
                 if '"event":"adaptive_source_revision"' in line and line.startswith('{')]
    assert installed == '1' and revisions and revisions[-1]['plan_sha256'] == effective and effective != digest, revisions
    _sync_after_result(client)

    expected_blocks = {tuple(map(int, line.split()))
                       for line in (root / 'direct-join-expected-blocks.txt').read_text().splitlines()}
    assert len({block[1] for block in expected_blocks}) == 2, expected_blocks
    deadline = time.monotonic() + 5
    while True:
        records = []
        for name in ('worker.log', 'worker-native.log'):
            complete, _, _ = (root / name).read_text().rpartition('\n')
            records.extend(json.loads(line) for line in complete.splitlines() if line.startswith('{'))
        links = [record for record in records if record['event'] == 'shuffle_block_link' and
                 record.get('query_id') == query_id and record.get('stage_id') == result_stage]
        read_paths = {record['input_path'] for record in records
                      if record['event'] == 'shuffle_input_io' and record['read_bytes'] > 0}
        fields = ('task_id', 'producer_stage', 'map_task', 'map_attempt', 'bucket')
        linked = {tuple(record[field] for field in fields) for record in links}
        actual = {tuple(record[field] for field in fields) for record in links if record['input_path'] in read_paths}
        assert linked <= expected_blocks, (expected_blocks, linked)
        if actual == expected_blocks:
            break
        assert time.monotonic() < deadline, (expected_blocks, linked, actual)
        time.sleep(.02)
    (root / 'direct-join-aqe.json').write_text(json.dumps({
        'sql': sql, 'query_id': query_id, 'result_stage': result_stage, 'original_ep_sha256': digest,
        'effective_ep_sha256': effective, 'installed_revision': installed == '1', 'result_tasks': result_tasks, 'duckdb_matched_rows': len(rows),
        'worker_blocks': [dict(zip(fields, block)) for block in sorted(actual)],
    }, indent=2) + '\n')
    print(f'PASS PG direct Join: AQE installed={installed}, '
          f'{len(actual)} Worker Shuffle blocks read, {len(rows)} rows match DuckDB', flush=True)


def run_spark_aqe(*, client, query, db, source_files, root, literal, endpoint, case, completion_gate=None):
    assert len(source_files) == 3 and source_files[0] == source_files[2], source_files
    enabled = case == 'spark-aqe'
    scan = 'read_parquet([' + ','.join(literal(path) for path in source_files) + '])'
    query('SET lemo.query_partitions=3')
    if case.startswith('spark-cross-join-'):
        from pg_cross_join_reuse import run_cross_join_reuse
        return run_cross_join_reuse(client, db, scan, root, endpoint, case, query)
    if case.startswith(('spark-multi-hash-', 'spark-join-aggregate-')):
        from pg_spark_aqe_composition import run_composition
        return run_composition(client, db, scan, root, endpoint, case)
    if case == 'spark-direct-join-aqe':
        return _check_direct_join(client, db, scan, root, endpoint)
    if case in ('spark-shared-branches-sibling-forward', 'spark-shared-branches-sibling-reverse'):
        assert completion_gate is not None
        return check_ordered_region(client, db, scan, endpoint, root, True, branches=True, completion_gate=completion_gate)
    if case == 'spark-shared-branches-post-install-cancel':
        assert completion_gate is not None
        return check_ordered_region(client, db, scan, endpoint, root, True, branches=True, completion_gate=completion_gate)
    if case == 'spark-shared-branches-source-adoption-failure':
        return check_ordered_region(client, db, scan, endpoint, root, True, branches=True,
                                    source_adoption_failure=True)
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
    if case == 'spark-shared-branches-result-read-loss':
        query('SET lemo.query_result_batch_rows=1')
        return check_ordered_region(client, db, scan, endpoint, root, True, branches=True, result_read_loss=True)
    if case == 'spark-shared-branches-result-retention':
        return check_ordered_region(client, db, scan, endpoint, root, True, branches=True, result_retention=True)
    if case == 'spark-shared-branches-recovery':
        return check_ordered_region(client, db, scan, endpoint, root, True, branches=True, recovery=True)
    if case in ('spark-shared-branches-aqe-off', 'spark-shared-branches-reuse-off'):
        return check_ordered_region(client, db, scan, endpoint, root, True, branches=True,
                                    reuse_switch=case == 'spark-shared-branches-aqe-off')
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
        'WHERE amount>10 OR amount IS NULL GROUP BY user_id',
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
