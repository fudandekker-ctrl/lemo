"""Ordinary PG SQL exercises source coalescing across multiple Shuffle cuts."""
from collections import Counter
import json
import struct

from plan_description import input_summaries, stage_sections, task_counts
from rpc_fixture import observe_queries
from test_pg_custom_scan import packet


def run_composition(client, db, scan, root, endpoint, case):
    enabled = case.endswith('-on')
    joined = case.startswith('spark-join-aggregate-')
    evidence = []
    for variant, predicate in [('normal', 'TRUE'), ('nulls', 'amount IS NULL'),
                               ('empty', 'user_id=987654321::bigint')]:
        source = '(SELECT user_id,amount FROM business.orders WHERE ' + predicate + ')'
        if joined:
            sql = ('SELECT l.amount,count(*) AS n FROM ' + source + ' l JOIN business.orders r '
                   'ON l.user_id=r.user_id GROUP BY l.amount')
        else:
            sql = ('SELECT n,count(*) AS groups FROM (SELECT user_id,count(*) AS n FROM ' +
                   source + ' t GROUP BY user_id) q GROUP BY n')
        reference = [[None if value is None else str(value) for value in row]
                     for row in db.execute(sql.replace('business.orders', scan)).fetchall()]
        assert bool(reference) == (variant != 'empty'), (variant, reference)
        previous = set(observe_queries(endpoint))
        statement = ('composition_' + variant).encode()
        parse = statement + b'\0' + sql.encode() + b'\0' + struct.pack('!H', 0)
        bind = statement + b'\0' + statement + b'\0' + struct.pack('!HHH', 0, 0, 0)
        client.socket.sendall(packet(b'P', parse) + packet(b'B', bind) +
                              packet(b'E', statement + b'\0' + struct.pack('!I', 0)) + packet(b'H'))
        rows, errors, _, kind = client.read_until(b's')
        assert not errors and kind == b'C', (sql, errors, kind)
        assert Counter(map(tuple, rows)) == Counter(map(tuple, reference)), (sql, rows, reference)
        observed = observe_queries(endpoint)
        added = set(observed) - previous
        assert len(added) == 1, added
        query_id = added.pop()
        observation = observed[query_id]
        plan = observation.execution_plan
        (root / ('composition-' + variant + '-plan.txt')).write_text(plan)
        (root / ('composition-' + variant + '-statistics.txt')).write_text(observation.stage_statistics)
        (root / ('composition-' + variant + '-events.log')).write_text(observation.events)
        original = task_counts(plan)
        assert 'Spark SQLExecutionRDD' in plan, plan
        shuffle_parents = {
            int(stage.split()[0]): {int(row['producer_stage_id']) for row in input_summaries(stage)
                                    if int(row['kind']) == 2}
            for stage in stage_sections(plan)}

        def depth(stage):
            return max((1 + depth(parent) for parent in shuffle_parents[stage]), default=0)

        if reference:
            assert max(map(depth, original)) >= 2, ('expected multiple real Shuffle cuts', plan)
        selected = {}
        for line in observation.stage_statistics.splitlines():
            if line.startswith('stage '):
                stage = int(line.split()[1])
                selected[stage] = []
            elif line.startswith('selected '):
                selected[stage].append(tuple(map(int, line.split()[1:])))
        effective = {stage: len(attempts) for stage, attempts in selected.items()}
        assert all(len({attempt[0] for attempt in attempts}) == len(attempts)
                   for attempts in selected.values()), selected
        events = [json.loads(line) for line in observation.events.splitlines() if line.startswith('{')]
        revisions = [event for event in events if event.get('event') == 'adaptive_source_revision']
        if enabled:
            if reference:
                assert revisions, (sql, observation.events)
                reductions = [event for event in revisions if event['tasks_after'] < event['tasks_before']]
                assert reductions, (sql, revisions)
                if not joined:
                    intermediate = {parent for parents in shuffle_parents.values() for parent in parents
                                    if shuffle_parents[parent]}
                    assert intermediate, shuffle_parents
                    for stage in intermediate:
                        assert effective.get(stage, original[stage]) < original[stage], (original, effective, revisions)
                        assert any(event['stage_id'] == stage for event in reductions), revisions
                latest = {event['stage_id']: event for event in reductions}
                for stage, event in latest.items():
                    assert effective.get(stage) == event['tasks_after'], (effective, event)
        elif not case.endswith('-coalesce-off'):
            assert not revisions, (sql, revisions)
            assert effective == original, (sql, original, effective)
        elif reference:
            # Coalesce is independently optional. Replanning may replace a
            # computation/Stage while retaining its reducer cardinality.
            assert all(event['tasks_after'] == event['tasks_before'] for event in revisions), revisions
            assert Counter(count for count in effective.values() if count) == Counter(original.values()), (original, effective)
        # Empty propagation is independent of the coalesce sub-switch; the
        # complete empty result remains checked above for that combination.
        item = {'case': case, 'variant': variant, 'sql': sql, 'query_id': query_id,
                'rows': len(rows), 'original_tasks': original, 'selected_tasks': effective,
                'shuffle_parents': {stage: sorted(parents) for stage, parents in shuffle_parents.items()},
                'source_revisions': revisions}
        evidence.append(item)
        print('PG_COMPOSITION_AQE ' + json.dumps(item, sort_keys=True), flush=True)
        # Keep the real Portal live until all execution observations are checked.
        client.socket.sendall(packet(b'C', b'P' + statement + b'\0') +
                              packet(b'C', b'S' + statement + b'\0') + packet(b'S'))
        assert not client.read_until(b'Z')[1]
    (root / 'composition-aqe.json').write_text(json.dumps(evidence, indent=2) + '\n')
