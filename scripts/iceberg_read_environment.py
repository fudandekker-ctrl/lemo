"""Run-local Iceberg read fixtures with fixed objects and terminal history fences."""
import hashlib
import json
from pathlib import Path
import sqlite3
import signal
import time

from e2e_shared_environment import serve_shared_cases

READ_HISTORY = frozenset({'ice_reads', 'ice_read_transactions', 'ice_read_identity'})
NOOP_HISTORY = frozenset({'ice_operations', 'ice_unchanged_writes', 'ice_commit_results', 'ice_deleted_rows',
                          'ice_objects', 'ice_write_attempts', 'ice_partition_attempt_sets'})


def catalog_state(store):
    """One read-only SQLite transaction observes schema and all logical rows."""
    with sqlite3.connect((Path(store) / 'catalog.db').resolve().as_uri() + '?mode=ro', uri=True) as db:
        # SQLite TEXT can contain serialized request bytes. Surrogate escapes
        # preserve them losslessly while ordinary text stays str for the fences.
        db.text_factory = lambda value: value.decode('utf-8', errors='surrogateescape')
        db.execute('BEGIN')
        names = [r[0] for r in db.execute("SELECT name FROM sqlite_master WHERE type='table' AND name NOT LIKE 'sqlite_%' ORDER BY name")]
        return {name: sorted(db.execute('SELECT * FROM "' + name.replace('"', '""') + '"').fetchall(), key=repr)
                for name in names}


def settled_catalog_state(store, health, timeout=10):
    """Finish seed maintenance, DDL acknowledgements and orphan cleanup before the baseline."""
    deadline = time.monotonic() + timeout
    while True:
        health()
        state = catalog_state(store)
        pending_ddl = any(not row[-1] for row in state.get('ice_schema_clients', ()))
        pending_gc = any(not row[3] for row in state.get('ice_aborted_gc', ()))
        if not state.get('ice_rewrite_probes') and not pending_ddl and not pending_gc:
            return state
        assert time.monotonic() < deadline, 'Seed maintenance, DDL acknowledgements or orphan cleanup did not drain'
        time.sleep(.02)


def validate_read_history(state):
    assert all(row[5] == 1 for row in state['ice_reads']), 'Unreleased Iceberg read pin'
    assert all(row[5] in ('committed', 'aborted') for row in state['ice_read_transactions']), 'Active Iceberg read transaction'
    heads = ({(r[0], r[3], r[4]) for r in state['ice_tables']}
             | {(r[0], r[3], r[6]) for r in state['ice_commits']})
    assert all((r[0], r[2], r[3]) in heads for r in state['ice_read_identity']), 'Read identity escaped fixed table heads'


def validate_catalog_transition(before, after, *, allow_noop=False):
    """Only terminal read history, and explicitly admitted zero-row receipts, may grow."""
    assert before.keys() == after.keys(), 'Catalog schema changed'
    validate_read_history(after)
    for name in READ_HISTORY:
        old = {tuple(row[:2]): row for row in before[name]}
        new = {tuple(row[:2]): row for row in after[name]}
        if name == 'ice_reads':
            assert all(new[key] == row for key, row in old.items() if key in new), 'Existing read pin changed'
        else:
            assert all(new.get(key) == row for key, row in old.items()), ('Existing read history changed', name)
    for name in before:
        if name in READ_HISTORY or allow_noop and name in NOOP_HISTORY:
            continue
        assert before[name] == after[name], ('Shared Iceberg state changed', name)
    if not allow_noop:
        return
    additions = {}
    for name in NOOP_HISTORY:
        def key(row):
            return (row[0], row[2]) if name == 'ice_partition_attempt_sets' else tuple(row[:2])
        old = {key(r): r for r in before[name]}
        new = {key(r): r for r in after[name]}
        assert all(new.get(k) == row for k, row in old.items()), ('Existing receipt changed', name)
        additions[name] = {k: row for k, row in new.items() if k not in old}
    operations = additions['ice_operations']
    receipts = additions['ice_unchanged_writes']
    assert operations.keys() == receipts.keys() == additions['ice_commit_results'].keys(), 'Unconfirmed zero-row write'
    assert additions['ice_deleted_rows'].keys() <= operations.keys(), 'Unowned deleted-row receipt'
    namespaces = additions['ice_partition_attempt_sets']
    assert namespaces.keys() == additions['ice_objects'].keys() == additions['ice_write_attempts'].keys(), 'Incomplete empty Attempt inventory'
    for key, inventory in namespaces.items():
        object_row = additions['ice_objects'][key]
        attempt = additions['ice_write_attempts'][key]
        operation = (inventory[0], inventory[1])
        assert operation in operations and inventory[3] == 0, 'No-op Attempt contains output files'
        assert object_row[2] == attempt[2] == inventory[1], 'Empty Attempt changed operation ownership'
        assert object_row[3] == -1 and not object_row[4] and not object_row[5], 'Empty Attempt acknowledged a physical file'
        assert attempt[3] and attempt[4] in (0, 1) and attempt[5] in (0, 1), 'Invalid empty Attempt ownership'
    heads = {(r[0], r[3], r[1], r[2], r[4]) for r in before['ice_tables']}
    for key, row in operations.items():
        receipt = receipts[key]
        assert row[6] == 'committed' and row[2:6] == receipt[2:6], 'No-op operation did not commit its own identity'
        assert (receipt[0], receipt[3], receipt[4], receipt[5], receipt[6]) in heads, 'No-op receipt changed table head'
        assert receipt[4:6] == ('default', 'orders'), 'No-op write escaped the COW target'
        if key in additions['ice_deleted_rows']:
            assert additions['ice_deleted_rows'][key][2] == '0', 'No-op delete changed rows'


def pg_objects(peer):
    from resident_fixture_state import snapshot
    return snapshot(peer)


def object_digests(state, object_path):
    # Negative byte counts reserve Attempt namespaces; they are not physical files.
    # Completed cleanup receipts retain ownership records for discarded files.
    retired = {(r[0], r[1]) for r in state.get('ice_aborted_gc', ()) if r[3] == 1}
    paths = {r[1] for r in state['ice_objects'] if r[3] >= 0 and r[4] and len(r[4]) == 64
             and (r[0], r[1]) not in retired}
    paths |= {r[4] for r in state['ice_tables']}
    return {uri: hashlib.sha256(object_path(uri).read_bytes()).hexdigest() for uri in sorted(paths)}


def close_connection(peer):
    # Client.close sends Terminate and is not idempotent. Always close the fd,
    # including when a disconnected backend rejects that final send.
    try:
        peer.close()
    finally:
        peer.socket.close()


class CaseTimeBudget:
    """Charge both batch phases to the original budget for each named case."""
    def __init__(self, seconds):
        self.seconds = seconds
        self.spent = {}

    def run(self, case, action):
        if not self.seconds:
            return action()
        remaining = self.seconds - self.spent.get(case, 0)
        if remaining <= 0:
            raise TimeoutError(f'Case {case} exhausted its {self.seconds:g}s budget')
        def expired(signum, frame):
            raise TimeoutError(f'Case {case} exceeded its {self.seconds:g}s budget')
        started = time.monotonic()
        previous_handler = signal.signal(signal.SIGALRM, expired)
        previous_timer = signal.getitimer(signal.ITIMER_REAL)
        interval = min(remaining, previous_timer[0]) if previous_timer[0] else remaining
        signal.setitimer(signal.ITIMER_REAL, interval)
        try:
            result = action()
            if time.monotonic() - started > remaining:
                expired(None, None)
            return result
        finally:
            signal.setitimer(signal.ITIMER_REAL, 0)
            elapsed = time.monotonic() - started
            self.spent[case] = self.spent.get(case, 0) + elapsed
            signal.signal(signal.SIGALRM, previous_handler)
            if previous_timer[0]:
                signal.setitimer(signal.ITIMER_REAL, max(.001, previous_timer[0] - elapsed), previous_timer[1])


def shared_read_cases(root, store, new_client, prepare, execute, drain, health, object_path, allowed_cases,
                      *, before_cases=None, case_group=None, case_budget=None):
    """The existing process owner closes the whole fixture on any case/fence failure."""
    peer = new_client()
    try:
        prepare(peer)
    finally:
        close_connection(peer)
    drain()
    health()
    peer = new_client()
    try:
        objects = pg_objects(peer)
        state = settled_catalog_state(store, health)
        validate_read_history(state)
        files = object_digests(state, object_path)
    finally:
        close_connection(peer)

    def run_case(case, evidence_group=None):
        nonlocal state
        case_root = Path(root) / 'shared-cases' / case
        if evidence_group is not None:
            case_root = case_root / evidence_group
        case_root.mkdir(parents=True, exist_ok=False)
        phases = {}
        phase, began = 'case_preparation', time.monotonic()
        passed = False
        peer = None
        def mark(next_phase):
            nonlocal phase, began
            now = time.monotonic()
            phases[phase] = phases.get(phase, 0.0) + now - began
            phase, began = next_phase, now
        try:
            drain()
            health()
            peer = new_client()
            assert pg_objects(peer) == objects, 'PG source mapping changed'
            current = catalog_state(store)
            validate_catalog_transition(state, current)
            assert object_digests(current, object_path) == files, 'Fixed Iceberg objects changed'
            mark('case_execution')
            execute(case, peer, case_root)
            mark('case_cleanup')
            closing, peer = peer, None
            close_connection(closing)
            drain()
            health()
            verifier = new_client()
            try:
                assert pg_objects(verifier) == objects, 'Case changed PG source mapping'
            finally:
                close_connection(verifier)
            current = catalog_state(store)
            validate_catalog_transition(state, current, allow_noop='_no_match_' in case)
            assert object_digests(current, object_path) == files, 'Case changed fixed Iceberg objects'
            state = current
            passed = True
            return phases
        finally:
            try:
                if peer is not None:
                    close_connection(peer)
            finally:
                mark('finished')
                (case_root / 'timing.json').write_text(json.dumps({'case': case,
                    'status': 'passed' if passed else 'failed', 'seconds_by_phase': phases}, indent=2) + '\n')
    def run_budgeted(case, evidence_group=None):
        action = lambda: run_case(case, evidence_group)
        if case_budget is None:
            return action()
        try:
            return case_budget.run(case, action)
        finally:
            (Path(root)/'case-budgets.json').write_text(json.dumps({
                'limit_seconds': case_budget.seconds, 'spent_seconds': case_budget.spent,
            }, indent=2) + '\n')
    if before_cases is not None:
        before_cases(run_budgeted)
    serve_shared_cases(root, lambda case: run_budgeted(case, case_group), allowed_cases)
