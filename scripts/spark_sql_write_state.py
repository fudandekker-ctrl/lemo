"""Ownership fence for Spark writes against the managed Iceberg fixture."""
from pathlib import Path
import json
from urllib.parse import unquote, urlparse
from e2e_shared_environment import catalog_fixture_snapshot


def snapshot(warehouse):
    rows, files = catalog_fixture_snapshot(warehouse / 'catalog.db', warehouse)
    state = dict(rows)
    assert not state['ice_reads'], 'Read pin remains live'
    assert all(row[5] in ('committed', 'aborted') for row in state['ice_read_transactions']), 'Read outcome remains unknown'
    # Completed read receipts accumulate during assertions, including rejected writes.
    # Their lifecycle is checked above; they are not table mutations by the case.
    rows = [(name, [] if name in ('ice_read_transactions', 'ice_read_identity') else values)
            for name, values in rows]
    tables = dict(rows)['ice_tables']
    locations = []
    for row in tables:
        uri = urlparse(row[4])
        metadata = Path(unquote(uri.path)) if uri.scheme == 'file' else Path(row[4])
        location = json.loads(metadata.read_text())['location']
        uri = urlparse(location)
        path = Path(unquote(uri.path)) if uri.scheme == 'file' else Path(location)
        locations.append((row[3], str(path.relative_to(warehouse))))
    rows.append(('__locations', locations))
    # SQLite bytes change independently of logical rows; locks are not table data.
    files = [(path, digest) for path, digest in files
             if not Path(path).name.endswith(('.db', '.db-wal', '.db-shm', '.lock'))]
    return rows, files


def validate_write_transition(before, after, case):
    old_rows, old_files = before
    new_rows, new_files = after
    old, new = dict(old_rows), dict(new_rows)
    assert old.keys() == new.keys(), 'Spark Catalog schema changed'
    names = {f'shared_{case}__{name}' for name in ('orders','required_orders','event_times','money')}
    owners = {row[3] for row in old['ice_tables'] if row[2] in names}
    assert len(owners) == 4, 'Case targets missing or duplicated'
    old_heads = {row[:3]: row for row in old['ice_tables']}
    new_heads = {row[:3]: row for row in new['ice_tables']}
    assert old_heads.keys() == new_heads.keys(), 'Case created or dropped a target'
    for key, row in old_heads.items():
        if row[3] in owners:
            assert new_heads[key][:4] == row[:4], 'Target identity changed'
        else:
            assert new_heads[key] == row, 'Another case target changed'
    additions = {}
    for table in old:
        if table == 'ice_tables':
            continue
        if table in ('ice_rewrite_probes', 'ice_data_rewrite_checks'):
            previous, current = {row[:2]: row for row in old[table]}, {row[:2]: row for row in new[table]}
            assert previous.keys() == current.keys(), 'Rewrite check identities changed'
            heads = {row[3]: row[4] for row in new['ice_tables']}
            for key, row in previous.items():
                if row[1] in owners:
                    assert current[key][:4] == row[:4] and current[key][4] == heads[row[1]], 'Rewrite check target changed'
                else:
                    assert current[key] == row, 'Another case rewrite check changed'
            continue
        previous, current = set(old[table]), set(new[table])
        assert previous <= current, ('Existing Catalog history changed', table)
        additions[table] = current - previous
    commits = additions['ice_operations']
    assert commits and all(row[3] in owners and row[6] == 'committed' for row in commits), 'Write outcome or owner invalid'
    operations = {row[1] for row in commits}
    for table, rows in additions.items():
        if table == 'ice_operations':
            continue
        if table == 'ice_objects':
            assert all(row[2] in operations for row in rows), 'Foreign file reservation'
        elif table in ('ice_commits', 'ice_unchanged_writes'):
            assert all(row[1] in operations and row[3] in owners for row in rows), 'Foreign commit'
        elif table == 'ice_commit_results':
            assert all(row[1] in operations for row in rows), 'Foreign commit result'
        elif table == 'ice_write_attempts':
            assert all(row[2] in operations and row[5] == 1 for row in rows), 'Unclosed or foreign attempt'
        elif table == 'ice_read_identity':
            transactions = {row[1] for row in additions['ice_read_transactions']}
            assert all(row[1] in transactions and row[2] in {r[3] for r in old['ice_tables']} for row in rows), 'Foreign read identity'
        elif table == 'ice_reads':
            assert not rows, 'Read pin remains live'
        elif table == 'ice_read_transactions':
            assert all(row[5] in ('committed', 'aborted') for row in rows), 'Read outcome remains unknown'
        else:
            assert not rows, ('Unexpected Catalog mutation', table)
    previous, current = dict(old_files), dict(new_files)
    assert all(current.get(path) == digest for path, digest in previous.items()), 'Previous warehouse objects changed'
    locations = [Path(path) for owner, path in old['__locations'] if owner in owners]
    for path in current.keys() - previous.keys():
        assert any(Path(path).is_relative_to(location) for location in locations), 'File escaped the current case'
