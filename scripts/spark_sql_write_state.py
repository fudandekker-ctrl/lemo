"""Strict additive ownership fence for successful Spark fixture writes.

Catalog schema/ownership follows metastore/src/catalog.cpp. Warehouse operations
follow transaction/src/internal_operations.hpp. No persisted history is erased.
"""
from pathlib import Path


def validate_write_transition(before, after, case):
    old_rows, old_files = before
    new_rows, new_files = after
    old, new = dict(old_rows), dict(new_rows)
    assert old.keys() == new.keys(), 'Spark Catalog schema changed'
    names = {f'shared_{case}__{name}' for name in ('orders','required_orders','event_times','money')}
    owners = {row[0] for row in old['tables'] if row[1] in names}
    assert len(owners) == 4, 'Case targets missing or duplicated'
    additions = {}
    for table in old:
        previous, current = set(old[table]), set(new[table])
        if table == 'tables':
            old_heads, new_heads = {r[0]: r for r in previous}, {r[0]: r for r in current}
            assert old_heads.keys() == new_heads.keys(), 'Case created or dropped a target'
            for key, row in old_heads.items():
                if key in owners:
                    assert new_heads[key][:2] == row[:2] and new_heads[key][2] >= row[2], 'Target identity/head regressed'
                else:
                    assert new_heads[key] == row, 'Another case target changed'
            continue
        assert previous <= current, ('Existing Catalog history changed', table)
        additions[table] = current - previous
    commits = additions['commits']
    assert commits and all(row[1] in owners for row in commits), 'Write committed outside its case'
    operations = {row[0] for row in commits}
    intents = additions['write_intents']
    assert {row[0] for row in intents} == operations and all(row[2] == 'committed' for row in intents), 'Write outcome remains unknown'
    reservations = {row[0] for row in new['write_files'] if row[1] in operations}
    groups = {row[0] for row in new['reference_groups'] if row[1] in owners}
    owned_operations = {row[0] for row in new['commits'] if row[1] in owners}
    owned_uris = {row[0] for row in new['write_files'] if row[1] in owned_operations}
    by_table = {'snapshots','columns','snapshot_reference_sets','snapshot_references','snapshot_reference_groups'}
    by_operation = {'reference_sets','write_references','write_reference_groups'}
    for table, rows in additions.items():
        if table in ('commits','write_intents'):
            continue
        if table in by_table:
            assert all(row[0] in owners for row in rows), ('Foreign table history changed', table)
            if table == 'snapshots':
                assert all(row[3] in owned_uris for row in rows), 'Snapshot metadata escaped its case'
            if table == 'snapshot_references':
                assert all(row[2] in owned_uris for row in rows), 'Snapshot referenced another case file'
            if table == 'snapshot_reference_groups':
                assert all(row[2] in groups for row in rows), 'Snapshot referenced another case group'
        elif table in by_operation:
            assert all(row[0] in operations for row in rows), ('Foreign operation history changed', table)
            allowed = groups if table == 'write_reference_groups' else owned_uris
            if table != 'reference_sets':
                assert all(row[1] in allowed for row in rows), 'Operation referenced another case object'
        elif table == 'write_files':
            assert all(row[1] in operations for row in rows), 'Foreign file reservation'
        elif table == 'reference_groups':
            assert all(row[1] in owners for row in rows), 'Foreign reference group'
        elif table == 'reference_group_members':
            assert all(row[0] in groups and row[1] in owned_uris for row in rows), 'Foreign group membership'
        elif table == 'published_files':
            assert all(row[0] in reservations for row in rows), 'Unowned publication'
        else:
            assert not rows, ('Unexpected Catalog mutation', table)
    previous, current = dict(old_files), dict(new_files)
    assert all(current.get(path) == digest for path,digest in previous.items()), 'Previous warehouse objects changed'
    for path in current.keys() - previous.keys():
        parts = Path(path).parts
        assert len(parts) >= 3 and parts[0] == 'operations' and parts[1] in operations, 'File escaped the current operation'
