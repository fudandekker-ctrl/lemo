#!/usr/bin/env python3
"""Real native Iceberg/Hudi publishers against the read-only metadata service."""
import argparse
import os
import hashlib
import json
from pathlib import Path
import shlex
import sqlite3
import subprocess
import tempfile
import pyarrow as pa
import pyarrow.parquet as pq

EXTERNAL_CATALOG_CASES = (
    'iceberg_discovery_read_only',
    'hudi_discovery_read_only',
    'management_identity_conflict',
    'management_receipt_atomicity',
    'legacy_receipt_name_reuse',
    'iceberg_schema_spec_evolution',
    'iceberg_missing_version_hint',
    'iceberg_compressed_metadata',
    'iceberg_source_offline',
    'hudi_commit_refresh',
    'hudi_empty_read_records',
    'hudi_committed_read_records',
    'committed_sources_after_service_restart',
    'detach_receipt_after_reattach',
)

parser = argparse.ArgumentParser()
parser.add_argument('binary', type=Path)
parser.add_argument('service', type=Path)
parser.add_argument('hudi', type=Path)
parser.add_argument('iceberg_oracle', type=Path)
parser.add_argument('hudi_oracle', type=Path)
parser.add_argument('--case', choices=EXTERNAL_CATALOG_CASES)
args = parser.parse_args()
case = args.case
ROOT = Path(__file__).resolve().parents[1]
root = Path(tempfile.mkdtemp(prefix='external-catalog-', dir=ROOT / 'runs')).resolve()
print('artifacts=' + str(root), flush=True)
logs = 0

def run(command, ok=True, contains=None):
    global logs
    logs += 1
    result = subprocess.run(list(map(str, command)), capture_output=True, text=True, timeout=120)
    (root / f'command-{logs}.log').write_text(result.stdout + result.stderr)
    assert (result.returncode == 0) == ok, (command, result.stdout[-1500:], result.stderr[-3000:])
    if contains:
        assert contains in result.stdout + result.stderr, (contains, result.stdout, result.stderr)
    return result.stdout.strip()

def digest(path):
    return {str(p.relative_to(path)): hashlib.sha256(p.read_bytes()).hexdigest()
            for p in path.rglob('*') if p.is_file()}

def hudi_read_records(table, label, expect_files):
    records = root / ('read-records-' + label)
    records.mkdir()
    receipt = records / 'direct.properties'
    before_table = digest(table)
    run([args.hudi, 'read', table, receipt])
    wire = Path(str(receipt) + '.wire')
    tokens = shlex.split(wire.read_text())
    assert tokens[:2] == ['LEMO_HUDI_READ', '2']
    # Two schemas precede the file count, each with six tokens per column.
    offset = 2
    for _ in range(2):
        columns = int(tokens[offset])
        offset += 1 + columns * 6
    count = int(tokens[offset])
    assert (count > 0) == expect_files
    assert len(tokens[offset + 1:]) == count
    for path in tokens[offset + 1:]:
        assert Path(path).is_relative_to(table) and Path(path).is_file()
    stable = digest(records)
    run([args.hudi, 'read', table, receipt])
    assert digest(records) == stable, 'v2 replay changed receipt or fixed wire'
    original = receipt.read_text()
    assert 'read.mode=direct' in original
    for mode in ('missing', 'projected', 'unknown'):
        old = records / (mode + '.properties')
        text = '\n'.join(line for line in original.splitlines() if not line.startswith('read.mode=')) + '\n'
        if mode != 'missing':
            text += 'read.mode=' + mode + '\n'
        # Poison legacy inputs: retirement must precede schema parsing or projected-file access.
        text += 'schema=invalid-schema\nscan.0=/missing/projected.parquet\nscan.sha.0=invalid\n'
        old.write_text(text)
        Path(str(old) + '.wire').write_text('LEMO_HUDI_READ 1 retained historical evidence\n')
        before = digest(records)
        run([args.hudi, 'read', table, old], ok=False, contains='retired Hudi v1/projected read record')
        assert digest(records) == before, 'old record rejection changed historical files'
    assert digest(table) == before_table, 'fixed read contract changed table files'


def decode(text):
    tokens = iter(shlex.split(text))
    take = lambda: next(tokens)
    integer = lambda: int(take())
    value = {'name': [take(), take(), take()], 'id': take(), 'format': take(), 'ownership': take(),
             'metadata': take(), 'location': take(), 'revision': integer(), 'snapshot': integer(), 'schema_id': integer()}
    value['columns'] = [[integer(), take(), integer(), integer(), integer(), integer()] for _ in range(integer())]
    value['source'] = take()
    value['version'] = take()
    value['default_spec'] = integer()
    specs = []
    for _ in range(integer()):
        spec = {'id': integer()}
        spec['fields'] = [[integer(), integer(), take(), take()] for _ in range(integer())]
        specs.append(spec)
    value['specs'] = specs
    value['capabilities'] = [take() for _ in range(integer())]
    assert next(tokens, None) is None
    return value

ice = root / 'ice warehouse'
hudi = root / 'hudi warehouse'
ice_table = ice / 'analytics/orders'
hudi_table = hudi / 'analytics/orders'
read_table = root / 'hudi-read-table'
schema_file = root / 'schema.avsc'
needs_ice = case is None or case not in (
    'hudi_discovery_read_only', 'hudi_commit_refresh', 'hudi_empty_read_records', 'hudi_committed_read_records',
)
needs_hudi = case in (None, 'hudi_discovery_read_only', 'hudi_commit_refresh', 'committed_sources_after_service_restart')
if needs_ice:
    (ice / 'analytics').mkdir(parents=True)
    run([args.iceberg_oracle, 'create', ice_table])
if needs_hudi or case in ('hudi_empty_read_records', 'hudi_committed_read_records'):
    schema_file.write_text(json.dumps({
        'type': 'record', 'name': 'Row', 'fields': [{'name': 'x', 'type': 'long'}],
    }))
if needs_hudi:
    (hudi / 'analytics').mkdir(parents=True)
    run([args.hudi, 'create', hudi_table, schema_file, 'x'])
# Keep the Hudi read-record contract on a path without spaces.
if case in (None, 'hudi_empty_read_records', 'hudi_committed_read_records'):
    run([args.hudi, 'create', read_table, schema_file, 'x'])
    if case in (None, 'hudi_empty_read_records'):
        hudi_read_records(read_table, 'empty', False)

service = None
endpoint = None

def start():
    global service, endpoint
    service = subprocess.Popen([str(args.service.resolve()), '127.0.0.1:0', str(root / 'service')],
                               env=dict(os.environ, **storage.storage_environment()),
                               stdout=subprocess.PIPE, stderr=(root / 'service.log').open('a'), text=True)
    line = service.stdout.readline().strip()
    assert line.startswith('metadata='), line
    endpoint = line.split('=', 1)[1]

def stop():
    global service
    if service:
        service.terminate()
        service.wait(timeout=10)
        service = None

def cli(command, *values, **options):
    return run([args.binary, command, endpoint, *values], **options)

def catalog(action, *values, **options):
    return cli('metadata-catalog', action, *values, **options)

def describe(name):
    return decode(cli('metadata-describe-v2', name))

from hdfs_fixture import HdfsFixture
storage = HdfsFixture(root / 'internal-hdfs')
try:
    start()
    if needs_ice:
        catalog('attach', 'ice', 'iceberg-hadoop-local', ice, 'attach-ice')
    if needs_hudi:
        catalog('attach', 'hudi', 'hudi-cow-local', hudi, 'attach-hudi')
    for alias, connector, warehouse, selected in (
        ('ice', 'iceberg-hadoop-local', ice, 'iceberg_discovery_read_only'),
        ('hudi', 'hudi-cow-local', hudi, 'hudi_discovery_read_only'),
    ):
        if case not in (None, selected):
            continue

        catalog('attach', alias, connector, warehouse, 'attach-' + alias)
        catalog('attach', alias, connector, warehouse, 'other-' + alias, ok=False, contains='exists')
        info = shlex.split(catalog('describe-v2', alias))
        assert info[2] == connector and info[5] == '0' and info[6] == 'external'
        assert 'catalog.detach' in info and 'table.create' not in info
        assert alias in cli('metadata-catalog', 'list')
        assert 'analytics' in cli('metadata-namespace', 'list', alias)
        assert 'orders' in cli('metadata-tables', alias, 'analytics')
        assert cli('metadata-exists', alias + '.analytics.orders') == '1'
        assert cli('metadata-exists', alias + '.analytics.absent') == '0'
        cli('metadata-namespace', 'create', alias, 'new', 'bad-' + alias, ok=False, contains='read-only')
        cli('metadata-rpc', 'begin-read "' + alias + '" "analytics" "orders" "transaction" 0', ok=False, contains='metadata-only')
        cli('metadata-rpc', 'create "' + alias + '" "analytics" "bad" "op" 1 1 "x" 0 0 0 0', ok=False, contains='metadata-only')

        before = digest(warehouse)
        if alias == 'ice':
            initial = describe('ice.analytics.orders')
            assert initial['format'] == 'iceberg' and initial['source'] and initial['revision'] == 1
            assert initial['columns'][0][1] == 'x' and initial['ownership'] == 'external'
        else:
            initial_hudi = describe('hudi.analytics.orders')
            assert initial_hudi['format'] == 'hudi' and initial_hudi['snapshot'] == 0
            assert initial_hudi['columns'][0][1] == 'x' and '#instant=empty' in initial_hudi['version']
        catalog('refresh', alias)
        assert digest(warehouse) == before, 'metadata description modified source files'

    if case in (None, 'management_identity_conflict'):
        catalog('attach', 'bad', 'unknown', ice, 'attach-bad', ok=False, contains='unsupported')
        catalog('attach', 'local', 'iceberg-hadoop-local', ice, 'collision', ok=False, contains='internal')
        catalog('attach', 'different', 'iceberg-hadoop-local', ice, 'attach-ice', ok=False, contains='changed')
        catalog('create', 'ice', 'internal-collision', ok=False, contains='read-only')
        # Internal and external management operation identities share one conflict domain.
        catalog('create', 'legacy', 'global-op')
        catalog('attach', 'collision2', 'iceberg-hadoop-local', ice, 'global-op', ok=False, contains='changed')

    if case in (None, 'management_receipt_atomicity'):
        with sqlite3.connect(root / 'service/data/catalog.db') as db:
            db.execute("CREATE TRIGGER fail_attach BEFORE INSERT ON ice_management WHEN NEW.operation='attach-fault' BEGIN SELECT RAISE(ABORT,'injected attach receipt failure'); END")
        catalog('attach', 'rollback', 'iceberg-hadoop-local', ice, 'attach-fault', ok=False, contains='receipt failure')
        with sqlite3.connect(root / 'service/data/catalog.db') as db:
            assert db.execute("SELECT COUNT(*) FROM external_catalogs WHERE name='rollback'").fetchone()[0] == 0
            db.execute('DROP TRIGGER fail_attach')
        catalog('attach', 'rollback', 'iceberg-hadoop-local', ice, 'attach-fault')
        with sqlite3.connect(root / 'service/data/catalog.db') as db:
            db.execute("CREATE TRIGGER fail_detach BEFORE INSERT ON ice_management WHEN NEW.operation='detach-rollback' BEGIN SELECT RAISE(ABORT,'injected detach receipt failure'); END")
        catalog('detach', 'rollback', 'detach-rollback', ok=False, contains='receipt failure')
        assert 'external' in shlex.split(catalog('describe-v2', 'rollback'))
        with sqlite3.connect(root / 'service/data/catalog.db') as db:
            db.execute('DROP TRIGGER fail_detach')
        catalog('detach', 'rollback', 'detach-rollback')

    if case in (None, 'legacy_receipt_name_reuse'):
        catalog('create', 'reused', 'old-create')
        catalog('drop', 'reused', 'old-drop')
        catalog('attach', 'reused', 'iceberg-hadoop-local', ice, 'new-external')
        catalog('create', 'reused', 'old-create')
        catalog('drop', 'reused', 'old-drop')
        assert 'external' in shlex.split(catalog('describe-v2', 'reused'))
        catalog('detach', 'reused', 'detach-reused')

    if case in (None, 'iceberg_schema_spec_evolution', 'iceberg_missing_version_hint', 'iceberg_compressed_metadata', 'committed_sources_after_service_restart'):
        initial = describe('ice.analytics.orders')
        run([args.iceberg_oracle, 'evolve', ice_table])
        expected = run([args.iceberg_oracle, 'verify', ice_table])
        assert 'schema=2 specs=2' in expected
        (ice_table / 'metadata/version-hint.text').write_text('1')  # Hadoop hints may lag publication.
        (ice_table / 'metadata/999999-staged.metadata.json').write_text('not committed')

    if case in (None, 'iceberg_schema_spec_evolution', 'committed_sources_after_service_restart'):
        refreshed = describe('ice.analytics.orders')
        assert len(refreshed['columns']) == 2 and len(refreshed['specs']) == 2
        assert refreshed['source'] == initial['source'] and refreshed['revision'] == 3
        assert refreshed['specs'][-1]['fields'][0][3] == 'bucket[32]'
        assert refreshed['version'] != initial['version']

    if case in (None, 'iceberg_compressed_metadata'):
        compressed = ice_table / 'metadata/v4.gz.metadata.json'
        compressed.write_bytes(b'unsupported')
        cli('metadata-describe-v2', 'ice.analytics.orders', ok=False, contains='compressed')
        compressed.unlink()

    if case in (None, 'iceberg_missing_version_hint'):
        hint = ice_table / 'metadata/version-hint.text'
        hint.unlink()
        cli('metadata-describe-v2', 'ice.analytics.orders', ok=False, contains='version-hint')
        hint.write_text('1')

    if case in (None, 'hudi_commit_refresh', 'hudi_committed_read_records', 'committed_sources_after_service_restart'):
        data = root / 'input.parquet'
        pq.write_table(pa.table({'x': pa.array([1, 2], pa.int64())}), data)

    if case in (None, 'hudi_commit_refresh', 'committed_sources_after_service_restart'):
        initial_hudi = describe('hudi.analytics.orders')
        run([args.hudi_oracle, 'write', hudi_table, data, 'x'])
        committed_hudi = describe('hudi.analytics.orders')
        assert committed_hudi['version'] != initial_hudi['version'] and '#instant=empty' not in committed_hudi['version']
        assert committed_hudi['snapshot'] == 0 and committed_hudi['schema_id'] == 0

    if case in (None, 'hudi_committed_read_records'):
        run([args.hudi_oracle, 'write', read_table, data, 'x'])
        hudi_read_records(read_table, 'committed', True)

    if case in (None, 'committed_sources_after_service_restart'):
        before_ice, before_hudi = digest(ice), digest(hudi)
        catalog('refresh', 'ice')
        assert describe('ice.analytics.orders')['version'] == refreshed['version']
        assert describe('hudi.analytics.orders')['version'] == committed_hudi['version']
        assert digest(ice) == before_ice and digest(hudi) == before_hudi

    if case in (None, 'iceberg_source_offline'):
        offline = root / 'offline'
        ice.rename(offline)
        catalog('attach', 'ice', 'iceberg-hadoop-local', ice, 'attach-ice')  # Receipt replay does not recontact source.
        cli('metadata-exists', 'ice.analytics.orders', ok=False, contains='unavailable')
        cli('metadata-namespace', 'list', 'ice', ok=False, contains='unavailable')
        catalog('refresh', 'ice', ok=False, contains='unavailable')
        offline.rename(ice)

    if case in (None, 'committed_sources_after_service_restart'):
        old_id = shlex.split(catalog('describe-v2', 'ice'))[0]
        stop()
        start()
        assert shlex.split(catalog('describe-v2', 'ice'))[0] == old_id
        assert describe('ice.analytics.orders')['source'] == initial['source']
        assert describe('hudi.analytics.orders')['version'] == committed_hudi['version']
        with sqlite3.connect(root / 'service/data/catalog.db') as db:
            assert db.execute('SELECT COUNT(*) FROM ice_tables').fetchone()[0] == 0
            assert db.execute('SELECT COUNT(*) FROM ice_reads').fetchone()[0] == 0
            assert db.execute('SELECT COUNT(*) FROM ice_operations').fetchone()[0] == 0
            assert [r[1] for r in db.execute('PRAGMA table_info(external_catalogs)')] == ['id', 'name', 'connector', 'warehouse']

    if case in (None, 'detach_receipt_after_reattach'):
        old_id = shlex.split(catalog('describe-v2', 'ice'))[0]
        before_ice = digest(ice)
        catalog('detach', 'ice', 'detach-ice')
        catalog('detach', 'ice', 'detach-ice')
        catalog('attach', 'ice', 'iceberg-hadoop-local', ice, 'attach-ice')
        catalog('describe', 'ice', ok=False, contains='not registered')
        catalog('attach', 'ice', 'iceberg-hadoop-local', ice, 'reattach-ice')
        new_id = shlex.split(catalog('describe-v2', 'ice'))[0]
        assert old_id != new_id
        catalog('detach', 'ice', 'detach-ice')  # Old receipt must not detach new registration.
        assert shlex.split(catalog('describe-v2', 'ice'))[0] == new_id
        catalog('detach', 'ice', 'final-ice')
        assert digest(ice) == before_ice, 'detach touched source data'

    if case in (None,):
        catalog('detach', 'hudi', 'final-hudi')
        assert digest(ice) == before_ice and digest(hudi) == before_hudi, 'detach touched source data'

    print('PASS external Catalog', case or 'complete workflow', root)
finally:
    stop()
    storage.close()
