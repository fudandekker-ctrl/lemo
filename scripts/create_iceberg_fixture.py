#!/usr/bin/env python3
"""Generate genuine Iceberg v2 snapshots using PyIceberg 0.10.0 (test-only)."""
import json
import pathlib
import sys
import pyarrow as pa
from pyiceberg.catalog.sql import SqlCatalog
from pyiceberg.schema import Schema
from pyiceberg.types import NestedField, LongType

root = pathlib.Path(sys.argv[1]).resolve()
root.mkdir(parents=True, exist_ok=False)
catalog = SqlCatalog('fixture', uri=f'sqlite:///{root}/fixture.sqlite', warehouse=root.as_uri())
catalog.create_namespace('test')
schema = Schema(NestedField(1, 'user_id', LongType(), required=False),
                NestedField(2, 'amount', LongType(), required=False))
table = catalog.create_table('test.orders', schema=schema, properties={'format-version': '2'})
initial = table.metadata_location
arrow_schema = pa.schema([pa.field('user_id', pa.int64()), pa.field('amount', pa.int64())])
table.append(pa.Table.from_pylist([{'user_id': 1, 'amount': 10}, {'user_id': 2, 'amount': 20},
                                  {'user_id': None, 'amount': 30}, {'user_id': 1, 'amount': 10}], schema=arrow_schema))
first = table.metadata_location
table.append(pa.Table.from_pylist([{'user_id': 3, 'amount': 70}], schema=arrow_schema))
second = table.metadata_location
table.overwrite(pa.Table.from_pylist([{'user_id': 9, 'amount': 90}], schema=arrow_schema))
third = table.metadata_location
table.delete()
empty = table.metadata_location
(root / 'fixture.txt').write_text(f'{table.metadata.table_uuid}\n{first}\n{second}\n{third}\n{initial}\n{empty}\n')
# Same-name column with a different ID must not silently read the old Parquet field.
metadata = json.loads(pathlib.Path(first.removeprefix('file://')).read_text())
metadata['schemas'][0]['fields'][0]['id'] = 99
metadata['last-column-id'] = 99
(root / 'wrong-field.metadata.json').write_text(json.dumps(metadata))
# Reference traversal assertions use independently generated metadata, not the retired encoder.
reference_base = json.loads(pathlib.Path(first.removeprefix('file://')).read_text())
patches = {
    'format-version': {'format-version': 3},
    'history-shape': {'metadata-log': {}},
    'missing-history': {'metadata-log': [{'timestamp-ms': 1, 'metadata-file': str(root / 'missing.metadata.json')}]},
    'missing-statistics-path': {'statistics': [{}]},
    'absent-snapshot-ref': {'refs': {'bad': {'snapshot-id': -1, 'type': 'tag'}}},
}
for name, patch in patches.items():
    (root / (name + '.metadata.json')).write_text(json.dumps({**reference_base, **patch}))
statistics = {**reference_base,
              'statistics': [{'statistics-path': str(root / 'column-stats.puffin')}],
              'partition-statistics': [{'statistics-path': str(root / 'partition-stats.parquet')}]}
(root / 'with-statistics.metadata.json').write_text(json.dumps(statistics))
print(root / 'fixture.txt')
