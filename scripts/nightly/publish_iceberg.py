"""Build a new immutable SF10 warehouse offline, before installing any Lemo deployment."""
import argparse
import hashlib
import json
from pathlib import Path
import tempfile

import pyarrow as pa
import pyarrow.parquet as pq
from pyiceberg.catalog.sql import SqlCatalog
from pyiceberg.io.pyarrow import PyArrowFileIO, _dataframe_to_data_files


class StagingIO(PyArrowFileIO):
    """Write the final Iceberg URIs while staging all bytes in a private local tree."""
    @staticmethod
    def parse_location(location, properties):
        relative = location.removeprefix(properties['warehouse'] + '/')
        if relative == location or '..' in Path(relative).parts or relative.startswith('/'):
            raise ValueError('unexpected publication URI')
        return 'file', '', str(Path(properties['staging']) / relative)


def checksum(path):
    with path.open('rb') as source:
        return hashlib.file_digest(source, 'sha256').hexdigest()


def publish(dataset, output, warehouse, manifest):
    if warehouse.endswith('/') or not warehouse.startswith(('hdfs://', 's3://', 'file:///')):
        raise ValueError('expected an absolute warehouse URI without trailing slash')
    if output.exists():
        raise FileExistsError(output)
    with tempfile.TemporaryDirectory(dir=output.parent) as temp:
        root = Path(temp) / 'iceberg'
        root.mkdir()
        catalog = SqlCatalog('publication', uri='sqlite:///' + str(Path(temp) / 'catalog.db'),
                             warehouse=warehouse, staging=str(root), **{'py-io-impl': __name__ + '.StagingIO'})
        catalog.create_namespace('tpcds')
        tables = []
        for spec in manifest['tables']:
            name = spec['name']
            directory = root / 'tpcds' / name
            table = None
            verified = {}
            rows = 0
            for entry in spec['files']:
                source = dataset / entry['file']
                if checksum(source) != entry['sha256']:
                    raise ValueError(f'input checksum mismatch for {source}')
                parquet = pq.ParquetFile(source)
                if parquet.schema_arrow.names != [f['name'] for f in spec['fields']]:
                    raise ValueError(f'unexpected columns in {source}')
                if table is None:
                    table = catalog.create_table(('tpcds', name), parquet.schema_arrow,
                                                 properties={'format-version': '2'})
                for batch in parquet.iter_batches(batch_size=524288):
                    data = pa.Table.from_batches([batch])
                    # Use the pinned PyIceberg append writer per bounded batch,
                    # collecting data files for a single snapshot per table.
                    written, = _dataframe_to_data_files(table.metadata, data, table.io)
                    path = Path(table.io.parse_location(written.file_path, table.io.properties)[2])
                    if path in verified or not pq.ParquetFile(path).read().cast(data.schema).equals(data):
                        raise ValueError(f'Iceberg round-trip mismatch for {source}')
                    verified[path] = written
                    rows += len(data)
            with table.transaction() as transaction:
                with transaction.update_snapshot().fast_append() as snapshot:
                    for file in verified.values():
                        snapshot.append_data_file(file)
            files = [Path(table.io.parse_location(task.file.file_path, table.io.properties)[2])
                     for task in table.scan().plan_files()]
            if rows != spec['rows'] or len(files) != len(verified) or set(files) != set(verified):
                raise ValueError(f'invalid published snapshot for {name}')
            metadata = directory / 'metadata'
            current = metadata / 'v1.metadata.json'
            current.write_bytes((metadata / Path(table.metadata_location).name).read_bytes())
            (metadata / 'version-hint.text').write_text('1\n')
            tables.append({'namespace': 'tpcds', 'name': name, 'metadata-location':
                           warehouse + '/' + current.relative_to(root).as_posix()})
            print(name, rows, flush=True)
        (root / 'catalog.json').write_text(json.dumps({'tables': tables}, sort_keys=True))
        receipt = {'warehouse': warehouse, 'dataset': manifest,
                   'files': {p.relative_to(root).as_posix(): checksum(p) for p in root.rglob('*') if p.is_file()}}
        (root / 'publication.json').write_text(json.dumps(receipt, sort_keys=True))
        root.rename(output)


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('dataset', type=Path)
    parser.add_argument('output', type=Path)
    parser.add_argument('warehouse', help='Permanent warehouse URI as seen by the readers')
    args = parser.parse_args()
    publish(args.dataset, args.output, args.warehouse, json.loads(Path(__file__).with_name('dataset.json').read_text()))
