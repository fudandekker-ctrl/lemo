"""Fixture adapter for standard metastore CREATE and product file-import jobs.

The caller owns immutable source data. This module creates no metadata files,
transaction records or table definitions outside the metastore.
"""
from pathlib import Path
import hashlib
import re
import subprocess


SCALAR_KINDS = {'BIGINT': 0, 'BOOLEAN': 2, 'VARCHAR': 3, 'DATE': 4, 'INTEGER': 5,
                'DOUBLE': 6, 'SMALLINT': 7, 'FLOAT': 8, 'UUID': 9, 'BLOB': 10,
                'TIMESTAMP': 11, 'TIME': 12, 'TIMESTAMP WITH TIME ZONE': 13,
                'TINYINT': 14, 'UTINYINT': 15, 'USMALLINT': 16, 'UINTEGER': 17, 'UBIGINT': 18}


def quote(value):
    return '"' + str(value).replace('\\', '\\\\').replace('"', '\\"') + '"'


def schema_text(columns):
    fields = []
    for index, (name, type_name, nullable) in enumerate(columns, 1):
        decimal = re.fullmatch(r'DECIMAL\((\d+),(\d+)\)', type_name)
        if decimal:
            kind, precision, scale = 1, *map(int, decimal.groups())
        else:
            kind, precision, scale = SCALAR_KINDS[type_name], 0, 0
        fields.append(f'{index} {quote(name)} {kind} {precision} {scale} {int(nullable)}')
    return str(len(fields)) + ' ' + ' '.join(fields) + '\n'


def parquet_columns(path):
    """Discover seed input types; CREATE persists the authoritative table Schema."""
    import pyarrow as pa
    import pyarrow.parquet as pq
    scalars = {pa.int8(): 'TINYINT', pa.int16(): 'SMALLINT', pa.int32(): 'INTEGER',
               pa.int64(): 'BIGINT', pa.uint8(): 'UTINYINT', pa.uint16(): 'USMALLINT',
               pa.uint32(): 'UINTEGER', pa.uint64(): 'UBIGINT', pa.bool_(): 'BOOLEAN',
               pa.float32(): 'FLOAT', pa.float64(): 'DOUBLE', pa.string(): 'VARCHAR',
               pa.large_string(): 'VARCHAR', pa.binary(): 'BLOB', pa.large_binary(): 'BLOB',
               pa.date32(): 'DATE'}
    columns = []
    for field in pq.read_schema(path):
        value = field.type
        if pa.types.is_decimal(value):
            type_name = f'DECIMAL({value.precision},{value.scale})'
        elif pa.types.is_timestamp(value):
            type_name = 'TIMESTAMP WITH TIME ZONE' if value.tz else 'TIMESTAMP'
        elif pa.types.is_time(value):
            type_name = 'TIME'
        else:
            type_name = scalars[value]
        columns.append((field.name, type_name, field.nullable))
    return columns


def initialize_parquet_table(binary, catalog, master, principal, source, target, operation,
                             files, columns, directory, *, partitions=2, timeout=300, preserve=False):
    files = tuple(map(str, files))
    if not files:
        raise ValueError('initialization requires at least one typed Parquet file, including empty tables')
    operation = 'seed-' + hashlib.sha256(operation.encode()).hexdigest()[:32]
    schema = Path(directory) / (operation + '-schema.txt')
    schema.write_text(schema_text(columns))
    def run(*args):
        result = subprocess.run([str(binary), *map(str, args)], capture_output=True, text=True, timeout=timeout)
        if result.returncode:
            raise AssertionError((args, result.stdout, result.stderr))
        return result.stdout
    run('metadata-create', catalog, target, 'create-' + operation, schema)
    # Each import is observed to its terminal state by the product command.
    if preserve:
        return '\n'.join(run('cluster-import-files',master,principal,source,
            'import-'+operation+'-'+str(index),1,'--preserve-file',path) for index,path in enumerate(files))
    return run('cluster-import-files', master, principal, source, 'import-' + operation,
               partitions, *files)


def describe_table_head(binary, catalog, target):
    import shlex
    result = subprocess.run([str(binary), 'metadata-describe', catalog, target],
                            capture_output=True, text=True, check=True, timeout=30)
    values = shlex.split(result.stdout)
    if values[0] == 'physical_schema':
        values = values[2 + 6 * int(values[1]):]
    return values[3], values[6]


def owned_parquet_files(binary, catalog, target):
    from pyiceberg.table import StaticTable
    _, metadata = describe_table_head(binary, catalog, target)
    return [task.file.file_path for task in StaticTable.from_metadata(metadata).scan().plan_files()]
