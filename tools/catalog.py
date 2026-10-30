#!/usr/bin/env python3
"""Resolve mounted Catalog metadata for resident frontend source mappings."""
import argparse
import json
import os
from pathlib import Path
import shlex
import signal
import subprocess
import sys

ROOT = Path(__file__).resolve().parents[1]

def validate_mapping(mapping):
    # Source descriptor v1: identity/type validation, independent of any SQL compiler.
    fields=mapping['fields'];ids=set();names=set()
    if not isinstance(fields,list) or not 1<=len(fields)<=1600:raise ValueError('invalid field count')
    for field in fields:
        if (type(field['field_id']) is not int or not 0<field['field_id']<=2**32-1 or field['field_id'] in ids or
            field['name'] in names or not field['name'] or '\0' in field['name'] or len(field['name'].encode())>63 or
            field['type'] not in ('int32','int64','text','boolean','date') or type(field['nullable']) is not bool):
            raise ValueError('invalid source field mapping')
        ids.add(field['field_id']);names.add(field['name'])
    return mapping

KINDS = {0:'int64', 5:'int32', 2:'boolean', 3:'text', 4:'date'}
ICEBERG_TYPES = {'long':'int64', 'int':'int32', 'boolean':'boolean', 'string':'text', 'date':'date'}


def internal_binding(binary, endpoint, table, storage, extensions, source):
    wire = subprocess.run([str(binary), 'catalog-export', endpoint, table, storage,
                           str(extensions), source], text=True, capture_output=True, check=True).stdout
    lines = wire.splitlines()
    header = shlex.split(lines[0]) if lines else []
    if len(header) != 4 or header[:2] != ['CSPARK_SOURCE_BINDING','1'] or header[2] != source:
        raise ValueError('unsupported Catalog source binding')
    count = int(header[3])
    if not 1 <= count <= 1600 or len(lines) != count + 2:
        raise ValueError('invalid Catalog source dimensions')
    fields = []
    for line in lines[1:1+count]:
        field_id, name, kind, precision, scale, nullable = shlex.split(line)
        if int(kind) not in KINDS or precision != '0' or scale != '0' or nullable not in ('0','1'):
            raise ValueError('source descriptor does not support exported field type')
        fields.append({'field_id':int(field_id), 'name':name, 'type':KINDS[int(kind)], 'nullable':nullable=='1'})
    identity = shlex.split(lines[-1])
    if len(identity) != 5 or identity[0] != '1':
        raise ValueError('Catalog source binding must be pinned')
    snapshot = dict(zip(('table_id','catalog_revision','metadata_uri','snapshot_id'),
                        (identity[1], int(identity[2]), identity[3], int(identity[4]))))
    return snapshot, fields


def external_binding(mount, table):
    # PyIceberg follows the upstream Catalog at resolution time. The resulting
    # immutable metadata URI is carried to the backend; execution never reloads head.
    from pyiceberg.catalog import load_catalog
    properties = dict(mount['properties'])
    for key, variable in mount.get('property_env', {}).items():
        properties[key] = os.environ[variable]
    upstream = load_catalog(mount['name'], **properties)
    external = upstream.load_table(table)
    fields = []
    for f in external.schema().fields:
        name = str(f.field_type)
        if name not in ICEBERG_TYPES:
            raise ValueError('unsupported external Iceberg type: '+name)
        fields.append({'field_id':f.field_id, 'name':f.name, 'type':ICEBERG_TYPES[name], 'nullable':not f.required})
    current = external.current_snapshot()
    return {'table_id':str(external.metadata.table_uuid), 'catalog_revision':mount['revision'],
            'metadata_uri':external.metadata_location, 'snapshot_id':current.snapshot_id if current else 0}, fields


def resolve(config, source, binary, extensions):
    if set(config) != {'version','mounts'} or type(config['version']) is not int or config['version'] != 1:
        raise ValueError('unsupported mount configuration')
    if not isinstance(source, str) or source.count('.') != 2:
        raise ValueError('table name must be catalog.namespace.table')
    catalog, namespace, table = source.split('.')
    if any(not part or any(c in part for c in '=\0\r\n') for part in (catalog,namespace,table)):
        raise ValueError('invalid qualified table name')
    mount = config['mounts'][catalog]
    kind, storage = mount['kind'], mount.get('storage','local')
    if storage not in ('local','s3','hdfs'):
        raise ValueError('unsupported storage')
    remote_name = namespace+'.'+table
    if kind == 'internal':
        snapshot, fields = internal_binding(binary, mount['endpoint'], remote_name, storage, extensions, source)
    elif kind == 'iceberg':
        revision = mount['revision']
        if type(revision) is not int or not 0 < revision <= 2**63-1:
            raise ValueError('mount revision must be positive')
        snapshot, fields = external_binding(mount, remote_name)
    else:
        raise ValueError('unknown Catalog kind')
    # Retain descriptor display names for existing binding evidence consumers.
    # Native execution uses the canonical source name and stable field IDs.
    mapping = validate_mapping({'pg_schema':catalog+'.'+namespace, 'pg_relation':table, 'fields':fields})
    return {'version':1, 'source':source, 'kind':kind, 'storage':storage, 'snapshot':snapshot,
            'mapping':mapping, 'catalog_endpoint':mount.get('endpoint') if kind=='internal' else None,
            'catalog_table':remote_name if kind=='internal' else None}


def main():
    def interrupt(*_):
        raise SystemExit(143)
    signal.signal(signal.SIGTERM, interrupt)
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--config', required=True, type=Path)
    parser.add_argument('--table', required=True, help='catalog.namespace.table')
    parser.add_argument('--binary', required=True, type=Path)
    parser.add_argument('--extensions', type=Path, default=ROOT/'.deps/duckdb_extensions')
    parser.add_argument('--output', required=True, type=Path, help='Fresh evidence directory')
    args = parser.parse_args()
    args.output.mkdir(parents=True, exist_ok=False)
    config_text = sys.stdin.read() if str(args.config) == '-' else args.config.read_text()
    binding = resolve(json.loads(config_text), args.table, args.binary.resolve(), args.extensions.resolve())
    (args.output/'binding.json').write_text(json.dumps(binding,indent=2)+'\n')
    print(json.dumps({'binding':str(args.output/'binding.json'), 'kind':binding['kind'],
                      'pg_relation':'"'+binding['mapping']['pg_schema'].replace('"','""')+'"."'+binding['mapping']['pg_relation'].replace('"','""')+'"'}))


if __name__=='__main__':
    main()
