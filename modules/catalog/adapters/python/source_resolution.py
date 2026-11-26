"""Resolve immutable catalog metadata for frontend adapters; no PG mapping policy."""
import os
import shlex
import subprocess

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
