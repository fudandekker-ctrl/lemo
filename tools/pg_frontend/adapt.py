#!/usr/bin/env python3
"""P01 PG Plan/Expr JSON -> public typed v1 plan. No SQL parsing or re-binding.

Dynamic PG attribute slots are mapped to explicit stable source field IDs.
Legacy P01 exports remain accepted only with their original fixed mapping.
"""
import argparse
import importlib.util
import json
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
spec = importlib.util.spec_from_file_location('p01_validate', ROOT/'experiments/pg_frontend/validate.py')
p01 = importlib.util.module_from_spec(spec)
spec.loader.exec_module(p01)
TYPES = {'int64': (0, 0, 0), 'int32': (5, 0, 0), 'boolean': (2, 0, 0),
         'text': (3, 0, 0), 'date': (4, 0, 0)}


def quoted(value):
    if not isinstance(value, str) or '\0' in value or len(value.encode()) > 16384:
        raise ValueError('invalid string')
    return '"' + value.replace('\\', '\\\\').replace('"', '\\"') + '"'


def adapt(plan, source, snapshot=None, mapping=None):
    if plan.get('format') == 'cspark-pg' and plan.get('version') == 2:
        if mapping is None: raise ValueError('v2 requires explicit relation mapping')
        from aggregate import adapt_aggregation
        return adapt_aggregation(plan,source,snapshot,mapping)
    catalog = mapping or json.loads((ROOT/'experiments/pg_frontend/fixtures/catalog.json').read_text())
    if plan.get('format') == 'cspark-pg':
        spec = importlib.util.spec_from_file_location('pg_validate', ROOT/'tools/pg_frontend/validate.py')
        validator = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(validator)
        validator.validate(plan, catalog)
    else:
        if mapping is not None:
            raise ValueError('dynamic mapping requires cspark-pg export')
        p01.validate(plan)
    lines = ['CSPARK_BOUND_PLAN 1', 'semantics 1', 'source '+quoted(source)]
    if snapshot is None:
        lines.append('snapshot 0')
    else:
        if set(snapshot) != {'table_id', 'catalog_revision', 'metadata_uri', 'snapshot_id'}:
            raise ValueError('invalid snapshot binding')
        for key in ('catalog_revision', 'snapshot_id'):
            if type(snapshot[key]) is not int or not (0 if key == 'snapshot_id' else 1) <= snapshot[key] <= 2**63-1:
                raise ValueError('invalid snapshot identity')
        if not snapshot['table_id'] or not snapshot['metadata_uri']:
            raise ValueError('empty snapshot identity')
        lines.append('snapshot 1 '+quoted(snapshot['table_id'])+' '+str(snapshot['catalog_revision'])+' '+
                     quoted(snapshot['metadata_uri'])+' '+str(snapshot['snapshot_id']))

    def typ(name):
        if name not in TYPES:
            raise ValueError('unsupported public v1 type: '+str(name))
        return ' '.join(str(v) for v in TYPES[name])

    def field(i, name, type_name, nullable=1):
        lines.append('field '+str(i)+' '+quoted(name)+' '+typ(type_name)+' '+str(nullable))

    def expression(e):
        kind = e['kind']
        name = e['type']['name']
        field_id, value, children = 0, '', []
        if kind == 'column':
            output_kind = 'column'
            field_id = catalog['fields'][e['field_id']-1]['field_id'] if plan.get('format') == 'cspark-pg' else e['field_id']
        elif kind == 'literal':
            if e['value'] is None:
                output_kind = 'null'
            elif name in ('int32', 'int64'):
                output_kind, value = 'integer', e['value']
            elif name == 'date':
                output_kind, value = 'date', e['value']
            else:
                raise ValueError('unsupported literal semantics')
        elif kind == 'operator':
            output_kind, value, children = 'compare', e['name'], e['args']
        elif kind == 'boolean' and e['name'] in ('and', 'or'):
            output_kind, children = e['name'], e['args']
        elif kind == 'null_test':
            output_kind, children = e['name'], e['args']
        else:
            raise ValueError('unsupported public v1 expression')
        lines.append('expr '+output_kind+' '+typ(name)+' '+str(field_id)+' '+quoted(value)+' '+str(len(children)))
        for child in children:
            expression(child)

    lines.append('schema '+str(len(catalog['fields'])))
    for f in catalog['fields']:
        # Pinned dynamic sources retain metadata constraints for Iceberg validation.
        field(f['field_id'], f['name'], f['type'], int(f['nullable']) if mapping is not None and snapshot is not None else 1)
    r = plan['relation']
    filters = r['input']['filter']
    lines += ['nodes '+str(3 if filters else 2), 'node 1 scan 0', 'outputs 0']
    if filters:
        lines.append('node 2 filter 1')
        predicate = filters[0] if len(filters) == 1 else {'kind': 'boolean', 'type': {'name': 'boolean'}, 'name': 'and', 'args': filters}
        expression(predicate)
        lines.append('outputs 0')
    aggregate = r['kind'] == 'aggregate'
    if aggregate and len(r['outputs']) != 1:
        raise ValueError('public v1 permits exactly one SUM')
    lines.append('node '+str(3 if filters else 2)+' '+('sum' if aggregate else 'project')+' '+str(2 if filters else 1))
    lines.append('outputs '+str(len(r['outputs'])))
    for o in r['outputs']:
        if aggregate:
            e = o['expression']
            if e['kind'] != 'aggregate' or e['name'] != 'sum' or e['args'][0]['type']['name'] not in ('int32', 'int64'):
                raise ValueError('unsupported SUM')
            lines.append('field '+str(o['output_id'])+' '+quoted(o['name'])+' 1 38 0 1')
            expression(e['args'][0])
        else:
            if o['expression']['kind'] != 'column':
                raise ValueError('public v1 projection requires column')
            slot = o['expression']['field_id']
            nullable = int(catalog['fields'][slot-1]['nullable']) if mapping is not None and snapshot is not None else 1
            field(o['output_id'], o['name'], o['expression']['type']['name'], nullable)
            expression(o['expression'])
    lines.append('end')
    return '\n'.join(lines)+'\n'


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument('pg_plan', type=Path)
    p.add_argument('output', type=Path)
    p.add_argument('--source', required=True)
    p.add_argument('--snapshot', type=Path, help='Trusted fixed Catalog binding JSON; omit for local files')
    opts = p.parse_args()
    result = adapt(json.loads(opts.pg_plan.read_text()), opts.source,
                   json.loads(opts.snapshot.read_text()) if opts.snapshot else None)
    with opts.output.open('x') as out:
        out.write(result)


if __name__ == '__main__':
    main()
