#!/usr/bin/env python3
"""Compile pinned source bindings through the sole PG planner."""
import argparse
import json
import os
import socket
import shlex
from pathlib import Path
from compile import Planner


def binding(text):
    lines = text.splitlines()
    if lines[:2] != ['CSPARK_BOUND_PLAN 1', 'semantics 1']:
        raise ValueError('unsupported source binding')
    source = shlex.split(lines[2])[1]
    if '.' in source:
        raise ValueError('SQL CLI source names must be unqualified; use Catalog frontend for qualified names')
    identity = shlex.split(lines[3])
    snapshot = None
    if identity[:2] == ['snapshot', '1']:
        snapshot = dict(zip(('table_id','catalog_revision','metadata_uri','snapshot_id'),
                            (identity[2],int(identity[3]),identity[4],int(identity[5]))))
    fields = []
    kinds = {'0':'int64','5':'int32','2':'boolean','3':'text','4':'date'}
    for line in lines[5:5+int(shlex.split(lines[4])[1])]:
        _, field_id, name, kind, precision, scale, nullable = shlex.split(line)
        if kind not in kinds or precision != '0' or scale != '0':
            raise ValueError('PG frontend: DECIMAL source columns are not supported in this slice')
        fields.append(dict(field_id=int(field_id),name=name,type=kinds[kind],nullable=nullable=='1'))
    mapping = dict(pg_schema='cspark',pg_relation=source,fields=fields)
    return source, dict(mapping=mapping, snapshot=snapshot)


def source_bindings(text):
    if text.startswith('CSPARK_SOURCE_BINDINGS '):
        tokens = shlex.split(text)
        if tokens[:3] != ['CSPARK_SOURCE_BINDINGS','1','sources']:
            raise ValueError('unsupported source binding manifest')
        count = int(tokens[3])
        if not 1 <= count <= 2 or len(tokens) != 4+2*count:
            raise ValueError('invalid source binding count')
        bindings = {}
        for i in range(count):
            if tokens[4+2*i] != 'source': raise ValueError('invalid source binding')
            source, entry = binding(tokens[5+2*i])
            if source in bindings: raise ValueError('duplicate source binding')
            bindings[source] = entry
    else:
        source, entry = binding(text)
        bindings = {source:entry}
    return bindings


def compile_query(seed, sql, deps, run):
    bindings = source_bindings(seed.read_text())
    test_socket = os.environ.get('CSPARK_PRIVATE_PG_TEST_SOCKET')
    if test_socket:
        if os.environ.get('CSPARK_PRIVATE_PG_DEBUG') != '1':
            raise ValueError('test planner session requires private PG debug mode')
        request = dict(bindings=bindings, sql=sql.read_text(), deps=str(deps.resolve()))
        with socket.socket(socket.AF_UNIX) as connection:
            connection.settimeout(30)
            connection.connect(test_socket)
            with connection.makefile('rwb') as stream:
                stream.write(json.dumps(request).encode() + b'\n')
                stream.flush()
                response = json.loads(stream.readline())
        if 'error' in response:
            raise ValueError(response['error'])
        return response['wire']
    with Planner(deps,run,[b['mapping'] for b in bindings.values()]) as planner:
        _, wire = planner.export_multi(sql.read_text(),bindings)
    return wire


if __name__ == '__main__':
    import signal
    def interrupt(*_):
        raise SystemExit(143)
    signal.signal(signal.SIGTERM,interrupt)
    p = argparse.ArgumentParser(description=__doc__)
    for name in ('seed','sql','deps','run','output'):
        p.add_argument('--'+name,required=True,type=Path)
    args = p.parse_args()
    try:
        args.output.write_text(compile_query(args.seed,args.sql,args.deps,args.run))
    except Exception as error:
        import sys
        print('PG frontend: '+str(error),file=sys.stderr)
        if hasattr(error,'stderr') and error.stderr:
            print(error.stderr,file=sys.stderr)
        raise SystemExit(1)
