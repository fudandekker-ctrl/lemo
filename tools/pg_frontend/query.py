#!/usr/bin/env python3
"""Compile a C++ pinned single-source binding through the sole PG planner."""
import argparse
import shlex
from pathlib import Path
from compile import Planner


def compile_query(seed, sql, deps, run):
    lines = seed.read_text().splitlines()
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
    with Planner(deps,run,mapping) as planner:
        pg, wire = planner.export(sql.read_text(),source,snapshot)
    # Local sources retain declared constraints too; they are checked by Workers.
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
