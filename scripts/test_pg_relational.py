#!/usr/bin/env python3
"""Real PG Join plans -> typed ports -> process Workers; DuckDB bag oracle."""
import argparse
import copy
import json
from pathlib import Path
import subprocess
import sys
import tempfile
import duckdb
import pyarrow as pa
ROOT=Path(__file__).resolve().parents[1]
sys.path.insert(0,str(ROOT/'tools/pg_frontend'))
sys.path.insert(0,str(ROOT/'scripts'))
from compile import Planner
from test_worker_resources import Worker
from console_catalog_demo import Fixture
from catalog import resolve
from relational import adapt_relational


def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('binary',type=Path);p.add_argument('deps',type=Path);p.add_argument('extensions',type=Path)
    args=p.parse_args();binary=args.binary.resolve()
    root=Path(tempfile.mkdtemp(prefix='pg-relational-',dir=ROOT/'runs'))
    db=duckdb.connect()
    db.execute('CREATE TABLE lefts(k BIGINT,v BIGINT); INSERT INTO lefts VALUES (1,10),(1,NULL),(2,-3),(NULL,8),(3,7)')
    db.execute('CREATE TABLE rights(k BIGINT,v BIGINT); INSERT INTO rights VALUES (1,2),(1,4),(2,9),(NULL,5)')
    paths={}
    for name in ('lefts','rights'):
        path=root/(name+'.parquet');paths[name]=path
        db.execute("COPY "+name+" TO '"+str(path)+"' (FORMAT PARQUET)")
    def binding(name):
        return dict(mapping=dict(pg_schema='cspark',pg_relation=name,fields=[
            dict(field_id=1,name='k',type='int64',nullable=True),dict(field_id=2,name='v',type='int64',nullable=True)]),snapshot=None)
    bindings={n:binding(n) for n in paths}
    cases=[
        'SELECT l.k,l.v,r.v AS other FROM lefts l JOIN rights r ON l.k=r.k',
        'SELECT l.k,SUM(l.v) total,COUNT(*) n,MIN(r.v) lo,MAX(r.v) hi FROM lefts l JOIN rights r ON l.k=r.k GROUP BY l.k',
        'SELECT r.v,SUM(l.v) total,COUNT(l.v) n FROM lefts l JOIN rights r ON l.k=r.k GROUP BY r.v',
        'SELECT SUM(l.v) total,COUNT(*) n FROM lefts l JOIN rights r ON l.k=r.k',
        'SELECT SUM(l.v) total,COUNT(*) n FROM lefts l JOIN rights r ON l.k=r.k WHERE l.k<0',
        'SELECT l.k,r.v AS other FROM lefts l JOIN rights r ON l.k=r.k WHERE l.v>0 AND r.v>=4',
        'SELECT l.k,COUNT(*) n FROM lefts l JOIN lefts r ON l.k=r.k GROUP BY l.k',
    ]
    workers=[];fixture=None
    try:
        for i in range(2): workers.append(Worker(binary,root/('worker'+str(i)),'512000000','2').ready())
        def run(name,query,extra):
            job=root/name
            command=[str(binary),'sql',str(job),*extra,'--partitions','3']
            for worker in workers:command+=['--worker',worker.endpoint]
            done=subprocess.run(command,text=True,capture_output=True)
            (root/(name+'.log')).write_text(done.stdout+done.stderr)
            if done.returncode: raise RuntimeError(name+': '+done.stderr)
            actual="SELECT * FROM read_parquet('"+str(job/'result.parquet')+"')"
            if db.execute('('+actual+' EXCEPT ALL '+query+') UNION ALL ('+query+' EXCEPT ALL '+actual+')').fetchall():
                raise AssertionError('bag mismatch '+name)
            return done.stdout
        with Planner(args.deps,root/'planner',[b['mapping'] for b in bindings.values()]) as planner:
            for i,query in enumerate(cases):
                pg,wire=planner.export_multi(query,bindings)
                path=root/(str(i)+'.bound');path.write_text(wire)
                (root/(str(i)+'.pg.json')).write_text(json.dumps(pg,indent=2))
                if i == 1:
                    for mutate in (lambda p:p['relation']['outputs'][1]['expression'].update(type={'name':'int64'}),
                                   lambda p:p['relation']['outputs'][2]['expression'].update(empty_result=None)):
                        bad=copy.deepcopy(pg);mutate(bad)
                        try:adapt_relational(bad,bindings)
                        except ValueError:pass
                        else:raise AssertionError('invalid aggregate semantics accepted')
                for strategy in ('shuffle','broadcast-right'):
                    options=['--bound-plan',str(path),'--join-strategy',strategy]
                    for name,file in paths.items():options+=['--table',name+'='+str(file)]
                    run(str(i)+'-'+strategy,query,options)
            for query in ('SELECT l.k FROM lefts l LEFT JOIN rights r ON l.k=r.k',
                          'SELECT l.k FROM lefts l JOIN rights r ON l.k=r.k AND l.v=r.v',
                          'SELECT l.k FROM lefts l JOIN rights r ON l.k=r.k HAVING COUNT(*)>0',
                          'SELECT l.k FROM lefts l JOIN rights r ON l.k=r.k WHERE abs(l.v)>0'):
                try:planner.export_multi(query,bindings)
                except (ValueError,subprocess.CalledProcessError):pass
                else:raise AssertionError('unsupported query accepted: '+query)
        for strategy in ('shuffle','broadcast-right'):
            query=cases[1]
            options=['--sql',query,'--join-strategy',strategy]
            for name,file in paths.items():options+=['--table',name+'='+str(file)]
            run('direct-'+strategy,query,options)
        fixture=Fixture(root/'catalog-fixture',binary)
        fixture.external.append(pa.Table.from_pylist([{'value':8,'key':4}],schema=fixture.external_arrow))
        config=json.loads(fixture.config.read_text())
        resolved=[resolve(config,t,binary,args.extensions.resolve()) for t in fixture.tables]
        pinned={}
        for binding in resolved:
            name=binding['mapping']['pg_relation']
            binding['mapping']['pg_schema']='cspark'
            pinned[name]=binding
        query='SELECT l.stock,SUM(r.value) total,COUNT(*) n FROM inventory l JOIN payments r ON l.stock=r.key GROUP BY l.stock'
        with Planner(args.deps,root/'fixed-planner',[b['mapping'] for b in pinned.values()]) as planner:
            _,wire=planner.export_multi(query,pinned)
        fixed=root/'fixed.bound';fixed.write_text(wire)
        fixture.advance()
        options=['--bound-plan',str(fixed),'--catalog',resolved[0]['catalog_endpoint'],
                 '--catalog-table',resolved[0]['source']+'='+resolved[0]['catalog_table'],
                 '--external-iceberg',resolved[1]['source'],'--extensions',str(args.extensions.resolve())]
        run('fixed-old-heads','SELECT 4::INTEGER stock,8::DECIMAL(38,0) total,1::BIGINT n',options)
        print('PASS real PG Join projection/group/global, filters, self Join, NULL/empty, Hash/Broadcast and direct SQL',root)
    finally:
        for worker in workers:worker.stop()
        if fixture:fixture.close()


if __name__=='__main__':main()
