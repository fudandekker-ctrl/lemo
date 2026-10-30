#!/usr/bin/env python3
"""Owned Join plans -> typed ports -> real Workers and fixed Catalog snapshots."""
import argparse
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import duckdb
import pyarrow as pa
ROOT=Path(__file__).resolve().parents[1]
from test_worker_resources import Worker
from console_catalog_demo import Fixture


def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('binary',type=Path);p.add_argument('extensions',type=Path)
    p.add_argument('--plan-fixture',type=Path,required=True)
    args=p.parse_args();binary=args.binary.resolve()
    root=Path(tempfile.mkdtemp(prefix='relational-contracts-',dir=ROOT/'runs'))
    env={k:v for k,v in os.environ.items() if k not in ('CSPARK_PRIVATE_PG_DEBUG','CSPARK_PRIVATE_PG_TEST_SOCKET','CSPARK_FRONTEND_DSN')}
    db=duckdb.connect()
    db.execute('CREATE TABLE lefts(k BIGINT,v BIGINT); INSERT INTO lefts VALUES (1,10),(1,NULL),(2,-3),(NULL,8),(3,7)')
    db.execute('CREATE TABLE rights(k BIGINT,v BIGINT); INSERT INTO rights VALUES (1,2),(1,4),(2,9),(NULL,5)')
    paths={}
    for name in ('lefts','rights'):
        path=root/(name+'.parquet');paths[name]=path
        db.execute("COPY "+name+" TO '"+str(path)+"' (FORMAT PARQUET)")
    def make_plan(shape,left,right,output):
        subprocess.run([str(args.plan_fixture.resolve()),shape,str(left),str(right),str(output)],env=env,check=True,timeout=30)
    sources={}
    for name,path in paths.items():
        source=root/(name+'-source.bound');make_plan('source',name,path,source);sources[name]=source
    cases=[
        'SELECT l.k,l.v,r.v AS other FROM lefts l JOIN rights r ON l.k=r.k',
        'SELECT l.k,SUM(l.v) total,COUNT(*) n,MIN(r.v) lo,MAX(r.v) hi FROM lefts l JOIN rights r ON l.k=r.k GROUP BY l.k',
        'SELECT r.v,SUM(l.v) total,COUNT(l.v) n FROM lefts l JOIN rights r ON l.k=r.k GROUP BY r.v',
        'SELECT SUM(l.v) total,COUNT(*) n FROM lefts l JOIN rights r ON l.k=r.k',
        'SELECT SUM(l.v) total,COUNT(*) n FROM lefts l JOIN rights r ON l.k=r.k WHERE l.k<0',
        'SELECT l.k,r.v AS other FROM lefts l JOIN rights r ON l.k=r.k WHERE l.v>0 AND r.v>=4',
        'SELECT l.k,COUNT(*) n FROM lefts l JOIN lefts r ON l.k=r.k GROUP BY l.k',
    ]
    shapes=['rows','group','right-group','global','empty','filter','self']
    workers=[];fixture=None
    try:
        for i in range(2): workers.append(Worker(binary,root/('worker'+str(i)),'512000000','2').ready())
        def run(name,query,extra):
            job=root/name
            command=[str(binary),'sql',str(job),*extra,'--partitions','3']
            for worker in workers:command+=['--worker',worker.endpoint]
            done=subprocess.run(command,text=True,capture_output=True,env=env)
            (root/(name+'.log')).write_text(done.stdout+done.stderr)
            if done.returncode: raise RuntimeError(name+': '+done.stderr)
            actual="SELECT * FROM read_parquet('"+str(job/'result.parquet')+"')"
            if db.execute('('+actual+' EXCEPT ALL '+query+') UNION ALL ('+query+' EXCEPT ALL '+actual+')').fetchall():
                raise AssertionError('bag mismatch '+name)
            return done.stdout
        for i,(shape,query) in enumerate(zip(shapes,cases)):
            path=root/(str(i)+'.bound')
            make_plan(shape,sources['lefts'],sources['rights'],path)
            if shape=='group':
                for invalid in ('bad-sum-type','bad-count-nullability'):
                    bad=root/(invalid+'.bound')
                    rejected=subprocess.run([str(args.plan_fixture.resolve()),invalid,str(sources['lefts']),str(sources['rights']),str(bad)],
                                            env=env,text=True,capture_output=True,timeout=10)
                    assert rejected.returncode and not bad.exists(),invalid
                    assert 'output binding mismatch' in rejected.stderr, rejected.stderr
            for strategy in ('shuffle','broadcast-right'):
                options=['--historical-bound-plan',str(path),'--join-strategy',strategy]
                for name,file in paths.items():options+=['--table',name+'='+str(file)]
                run(str(i)+'-'+strategy,query,options)
        fixture=Fixture(root/'catalog-fixture',binary)
        fixture.external.append(pa.Table.from_pylist([{'value':8,'key':4}],schema=fixture.external_arrow))
        left=root/'inventory-source.bound'
        exported=subprocess.run([str(binary),'catalog-export',fixture.endpoint,'sales.inventory','local',str(args.extensions.resolve()),'inventory'],
                                env=env,check=True,text=True,capture_output=True,timeout=30)
        left.write_text(exported.stdout)
        right=root/'payments-source.bound'
        subprocess.run([str(args.plan_fixture.resolve()),'external',str(fixture.external.metadata.table_uuid),fixture.external.metadata_location,
                        str(args.extensions.resolve()),str(right)],env=env,check=True,timeout=30)
        fixed=root/'fixed.bound';make_plan('fixed',left,right,fixed)
        fixture.advance()
        options=['--historical-bound-plan',str(fixed),'--catalog',fixture.endpoint,
                 '--catalog-table','inventory=sales.inventory','--external-iceberg','payments','--extensions',str(args.extensions.resolve())]
        run('fixed-old-heads','SELECT 4::INTEGER stock,8::DECIMAL(38,0) total,1::BIGINT n',options)
        print('PASS owned Join projection/group/global, filters, self Join, NULL/empty, Hash/Broadcast and fixed snapshots',root)
    finally:
        for worker in workers:worker.stop()
        if fixture:fixture.close()


if __name__=='__main__':main()
