#!/usr/bin/env python3
"""Owned aggregate plans, bag oracles, internal/external pinned reads."""
import argparse
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile

import duckdb
ROOT=Path(__file__).resolve().parents[1]
sys.path.insert(0,str(ROOT/'tools'))
sys.path.insert(0,str(ROOT/'scripts'))
from catalog import resolve
from console_catalog_demo import Fixture
from test_worker_resources import Worker
from plan_contracts import source_plan, make_plan


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('binary',type=Path);parser.add_argument('extensions',type=Path);parser.add_argument('--plan-fixture',type=Path,required=True)
    args=parser.parse_args();binary=args.binary.resolve();extensions=args.extensions.resolve()
    root=Path(tempfile.mkdtemp(prefix='aggregation-contracts-',dir=ROOT/'runs'))
    env={k:v for k,v in os.environ.items() if k not in ('CSPARK_PRIVATE_PG_DEBUG','CSPARK_FRONTEND_DSN')}
    db=duckdb.connect();workers=[];fixture=None;passed=[]
    db.execute('CREATE TABLE orders(id INTEGER,amount BIGINT,label VARCHAR,active BOOLEAN,day DATE)')
    db.execute("INSERT INTO orders VALUES (1,10,'A',true,'2026-01-01'),(1,20,'a',false,'2026-01-01'),"
               "(2,NULL,'汉字',NULL,NULL),(2,NULL,'汉字',NULL,NULL),(NULL,50,'é',true,'2026-01-02'),"
               "(NULL,-5,'é',false,NULL),(3,-9,NULL,NULL,'2026-01-02'),(3,4,'A',true,NULL),(7,NULL,NULL,false,NULL)")
    paths=[]
    for i in range(2):
        path=root/(str(i)+'.parquet');paths.append(path)
        db.execute('COPY (SELECT * FROM orders WHERE rowid%2='+str(i)+") TO '"+str(path)+"' (FORMAT PARQUET)")
    empty=root/'empty.parquet';db.execute("COPY (SELECT * FROM orders WHERE false) TO '"+str(empty)+"' (FORMAT PARQUET)");paths.append(empty)
    cases=[
        ('global','SELECT COUNT(*) AS n,COUNT(amount) AS nn,COUNT(active) AS nb,COUNT(day) AS nd,SUM(amount) AS total,SUM(id) AS ids,MIN(amount) AS lo,MAX(amount) AS hi,MIN(label) AS first,MAX(label) AS last,MIN(day) AS first_day,MAX(day) AS last_day FROM p01.catalog_orders'),
        ('grouped','SELECT id,COUNT(*) AS n,COUNT(amount) AS nn,SUM(amount) AS total,MIN(amount) AS lo,MAX(amount) AS hi FROM p01.catalog_orders GROUP BY id'),
        ('text_group','SELECT label,COUNT(*) AS n,SUM(amount) AS total FROM p01.catalog_orders GROUP BY label'),
        ('bool_group','SELECT active,COUNT(*) AS n,MIN(id) AS lo,MAX(id) AS hi FROM p01.catalog_orders GROUP BY active'),
        ('date_group','SELECT day,COUNT(*) AS n,SUM(id) AS total FROM p01.catalog_orders GROUP BY day'),
        ('having','SELECT id,SUM(amount) AS total,COUNT(*) AS n FROM p01.catalog_orders GROUP BY id HAVING SUM(amount)>10 AND COUNT(*)>0'),
        ('hidden','SELECT id FROM p01.catalog_orders GROUP BY id HAVING COUNT(*)>1 AND SUM(amount)>0'),
        ('widen','SELECT id,SUM(amount) AS total,COUNT(*) AS n FROM p01.catalog_orders GROUP BY id HAVING COUNT(*)<SUM(amount)'),
        ('null_having','SELECT id,MIN(label) AS first,COUNT(amount) AS nn FROM p01.catalog_orders GROUP BY id HAVING SUM(amount) IS NULL OR COUNT(amount)>0'),
        ('where','SELECT active,SUM(amount) AS total,COUNT(*) AS n FROM p01.catalog_orders WHERE day>=DATE \'2026-01-01\' GROUP BY active'),
        ('all_null','SELECT SUM(amount) AS total,COUNT(amount) AS nn,COUNT(*) AS n,MIN(amount) AS lo FROM p01.catalog_orders WHERE id=7'),
        ('empty_global','SELECT COUNT(*) AS n,SUM(amount) AS total,MAX(day) AS last_day FROM p01.catalog_orders WHERE id<0'),
        ('empty_group','SELECT id,COUNT(*) AS n,SUM(amount) AS total FROM p01.catalog_orders WHERE id<0 GROUP BY id'),
        ('empty_having','SELECT COUNT(*) AS n,SUM(amount) AS total FROM p01.catalog_orders WHERE id<0 HAVING COUNT(*)>0'),
    ]
    def execute(wire,name,expected,extra,partitions=4):
        plan=root/(name+'.bound');plan.write_text(wire)
        job=root/('query-'+name)
        command=[str(binary),'sql',str(job),'--historical-bound-plan',str(plan),'--partitions',str(partitions),*extra]
        for w in workers:command+=['--worker',w.endpoint]
        with (root/(name+'.log')).open('w') as log:subprocess.run(command,stdout=log,stderr=log,check=True,timeout=30,env=env)
        actual="SELECT * FROM read_parquet('"+str(job/'result.parquet')+"')"
        diff=db.execute('SELECT COUNT(*) FROM (('+actual+' EXCEPT ALL '+expected+') UNION ALL ('+expected+' EXCEPT ALL '+actual+'))').fetchone()[0]
        assert diff==0,name
        types=db.execute('DESCRIBE '+actual).fetchall()
        for field in types:
            if field[0] in ('total','ids'): assert field[1]=='DECIMAL(38,0)',(name,field)
            if field[0] in ('n','nn','nb','nd'): assert field[1]=='BIGINT',(name,field)
        assert (job/'execution.plan').read_text().startswith('CSPARK_EXECUTION_PLAN 3\n')
        assert ' local_plan' in (job/'plan.txt').read_text()
        assert ' scan_project' not in (job/'plan.txt').read_text()
        return job
    try:
        for i in range(2): workers.append(Worker(binary,root/('worker-'+str(i)),'512000000','4').ready())
        registrations=[item for path in paths for item in ('--table','orders='+str(path))]
        source=root/'source.bound';make_plan(args.plan_fixture,'source',paths[0],source)
        for name,sql in cases:
            path=make_plan(args.plan_fixture,name,source,root/(name+'.bound'));wire=path.read_text()
            for partitions in ([1,4] if name=='grouped' else [4]):
                execute(wire,name+'-'+str(partitions),sql.replace('p01.catalog_orders','orders'),registrations,partitions)
            passed.append(name)
        for case in ('bad-version','bad-group','bad-count','bad-having'):
            path=root/(case+'.bound');bad=subprocess.run([str(args.plan_fixture),case,str(source),str(path)],capture_output=True,text=True,timeout=30)
            assert bad.returncode and not path.exists(),case
            (root/(case+'.log')).write_text(bad.stdout+bad.stderr)
        fixture=Fixture(root/'catalog-fixture',binary)
        config=json.loads(fixture.config.read_text())
        bindings=[resolve(config,t,binary,extensions) for t in fixture.tables]
        compiled=[]
        for i,binding in enumerate(bindings):
            sql=('SELECT stock,COUNT(*) AS n,SUM(stock) AS total FROM "internal.sales".inventory GROUP BY stock HAVING COUNT(*)>0' if i==0 else
                 'SELECT key,COUNT(*) AS n,COUNT(value) AS nn,SUM(value) AS total,MIN(value) AS lo,MAX(value) AS hi FROM "lake.sales".payments GROUP BY key HAVING COUNT(*)>0')
            source=source_plan(binding,args.plan_fixture,root,'catalog-source-'+str(i))
            path=make_plan(args.plan_fixture,'stock-group' if i==0 else 'value-group',source,root/('catalog-plan-'+str(i)+'.bound'))
            compiled.append((binding,path.read_text(),sql))
        fixture.advance()
        for i,(binding,wire,sql) in enumerate(compiled):
            # Local oracle describes the original data; both heads already moved.
            expected=('SELECT stock,COUNT(*) AS n,CAST(SUM(stock) AS DECIMAL(38,0)) AS total FROM (VALUES (4::INTEGER),(7),(NULL)) t(stock) GROUP BY stock HAVING COUNT(*)>0' if i==0 else
                      'SELECT key,COUNT(*) AS n,COUNT(value) AS nn,CAST(SUM(value) AS DECIMAL(38,0)) AS total,MIN(value) AS lo,MAX(value) AS hi FROM (VALUES (10::BIGINT,1::INTEGER),(20,2),(20,2),(NULL,NULL)) t(value,key) GROUP BY key HAVING COUNT(*)>0')
            # Use the same canonical source registration as the user CLI.
            extra=['--extensions',str(extensions),'--storage','local']+(['--catalog',binding['catalog_endpoint'],'--catalog-table',binding['source']+'='+binding['catalog_table']] if i==0 else ['--external-iceberg',binding['source']])
            execute(wire,'catalog-old-'+str(i),expected,extra)
            new=resolve(config,fixture.tables[i],binary,extensions)
            assert new['snapshot']['snapshot_id']!=binding['snapshot']['snapshot_id']
            source=source_plan(new,args.plan_fixture,root,'new-source-'+str(i))
            newwire=make_plan(args.plan_fixture,'stock-group' if i==0 else 'value-group',source,root/('new-plan-'+str(i)+'.bound')).read_text()
            newexpected=('SELECT 999::INTEGER AS stock,1::BIGINT AS n,999::DECIMAL(38,0) AS total' if i==0 else
                         'SELECT 99::INTEGER AS key,1::BIGINT AS n,1::BIGINT AS nn,777::DECIMAL(38,0) AS total,777::BIGINT AS lo,777::BIGINT AS hi')
            execute(newwire,'catalog-new-'+str(i),newexpected,extra)
        passed.append('internal_external_fixed_old_and_new_heads_noncontiguous_ids')
    finally:
        for w in workers:w.stop()
        if fixture:fixture.close()
        db.close()
    print(json.dumps({'status':'passed','cases':passed,'artifacts':str(root),'workers':2,'input':'owned plans; no PG','oracle':'DuckDB EXCEPT ALL both directions; adopted SUM type checked'}))


if __name__=='__main__': main()
