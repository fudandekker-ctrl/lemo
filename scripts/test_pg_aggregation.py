#!/usr/bin/env python3
"""Real PG aggregate plans, bag oracles, internal/external pinned reads."""
import argparse
import copy
import json
from pathlib import Path
import subprocess
import sys
import tempfile

import duckdb
ROOT=Path(__file__).resolve().parents[1]
sys.path.insert(0,str(ROOT/'tools/pg_frontend'))
sys.path.insert(0,str(ROOT/'scripts'))
from compile import Planner
from aggregate import validate_pg_aggregation
from catalog import resolve
from console_catalog_demo import Fixture
from test_worker_resources import Worker


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('binary',type=Path);parser.add_argument('deps',type=Path);parser.add_argument('extensions',type=Path)
    args=parser.parse_args();binary=args.binary.resolve();extensions=args.extensions.resolve()
    root=Path(tempfile.mkdtemp(prefix='pg-aggregation-',dir=ROOT/'runs'))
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
        command=[str(binary),'sql',str(job),'--bound-plan',str(plan),'--partitions',str(partitions),*extra]
        for w in workers:command+=['--worker',w.endpoint]
        with (root/(name+'.log')).open('w') as log:subprocess.run(command,stdout=log,stderr=log,check=True,timeout=30)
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
        with Planner(args.deps,root/'planner') as planner:
            assert planner.sql("SELECT pg_typeof(SUM(i))::text,pg_typeof(SUM(b))::text FROM (VALUES (1::integer,1::bigint)) t(i,b)")=='bigint|numeric'
            for name,sql in cases:
                pg,wire=planner.export(sql,'orders')
                assert pg['version']==2 and wire.startswith('CSPARK_BOUND_PLAN 2\n'),name
                (root/(name+'.pg.json')).write_text(json.dumps(pg,indent=2)+'\n')
                for partitions in ([1,4] if name=='grouped' else [4]):
                    execute(wire,name+'-'+str(partitions),sql.replace('p01.catalog_orders','orders'),registrations,partitions)
                passed.append(name)
            for sql in [
                'SELECT AVG(amount) FROM p01.catalog_orders','SELECT SUM(DISTINCT amount) FROM p01.catalog_orders',
                'SELECT COUNT(*) FILTER (WHERE id>0) FROM p01.catalog_orders',
                'SELECT id,day,COUNT(*) FROM p01.catalog_orders GROUP BY id,day',
                'SELECT SUM(amount) OVER () FROM p01.catalog_orders',
                'SELECT SUM(amount+id) FROM p01.catalog_orders',
                'SELECT SUM(amount) AS total FROM p01.catalog_orders HAVING SUM(amount)>1.5',
                "SELECT MIN(label COLLATE \"C\") FROM p01.catalog_orders",
                "SELECT lower('ABC'),COUNT(*) FROM p01.catalog_orders"]:
                try:planner.export(sql,'orders')
                except (ValueError,subprocess.CalledProcessError):pass
                else:raise AssertionError('unsupported aggregate compiled: '+sql)
            pg,_=planner.export(cases[1][1],'orders')
            for mutate in [lambda p:p.update(version=99),lambda p:p['relation']['group'].update(field_id=999),
                           lambda p:p['relation']['outputs'][1]['expression'].update(empty_result=None),
                           lambda p:p['relation'].update(having=[{'kind':'column','type':{'name':'int32'},'field_id':1}])]:
                bad=copy.deepcopy(pg);mutate(bad)
                try:validate_pg_aggregation(bad,planner.mapping)
                except ValueError:pass
                else:raise AssertionError('invalid aggregate export accepted')
        assert not (root/'planner/data/postmaster.pid').exists()
        fixture=Fixture(root/'catalog-fixture',binary)
        config=json.loads(fixture.config.read_text())
        bindings=[resolve(config,t,binary,extensions) for t in fixture.tables]
        compiled=[]
        for i,binding in enumerate(bindings):
            sql=('SELECT stock,COUNT(*) AS n,SUM(stock) AS total FROM "internal.sales".inventory GROUP BY stock HAVING COUNT(*)>0' if i==0 else
                 'SELECT key,COUNT(*) AS n,COUNT(value) AS nn,SUM(value) AS total,MIN(value) AS lo,MAX(value) AS hi FROM "lake.sales".payments GROUP BY key HAVING COUNT(*)>0')
            with Planner(args.deps,root/('catalog-planner-'+str(i)),binding['mapping']) as planner:
                pg,wire=planner.export(sql,binding['source'],binding['snapshot']);compiled.append((binding,wire,sql))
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
            with Planner(args.deps,root/('new-planner-'+str(i)),new['mapping']) as planner:_,newwire=planner.export(sql,new['source'],new['snapshot'])
            newexpected=('SELECT 999::INTEGER AS stock,1::BIGINT AS n,999::DECIMAL(38,0) AS total' if i==0 else
                         'SELECT 99::INTEGER AS key,1::BIGINT AS n,1::BIGINT AS nn,777::DECIMAL(38,0) AS total,777::BIGINT AS lo,777::BIGINT AS hi')
            execute(newwire,'catalog-new-'+str(i),newexpected,extra)
        passed.append('internal_external_fixed_old_and_new_heads_noncontiguous_ids')
    finally:
        for w in workers:w.stop()
        if fixture:fixture.close()
        db.close()
    print(json.dumps({'status':'passed','cases':passed,'artifacts':str(root),'workers':2,'pg_stopped':True,'oracle':'DuckDB EXCEPT ALL both directions; adopted SUM type checked'}))


if __name__=='__main__': main()
