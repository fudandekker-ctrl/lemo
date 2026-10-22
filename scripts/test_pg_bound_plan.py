#!/usr/bin/env python3
"""Real pinned PG -> public contract -> two process Workers -> DuckDB bag oracle."""
import argparse
import importlib.util
import json
from pathlib import Path
import subprocess
import sys
import tempfile
import time
import pyarrow as pa
from pyiceberg.catalog.sql import SqlCatalog
from pyiceberg.schema import Schema
from pyiceberg.types import NestedField, IntegerType, LongType, StringType, BooleanType, DateType
import duckdb

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT/'tools/pg_frontend'))
sys.path.insert(0, str(ROOT/'scripts'))
spec = importlib.util.spec_from_file_location('bound_compiler', ROOT/'tools/pg_frontend/compile.py')
compiler = importlib.util.module_from_spec(spec)
spec.loader.exec_module(compiler)
from test_worker_resources import Worker, rpc, quote


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('executable', type=Path)
    parser.add_argument('deps', type=Path)
    parser.add_argument('extensions', type=Path)
    args = parser.parse_args()
    root = Path(tempfile.mkdtemp(prefix='pg-bound-', dir=ROOT/'runs'))
    db = duckdb.connect()
    inputs = [root/'a.parquet', root/'b.parquet']
    db.execute("CREATE TABLE orders(id INTEGER,amount BIGINT,label VARCHAR,active BOOLEAN,day DATE)")
    db.execute("INSERT INTO orders VALUES (5,100,'skip',true,'2026-01-01'),(11,20,'a',true,'2026-01-02'),"
               "(12,NULL,NULL,false,NULL),(11,20,'duplicate',true,NULL),(15,30,'b',NULL,'2026-01-03'),"
               "(3,NULL,'null',false,NULL),(16,-5,'c',true,NULL),(NULL,90,'null-id',true,NULL)")
    for i, path in enumerate(inputs):
        db.execute("COPY (SELECT * FROM orders WHERE rowid%2="+str(i)+") TO "+compiler.literal(str(path))+" (FORMAT PARQUET)")
    cases = [
        ('sum_filter', 'SELECT SUM(amount) AS total FROM p01.catalog_orders WHERE id > 10'),
        ('integer_sum', 'SELECT SUM(id) AS total FROM p01.catalog_orders'),
        ('scan', 'SELECT id,amount,label,active,day FROM p01.catalog_orders'),
        ('project_filter', 'SELECT id FROM p01.catalog_orders WHERE amount > 10 AND active IS NOT NULL'),
        ('empty', 'SELECT SUM(amount) AS total FROM p01.catalog_orders WHERE id < 0'),
        ('null', 'SELECT SUM(amount) AS total FROM p01.catalog_orders WHERE id=3'),
        ('nullable_id', 'SELECT amount FROM p01.catalog_orders WHERE id IS NULL'),
        ('date_filter', "SELECT id,day FROM p01.catalog_orders WHERE day >= DATE '2026-01-02' AND active IS NOT NULL"),
    ]
    workers = []
    passed = []
    catalog_process = None
    catalog_log = None
    try:
        for i in range(2):
            worker = Worker(args.executable.resolve(), root/('worker-'+str(i)), '512000000', '4')
            workers.append(worker)
            worker.ready()
        with compiler.Planner(args.deps, root/'planner') as planner:
            for name, sql in cases:
                pg_plan, wire = planner.export(sql, 'orders')
                plan_path = root/(name+'.bound')
                plan_path.write_text(wire)
                (root/(name+'.pg.json')).write_text(json.dumps(pg_plan, indent=2)+'\n')
                job = root/('query-'+name)
                command = [str(args.executable.resolve()), 'sql', str(job), '--bound-plan', str(plan_path), '--partitions', '4']
                for path in inputs:
                    command += ['--table', 'orders='+str(path)]
                for worker in workers:
                    command += ['--worker', worker.endpoint]
                with (root/(name+'.log')).open('w') as log:
                    subprocess.run(command, stdout=log, stderr=subprocess.STDOUT, check=True, timeout=30)
                expected = sql.replace('p01.catalog_orders', 'orders')
                actual = "SELECT * FROM read_parquet('"+str(job/'result.parquet').replace("'", "''")+"')"
                differences = db.execute('SELECT COUNT(*) FROM (('+expected+' EXCEPT ALL '+actual+') UNION ALL ('+actual+' EXCEPT ALL '+expected+'))').fetchone()[0]
                assert differences == 0, name
                if name in ('sum_filter', 'integer_sum', 'empty', 'null'):
                    assert db.execute('DESCRIBE '+actual).fetchone()[1] == 'DECIMAL(38,0)', name
                    assert db.execute('SELECT COUNT(*) FROM ('+actual+')').fetchone()[0] == 1, name
                passed.append(name)
            # The PG adapter's fixed five-field mapping is backed by real Iceberg
            # data here. Catalog head advances after compilation; revision 1 must win.
            fixture = SqlCatalog('bound', uri='sqlite:///'+str(root/'iceberg.sqlite'), warehouse=(root/'warehouse').as_uri())
            fixture.create_namespace('test')
            types = [IntegerType(), LongType(), StringType(), BooleanType(), DateType()]
            names = ['id','amount','label','active','day']
            schema = Schema(*[NestedField(i+1,name,typ,required=False) for i,(name,typ) in enumerate(zip(names,types))])
            table = fixture.create_table('test.orders', schema=schema, properties={'format-version':'2'})
            table.append(db.execute('SELECT * FROM orders').fetch_arrow_table())
            snapshot = {'table_id': str(table.metadata.table_uuid), 'catalog_revision': 1,
                        'metadata_uri': table.metadata_location, 'snapshot_id': table.current_snapshot().snapshot_id}
            service = root/'catalog'
            catalog_log = (root/'catalog.log').open('w')
            catalog_process = subprocess.Popen([str(args.executable.resolve()), 'catalog-serve', '127.0.0.1:0', str(root/'catalog.sqlite'), str(service)],
                                               stdout=catalog_log, stderr=catalog_log)
            deadline = time.monotonic()+10
            while not (service/'endpoint').exists():
                if catalog_process.poll() is not None or time.monotonic()>deadline:
                    raise RuntimeError('private Catalog startup failed')
                time.sleep(.01)
            endpoint = (service/'endpoint').read_text().split()[0]
            catalog_schema = '5\n'+''.join(str(i+1)+' '+quote(name)+' '+str(kind)+' 0 0 1\n'
                                           for i,(name,kind) in enumerate(zip(names,[5,0,3,2,4])))
            def commit(request, revision, uri):
                payload = 'CSPARK_CATALOG 1 commit\n'+quote(request)+' '+quote(snapshot['table_id'])+' "orders" '+str(revision)+' '+quote(uri)+'\n'+catalog_schema
                assert rpc(endpoint,6,payload).startswith('CSPARK_CATALOG 1 ok')
            commit('initial',0,snapshot['metadata_uri'])
            pg_plan, wire = planner.export(cases[0][1], 'orders', snapshot)
            (root/'catalog-snapshot.json').write_text(json.dumps(snapshot,indent=2)+'\n')
            table.overwrite(pa.Table.from_pylist([{'id':99,'amount':999,'label':'new','active':True,'day':None}],
                                                schema=pa.schema([pa.field('id',pa.int32()),pa.field('amount',pa.int64()),
                                                                  pa.field('label',pa.string()),pa.field('active',pa.bool_()),pa.field('day',pa.date32())])))
            commit('advance',1,table.metadata_location)
            path = root/'catalog-pinned.bound'
            path.write_text(wire)
            job = root/'catalog-pinned-query'
            command = [str(args.executable.resolve()),'sql',str(job),'--bound-plan',str(path),'--catalog',endpoint,
                       '--catalog-table','orders','--extensions',str(args.extensions.resolve()),'--partitions','4']
            for worker in workers:
                command += ['--worker',worker.endpoint]
            with (root/'catalog-pinned.log').open('w') as log:
                subprocess.run(command,stdout=log,stderr=subprocess.STDOUT,check=True,timeout=30)
            assert db.execute('SELECT total FROM read_parquet(?)',[str(job/'result.parquet')]).fetchone()[0] == 65
            passed.append('pg_real_catalog_historical_snapshot_after_head_advance')
            for sql in ("SELECT lower('ABC') FROM p01.catalog_orders", 'SELECT count(*) FROM p01.catalog_orders'):
                try:
                    planner.export(sql, 'orders')
                except subprocess.CalledProcessError:
                    pass
                else:
                    raise AssertionError('unsupported query compiled')
            try:
                planner.export('SELECT sum(amount),sum(id) FROM p01.catalog_orders', 'orders')
            except ValueError:
                pass
            else:
                raise AssertionError('unsupported multi-SUM accepted')
        original = (root/'sum_filter.bound').read_text()
        for name, bad in [('version', original.replace('CSPARK_BOUND_PLAN 1','CSPARK_BOUND_PLAN 2',1)),
                          ('semantics', original.replace('semantics 1','semantics 99',1)),
                          ('unknown_field', original.replace('expr column 0 0 0 2','expr column 0 0 0 999',1))]:
            path = root/(name+'-invalid.bound')
            path.write_text(bad)
            job = root/(name+'-invalid-query')
            command = [str(args.executable.resolve()),'sql',str(job),'--bound-plan',str(path),
                       '--table','orders='+str(inputs[0]),'--worker',workers[0].endpoint]
            rejected = subprocess.run(command, text=True, capture_output=True, timeout=10)
            assert rejected.returncode != 0 and not job.exists(), name
        assert not (root/'planner/data/postmaster.pid').exists()
        report = {'status': 'passed', 'actual_pg': '17.4', 'cases': passed, 'workers': 2,
                  'partitions': 4, 'pg_stopped': True, 'oracle': 'DuckDB EXCEPT ALL in both directions', 'artifacts': str(root)}
        (root/'result.json').write_text(json.dumps(report, indent=2)+'\n')
        print(json.dumps(report))
    finally:
        if catalog_process is not None and catalog_process.poll() is None:
            catalog_process.terminate()
            try:
                catalog_process.wait(timeout=5)
            except subprocess.TimeoutExpired:
                catalog_process.kill()
                catalog_process.wait(timeout=5)
        if catalog_log is not None:
            catalog_log.close()
        for worker in workers:
            worker.stop()
        db.close()


if __name__ == '__main__':
    main()
