#!/usr/bin/env python3
"""Independent Catalog authorities -> owned plans -> pinned two-Worker queries."""
import argparse
import copy
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import time

import duckdb
import pyarrow as pa
from pyiceberg.catalog.sql import SqlCatalog
from pyiceberg.schema import Schema
from pyiceberg.types import NestedField, IntegerType, LongType, StringType

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0,str(ROOT/'tools'))
sys.path.insert(0,str(ROOT/'scripts'))
from catalog import resolve, execution_args
from catalog import validate_mapping
from plan_contracts import source_plan, make_plan
from test_worker_resources import Worker, rpc, quote


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument('binary',type=Path)
    p.add_argument('extensions',type=Path);p.add_argument('--plan-fixture',type=Path,required=True)
    args=p.parse_args()
    binary, extensions = args.binary.resolve(), args.extensions.resolve()
    env={k:v for k,v in os.environ.items() if k not in ('CSPARK_PRIVATE_PG_DEBUG','CSPARK_FRONTEND_DSN')}
    root=Path(tempfile.mkdtemp(prefix='catalog-contracts-',dir=ROOT/'runs'))
    db=duckdb.connect()
    upstream=SqlCatalog('third_party',uri='sqlite:///'+str(root/'third-party.sqlite'),warehouse=(root/'warehouse').as_uri())
    upstream.create_namespace('sales')
    schema=Schema(NestedField(1,'discard',IntegerType(),required=False),
                  NestedField(2,'value',LongType(),required=False),
                  NestedField(3,'key',IntegerType(),required=False),
                  NestedField(4,'note',StringType(),required=True))
    external=upstream.create_table('sales.payments',schema=schema,properties={'format-version':'2'})
    # An evolution while empty yields non-contiguous source IDs and reordered
    # physical positions without unsupported old-file schema evolution.
    with external.update_schema() as update:
        update.delete_column('discard')
    arrow=pa.schema([pa.field('value',pa.int64()),pa.field('key',pa.int32()),pa.field('note',pa.string(),nullable=False)])
    values=pa.Table.from_pylist([{'value':10,'key':1,'note':'first'}, {'value':20,'key':2,'note':'duplicate'},
                               {'value':20,'key':2,'note':'duplicate'}, {'value':None,'key':None,'note':'null'}],schema=arrow)
    external.append(values)
    assert [f.field_id for f in external.schema().fields]==[2,3,4]
    first=external.metadata_location
    internal=upstream.create_table('sales.inventory',schema=Schema(NestedField(1,'stock',IntegerType(),required=False)),
                                   properties={'format-version':'2'})
    internal.append(pa.Table.from_pylist([{'stock':4},{'stock':None},{'stock':7}],schema=pa.schema([pa.field('stock',pa.int32())])))
    empty=upstream.create_table('sales.empty',schema=Schema(NestedField(1,'stock',IntegerType(),required=False)),
                               properties={'format-version':'2'})
    service=root/'catalog'
    workers=[]; process=None
    passed=[]
    try:
        with (root/'catalog.log').open('w') as log:
            process=subprocess.Popen([str(binary),'catalog-serve','127.0.0.1:0',str(root/'internal.sqlite'),str(service)],stdout=log,stderr=log)
        deadline=time.monotonic()+10
        while not (service/'endpoint').exists():
            if process.poll() is not None or time.monotonic()>deadline:
                raise RuntimeError('Catalog startup failed')
            time.sleep(.01)
        endpoint=(service/'endpoint').read_text().split()[0]
        def commit(table,name,request,revision,metadata=None):
            kinds={'long':0,'int':5,'string':3}
            schema=str(len(table.schema().fields))+'\n'+''.join(
                f'{f.field_id} {quote(f.name)} {kinds[str(f.field_type)]} 0 0 {int(not f.required)}\n' for f in table.schema().fields)
            payload='CSPARK_CATALOG 1 commit\n'+quote(request)+' '+quote(str(table.metadata.table_uuid))+' '+quote(name)+' '+str(revision)+' '+quote(metadata or table.metadata_location)+'\n'+schema
            response=rpc(endpoint,6,payload)
            assert response.startswith('CSPARK_CATALOG 1 ok'),response
        commit(internal,'sales.inventory','create-inventory',0)
        commit(empty,'sales.empty','create-empty',0)
        # Separate ownership: internal head points to cspark metadata; external
        # is reached through its own independent PyIceberg SQL Catalog.
        config={'version':1,'mounts':{
            'internal':{'kind':'internal','endpoint':endpoint,'storage':'local'},
            'lake':{'kind':'iceberg','name':'third_party','revision':1,'storage':'local',
                    'properties':{'type':'sql','uri':'sqlite:///'+str(root/'third-party.sqlite')}}}}
        (root/'mounts.json').write_text(json.dumps(config,indent=2)+'\n')
        a=resolve(config,'internal.sales.inventory',binary,extensions)
        b=resolve(config,'lake.sales.payments',binary,extensions)
        e=resolve(config,'internal.sales.empty',binary,extensions)
        ee=resolve(config,'lake.sales.empty',binary,extensions)
        assert a['snapshot']['catalog_revision']==1 and a['kind']=='internal'
        assert b['snapshot']['metadata_uri']==first and [f['field_id'] for f in b['mapping']['fields']]==[2,3,4]
        assert e['snapshot']['snapshot_id']==ee['snapshot']['snapshot_id']==0
        assert not (root/'internal.sqlite').read_bytes()==(root/'third-party.sqlite').read_bytes()
        passed.append('independent internal/external authorities, two schemas, non-contiguous IDs, empty snapshot')
        for i in range(2):
            w=Worker(binary,root/('worker-'+str(i)),'512000000','4');workers.append(w);w.ready()
        endpoints=[w.endpoint for w in workers]
        def run(binding,shape,name,expected):
            source=source_plan(binding,args.plan_fixture,root,name)
            plan=make_plan(args.plan_fixture,shape,source,root/(name+'.bound'))
            job=root/('query-'+name)
            with (root/(name+'.log')).open('w') as log:
                subprocess.run(execution_args(binding,binary,extensions,plan,job,endpoints,4,historical=True),stdout=log,stderr=log,check=True,timeout=30,env=env)
            actual="SELECT * FROM read_parquet('"+str(job/'result.parquet').replace("'","''")+"')"
            assert db.execute('SELECT count(*) FROM (('+actual+' EXCEPT ALL '+expected+') UNION ALL ('+expected+' EXCEPT ALL '+actual+'))').fetchone()[0]==0,name
            return plan
        # Advance both heads after pinning; old immutable metadata still wins.
        external.overwrite(pa.Table.from_pylist([{'value':999,'key':99,'note':'new'}],schema=arrow))
        internal.overwrite(pa.Table.from_pylist([{'stock':999}],schema=pa.schema([pa.field('stock',pa.int32())])))
        commit(internal,'sales.inventory','advance-inventory',1)
        run(a,'stock-sum','internal-old','SELECT 11::DECIMAL(38,0) AS total')
        plan=run(b,'value-filter','external-old','SELECT 40::DECIMAL(38,0) AS total')
        run(b,'null-rows','external-null',"SELECT 'null'::VARCHAR AS note,NULL::INTEGER AS key")
        run(b,'value-rows','external-bag',"SELECT * FROM (VALUES (10::BIGINT,1::INTEGER,'first'::VARCHAR),(20,2,'duplicate'),(20,2,'duplicate'),(NULL,NULL,'null'))")
        passed.append('owned plan bag semantics, reordered IDs, NULL')
        anew=resolve(config,'internal.sales.inventory',binary,extensions)
        bnew=resolve(config,'lake.sales.payments',binary,extensions)
        assert anew['snapshot']['catalog_revision']==2 and bnew['snapshot']['metadata_uri']!=first
        run(anew,'stock-sum','internal-new','SELECT 999::DECIMAL(38,0) AS total')
        run(bnew,'value-sum','external-new','SELECT 999::DECIMAL(38,0) AS total')
        passed.append('both authorities advance; old compiled queries stay pinned and next resolution sees new heads')
        run(e,'stock-sum','empty-internal','SELECT NULL::DECIMAL(38,0) AS total')
        run(ee,'stock-sum','empty-external','SELECT NULL::DECIMAL(38,0) AS total')
        passed.append('empty internal/external snapshot produces one NULL SUM row')
        wire=plan.read_text()
        bad=root/'wrong-uuid.bound';bad.write_text(wire.replace(b['snapshot']['table_id'],'wrong-uuid'))
        rejected=subprocess.run(execution_args(b,binary,extensions,bad,root/'bad-query',endpoints,historical=True),text=True,capture_output=True)
        assert rejected.returncode and not (root/'bad-query/result.parquet').exists()
        assert 'UUID' in rejected.stderr
        bad=root/'wrong-snapshot.bound';bad.write_text(wire.replace(str(b['snapshot']['snapshot_id']),str(bnew['snapshot']['snapshot_id'])))
        rejected=subprocess.run(execution_args(b,binary,extensions,bad,root/'bad-snapshot-query',endpoints,historical=True),text=True,capture_output=True)
        assert rejected.returncode and 'stale source snapshot' in rejected.stderr
        for fields in ([{'field_id':2,'name':'x','type':'decimal','nullable':True}],
                       [{'field_id':2,'name':'x','type':'int64','nullable':True}]*2):
            badmap=copy.deepcopy(b['mapping']);badmap['fields']=fields
            try: validate_mapping(badmap)
            except ValueError: pass
            else: raise AssertionError('bad mapping accepted')
        for name in ['missing.sales.x','lake.sales.missing']:
            try: resolve(config,name,binary,extensions)
            except Exception: pass
            else: raise AssertionError('missing authority fell back')
        assert upstream.load_table('sales.payments').metadata_location==bnew['snapshot']['metadata_uri']
        assert rpc(endpoint,6,'CSPARK_CATALOG 1 load\n"sales.payments" 0\n').startswith('CSPARK_CATALOG 1 error')
        passed.append('UUID/snapshot mismatch rejects, invalid mapping rejects, no fallback or external import/write')
        # Exercise the user-facing CLI, including evidence preservation.
        cli_source=source_plan(bnew,args.plan_fixture,root,'cli-source')
        cli_plan=make_plan(args.plan_fixture,'value-project',cli_source,root/'cli-input.bound')
        with (root/'cli.log').open('w') as log:
            subprocess.run([sys.executable,str(ROOT/'tools/catalog.py'),'--config',str(root/'mounts.json'),
                            '--table','lake.sales.payments','--binary',str(binary),'--extensions',str(extensions),
                            '--output',str(root/'cli'),'--historical-bound-plan',str(cli_plan)],
                           stdout=log,stderr=log,check=True,timeout=30,env=env)
        assert (root/'cli/binding.json').exists() and (root/'cli/plan.bound').exists()
        passed.append('CLI resolve/owned-plan EXPLAIN and retained source evidence')
    finally:
        for worker in workers: worker.stop()
        if process is not None:
            process.terminate()
            try: process.wait(timeout=5)
            except subprocess.TimeoutExpired: process.kill();process.wait()
        db.close()
    print(json.dumps({'status':'passed','cases':passed,'artifacts':str(root),'workers':2,'external':'independent PyIceberg SQL Catalog','input':'owned plans; no PG'}))


if __name__=='__main__': main()
