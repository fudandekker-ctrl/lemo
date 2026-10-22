#!/usr/bin/env python3
"""Real HTTP Catalog selection, exact snapshot history and two-Worker execution."""
import argparse
import json
from pathlib import Path
import subprocess
import sys
import tempfile
import time
from urllib.error import HTTPError
from urllib.request import Request, urlopen
from console_catalog_demo import Fixture
from test_worker_resources import rpc

ROOT=Path(__file__).resolve().parents[1]


def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('--binary',required=True,type=Path)
    p.add_argument('--pg-deps',required=True,type=Path)
    args=p.parse_args()
    root=Path(tempfile.mkdtemp(prefix='console-catalog-test-',dir=ROOT/'runs'))
    fixture=Fixture(root/'fixture',args.binary)
    ready=root/'ready.json'
    with (root/'server.log').open('w') as log:
        command=[sys.executable,str(ROOT/'tools/console/server.py'),'--binary',str(args.binary.resolve()),
                 '--pg-deps',str(args.pg_deps.resolve()),'--catalog-config',str(fixture.config),'--port','0','--ready-file',str(ready)]
        for table in fixture.tables: command+=['--catalog-table',table]
        process=subprocess.Popen(command,stdout=log,stderr=log)
    passed=[]
    try:
        deadline=time.monotonic()+20
        while not ready.exists():
            if process.poll() is not None or time.monotonic()>deadline:
                raise RuntimeError((root/'server.log').read_text())
            time.sleep(.03)
        address=json.loads(ready.read_text())['url']
        def api(path,body=None):
            data=json.dumps(body).encode() if body is not None else None
            with urlopen(Request(address+path,data=data,headers={'Content-Type':'application/json'}),timeout=30) as response:
                return json.load(response)
        def reject(path,body):
            try: api(path,body)
            except HTTPError as error: assert error.code==400
            else: raise AssertionError('bad Catalog request accepted')
        def resolve(table): return api('/api/catalog/resolve',{'table':table})
        def query(binding,mode='execute'):
            table=binding['source']
            sql='SELECT SUM(stock) AS total FROM "internal.sales".inventory' if table.startswith('internal.') else 'SELECT SUM(value) AS total FROM "lake.sales".payments'
            return api('/api/queries',{'sql':sql,'frontend':'pg','source':table,'binding_id':binding['id'],
                                        'mode':mode,'partitions':4,'strategy':'shuffle'})
        def wait(job):
            deadline=time.monotonic()+40
            while time.monotonic()<deadline:
                q=api('/api/queries/'+job['id'])
                if q['status'] not in ('queued','planning','running'):
                    assert q['status']=='succeeded',q['error']
                    return q
                time.sleep(.05)
            raise AssertionError('Catalog query timed out')
        state=api('/api/state')
        assert not state['tables'] and len(state['catalogs'])==2 and state['catalog_pg_available']
        assert all('endpoint' not in t and 'properties' not in t for t in state['catalogs'])
        a,b=map(resolve,fixture.tables)
        assert a['kind']=='internal' and b['kind']=='iceberg'
        assert [f['field_id'] for f in b['mapping']['fields']]==[2,3]
        assert isinstance(a['snapshot']['snapshot_id'],str) and a['snapshot']['snapshot_id']==str(fixture.internal.current_snapshot().snapshot_id)
        assert a['snapshot']['catalog_revision']=='1' and b['snapshot']['catalog_revision']=='1'
        assert all('properties' not in json.dumps(x) and 'catalog_endpoint' not in x for x in (a,b))
        passed.append('Catalog-only startup, real schemas, exact IDs and no connection properties exposed')
        explain=wait(query(a,'explain'))
        assert explain['binding']['snapshot']==a['snapshot'] and explain['stages'] and not explain['attempts'] and not explain['result']
        for binding in (a,b):
            internal=binding['kind']=='internal'
            sql=('SELECT stock,COUNT(*) AS n,SUM(stock) AS total FROM "internal.sales".inventory GROUP BY stock HAVING COUNT(*)>0' if internal else
                 'SELECT key,COUNT(*) AS n,COUNT(value) AS nn,SUM(value) AS total FROM "lake.sales".payments GROUP BY key HAVING COUNT(*)>0')
            grouped=wait(api('/api/queries',{'sql':sql,'frontend':'pg','source':binding['source'],'binding_id':binding['id'],
                                           'mode':'execute','partitions':4,'strategy':'shuffle'}))
            assert len(grouped['stages'])==3 and grouped['binding']['snapshot']==binding['snapshot']
            rows=grouped['result']['rows']
            if internal: assert sorted(rows,key=str)==sorted([['4','1','4'],['7','1','7'],[None,'1',None]],key=str)
            else: assert sorted(rows,key=str)==sorted([['1','1','1','10'],['2','2','2','40'],[None,'1','0',None]],key=str)
        passed.append('PG grouped multi-aggregate and HAVING through real HTTP with actual three-stage plans')
        # A binding is pinned before head advances, even if the query starts later.
        fixture.advance()
        old_a=wait(query(a));old_b=wait(query(b))
        assert old_a['result']['rows']==[['11']] and old_b['result']['rows']==[['50']]
        assert all(q['timings'] and q['attempts'] and q['plan_origin']=='execution' for q in (old_a,old_b))
        passed.append('real EXPLAIN without tasks and pinned pre-advance internal/external execution')
        new_a,new_b=map(resolve,fixture.tables)
        assert new_a['snapshot']['catalog_revision']=='2'
        assert a['snapshot']['snapshot_id']!=new_a['snapshot']['snapshot_id']
        assert b['snapshot']['snapshot_id']!=new_b['snapshot']['snapshot_id']
        assert wait(query(new_a))['result']['rows']==[['999']]
        latest=wait(query(new_b));assert latest['result']['rows']==[['777']]
        for old in (old_a,old_b):
            history=api('/api/queries/'+old['id'])
            assert history['binding']==old['binding'] and history['result']==old['result']
            saved=json.loads((Path(history['workspace'])/'query.json').read_text())
            assert saved['binding']==old['binding']
        with urlopen(address+'/api/queries/'+latest['id']+'/result') as response:
            assert response.read(4)==b'PAR1'
        passed.append('refresh sees new heads, history preserves old snapshots/results, real download')
        reject('/api/catalog/resolve',{'table':'lake.sales.not-configured'})
        reject('/api/queries',{'sql':'SELECT 1','frontend':'pg','source':fixture.tables[0],'binding_id':b['id']})
        reject('/api/queries',{'sql':'SELECT 1','frontend':'native','source':fixture.tables[0],'binding_id':a['id']})
        reject('/api/queries',{'sql':'SELECT 1','frontend':'pg','source':fixture.tables[0],'binding_id':'f'*32})
        reject('/api/queries',{'sql':'SELECT 1','frontend':'pg','source':fixture.tables[0],'binding_id':[]})
        # Losing a real authority must show an error and leave history intact.
        fixture.process.terminate();fixture.process.wait(timeout=5)
        reject('/api/catalog/resolve',{'table':fixture.tables[0]})
        assert api('/api/queries/'+old_a['id'])['binding']==old_a['binding']
        passed.append('unconfigured/mismatched/expired bindings and unavailable authority reject without fallback')
        assert len(api('/api/state')['queries'])==7
    finally:
        process.terminate()
        try: process.wait(timeout=15)
        except subprocess.TimeoutExpired: process.kill();process.wait()
        fixture.close()
    assert not list(Path(json.loads(ready.read_text())['workspace']).glob('*/pg-planner/data/postmaster.pid'))
    print(json.dumps({'status':'passed','cases':passed,'artifacts':str(root),'pg_stopped':True}))


if __name__=='__main__': main()
