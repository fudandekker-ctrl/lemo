#!/usr/bin/env python3
"""Scope regression: real HTTP console, real C++ CLI/Workers, SQL and PG bridge."""
import argparse
from concurrent.futures import ThreadPoolExecutor
import importlib.util
import json
from pathlib import Path
import subprocess
import sys
import tempfile
import time
from unittest.mock import patch
from urllib.error import HTTPError
from urllib.request import Request, urlopen

import duckdb
ROOT=Path(__file__).resolve().parents[1]


def check(value,message):
    if not value:
        raise AssertionError(message)


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--binary',required=True,type=Path)
    parser.add_argument('--pg-deps',required=True,type=Path)
    opts=parser.parse_args()
    root=Path(tempfile.mkdtemp(prefix='console-test-',dir=ROOT/'runs'))
    ready=root/'ready.json'
    log=(root/'server.log').open('w')
    process=subprocess.Popen([sys.executable,str(ROOT/'tools/console/server.py'),'--demo','--binary',str(opts.binary.resolve()),
                              '--pg-deps',str(opts.pg_deps.resolve()),'--port','0','--ready-file',str(ready)],stdout=log,stderr=log)
    passed=[]
    address=None
    session=None
    def api(path,body=None,headers=None):
        data=json.dumps(body).encode() if body is not None else None
        request=Request(address+path,data=data,headers={'Content-Type':'application/json',**(headers or {})})
        with urlopen(request,timeout=20) as response:
            return json.load(response)
    def reject(path,body,code,headers=None):
        try:
            api(path,body,headers)
        except HTTPError as error:
            check(error.code==code,'unexpected HTTP rejection '+str(error.code))
        else:
            raise AssertionError('invalid HTTP request accepted')
    def submit(sql,mode='execute',frontend='native',**extra):
        return api('/api/queries',{'sql':sql,'mode':mode,'frontend':frontend,'partitions':4,'strategy':'shuffle',**extra})
    def wait(job):
        deadline=time.monotonic()+45
        while time.monotonic()<deadline:
            detail=api('/api/queries/'+job['id'])
            if detail['status'] not in ('queued','planning','running'):
                return detail
            time.sleep(.04)
        raise AssertionError('query did not finish')
    try:
        deadline=time.monotonic()+20
        while not ready.exists():
            if process.poll() is not None or time.monotonic()>deadline:
                raise RuntimeError((root/'server.log').read_text())
            time.sleep(.03)
        address=json.loads(ready.read_text())['url']
        for asset,kind in [('/','text/html'),('/app.js','text/javascript'),('/style.css','text/css')]:
            with urlopen(address+asset) as response:
                check(response.status==200 and kind in response.headers['Content-Type'],'static asset unavailable')
                check("default-src 'self'" in response.headers['Content-Security-Policy'],'missing page isolation header')
        passed.append('static page and assets')
        state=api('/api/state');session=Path(state['workspace'])
        check(state['tables'][0]['rows']==20000 and len(state['tables'][0]['columns'])==5,'demo fixture invalid')
        deadline=time.monotonic()+15
        while not state['workers'] and time.monotonic()<deadline:
            time.sleep(.1);state=api('/api/state')
        check(len(state['workers'])==2 and all(w['online'] and w['slots']==2 and w['memory_budget']==512000000 for w in state['workers']),'real Worker capacity not visible')
        check(all(w['rss_bytes'] is not None and w['cpu_percent'] is not None for w in state['workers']),'local resource sample missing')
        before=sum(w['stats']['executions'] for w in state['workers'])
        explain=wait(submit('SELECT SUM(amount) AS total FROM orders WHERE id>10','explain'))
        check(explain['status']=='succeeded' and len(explain['stages'])==2 and not explain['attempts'] and explain['result'] is None,'EXPLAIN executed tasks or lacks plan')
        check(not (Path(explain['workspace'])/'job').exists(),'EXPLAIN created execution directory')
        passed.append('EXPLAIN plan without task dispatch')
        with duckdb.connect() as db:
            paths='['+','.join("'"+p.replace("'","''")+"'" for p in state['tables'][0]['files'])+']'
            expected=str(db.execute('SELECT SUM(amount) FROM read_parquet('+paths+') WHERE id>10').fetchone()[0])
        query=wait(submit('SELECT SUM(amount) AS total FROM orders WHERE id>10'))
        check(query['status']=='succeeded' and query['result']['rows']==[[expected]],'native SQL differs from independent DuckDB')
        check(query['plan_origin']=='execution' and query['attempts'] and query['timings'] and query['stage_statistics'],'actual plan/Attempt/timings missing')
        with urlopen(address+'/api/queries/'+query['id']+'/result') as response:
            check(response.read(4)==b'PAR1','download is not real Parquet')
        passed.append('native SQL, exact result, actual graph, Attempts, timings, Parquet download')
        bad=wait(submit('SELECT missing_column FROM orders'))
        check(bad['status']=='failed' and bad['error'] and bad['result'] is None,'unsupported SQL did not show failure')
        passed.append('engine error preserved')
        empty=wait(submit('SELECT SUM(amount) AS total FROM orders WHERE id<0'))
        check(empty['result']['rows']==[[None]],'empty aggregate is not NULL')
        scan=wait(submit('SELECT id,amount FROM orders'))
        check(scan['result']['row_count']=='20000' and len(scan['result']['rows'])==100 and scan['result']['truncated'],'preview bound or row count incorrect')
        passed.append('empty NULL and bounded 100-row preview')
        check(state['pg_available'],'PG dependencies missing; cannot claim full console regression')
        pg=wait(submit('SELECT SUM(amount) AS total FROM p01.catalog_orders WHERE id>10',frontend='pg'))
        check(pg['status']=='succeeded' and pg['result']['rows']==[[expected]],'PG bridge execution failed: '+pg['error'])
        check(pg['stages'][1]['tasks']==1,'PG global SUM has multiple consumers')
        passed.append('real private PG to public plan to Worker result')
        with ThreadPoolExecutor(max_workers=2) as pool:
            jobs=list(pool.map(lambda _:submit('SELECT SUM(amount) AS total FROM orders'),range(2)))
        check(all(wait(j)['status']=='succeeded' for j in jobs),'concurrent submissions failed')
        identities=[j['id'] for j in api('/api/state')['queries']]
        check(len(identities)==len(set(identities)) and len(identities)>=8,'query history or isolation failed')
        passed.append('concurrent submissions and isolated history')
        reject('/api/queries',{'sql':'SELECT id FROM orders','partitions':0},400)
        reject('/api/queries',{'sql':'SELECT id FROM orders'},403,{'Origin':'https://untrusted.example'})
        reject('/api/queries',{'sql':'SELECT id FROM orders'},403,{'Host':'untrusted.example'})
        reject('/api/queries',{'sql':'SELECT id FROM orders','frontend':'pg','strategy':'auto'},400)
        reject('/api/queries',{'sql':'x'*65537},400)
        reject('/api/queries/00000000000000000000000000000000',None,404)
        passed.append('invalid input, cross-origin and unknown query rejection')
        module_spec=importlib.util.spec_from_file_location('console_server',ROOT/'tools/console/server.py')
        server_module=importlib.util.module_from_spec(module_spec);module_spec.loader.exec_module(server_module)
        external_opts=server_module.options(['--binary',str(opts.binary.resolve()),'--pg-deps',str(opts.pg_deps.resolve()),
            '--table','orders='+state['tables'][0]['files'][0],
            *[arg for w in state['workers'] for arg in ('--worker',w['endpoint'])]])
        external=server_module.Console(external_opts)
        try:
            deadline=time.monotonic()+10
            while not external.state()['workers'] and time.monotonic()<deadline:time.sleep(.05)
            check(all(not w['owned'] and w['memory_budget'] is None and w['rss_bytes'] is None for w in external.state()['workers']),
                  'external Worker resource values were fabricated')
            with patch.object(external,'_preview',side_effect=RuntimeError('test preview unavailable')):
                job=external.submit({'sql':'SELECT SUM(amount) AS total FROM orders'})
                deadline=time.monotonic()+15
                while time.monotonic()<deadline:
                    ancillary=external.detail(job['id'])
                    if ancillary['status'] not in ('queued','planning','running'):break
                    time.sleep(.03)
                check(ancillary['status']=='succeeded' and ancillary['preview_error'] and external.result_path(job['id']).is_file(),
                      'preview failure changed published query success')
        finally:
            external.close()
        check(all(server_module.rpc(w['endpoint'],1) for w in state['workers']),'console stopped external Worker')
        passed.append('external resources stay unknown; external Workers preserved; preview error preserves engine success')
        init_run=root/'interrupt-initdb'
        init_log=(root/'interrupt-initdb.log').open('w')
        compiler_process=subprocess.Popen([sys.executable,str(ROOT/'tools/pg_frontend/compile.py'),
            '--deps',str(opts.pg_deps.resolve()),'--source','orders','--sql','SELECT SUM(amount) FROM p01.catalog_orders',
            '--output',str(root/'must-not-publish.bound'),'--run-dir',str(init_run)],stdout=init_log,stderr=init_log)
        try:
            deadline=time.monotonic()+15
            init_pid=init_run/'data/postmaster.pid'
            while not init_pid.exists():
                check(compiler_process.poll() is None and time.monotonic()<deadline,'initdb interruption point missed')
                time.sleep(.002)
            compiler_process.terminate();compiler_process.wait(timeout=10)
            check(not init_pid.exists() and not (root/'must-not-publish.bound').exists(),'interrupted initdb left a process or published plan')
            passed.append('private initdb process-group cleanup')
        finally:
            if compiler_process.poll() is None:
                compiler_process.terminate();compiler_process.wait(timeout=10)
            init_log.close()
        interrupted=submit('SELECT SUM(amount) AS total FROM p01.catalog_orders WHERE id>10',frontend='pg')
        private_pid=session/interrupted['id']/'pg-planner/data/postmaster.pid'
        deadline=time.monotonic()+20
        while not (private_pid.exists() and (private_pid.parents[1]/'start.log').exists()):
            check(time.monotonic()<deadline,'private PG did not reach startup interruption point')
            time.sleep(.005)
        # Closing the server must stop only its own processes and leave data/logs.
        process.terminate();process.wait(timeout=20)
        check(session.exists() and (Path(query['workspace'])/'query.json').is_file(),'shutdown lost evidence')
        check(not list(session.glob('**/postmaster.pid')),'private PG remains running')
        saved=json.loads((session/interrupted['id']/'query.json').read_text())
        check(saved['status']=='interrupted','active planner interruption was not retained')
        passed.append('owned process shutdown and retained query evidence')
        report={'status':'passed','cases':passed,'session':str(session),'artifacts':str(root),'explain_baseline_executions':before}
        (root/'result.json').write_text(json.dumps(report,ensure_ascii=False,indent=2)+'\n')
        print(json.dumps(report,ensure_ascii=False))
    finally:
        if process.poll() is None:
            process.terminate()
            try:process.wait(timeout=20)
            except subprocess.TimeoutExpired:process.kill();process.wait(timeout=5)
        log.close()


if __name__=='__main__':
    main()
