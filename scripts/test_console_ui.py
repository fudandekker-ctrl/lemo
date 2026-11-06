"""Run the actual console polling code under controlled asynchronous response ordering."""
from pathlib import Path
import shutil
import subprocess
import unittest

ROOT=Path(__file__).resolve().parents[1]


class ConsoleUIContracts(unittest.TestCase):
    def test_poll_submit_and_expiration_order(self):
        program=r'''
const fs=require('fs'), vm=require('vm'), assert=require('assert');
assert(Number(process.versions.node.split('.')[0])>=18,'Node.js 18+ required');
const source=fs.readFileSync(process.argv[1],'utf8');
new vm.Script(source,{filename:'app.js'});
const submit=source.slice(source.indexOf('async function submit(mode)'),source.indexOf('async function poll()'));
const poll=source.slice(source.indexOf('async function poll()'),source.indexOf("document.querySelectorAll('[data-view]')",source.indexOf('async function poll()')));
const api=source.slice(source.indexOf('async function api('),source.indexOf('function setView('));
function context(handler){
  const elements={};
  const c={api:handler,selected:'old',detail:{id:'old'},state:{session:'same'},polling:false,
    submitting:false,selectedSource:'',lastDetail:'old',connectionLost:false,
    inspectedExecution:null,executionDetail:null,executionVersion:0,inspectedTable:'',
    schemaReady:false,currentBinding:null,resolveVersion:0,activeView:'workbench',notices:[],
    $:id=>elements[id]??=( {value:id==='sql'?'SELECT 1':id==='partitions'?'4':'shuffle',focus(){}} ),
    busy:status=>status==='running',notify:message=>c.notices.push(message)};
  for(const name of ['setTab','setView','renderDetail','renderSchema','renderMetrics','renderWorkers',
                    'renderHistory','renderExecutions','renderRoles','renderTables','renderExecution'])c[name]=()=>{};
  vm.createContext(c);vm.runInContext(submit+poll,c);return c;
}
function snapshot(queries){return {session:'same',queries,catalogs:[]};}
(async()=>{
  // An older state response arrives after POST has selected a new query.
  let reply;
  const stale=new Promise(resolve=>reply=resolve);
  const c=context(async(path,options)=>{
    if(path==='/api/state')return stale;
    if(options?.method==='POST')return {id:'new',status:'running'};
    assert.strictEqual(path,'/api/queries/new');return {id:'new',status:'running'};
  });
  const pending=c.poll();await c.submit('execute');
  assert.strictEqual(c.selected,'new');reply(snapshot([]));await pending;
  assert.strictEqual(c.selected,'new','stale polling cleared the just-submitted query');
  assert.strictEqual(c.detail.id,'new');assert(!c.notices.some(x=>x.includes('过期')));
  // A query selected at poll start has really expired.
  const expired=context(async()=>snapshot([]));await expired.poll();
  assert.strictEqual(expired.selected,null);assert.strictEqual(expired.detail,null);
  assert(!expired.connectionLost);assert(expired.notices.some(x=>x.includes('过期')));
  // Expiration happens between the state response and detail fetch.
  const raced=context(async(path)=>{
    if(path==='/api/state')return snapshot([{id:'old'}]);
    const error=new Error('expired');error.status=404;throw error;
  });
  await raced.poll();assert.strictEqual(raced.selected,null);assert(!raced.connectionLost);
  // The real HTTP helper preserves status so only 404 takes the expiry path.
  const http={fetch:async()=>({ok:false,status:404,json:async()=>({error:'expired'})})};
  vm.createContext(http);vm.runInContext(api,http);
  await assert.rejects(http.api('/gone'),error=>error.status===404);
  console.log('PASS console UI async ordering, expiry and HTTP status; Node '+process.version);
})().catch(error=>{console.error(error);process.exitCode=1;});
'''
        result=subprocess.run([shutil.which('node') or 'node','-e',program,
                               str(ROOT/'tools/console/web/app.js')],capture_output=True,text=True,timeout=15)
        self.assertEqual(result.returncode,0,result.stdout+result.stderr)
        print(result.stdout.strip())
