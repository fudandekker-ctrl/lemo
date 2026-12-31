"""Run the actual console polling code under controlled asynchronous response ordering."""
from pathlib import Path
import shutil
import subprocess
import unittest

ROOT=Path(__file__).resolve().parents[1]


class ConsoleUIContracts(unittest.TestCase):
    def test_role_views_group_protocol_instances_and_compute_roles(self):
        program=r'''
const fs=require('fs'), vm=require('vm'), assert=require('assert');
const source=fs.readFileSync(process.argv[1],'utf8');
const view=source.slice(source.indexOf('function roleGroups('),source.indexOf('function renderTables('));
const elements={};
let updatedInstance;
const instanceKey=JSON.stringify(['master',null,'master-a']);
elements['role-configuration']={querySelectorAll(selector){
  if(selector==='details[open]')return updatedInstance?.open?[updatedInstance]:[];
  updatedInstance={dataset:{instance:instanceKey}};
  return [updatedInstance];
}};
const peers=(role,endpoints,protocol)=>endpoints.map(endpoint=>({role,endpoint,protocol,state:'在线'}));
const c={
  $:id=>elements[id]??={},
  h:value=>String(value??'').replaceAll('&','&amp;').replaceAll('<','&lt;'),
  bytes:value=>value+' B',workerState:()=>'在线',
  document:{activeElement:null},configurationMarkup:'',
  state:{
    services:[...peers('frontend',['10.0.0.1:5432','pg-b'],'PostgreSQL'),...peers('frontend',['other-a'],'Other'),
              ...peers('master',['master-a','master-b']),...peers('catalog',['catalog-a'])],
    workers:[{endpoint:'worker-a',online:true,slots:2,thread_budget:3,memory_budget:1024},
             {endpoint:'worker-b',online:false,slots:4,thread_budget:5,memory_budget:512}],
    configuration:{postgresql:{postgres_version:'17.4',portal_abi:2,master:'master-a',
                               settings:{listen_addresses:'10.0.0.1',port:5432,max_connections:100}},
                   master:{endpoint:'master-a',frontend_roles:['bench']},
                   catalog:{endpoint:'catalog-a',directories:[{name:'local',managed:true,version:'1'}]},
                   workers:{'worker-a':{cpus:'12-13',container_memory_bytes:2048},
                            'worker-b':{cpus:'14-15',container_memory_bytes:4096}}},
  },
};
vm.createContext(c);vm.runInContext(view+'renderRoles();renderConfiguration();',c);
const roles=elements['role-processes'].innerHTML;
assert.match(roles,/<h3>协议层<\/h3>.*<h4>PostgreSQL<\/h4>.*10\.0\.0\.1:5432.*pg-b.*<h4>Other<\/h4>.*other-a/s);
assert.match(roles,/<h3>计算节点<\/h3>.*<h4>Master<\/h4>.*master-a.*master-b.*<h4>Worker<\/h4>.*worker-a/s);
assert.doesNotMatch(roles,/<h4>Catalog<\/h4>/);
const config=elements['role-configuration'].innerHTML;
assert.match(elements['configuration-overview'].innerHTML,/PG 端口.*5432.*总槽位.*6.*线程预算.*8.*1536 B/s);
assert.doesNotMatch(elements['configuration-overview'].innerHTML+config,/在线|失联/);
assert.doesNotMatch(config,/<details[^>]*\bopen\b/);
assert.match(config,/10\.0\.0\.1:5432.*17\.4.*最大连接数.*100.*pg-b.*暂无配置数据/s);
assert.match(config,/master-a.*bench.*master-b.*暂无配置数据/s);
assert.match(config,/worker-a.*1024 B.*12-13.*2048 B.*worker-b.*512 B.*14-15.*4096 B/s);
assert.equal(updatedInstance.open,false);
const before=updatedInstance;
before.open=true;
vm.runInContext('renderConfiguration()',c);
assert.equal(updatedInstance,before,'unchanged render replaced the accordion');
c.state.configuration.master.frontend_roles=['operator'];
vm.runInContext('renderConfiguration()',c);
assert.equal(updatedInstance.open,true,'refresh lost the expanded instance');
c.state.configuration.duckdb={endpoints:['fe-a','fe-b'],namespace:['business','local.default']};
c.state.services=peers('frontend',['fe-a','fe-b'],'DuckDB');
vm.runInContext('renderRoles();renderConfiguration()',c);
assert.match(elements['role-processes'].innerHTML,/DuckDB.*fe-a.*fe-b/s);
assert.match(elements['configuration-overview'].innerHTML,/DuckDB 前端数.*2/s);
assert.match(elements['role-configuration'].innerHTML,/business = local.default/);
'''
        result=subprocess.run([shutil.which('node') or 'node','-e',program,
                               str(ROOT/'modules/application/console/web/app.js')],capture_output=True,text=True,timeout=15)
        self.assertEqual(result.returncode,0,result.stdout+result.stderr)

    def test_rendering_helpers_escape_untrusted_text_and_preserve_unknown_values(self):
        program = r"""
const fs=require('fs'),vm=require('vm'),assert=require('assert');
const source=fs.readFileSync(process.argv[1],'utf8');
const prelude=source.slice(0,source.indexOf('function notify('));
const identifier=source.slice(source.indexOf('function identifier('),source.indexOf('function sample('));
const context={document:{},Date};vm.createContext(context);
const render=source.slice(source.indexOf('function renderResult('),source.indexOf('function renderPlan('));
vm.runInContext(prelude+'\n'+identifier+'\n'+render+String.raw`
const result={row_count:'1',columns:[{name:'x',type:'TEXT'}],rows:[],truncated:true};
assert.match(renderResult({id:'query',result}),/首行超过预览/);
assert.ok(renderResult({id:'query',frontend:'duckdb',result}).includes('href="/api/queries/query/result" download'));
result.row_count='0';result.truncated=false;
assert.match(renderResult({id:'query',result}),/结果为空/);
assert.equal(h(String.fromCharCode(60,62,38,34,39)),'&lt;&gt;&amp;&quot;&#39;');
assert.equal(h(null),'');assert.equal(h(9007199254740991),'9007199254740991');
assert.equal(bytes(null),'未知');assert.equal(bytes(0),'0 B');assert.equal(bytes(1000),'1 kB');assert.equal(bytes(1000000),'1 MB');
assert.equal(duration(null),'—');assert.equal(duration(.125),'125 ms');assert.equal(duration(1.5),'1.50 s');
assert.equal(busy('running'),true);assert.equal(busy('cancelled'),false);
assert.equal(workerState({stale:true,membership:'alive'}),'状态未知');assert.equal(workerState({membership:'lost'}),'失联');
assert.equal(identifier('normal_id'),'normal_id');assert.equal(identifier('a"b'),'"a""b"');assert.equal(identifier('schema.name'),'"schema.name"');
`,Object.assign(context,{assert}));
"""
        node = shutil.which('node')
        self.assertIsNotNone(node)
        result = subprocess.run([node, '-e', program, str(ROOT / 'modules/application/console/web/app.js')],
                                capture_output=True, text=True, timeout=20)
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)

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
    $:id=>elements[id]??=( {value:id==='sql'?'SELECT 1':id==='query_partitions'?'2':'shuffle',focus(){}} ),
    busy:status=>status==='running',notify:message=>c.notices.push(message)};
  for(const name of ['setTab','setView','updateNavigation','renderDetail','renderSchema','renderMetrics','renderWorkers',
                    'renderHistory','renderExecutions','renderRoles','renderMonitoring','renderTables','renderExecution'])c[name]=()=>{};
  vm.createContext(c);vm.runInContext(submit+poll,c);return c;
}
function snapshot(queries){return {session:'same',queries,catalogs:[]};}
(async()=>{
  // An older state response arrives after POST has selected a new query.
  let reply;
  const stale=new Promise(resolve=>reply=resolve);
  const c=context(async(path,options)=>{
    if(path==='/api/state')return stale;
    if(options?.method==='POST'){
      const body=JSON.parse(options.body);
      assert.strictEqual(body.frontend,'duckdb');
      assert.strictEqual(body.query_partitions,7);
      assert(!('partitions' in body));
      return {id:'new',status:'running'};
    }
    assert.strictEqual(path,'/api/queries/new');return {id:'new',status:'running'};
  });
  c.state.frontend='duckdb';c.$('query_partitions').value='7';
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
                               str(ROOT/'modules/application/console/web/app.js')],capture_output=True,text=True,timeout=15)
        self.assertEqual(result.returncode,0,result.stdout+result.stderr)
        self.assertIn('PASS console UI async ordering, expiry and HTTP status; Node ', result.stdout,
                      'Node exited before the asynchronous assertions completed: ' + result.stdout + result.stderr)
        print(result.stdout.strip())
