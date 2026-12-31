'use strict';
const $ = id => document.getElementById(id);
const h = value => String(value ?? '').replace(/[&<>"']/g, c => ({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c]));
const labels = {queued:'等待执行',planning:'正在规划',running:'执行中',succeeded:'已完成',failed:'执行失败',interrupted:'已中断',cancelled:'已取消'};
const busy = status => ['queued','planning','running'].includes(status);
const workerState = node => node.stale ? '状态未知' : ({alive:'在线',draining:'预下线',lost:'失联'}[node.membership] || '未知');
let state = null, selected = null, detail = null, activeTab = 'result', activeView = 'workbench';
let inspectedTable = '', inspectedExecution = null, executionDetail = null, executionVersion = 0;
let selectedSource = '', currentBinding = null, resolveVersion = 0;
let polling = false, submitting = false, dirty = false, lastDetail = '', schemaReady = false, connectionLost = false;
let configurationMarkup = '';
const bytes = n => {if(n == null)return '未知'; if(n<1000)return n+' B'; const u=['kB','MB','GB','TB']; let x=n/1000,i=0;while(x>=1000&&i<u.length-1){x/=1000;i++;}return x.toLocaleString('en-US',{maximumFractionDigits:x<10?2:1})+' '+u[i];};
const duration = seconds => seconds==null?'—':seconds<1?Math.round(seconds*1000)+' ms':seconds.toFixed(2)+' s';
const elapsed = job => !job?.started_at ? null : (job.finished_at || Date.now()/1000)-job.started_at;
const taskClock = seconds => new Date(seconds*1000).toLocaleTimeString('zh-CN',{hour12:false,hour:'2-digit',minute:'2-digit',second:'2-digit',fractionalSecondDigits:3});
const clock = seconds => new Date(seconds*1000).toLocaleTimeString('zh-CN',{hour12:false});
const badge = status => `<span class="status-badge ${h(status || 'neutral')}">${h(labels[status] || '尚未提交')}</span>`;
const dot = status => status==='failed'||status==='interrupted'?'offline-dot':busy(status)?'pending-dot':'';
function notify(text) {$('notice').hidden=!text;$('notice').textContent=text;}
async function api(path, options={}) {
  const response = await fetch(path,{cache:'no-store',...options});
  const body = await response.json();
  if(!response.ok){const error=new Error(body.error || '请求失败');error.status=response.status;throw error;}
  return body;
}
function setView(view) {
  if (view==='workbench' && state?.frontend_ready===false) view='resources';
  if (view==='tables' && state?.catalog_configured===false) view='resources';
  activeView=view;
  const titles={tables:['表','查看数据结构、固定快照与 Location。'],execution:['执行','从 Stage 到 Task / Attempt，定位计算分配与失败。'],workbench:['SQL 工作台','从一条 SQL 开始，观察计划如何成为真实的分布式执行。'],history:['执行历史','回看本次会话的 SQL、结果与每一次执行。'],resources:['集群资源','观察 Worker 的执行槽位、配置预算和实测资源。'],monitoring:['监控','查看后台任务的状态与资源。'],configuration:['配置','查看各角色的连接参数与 Worker 生效资源。']};
  ['workbench','tables','execution','resources','monitoring','configuration'].forEach(v=>$(v+'-view').hidden=v!==view);
  document.querySelectorAll('[data-view]').forEach(b=>b.classList.toggle('active',b.dataset.view===view));
  $('page-title').textContent=titles[view][0];$('breadcrumb-title').textContent=titles[view][0];$('page-subtitle').textContent=titles[view][1];
  if(view==='tables')renderTables();
  if(view==='execution')renderExecutions();
  if(view==='monitoring')renderMonitoring();
  if(view==='configuration')renderConfiguration();
  $('metrics').hidden=view!=='resources';
}
function updateNavigation(firstSnapshot) {
  document.querySelector('[data-view="tables"]').hidden=state.catalog_configured===false;
  document.querySelector('[data-view="workbench"]').disabled=state.frontend_ready===false;
  if (firstSnapshot && (state.deployment || state.deployment_error || state.frontend_ready===false)) setView('resources');
}
function setTab(tab) {
  activeTab=tab;
  document.querySelectorAll('[data-tab]').forEach(b=>{const yes=b.dataset.tab===tab;b.classList.toggle('active',yes);b.setAttribute('aria-selected',String(yes));b.tabIndex=yes?0:-1;});
  $('detail').setAttribute('aria-labelledby','tab-'+tab);
  renderDetail();
}
function lineNumbers() {$('line-numbers').textContent=Array.from({length:$('sql').value.split('\n').length},(_,i)=>i+1).join('\n');}
function identifier(name) {return /^[A-Za-z_][A-Za-z_0-9]*$/.test(name)?name:'"'+name.replaceAll('"','""')+'"';}
function sample(kind='sum') {
  if(state?.frontend==='duckdb'&&!selectedSource)return 'SELECT 40 + 2 AS answer;';
  if(selectedSource&&currentBinding&&!currentBinding.queryable)return '-- 当前表尚未映射到 frontend，请先由管理员配置映射';
  const table=state?.tables.find(t=>t.name==='orders') || state?.tables[0];
  const m=currentBinding?.mapping;
  const source=selectedSource ? (m?identifier(m.pg_schema)+'.'+identifier(m.pg_relation):'"'+selectedSource.split('.').slice(0,2).join('.')+'".'+identifier(selectedSource.split('.').at(-1))) : identifier(table?.name || 'orders');
  const types={int64:'BIGINT',int32:'INTEGER',text:'VARCHAR',boolean:'BOOLEAN',date:'DATE',decimal:'DECIMAL'};
  const columns=selectedSource ? (m?.fields.map(f=>({...f,type:types[f.type]})) || []) : table?.columns || [{name:'id'},{name:'amount'}];
  const key=columns.find(c=>c.name==='id') || columns.find(c=>c.name==='user_id') || columns.find(c=>c.name==='key') || columns[0];
  const amount=columns.find(c=>c.name==='amount' && /^(BIGINT|INTEGER|DECIMAL)/.test(c.type || 'BIGINT')) || (selectedSource?columns.find(c=>/^(BIGINT|INTEGER)/.test(c.type)):null);
  const aggregate=amount?`SUM(${identifier(amount.name)})`:'COUNT(*)';
  const filter=key && /^(BIGINT|INTEGER)/.test(key.type || 'INTEGER')?`\nWHERE ${identifier(key.name)} ${selectedSource?'IS NOT NULL':'> 10'}`:'';
  if(kind==='scan')return `SELECT ${columns.slice(0,3).map(c=>identifier(c.name)).join(', ')}\nFROM ${source};`;
  if(!columns.length)return `SELECT *\nFROM ${source};`;
  if(kind==='group' || kind==='multi') {
    const keyName=identifier(key.name);
    const measures=[`COUNT(*) AS row_count`,`COUNT(${amount?identifier(amount.name):keyName}) AS valid_count`];
    if(amount)measures.push(`SUM(${identifier(amount.name)}) AS total`,`MIN(${identifier(amount.name)}) AS minimum`,`MAX(${identifier(amount.name)}) AS maximum`);
    return `SELECT ${kind==='group'?keyName+',\n       ':''}${measures.join(',\n       ')}\nFROM ${source}${kind==='group'?'\nGROUP BY '+keyName+'\nHAVING COUNT(*) > 0':''};`;
  }
  if(kind==='group')return `SELECT ${identifier(key.name)}, ${aggregate} AS total\nFROM ${source}\nGROUP BY ${identifier(key.name)};`;
  if(kind==='error')return `SELECT missing_column\nFROM ${source};`;
  if(selectedSource&&!amount)return sample('scan');
  return `SELECT ${aggregate} AS total\nFROM ${source}${filter};`;
}
function frontendName(frontend) {return frontend==='duckdb'?'DuckDB Frontend':frontend==='pg'?'PG（实验性）':'外部前端';}
function updateSourceHint() {
  $('frontend').value=state?.frontend || 'pg';$('frontend').disabled=true;
  $('source-hint').textContent=selectedSource?`当前表：${selectedSource} · SQL 由常驻 frontend 编译执行，快照由服务端在执行时固定`:'连接常驻 frontend · 使用已部署的 SQL 表映射';
  $('strategy').disabled=true;$('strategy').value='shuffle';
}
function bindingCard(binding,title) {
  if(!binding)return '';
  const s=binding.snapshot, external=binding.kind==='iceberg';
  return `<div class="binding-heading"><strong>${h(title)}</strong><span class="source-tag ${external?'external':''}">${external?'外部 · 只读':'自有表'}</span></div><div class="binding-name">${h(binding.source)}</div><dl class="binding-grid"><div><dt>表 ID</dt><dd>${h(s.table_id)}</dd></div><div><dt>快照 ID</dt><dd>${h(s.snapshot_id)}${s.snapshot_id==='0'?' · 空表':''}</dd></div><div><dt>${external?'挂载版本':'Catalog revision'}</dt><dd>${h(s.catalog_revision)}</dd></div><div><dt>表格式</dt><dd>${h(binding.storage)}</dd></div></dl><div class="metadata-location">Location<code>${h(binding.location || s.location || '未知')}</code></div><details class="metadata-location"><summary>Metadata Location</summary><code>${h(s.metadata_uri)}</code></details>`;
}
function renderCurrentSource() {
  if(!selectedSource){$('current-source').innerHTML='<span class="muted">通过常驻 catalog 浏览表；SQL 使用常驻 frontend 中的映射。</span>';return;}
  if(!currentBinding){$('current-source').innerHTML='<span class="muted">正在解析表信息；解析失败时请刷新，不会回退到其他数据源。</span>';return;}
  const types={int64:'BIGINT',int32:'INTEGER',text:'VARCHAR',boolean:'BOOLEAN',date:'DATE',decimal:'DECIMAL'};
  const m=currentBinding.mapping;
  $('current-source').innerHTML=bindingCard(currentBinding,'当前表信息')+`<div class="relation-hint">SQL 表名 <code>${h(identifier(m.pg_schema)+'.'+identifier(m.pg_relation))}</code></div><div class="table-wrap schema-preview"><table><thead><tr><th>字段 ID</th><th>字段</th><th>类型</th><th>可空</th></tr></thead><tbody>${m.fields.map(f=>`<tr><td>${f.field_id}</td><td>${h(f.name)}</td><td>${h(types[f.type])}</td><td>${f.nullable?'是':'否'}</td></tr>`).join('')}</tbody></table></div>`;
}
async function resolveSource(source=selectedSource) {
  const version=++resolveVersion;
  if(source===selectedSource){currentBinding=null;renderCurrentSource();}
  try {
    const binding=await api('/api/catalog/resolve',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({table:source})});
    if(version===resolveVersion && selectedSource===source){currentBinding=binding;renderCurrentSource();}
    return binding;
  } catch(error) {
    if(version===resolveVersion && selectedSource===source){currentBinding=null;$('current-source').innerHTML=`<div class="source-error">${h(error.message)}</div>`;}
    throw error;
  }
}
async function chooseSource(source,replaceSQL=true) {
  selectedSource=source;currentBinding=null;resolveVersion++;
  $('frontend').value=state?.frontend || 'pg';
  $('refresh-source').disabled=!source;updateSourceHint();renderCurrentSource();
  if(source){await resolveSource(source);if(!currentBinding?.queryable)notify('表信息已读取；此表尚未映射到 frontend，不能自动生成可执行 SQL。');}
  if(replaceSQL){$('sql').value=sample();dirty=true;lineNumbers();}
}
function directoryTables(catalog) {
  $('catalog-table').innerHTML=catalog ? state.catalogs.filter(t=>t.catalog===catalog).map(t=>`<option value="${h(t.name)}">${h(t.namespace+'.'+t.table)}</option>`).join('') : '<option value="">本地已注册表</option>';
  $('catalog-table').disabled=!catalog;
}
function renderSchema() {
  if(!state)return;
  const signature=JSON.stringify(state.catalogs);
  if(schemaReady===signature)return;
  const first=!schemaReady;schemaReady=signature;
  const catalogs=[...new Set(state.catalogs.map(t=>t.catalog))];
  $('catalog').innerHTML=catalogs.map(c=>`<option value="${h(c)}">${h(c)}</option>`).join('');
  if(selectedSource&&state.catalogs.some(t=>t.name===selectedSource))$('catalog').value=selectedSource.split('.')[0];
  directoryTables($('catalog').value);
  if(selectedSource&&state.catalogs.some(t=>t.name===selectedSource))$('catalog-table').value=selectedSource;
  else if(state.catalogs.length)chooseSource($('catalog-table').value,!dirty).catch(e=>notify(e.message));
  else {selectedSource='';currentBinding=null;renderCurrentSource();if(first&&!dirty&&state.frontend==='duckdb'){$('sql').value=sample();lineNumbers();}}
  $('session-label').textContent='常驻服务 · '+state.catalogs.length+' TABLES';
  $('workspace-path').textContent=state.workspace;
  updateSourceHint();
}
function renderMetrics() {
  if(!state)return;
  const nodes=state.workers, online=nodes.filter(n=>n.online), sampled=nodes.length>0;
  const slots=online.reduce((a,n)=>a+(n.slots || 0),0), running=online.reduce((a,n)=>a+(n.running || 0)+(n.queued || 0),0);
  const latest=state.queries.find(q=>q.finished_at && q.mode==='execute' && q.status==='succeeded');
  const metrics=[['在线 Worker',sampled?online.length:'—',`/ ${state.worker_count}`,sampled?'实时节点状态':'正在获取节点状态','▦'],['占用槽位',sampled?running:'—',`/ ${sampled?slots:'—'}`,sampled?'master 账本占用 / 在线槽位':'正在读取执行容量','▥'],['已提交查询',state.queries.length,'','包含执行与计划预览','⌘'],['最近成功耗时',latest?duration(elapsed(latest)):'—','','包含 frontend 编译与结果接收','◷']];
  $('metrics').innerHTML=metrics.map(([label,value,unit,note,icon])=>`<article class="metric"><div class="metric-label">${h(label)}</div><span class="metric-icon">${icon}</span><div class="metric-value">${h(value)}<small>${h(unit)}</small></div><div class="metric-note">${h(note)}</div></article>`).join('');
}
function workerCard(node,index,full=false) {
  const known=node.online, slots=known?node.slots:0, used=known?(node.running+node.queued):0;
  const field=(label,value)=>`<div><div class="worker-value-label">${label}</div><div class="worker-value">${h(value)}</div></div>`;
  return `<article class="worker-card"><div class="worker-heading"><span><span class="node-icon">▤</span>Worker ${String(index+1).padStart(2,'0')}</span><span class="worker-online ${known?'':'offline'}">${known?'●':'○'} ${h(workerState(node))}</span></div><div class="worker-address">${h(node.endpoint)}</div><div class="worker-values">${field('DuckDB 预算',bytes(node.memory_budget))}${field('任务线程预算',node.thread_budget ?? '未知')}${field('进程 RSS',bytes(node.rss_bytes))}${field('CPU · 进程平均',node.cpu_percent==null?'未知':node.cpu_percent.toFixed(1)+'%')}</div><div class="slot-line">${Array.from({length:slots},(_,i)=>`<span class="slot-square ${i<used?'filled':''}"></span>`).join('')}<small>${known?`${used} / ${slots} 槽占用`:'容量未知'}</small></div>${full?`<p class="page-footnote">${node.owned?'本会话启动':'已注册 Worker'} · ${node.sampled_at?clock(node.sampled_at):'—'} 更新</p>`:''}</article>`;
}
function renderWorkers() {
  if(!state)return;
  const nodes=state.workers;
  $('compact-workers').innerHTML=nodes.length?nodes.map((n,i)=>workerCard(n,i)).join(''):'<div class="loading-note">正在读取 Worker 状态…</div>';
  $('resource-workers').innerHTML=nodes.map((n,i)=>workerCard(n,i,true)).join('');
  $('telemetry').innerHTML=nodes.length?`<div class="table-wrap"><table><thead><tr><th>WORKER</th><th>执行次数</th><th>发送文件数</th><th>发送字节</th></tr></thead><tbody>${nodes.map((n,i)=>{const s=n.stats || {};return `<tr><td>Worker ${i+1}</td><td>${s.executions ?? '—'}</td><td>${s.files_sent ?? '—'}</td><td>${s.bytes_sent==null?'—':bytes(s.bytes_sent)}</td></tr>`;}).join('')}</tbody></table></div>`:'<div class="loading-note">正在等待采样…</div>';
}
function renderHistory() {
  if(!state)return;
  const filter=$('history-filter').value;
  const jobs=state.queries.filter(q=>filter==='all' || (filter==='running'?busy(q.status):q.status===filter));
  $('history-count').textContent=state.queries.length;
  $('history-table').innerHTML=jobs.length?`<div class="table-wrap"><table><thead><tr><th>SQL</th><th>状态</th><th>入口 / 操作</th><th>提交时间</th><th>耗时</th></tr></thead><tbody>${jobs.map(q=>`<tr class="history-row" data-query="${q.id}" tabindex="0"><td>${h(q.sql.replace(/\s+/g,' '))}</td><td>${badge(q.status)}</td><td>${frontendName(q.frontend)} / ${q.mode==='explain'?'计划':'执行'}</td><td>${clock(q.created_at)}</td><td>${duration(elapsed(q))}</td></tr>`).join('')}</tbody></table></div>`:'<div class="empty-state"><div class="empty-symbol">◷</div><h3>还没有匹配的查询</h3><p>提交的 SQL 与计划预览都会保存在当前会话中。</p></div>';
}
function queryEmpty(title,description,spinner=false) {return `<div class="empty-state">${spinner?'<div class="spinner"></div>':'<div class="empty-symbol">⌁</div>'}<h3>${h(title)}</h3><p>${h(description)}</p></div>`;}
function renderResult(q) {
  if(q.result) {
    const r=q.result;
    const download=`<a href="/api/queries/${q.id}/result" download>↓ 下载完整 CSV</a>`;
    return `<div class="result-toolbar"><span>${h(r.row_count)} 行 · ${r.columns.length} 列${r.truncated?' · 已预览 '+r.rows.length+' 行':''}</span>${download}</div><div class="table-wrap"><table><thead><tr><th>#</th>${r.columns.map(c=>`<th>${h(c.name)}<small>${h(c.type)}</small></th>`).join('')}</tr></thead><tbody>${r.rows.map((row,i)=>`<tr><td>${i+1}</td>${row.map(v=>`<td class="${v===null?'null':''}" title="${h(v===null?'NULL':v)}">${h(v===null?'NULL':typeof v==='boolean'?String(v):v)}</td>`).join('')}</tr>`).join('')}</tbody></table></div>${r.rows.length?'':String(r.row_count)==='0'?'<div class="loading-note">查询成功，结果为空。</div>':'<div class="loading-note">首行超过预览大小限制，请下载完整 CSV。</div>'}<div class="result-toolbar"><span>整数与 NUMERIC 精确展示 · 未指定排序时行序未定义${q.expires_at?' · 结果保留至 '+h(clock(q.expires_at)):''}</span><span>${r.truncated?'结果已截断':'已展示全部结果'}</span></div>`;
  }
  if(q.status==='failed'||q.status==='interrupted')return `<div class="error-panel"><h3>${h(labels[q.status])}</h3><pre>${h(q.error)}</pre><p class="muted">没有发布成功结果。任务日志保留完整执行信息。</p></div>`;
  if(q.mode==='execute'&&q.status==='succeeded'&&!q.result)return `<div class="error-panel"><h3>查询已完成，结果预览不可用</h3><pre>${h(q.preview_error || '无法读取预览')}</pre><a class="button secondary" href="/api/queries/${q.id}/result" download>下载完整 CSV</a></div>`;
  if(q.mode==='explain'&&q.status==='succeeded')return queryEmpty('计划预览已完成','本次没有提交执行任务。切换到「执行计划」查看 Stage 图。');
  return queryEmpty(labels[q.status] || '等待查询','页面会自动更新状态，关闭页面不会停止正在执行的查询。',busy(q.status));
}
function renderPlan(q) {
  const failure=(q.status==='failed'||q.status==='interrupted')?`<div class="error-panel"><h3>${h(labels[q.status])}</h3><pre>${h(q.error)}</pre></div>`:'';
  if(q.plan&&!q.stages.length)return `${failure}<div class="plan-caption">frontend 编译计划 · 未提交计算</div><pre>${h(q.plan)}</pre>`;
  if(!q.plan || !q.stages.length)return failure || queryEmpty('正在等待执行计划','完成绑定与规划后，Stage 图会自动显示。',busy(q.status));
  const omitted=(q.planned_stages>q.stages.length || q.stages.some(s=>s.tasks==null) || q.plan.includes('description_truncated') || q.plan.includes('input_summary_records_omitted'))?' · 计划摘要有省略':'';
  const operations={partial_sum:'局部聚合',final_sum:'最终聚合',partition_rows:'分区扫描',inner_join:'Inner Join',scan_project:'扫描 / 计算',hash_project:'哈希分区 / 计算',join_project:'连接 / 投影',write_table:'写表',broadcast_rows:'广播分发'};
  const cards=q.stages.map((stage,i)=>{
    const success=new Set(q.attempts.filter(a=>a.state==='selected'&&a.identity.startsWith('stage-'+stage.id+'-')).map(a=>a.identity.replace(/-attempt-\d+$/,''))).size;
    const arrow='';
    return arrow+`<article class="stage-card"><div class="stage-top"><span>STAGE ${stage.id}</span><span>${q.plan_origin==='execution'?`${success}/${stage.tasks ?? '未知'}`:'预览'}</span></div><h4>${h(operations[stage.operation] || stage.operation)}</h4><p>${stage.tasks ?? '未知'} 个任务 · ${stage.parents.length?'上游 Stage '+stage.parents.join(', '):'源数据输入'}</p><code title="${h(stage.sql)}">${h(stage.sql)}</code></article>`;
  }).join('');
  return `${failure}<div class="plan-caption">${q.plan_origin==='execution'?'实际执行计划 · 完成数按最终选中的任务统计':'执行前计划预览 · 未提交到 Worker'}${omitted}</div><div class="stage-graph" aria-label="Stage 依赖图">${cards}</div><details class="raw-plan"><summary>查看原始逻辑 / 物理计划</summary><pre>${h(q.plan)}</pre></details>`;
}
function renderLogs(q) {
  const rows=q.attempts.map(a=>`<tr><td>${h(a.identity)}</td><td>${h(a.worker)}</td><td>${h(a.state)}</td><td title="${h(a.detail)}">${h(a.detail || '—')}</td></tr>`).join('');
  return `${rows?`<div class="table-wrap"><table><thead><tr><th>ATTEMPT</th><th>WORKER</th><th>最后状态</th><th>说明</th></tr></thead><tbody>${rows}</tbody></table></div>`:''}<pre>${h(q.logs || q.error || (q.mode==='explain'?'仅预览计划，未生成 Worker Attempt 日志。':'正在等待执行日志…'))}</pre>`;
}
function renderStatistics(q) {
  return `<div class="stat-grid"><div class="stat-box"><small>处理墙钟</small><strong>${duration(elapsed(q))}</strong></div><div class="stat-box"><small>结果行数</small><strong>${h(q.result?.row_count ?? '—')}</strong></div></div><details class="raw-plan"><summary>有效 Stage 分区统计（行数 / 存储字节）</summary><pre>${h(q.stage_statistics || '未生成阶段诊断。')}</pre></details>`;
}
function renderDetail() {
  const q=detail;
  $('query-state').className='status-badge '+(q?.status || 'neutral');
  const statusText=q?labels[q.status]:'尚未提交';
  if($('query-state').textContent!==statusText)$('query-state').textContent=statusText;
  $('query-meta').hidden=!q;
  $('query-binding').hidden=!q?.binding;
  $('query-binding').innerHTML=q?.binding?bindingCard(q.binding,'本次查询 · 已固定快照'):'';
  if(!q){$('detail').innerHTML=queryEmpty('让查询跑起来','提交 SQL 后，在这里查看真实结果与执行过程。');return;}
  $('query-meta').innerHTML=`<span><code>${h(q.id.slice(0,8))}</code> · ${frontendName(q.frontend)} · ${q.mode==='explain'?'EXPLAIN':'执行'} · ${q.query_partitions} 分区</span><span>${clock(q.created_at)} · ${duration(elapsed(q))}</span>`;
  $('detail').innerHTML=({result:renderResult,plan:renderPlan,logs:renderLogs,statistics:renderStatistics}[activeTab])(q);
}
async function loadQuery(id, restore=false) {
  selected=id;lastDetail='';
  const q=await api('/api/queries/'+id);
  if(selected!==id)return;
  detail=q;lastDetail=JSON.stringify(q);
  if(restore){
    $('catalog').value=q.source?q.source.split('.')[0]:'';directoryTables($('catalog').value);
    $('catalog-table').value=q.source || '';chooseSource(q.source || '',false).catch(e=>notify(e.message));
    $('sql').value=q.sql;$('frontend').value=q.frontend;$('query_partitions').value=q.query_partitions;$('strategy').value=q.strategy;dirty=true;lineNumbers();updateSourceHint();setView('workbench');setTab(q.mode==='explain'?'plan':'result');}
  renderDetail();
}
async function submit(mode) {
  if(submitting||state?.frontend_ready===false)return;
  const sql=$('sql').value;
  if(!sql.trim()){notify('请先输入 SQL。');$('sql').focus();return;}
  submitting=true;$('explain').disabled=true;$('execute').disabled=true;notify('');
  try{
    const source=selectedSource;
    const binding=null;
    const q=await api('/api/queries',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({sql,mode,source,frontend:state.frontend,query_partitions:Number($('query_partitions').value),strategy:$('strategy').value})});
    selected=q.id;detail={...q,attempts:[],stages:[]};lastDetail='';setTab(mode==='explain'?'plan':'result');setView('workbench');renderDetail();await poll();
  }catch(error){notify(error.message);}finally{submitting=false;$('explain').disabled=false;$('execute').disabled=false;}
}
async function poll() {
  if(polling)return;
  polling=true;
  const selectedAtPollStart=selected;
  try{
    const next=await api('/api/state');
    if(state && state.session!==next.session){selected=null;detail=null;inspectedExecution=null;executionDetail=null;executionVersion++;inspectedTable='';$('table-info').innerHTML='';$('execution-info').innerHTML='';lastDetail='';schemaReady=false;selectedSource='';currentBinding=null;resolveVersion++;renderDetail();}
    const firstSnapshot=!state;
    state={...next,catalogs:next.catalogs || []};
    updateNavigation(firstSnapshot);
    if(selected&&selected===selectedAtPollStart&&!state.queries.some(q=>q.id===selected)){selected=null;detail=null;lastDetail='';renderDetail();notify('查询记录已过期，结果已停止保留。');}
    if(connectionLost){notify('');connectionLost=false;}
    renderSchema();renderMetrics();renderWorkers();renderHistory();renderExecutions();renderRoles();renderMonitoring();
    if(activeView==='tables')renderTables();
    if(activeView==='configuration')renderConfiguration();
    if(inspectedExecution){const id=inspectedExecution,version=executionVersion;const q=await api('/api/executions/'+id);if(id===inspectedExecution&&version===executionVersion){executionDetail=q;renderExecution();}}
    $('refresh-label').textContent='每 2 秒刷新';
    if(selected){
      const id=selected;
      try{
        const q=await api('/api/queries/'+id);
        if(selected===id){const serialized=JSON.stringify(q);if(serialized!==lastDetail || busy(q.status)){detail=q;lastDetail=serialized;renderDetail();}}
      }catch(error){
        if(error.status!==404)throw error;
        if(selected===id){selected=null;detail=null;lastDetail='';renderDetail();notify('查询记录已过期，结果已停止保留。');}
      }
    }
  }catch(error){connectionLost=true;$('refresh-label').textContent='连接已断开';notify('无法连接本地控制台：'+error.message+'。请检查启动服务的终端。');}
  finally{polling=false;}
}
document.querySelectorAll('[data-view]').forEach(b=>b.addEventListener('click',()=>setView(b.dataset.view)));
document.querySelectorAll('[data-tab]').forEach(b=>b.addEventListener('click',()=>setTab(b.dataset.tab)));
document.querySelector('.tabs').addEventListener('keydown',event=>{if(!['ArrowLeft','ArrowRight','Home','End'].includes(event.key))return;const tabs=[...document.querySelectorAll('[data-tab]')];let i=tabs.findIndex(t=>t.dataset.tab===activeTab);i=event.key==='Home'?0:event.key==='End'?tabs.length-1:(i+(event.key==='ArrowRight'?1:-1)+tabs.length)%tabs.length;event.preventDefault();setTab(tabs[i].dataset.tab);tabs[i].focus();});
document.addEventListener('click',event=>{const button=event.target.closest('[data-query]');if(button)loadQuery(button.dataset.query,true).catch(e=>notify(e.message));});
$('history-table').addEventListener('keydown',event=>{const row=event.target.closest('[data-query]');if(row&&(event.key==='Enter'||event.key===' ')){event.preventDefault();loadQuery(row.dataset.query,true).catch(e=>notify(e.message));}});
$('explain').addEventListener('click',()=>submit('explain'));
$('execute').addEventListener('click',()=>submit('execute'));
$('first-plan').addEventListener('click',()=>submit('explain'));
$('all-resources').addEventListener('click',()=>setView('resources'));
$('history-filter').addEventListener('change',renderHistory);
$('example').addEventListener('change',()=>{if($('example').value){$('sql').value=sample($('example').value);dirty=true;lineNumbers();$('example').value='';}});
$('frontend').addEventListener('change',()=>{updateSourceHint();$('sql').value=sample();dirty=true;lineNumbers();});
$('clear-editor').addEventListener('click',()=>{$('sql').value='';dirty=true;lineNumbers();$('sql').focus();});
$('sql').addEventListener('input',()=>{dirty=true;lineNumbers();});
$('sql').addEventListener('scroll',()=>{$('line-numbers').scrollTop=$('sql').scrollTop;});
$('sql').addEventListener('keydown',event=>{if((event.metaKey||event.ctrlKey)&&event.key==='Enter'){event.preventDefault();submit('execute');}if(event.key==='Tab'){event.preventDefault();const editor=$('sql'),start=editor.selectionStart;editor.setRangeText('  ',start,editor.selectionEnd,'end');dirty=true;lineNumbers();}});
$('help').addEventListener('click',()=>$('help-dialog').showModal());
$('close-help').addEventListener('click',()=>$('help-dialog').close());
lineNumbers();setView('workbench');poll();setInterval(poll,2000);

$('catalog').addEventListener('change',()=>{directoryTables($('catalog').value);chooseSource($('catalog-table').value).catch(e=>notify(e.message));});
$('catalog-table').addEventListener('change',()=>chooseSource($('catalog-table').value).catch(e=>notify(e.message)));
$('refresh-source').addEventListener('click',()=>resolveSource().then(()=>notify('')).catch(e=>notify(e.message)));

function roleGroups() {
  const services=state.services || [];
  const protocols=new Map();
  for(const service of services.filter(s=>s.role==='frontend')){
    const protocol=service.protocol || 'PostgreSQL';
    if(!protocols.has(protocol))protocols.set(protocol,[]);
    protocols.get(protocol).push(service);
  }
  if(!protocols.size)protocols.set('PostgreSQL',[]);
  return [
    ['协议层',[...protocols]],
    ['元信息',[[null,services.filter(s=>s.role==='catalog')]]],
    ['计算节点',[['Master',services.filter(s=>s.role==='master')],
      ['Worker',state.workers.map(w=>({...w,role:'worker',state:workerState(w)}))],
      ...services.some(s=>s.role==='compaction')?[['Compaction Service',services.filter(s=>s.role==='compaction')]]:[]]],
  ];
}
function renderRoleGroups(renderInstances) {
  return roleGroups().map(([name,subgroups])=>
    `<section class="role-group" aria-label="${name}"><h3>${name}</h3>${subgroups.map(([label,instances])=>
      `<section class="role-instances"${label?` aria-label="${h(label)}"`:''}>${label?`<h4>${h(label)}</h4>`:''}
      ${renderInstances(instances)}</section>`).join('')}</section>`).join('');
}
function renderRoles() {
  if(!state)return;
  $('role-processes').innerHTML=renderRoleGroups(instances=>
    `<div class="table-wrap"><table><thead><tr><th>地址</th><th>PID</th><th>状态</th></tr></thead><tbody>
    ${instances.map(service=>`<tr><td>${h(service.endpoint || '未知')}</td><td>${h(service.pid ?? '未知')}</td><td>${h(service.state)}</td></tr>`).join('') || '<tr><td colspan="3">暂无实例</td></tr>'}
    </tbody></table></div>`);
}
function instanceConfiguration(instance) {
  const config=state.configuration || {};
  const list=items=>items?.length ? items.join('、') : null;
  if(instance.role==='frontend'){
    if(instance.protocol==='DuckDB')return [['Master',config.master?.endpoint],['受管映射',config.duckdb?.namespace?.join(' = ')]];
    // The current snapshot configures one PG endpoint. Match its observed address
    // before attaching settings when a snapshot contains additional instances.
    const pg=config.postgresql;
    const settings=pg?.settings || {};
    const frontends=state.services.filter(service=>service.role==='frontend' &&
      (!service.protocol || service.protocol==='PostgreSQL'));
    const matchesAddress=settings.listen_addresses?.split(',').some(address=>{
      const host=address.trim().replace(/^localhost$/,'127.0.0.1').replace(/^\*$/,'0.0.0.0');
      return instance.endpoint?.split(', ').includes(`${host.includes(':')?`[${host}]`:host}:${settings.port}`);
    });
    if(!pg || (instance.protocol && instance.protocol!=='PostgreSQL') ||
       (frontends.length>1 && !matchesAddress))return [];
    return [['服务参数文件',settings.config_file],['连接认证文件',settings.hba_file],
      ['连接认证规则',list(pg.auth_rules?.map(rule=>rule.filter(Boolean).join(' ')))],
      ['PostgreSQL 版本',pg.postgres_version],['Portal ABI',pg.portal_abi],
      ['监听地址',settings.listen_addresses===''?'未启用 TCP':settings.listen_addresses],['服务端口',settings.port],
      ['Unix socket 目录',settings.unix_socket_directories],['部署用户',pg.user],['下游 Master',pg.master],
      ['最大连接数',settings.max_connections],['共享缓冲区',settings.shared_buffers],['语句超时',settings.statement_timeout],
      ['TLS',settings.ssl],['密码加密方式',settings.password_encryption],['默认计算分区数',settings['lemo.query_partitions']],
      ['结果批次行数',settings['lemo.query_result_batch_rows']],['结果批次字节数',settings['lemo.query_result_batch_bytes']],
      ['已绑定的 SQL 表',list(pg.mappings?.map(m=>m.schema+'.'+m.relation))]];
  }
  const deployed=instance.role==='worker' ? config.workers?.[instance.endpoint] || {} : config[instance.role];
  if(!deployed || (instance.role!=='worker' && deployed.endpoint!==instance.endpoint))return [];
  const resources=[['配置文件',deployed.config_file],['状态目录',deployed.state_directory],['容器 CPU 集',deployed.cpus],
    ['容器内存上限',bytes(deployed.container_memory_bytes)]];
  if(instance.role==='master')return [...resources,['监听地址',deployed.listen],['元信息地址',deployed.metadata],['允许的 frontend 用户',list(deployed.frontend_roles)],
    ['元信息表映射',list(deployed.sources?.map(s=>s.source+' → '+s.table))]];
  if(instance.role==='catalog')return [...resources,['监听地址',deployed.listen],...(deployed.directories || []).map(d=>
    [d.name,[d.type,d.managed?'受管':'外部','配置版本 '+d.version].filter(Boolean).join(' · ')])];
  return [['上游 Master',deployed.master],['槽位',instance.slots],['任务线程预算',instance.thread_budget],
    ['DuckDB 内存预算',bytes(instance.memory_budget)],...resources];
}
function renderConfiguration() {
  if(!state)return;
  const workers=state.workers;
  const budget=field=>workers.length && workers.every(worker=>Number.isFinite(worker[field]))?
    workers.reduce((total,worker)=>total+worker[field],0):null;
  const summaries=[
    state.configuration?.duckdb?['DuckDB 前端数',state.configuration.duckdb.endpoints.length]:['PG 端口',state.configuration?.postgresql?.settings?.port],
    ['Worker 总槽位',budget('slots')],
    ['Worker 线程预算',budget('thread_budget')],
    ['Worker DuckDB 内存预算',bytes(budget('memory_budget'))],
  ];
  $('configuration-overview').innerHTML=summaries.map(([label,value])=>`<article class="metric">
    <div class="metric-label">${h(label)}</div><div class="metric-value">${h(value ?? '未知')}</div></article>`).join('');
  const panel=$('role-configuration');
  const consoleConfig=state.configuration?.console;
  const configDetails=(key,title,rows)=>`<details class="configuration-instance" data-instance="${h(key)}">
    <summary>${h(title)}</summary>
    ${rows.length?`<dl class="configuration-values">${rows.map(([label,value])=>
      `<dt>${h(label)}</dt><dd>${h(value ?? '未知')}</dd>`).join('')}</dl>`:'<p class="coverage-note">暂无配置数据</p>'}
  </details>`;
  const markup=renderRoleGroups(instances=>instances.map(instance=>{
    const key=JSON.stringify([instance.role,instance.protocol,instance.worker_id || instance.endpoint]);
    return configDetails(key,instance.endpoint || '地址未知',instanceConfiguration(instance));
  }).join('') || '<p class="coverage-note">暂无实例</p>')+(consoleConfig?.config_file?
    configDetails('console','Web 控制台',[
      ['配置文件',consoleConfig.config_file],['监听端口',consoleConfig.port],
      ['Master',consoleConfig.master],['元信息地址',consoleConfig.metadata],
      consoleConfig.duckdb_endpoints?['DuckDB 前端',consoleConfig.duckdb_endpoints]:['PG 实例目录',consoleConfig.frontend_directory],['工作目录',consoleConfig.workspace_directory],
      ['结果保留秒数',consoleConfig.result_retention_seconds],['清理间隔秒数',consoleConfig.cleanup_interval_seconds]
    ]):'');
  if(markup===configurationMarkup)return;
  configurationMarkup=markup;
  const expanded=new Set([...panel.querySelectorAll('details[open]')].map(detail=>detail.dataset.instance));
  const focused=document.activeElement?.parentElement?.dataset.instance;
  panel.innerHTML=markup;
  for(const detail of panel.querySelectorAll('details')){
    detail.open=expanded.has(detail.dataset.instance);
    if(detail.dataset.instance===focused)detail.querySelector('summary').focus({preventScroll:true});
  }
}
function renderTables() {
  if(!state)return;
  const items=[...state.tables.map(t=>({name:t.name,kind:'本地 Parquet'})),...state.catalogs.map(t=>({name:t.name,kind:t.kind==='internal'?'自有目录':'外部 Iceberg'}))];
  $('table-list').innerHTML=items.map(t=>`<button class="table-item ${inspectedTable===t.name?'selected':''}" data-inspect-table="${h(t.name)}"><strong>${h(t.name)}</strong><small>${h(t.kind)}</small></button>`).join('') || '<p class="coverage-note">没有已配置的表。</p>';
  if(!inspectedTable&&items.length)inspectTable(items[0].name);
}
async function inspectTable(name) {
  inspectedTable=name;renderTables();$('table-info').innerHTML=queryEmpty('读取表信息','正在读取当前表头…',true);
  const local=state.tables.find(t=>t.name===name);
  if(local){
    $('table-info').innerHTML=`<div class="binding-name">${h(name)}</div><p>${Number(local.rows).toLocaleString()} 行 · ${local.files.length} 个文件 · ${bytes(local.bytes)}</p><h3>Schema</h3><div class="table-wrap"><table><thead><tr><th>字段</th><th>类型</th><th>可空</th></tr></thead><tbody>${local.columns.map(c=>`<tr><td>${h(c.name)}</td><td>${h(c.type)}</td><td>${c.nullable?'是':'否'}</td></tr>`).join('')}</tbody></table></div><h3>文件 Location</h3>${local.files.map(f=>`<pre>${h(f)}</pre>`).join('')}<p class="coverage-note">本地注册文件未提供分区规则与快照。</p>`;return;
  }
  try{
    const b=await api('/api/catalog/resolve',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({table:name})});
    if(inspectedTable!==name)return;
    $('table-info').innerHTML=bindingCard(b,'当前表头')+renderLayout(b)+`<h3>Schema</h3><div class="table-wrap"><table><thead><tr><th>字段 ID</th><th>字段</th><th>类型</th><th>可空</th></tr></thead><tbody>${b.mapping.fields.map(f=>`<tr><td>${h(f.field_id)}</td><td>${h(f.name)}</td><td>${h(f.type)}</td><td>${f.nullable?'是':'否'}</td></tr>`).join('')}</tbody></table></div><p class="coverage-note">表分区/分桶属于持久存储布局；SQL 的计算分区属于本次执行，两者相互独立。布局与表头按同一 metadata 版本读取。</p>`;
  }catch(e){if(inspectedTable===name)$('table-info').innerHTML=`<pre>${h(e.message)}</pre>`;}
}
function renderLayout(binding) {
  const layout=binding.layout;
  if(!layout)return `<h3>数据布局</h3><p class="coverage-note">布局信息不可用：${h(binding.layout_error || '服务未提供')}</p>`;
  const current=layout.specs.find(s=>s.id===layout.default_spec_id);
  const fields=current?.fields || [];
  const bucket=fields.filter(f=>/^bucket\[/.test(f.transform));
  const other=fields.filter(f=>f.transform!=='void'&&!/^bucket\[/.test(f.transform));
  const name=id=>binding.mapping.fields.find(f=>f.field_id===id)?.name || '字段 ID '+id;
  const layoutName=!current?'当前分区规则未知':fields.every(f=>f.transform==='void')?'未分区、未分桶':`${other.length?'按字段/变换分区':''}${other.length&&bucket.length?' · ':''}${bucket.length?'包含分桶':''}`;
  const specs=layout.specs.map(spec=>{
    const rows=spec.fields.map(f=>`<tr><td>${h(name(f.source_id))}</td><td>${h(f.name)}</td><td>${h(f.transform)}</td></tr>`).join('');
    const content=rows?`<div class="table-wrap"><table><thead><tr><th>源字段</th><th>分区字段</th><th>变换 / 分桶</th></tr></thead><tbody>${rows}</tbody></table></div>`:'<p class="coverage-note">无分区字段，无分桶规则。</p>';
    return `<details class="task-stage" ${spec.id===layout.default_spec_id?'open':''}><summary>Spec ${spec.id}${spec.id===layout.default_spec_id?' · 当前规则':' · 历史规则'}</summary>${content}</details>`;
  }).join('');
  return `<h3>分区与分桶规则</h3><div class="binding-heading"><strong>${h(layoutName)}</strong><span>当前 Spec ${layout.default_spec_id}</span></div>${specs}`;
}
function compactionLabel(q) {
  return q.compaction?.automatic ? '自动合并' : '手动合并';
}
function renderMonitoring() {
  if (!state) return;
  const jobs=(state.executions || []).filter(q=>q.compaction && ['queued','running'].includes(q.status));
  const monitor=state.compaction;
  const summary=monitor?`<div class="query-meta"><span>待检查表 ${h(monitor.pending_tables ?? '未采集')}</span><span>等待派发 ${h(monitor.queued)}</span><span>运行中 ${h(monitor.running)}</span><span>后台槽位 ${h(monitor.reserved_slots)} / ${h(monitor.slot_limit)}</span></div>`:'';
  const omitted=monitor && monitor.queued+monitor.running>jobs.length
    ? '<p class="coverage-note">部分在途合并超出近期执行记录窗口。</p>' : '';
  $('compaction-monitor').innerHTML=summary+omitted+(jobs.length
    ? `<div class="table-wrap"><table><thead><tr><th>目标表</th><th>触发</th><th>状态</th><th>阶段</th><th>耗时</th></tr></thead><tbody>${jobs.map(q=>`<tr><td><button class="text-button" data-execution="${h(q.id)}">${h(q.compaction.source)}</button></td><td>${compactionLabel(q)}</td><td>${badge(q.status)}</td><td>${h(q.phase || '—')}</td><td>${duration(elapsed(q))}</td></tr>`).join('')}</tbody></table></div>`
    : queryEmpty('近期执行中没有在途合并',''));
}
function renderExecutions() {
  if(!state)return;
  const jobs=state.executions || [];
  $('execution-list').innerHTML=jobs.length?`<div class="table-wrap"><table><thead><tr><th>查询</th><th>SQL</th><th>状态</th><th>master 运行耗时</th></tr></thead><tbody>${jobs.map(q=>`<tr><td><button class="text-button" data-execution="${h(q.id)}">${h(q.id.slice(0,8))}</button></td><td>${q.compaction?`<strong>${compactionLabel(q)}</strong> · `:''}${h(q.sql)}</td><td>${badge(q.status)}</td><td>${duration(elapsed(q))}</td></tr>`).join('')}</tbody></table></div>`:queryEmpty('暂无计算执行','在 SQL 页面执行查询后查看。EXPLAIN 不产生任务。');
  if(!inspectedExecution)$('execution-info').innerHTML=queryEmpty('选择一次执行','查看 Stage、Task 与 Worker 分配。');
}
async function inspectExecution(id) {
  inspectedExecution=id;const version=++executionVersion;setView('execution');$('execution-info').innerHTML=queryEmpty('读取执行详情','正在加载…',true);
  try{const q=await api('/api/executions/'+id);if(version!==executionVersion)return;executionDetail=q;renderExecution();}catch(e){if(version===executionVersion)$('execution-info').innerHTML=`<pre>${h(e.message)}</pre>`;}
}
function renderExecution() {
  const q=executionDetail;if(!q)return;
  const rewrite=q.compaction?`<div class="query-meta"><strong>${compactionLabel(q)}</strong><span>${h(q.sql)}</span><code>${h(q.compaction.operation_id)}</code></div>`:'';
  const tasks=new Set(q.attempts.map(a=>a.identity.replace(/-attempt-\d+$/,'')));
  const selectedTasks=new Set(q.attempts.filter(a=>a.state==='selected').map(a=>a.identity.replace(/-attempt-\d+$/,'')));
  const planned=q.planned_tasks ?? (q.stages.some(s=>s.tasks==null)?'未知':q.stages.reduce((n,s)=>n+s.tasks,0));
  $('execution-info').innerHTML=`${rewrite}<div class="query-meta"><code>${h(q.id)}</code>${badge(q.status)}<span>${selectedTasks.size} / ${planned} Task 已选中输出 · ${q.attempts.length} Attempt · ${q.attempts.length-tasks.size} 次额外尝试</span></div>${renderPlan(q)}<h3 class="section-heading">Stage / Task / Attempt</h3>${q.stages.map(s=>`<details class="task-stage" open><summary>Stage ${s.id} · ${h(s.operation)} · ${s.tasks ?? '未知'} Task · 上游 ${s.parents.length?h(s.parents.join(', ')):'无'}</summary><div class="table-wrap"><table><thead><tr><th>Task</th><th>Attempt / 执行轮次</th><th>Worker 地址</th><th>开始</th><th>结束 / 截止</th><th>总耗时 / 来源</th><th>最后状态</th><th>说明</th></tr></thead><tbody>${q.attempts.filter(a=>a.identity.startsWith('stage-'+s.id+'-')).map(a=>`<tr><td>${h(a.identity.match(/task-(\d+)/)?.[1])}</td><td>${h(a.identity.match(/attempt-(\d+)/)?.[1])} / ${h(a.stage_round ?? '未知')}</td><td>${h(a.worker)}</td><td>${a.started_at?taskClock(a.started_at):'—'}</td><td>${a.finished_at?taskClock(a.finished_at):'—'}</td><td>${duration(a.elapsed_seconds)}${a.started_at&&!a.finished_at?' · 进行中':''}<small>${a.clock_source==='master'?'Master 观测':'未采集'}</small></td><td>${h(a.state)}</td><td>${h(a.detail || '—')}</td></tr>`).join('') || '<tr><td colspan="8">尚无 Attempt 记录</td></tr>'}</tbody></table></div></details>`).join('')}<p class="coverage-note">Master 观测含准入后排队、执行与通信，不能等同于 Worker 内部执行时间；失联时的截止不代表远端进程已停止。旧记录缺少计时则显示未采集。</p><p class="coverage-note">${h(q.observation_note || '')}</p><details class="raw-plan"><summary>执行日志</summary>${renderLogs(q)}</details>`;
}
document.addEventListener('click',event=>{
  const table=event.target.closest('[data-inspect-table]');if(table)inspectTable(table.dataset.inspectTable);
  const execution=event.target.closest('[data-execution]');if(execution)inspectExecution(execution.dataset.execution);
});
$('table-refresh').addEventListener('click',()=>{if(inspectedTable)inspectTable(inspectedTable);});
$('table-query').addEventListener('click',async()=>{
  if(!inspectedTable)return;
  const source=state.catalogs.some(t=>t.name===inspectedTable)?inspectedTable:'';
  $('catalog').value=source?source.split('.')[0]:'';directoryTables($('catalog').value);$('catalog-table').value=source;
  try{await chooseSource(source);if(!source){$('sql').value='SELECT * FROM '+identifier(inspectedTable)+';';lineNumbers();}setView('workbench');}catch(e){notify(e.message);}
});
$('execution-sql').addEventListener('click',()=>{if(inspectedExecution)executionDetail?.sql_query_id?loadQuery(executionDetail.sql_query_id,true).catch(e=>notify(e.message)):notify('这条查询来自其他客户端，未采集其 SQL 文本与结果。');});
$('open-execution').addEventListener('click',()=>{if(detail?.execution_id)inspectExecution(detail.execution_id);else{setView('execution');notify(detail?.mode==='execute'?'执行身份尚未关联，请在执行列表查看。':'EXPLAIN 仅编译，不产生计算执行。');}});
