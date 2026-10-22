'use strict';
const $ = id => document.getElementById(id);
const h = value => String(value ?? '').replace(/[&<>"']/g, c => ({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c]));
const labels = {queued:'等待执行',planning:'正在规划',running:'执行中',succeeded:'已完成',failed:'执行失败',interrupted:'已中断'};
const busy = status => ['queued','planning','running'].includes(status);
let state = null, selected = null, detail = null, activeTab = 'result', activeView = 'workbench';
let selectedSource = '', currentBinding = null, resolveVersion = 0;
let polling = false, submitting = false, dirty = false, lastDetail = '', schemaReady = false, connectionLost = false;
const bytes = n => {if(n == null)return '未知'; if(n<1000)return n+' B'; const u=['kB','MB','GB','TB']; let x=n/1000,i=0;while(x>=1000&&i<u.length-1){x/=1000;i++;}return x.toLocaleString('en-US',{maximumFractionDigits:x<10?2:1})+' '+u[i];};
const duration = seconds => seconds==null?'—':seconds<1?Math.round(seconds*1000)+' ms':seconds.toFixed(2)+' s';
const elapsed = job => !job?.started_at ? null : (job.finished_at || Date.now()/1000)-job.started_at;
const clock = seconds => new Date(seconds*1000).toLocaleTimeString('zh-CN',{hour12:false});
const badge = status => `<span class="status-badge ${h(status || 'neutral')}">${h(labels[status] || '尚未提交')}</span>`;
const dot = status => status==='failed'||status==='interrupted'?'offline-dot':busy(status)?'pending-dot':'';
function notify(text) {$('notice').hidden=!text;$('notice').textContent=text;}
async function api(path, options={}) {
  const response = await fetch(path,{cache:'no-store',...options});
  const body = await response.json();
  if(!response.ok)throw new Error(body.error || '请求失败');
  return body;
}
function setView(view) {
  activeView=view;
  const titles={workbench:['SQL 工作台','从一条 SQL 开始，观察计划如何成为真实的分布式执行。'],history:['执行历史','回看本次会话的 SQL、结果与每一次执行。'],resources:['集群资源','观察 Worker 的执行槽位、配置预算和实测资源。']};
  ['workbench','history','resources'].forEach(v=>$(v+'-view').hidden=v!==view);
  document.querySelectorAll('[data-view]').forEach(b=>b.classList.toggle('active',b.dataset.view===view));
  $('page-title').textContent=titles[view][0];$('breadcrumb-title').textContent=titles[view][0];$('page-subtitle').textContent=titles[view][1];
  if(view==='history')renderHistory();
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
  const pg=$('frontend').value==='pg';
  const table=state?.tables.find(t=>t.name==='orders') || state?.tables[0];
  const m=currentBinding?.mapping;
  const source=selectedSource ? (m?identifier(m.pg_schema)+'.'+identifier(m.pg_relation):'"'+selectedSource.split('.').slice(0,2).join('.')+'".'+identifier(selectedSource.split('.').at(-1))) : pg?'p01.catalog_orders':identifier(table?.name || 'orders');
  const types={int64:'BIGINT',int32:'INTEGER',text:'VARCHAR',boolean:'BOOLEAN',date:'DATE'};
  const columns=selectedSource ? (m?.fields.map(f=>({...f,type:types[f.type]})) || []) : table?.columns || [{name:'id'},{name:'amount'}];
  const key=columns.find(c=>c.name==='id') || columns.find(c=>c.name==='user_id') || columns.find(c=>c.name==='key') || columns[0];
  const amount=columns.find(c=>c.name==='amount' && /^(BIGINT|INTEGER|DECIMAL)/.test(c.type || 'BIGINT')) || (selectedSource?columns.find(c=>/^(BIGINT|INTEGER)/.test(c.type)):null);
  const aggregate=amount?`SUM(${identifier(amount.name)})`:'COUNT(*)';
  const filter=key && /^(BIGINT|INTEGER)/.test(key.type || 'INTEGER')?`\nWHERE ${identifier(key.name)} ${selectedSource?'IS NOT NULL':'> 10'}`:'';
  if(kind==='scan')return `SELECT ${columns.slice(0,3).map(c=>identifier(c.name)).join(', ')}\nFROM ${source};`;
  if(!columns.length)return `SELECT *\nFROM ${source};`;
  if(pg && (kind==='group' || kind==='multi')) {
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
function updateSourceHint() {
  const pg=$('frontend').value==='pg';
  const dynamic=Boolean(selectedSource);
  $('frontend').disabled=dynamic;
  document.querySelector('#frontend option[value="pg"]').disabled=dynamic?!state?.catalog_pg_available:!state?.pg_available;
  document.querySelector('#frontend option[value="pg"]').textContent=dynamic?'PG 动态目录表':'PG 固定测试表';
  $('source-hint').textContent=dynamic?`目录表：${selectedSource} · 每次提交重新解析表头并固定快照 · 单字段分组 / 多聚合 / HAVING`:pg?'PG 测试表：p01.catalog_orders · 单字段分组 / 多聚合 / HAVING · 固定五字段映射':`已注册表：${state?.tables.map(t=>t.name).join('、') || '—'} · ⌘ / Ctrl + Enter 执行`;
  $('strategy').disabled=pg;
  if(pg)$('strategy').value='shuffle';
  document.querySelector('#example option[value="group"]').disabled=false;
  document.querySelector('#example option[value="multi"]').disabled=!pg;
}
function bindingCard(binding,title) {
  if(!binding)return '';
  const s=binding.snapshot, external=binding.kind==='iceberg';
  return `<div class="binding-heading"><strong>${h(title)}</strong><span class="source-tag ${external?'external':''}">${external?'外部 · 只读':'自有表'}</span></div><div class="binding-name">${h(binding.source)}</div><dl class="binding-grid"><div><dt>表 UUID</dt><dd>${h(s.table_id)}</dd></div><div><dt>快照 ID</dt><dd>${h(s.snapshot_id)}${s.snapshot_id==='0'?' · 空表':''}</dd></div><div><dt>${external?'挂载版本':'Catalog revision'}</dt><dd>${h(s.catalog_revision)}</dd></div><div><dt>数据位置</dt><dd>${h(binding.storage)}</dd></div></dl><details class="metadata-location"><summary>元信息位置</summary><code>${h(s.metadata_uri)}</code></details>`;
}
function renderCurrentSource() {
  if(!selectedSource){$('current-source').innerHTML='<span class="muted">本地 Parquet 注册 · 沿用原生 SQL 与演示 PG 入口</span>';return;}
  if(!currentBinding){$('current-source').innerHTML='<span class="muted">正在解析表信息；解析失败时请刷新，不会回退到其他数据源。</span>';return;}
  const types={int64:'BIGINT',int32:'INTEGER',text:'VARCHAR',boolean:'BOOLEAN',date:'DATE'};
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
  if(source)$('frontend').value='pg';
  else if(!state.pg_available)$('frontend').value='native';
  $('refresh-source').disabled=!source;updateSourceHint();renderCurrentSource();
  if(source)await resolveSource(source);
  if(replaceSQL){$('sql').value=sample();dirty=true;lineNumbers();}
}
function directoryTables(catalog) {
  $('catalog-table').innerHTML=catalog ? state.catalogs.filter(t=>t.catalog===catalog).map(t=>`<option value="${h(t.name)}">${h(t.namespace+'.'+t.table)}</option>`).join('') : '<option value="">本地已注册表</option>';
  $('catalog-table').disabled=!catalog;
}
function renderSchema() {

  if(schemaReady || !state)return;
  schemaReady=true;
  $('sources').innerHTML=state.tables.map(t=>`<details class="dataset" open><summary>${h(t.name)}</summary><small>${Number(t.rows).toLocaleString()} 行 · ${t.files.length} 个文件</small><div class="schema-list">${t.columns.map(c=>`<div class="schema-field"><span>↳</span><span>${h(c.name)}</span><span>${h(c.type)}</span></div>`).join('')}</div></details>`).join('');
  $('sources').innerHTML+=state.catalogs.map(t=>`<button class="catalog-source" data-source="${h(t.name)}"><span>${t.kind==='internal'?'自有':'外部 · 只读'}</span><strong>${h(t.name)}</strong></button>`).join('');
  $('source-count').textContent=state.tables.length+state.catalogs.length;
  const catalogs=[...new Set(state.catalogs.map(t=>t.catalog))];
  $('catalog').innerHTML=(state.tables.length?'<option value="">本地文件</option>':'')+catalogs.map(c=>`<option value="${h(c)}">${h(c)} · ${state.catalogs.find(t=>t.catalog===c).kind==='internal'?'自有目录':'外部 Iceberg'}</option>`).join('');
  directoryTables($('catalog').value);
  if(!state.tables.length){chooseSource($('catalog-table').value).catch(e=>notify(e.message));}else{$('refresh-source').disabled=true;renderCurrentSource();}
  $('session-label').textContent=state.catalogs.length?'CATALOG · '+state.catalogs.length+' TABLES':state.demo?'DEMO · 20,000 ROWS':'CUSTOM DATA';
  $('workspace-path').textContent=state.workspace;
  document.querySelector('#frontend option[value="pg"]').disabled=!state.pg_available;
  document.querySelector('#frontend option[value="pg"]').title=state.pg_available?'真实 PG 17.4，固定五字段表':'需私有 PG 17.4 和匹配的 orders 表';
  if(!dirty){$('sql').value=sample();lineNumbers();}
  updateSourceHint();
}
function renderMetrics() {
  if(!state)return;
  const nodes=state.workers, online=nodes.filter(n=>n.online), sampled=nodes.length>0;
  const slots=online.reduce((a,n)=>a+(n.slots || 0),0), running=online.reduce((a,n)=>a+(n.running || 0)+(n.queued || 0),0);
  const latest=state.queries.find(q=>q.finished_at && q.mode==='execute' && q.status==='succeeded');
  const metrics=[['在线 Worker',sampled?online.length:'—',`/ ${state.worker_count}`,sampled?'实时节点状态':'正在获取节点状态','▦'],['执行槽位',sampled?running:'—',`/ ${sampled?slots:'—'}`,sampled?'运行与排队 / 在线槽位':'正在读取执行容量','▥'],['已提交查询',state.queries.length,'','包含执行与计划预览','⌘'],['最近成功耗时',latest?duration(elapsed(latest)):'—','','包含规划、启动与结果预览','◷']];
  $('metrics').innerHTML=metrics.map(([label,value,unit,note,icon])=>`<article class="metric"><div class="metric-label">${h(label)}</div><span class="metric-icon">${icon}</span><div class="metric-value">${h(value)}<small>${h(unit)}</small></div><div class="metric-note">${h(note)}</div></article>`).join('');
}
function workerCard(node,index,full=false) {
  const known=node.online, slots=known?node.slots:0, used=known?(node.running+node.queued):0;
  const field=(label,value)=>`<div><div class="worker-value-label">${label}</div><div class="worker-value">${h(value)}</div></div>`;
  return `<article class="worker-card"><div class="worker-heading"><span><span class="node-icon">▤</span>Worker ${String(index+1).padStart(2,'0')}</span><span class="worker-online ${known?'':'offline'}">${known?'● 在线':'○ 不可达'}</span></div><div class="worker-address">${h(node.endpoint)}</div><div class="worker-values">${field('DuckDB 预算',bytes(node.memory_budget))}${field('任务线程预算',node.thread_budget ?? '未知')}${field('进程 RSS',bytes(node.rss_bytes))}${field('CPU · 进程平均',node.cpu_percent==null?'未知':node.cpu_percent.toFixed(1)+'%')}</div><div class="slot-line">${Array.from({length:slots},(_,i)=>`<span class="slot-square ${i<used?'filled':''}"></span>`).join('')}<small>${known?`${used} / ${slots} 槽占用`:'容量未知'}</small></div>${full?`<p class="page-footnote">${node.owned?'本会话启动':'外部 Worker'} · ${node.sampled_at?clock(node.sampled_at):'—'} 更新</p>`:''}</article>`;
}
function renderWorkers() {
  if(!state)return;
  const nodes=state.workers;
  $('compact-workers').innerHTML=nodes.length?nodes.map((n,i)=>workerCard(n,i)).join(''):'<div class="loading-note">正在读取 Worker 状态…</div>';
  $('resource-workers').innerHTML=nodes.map((n,i)=>workerCard(n,i,true)).join('');
  $('telemetry').innerHTML=nodes.length?`<div class="table-wrap"><table><thead><tr><th>WORKER</th><th>完成 Attempt</th><th>执行次数</th><th>任务累计耗时</th><th>源数据拉取</th><th>Exchange 拉取</th><th>发送字节</th></tr></thead><tbody>${nodes.map((n,i)=>{const s=n.stats || {};return `<tr><td>Worker ${i+1}</td><td>${s.completed_attempts ?? '—'}</td><td>${s.executions ?? '—'}</td><td>${s.task_execute_ns==null?'—':duration(s.task_execute_ns/1e9)}</td><td>${s.source_bytes==null?'—':bytes(s.source_bytes)}</td><td>${s.exchange_bytes==null?'—':bytes(s.exchange_bytes)}</td><td>${s.bytes_sent==null?'—':bytes(s.bytes_sent)}</td></tr>`;}).join('')}</tbody></table></div>`:'<div class="loading-note">正在等待采样…</div>';
}
function renderHistory() {
  if(!state)return;
  const filter=$('history-filter').value;
  const jobs=state.queries.filter(q=>filter==='all' || (filter==='running'?busy(q.status):q.status===filter));
  $('history-count').textContent=state.queries.length;
  $('recent').innerHTML=state.queries.slice(0,5).map(q=>`<button class="recent-query" data-query="${q.id}" title="${h(q.sql)}"><span class="tiny-dot ${dot(q.status)}"></span><span>${h(q.sql.replace(/\s+/g,' '))}</span></button>`).join('') || '<p class="muted">还没有执行记录</p>';
  $('history-table').innerHTML=jobs.length?`<div class="table-wrap"><table><thead><tr><th>SQL</th><th>状态</th><th>入口 / 操作</th><th>提交时间</th><th>耗时</th></tr></thead><tbody>${jobs.map(q=>`<tr class="history-row" data-query="${q.id}" tabindex="0"><td>${h(q.sql.replace(/\s+/g,' '))}</td><td>${badge(q.status)}</td><td>${q.frontend==='pg'?'PG':'原生'} / ${q.mode==='explain'?'计划':'执行'}</td><td>${clock(q.created_at)}</td><td>${duration(elapsed(q))}</td></tr>`).join('')}</tbody></table></div>`:'<div class="empty-state"><div class="empty-symbol">◷</div><h3>还没有匹配的查询</h3><p>提交的 SQL 与计划预览都会保存在当前会话中。</p></div>';
}
function queryEmpty(title,description,spinner=false) {return `<div class="empty-state">${spinner?'<div class="spinner"></div>':'<div class="empty-symbol">⌁</div>'}<h3>${h(title)}</h3><p>${h(description)}</p></div>`;}
function renderResult(q) {
  if(q.result) {
    const r=q.result;
    return `<div class="result-toolbar"><span>${h(r.row_count)} 行 · ${r.columns.length} 列 · ${bytes(r.bytes)}${r.truncated?' · 仅预览前 100 行':''}</span><a href="/api/queries/${q.id}/result" download>↓ 下载完整 Parquet</a></div><div class="table-wrap"><table><thead><tr><th>#</th>${r.columns.map(c=>`<th>${h(c.name)}<small>${h(c.type)}</small></th>`).join('')}</tr></thead><tbody>${r.rows.map((row,i)=>`<tr><td>${i+1}</td>${row.map(v=>`<td class="${v===null?'null':''}" title="${h(v===null?'NULL':v)}">${h(v===null?'NULL':typeof v==='boolean'?String(v):v)}</td>`).join('')}</tr>`).join('')}</tbody></table></div>${r.rows.length?'':'<div class="loading-note">查询成功，结果为空。</div>'}<div class="result-toolbar"><span>整数与 DECIMAL 精确展示 · 未指定排序时行序未定义</span><span>${r.truncated?'结果已截断':'已展示全部结果'}</span></div>`;
  }
  if(q.status==='failed'||q.status==='interrupted')return `<div class="error-panel"><h3>${h(labels[q.status])}</h3><pre>${h(q.error)}</pre><p class="muted">没有发布成功结果。任务日志保留完整执行信息。</p></div>`;
  if(q.mode==='execute'&&q.status==='succeeded'&&!q.result)return `<div class="error-panel"><h3>查询已完成，结果预览不可用</h3><pre>${h(q.preview_error || '无法读取预览')}</pre><a class="button secondary" href="/api/queries/${q.id}/result" download>下载完整 Parquet</a></div>`;
  if(q.mode==='explain'&&q.status==='succeeded')return queryEmpty('计划预览已完成','本次没有提交执行任务。切换到「执行计划」查看 Stage 图。');
  return queryEmpty(labels[q.status] || '等待查询','页面会自动更新状态，关闭页面不会停止正在执行的查询。',busy(q.status));
}
function renderPlan(q) {
  const failure=(q.status==='failed'||q.status==='interrupted')?`<div class="error-panel"><h3>${h(labels[q.status])}</h3><pre>${h(q.error)}</pre></div>`:'';
  if(!q.plan || !q.stages.length)return failure || queryEmpty('正在等待执行计划','完成绑定与规划后，Stage 图会自动显示。',busy(q.status));
  const operations={partial_sum:'局部聚合',final_sum:'最终聚合',partition_rows:'分区扫描',inner_join:'Inner Join',scan_project:'扫描 / 计算',hash_project:'哈希分区 / 计算',join_project:'连接 / 投影',write_table:'写表',broadcast_rows:'广播分发'};
  const cards=q.stages.map((stage,i)=>{
    const success=new Set(q.attempts.filter(a=>a.state==='selected'&&a.identity.startsWith('stage-'+stage.id+'-')).map(a=>a.identity.replace(/-attempt-\d+$/,''))).size;
    const arrow=i?`<span class="stage-arrow" aria-hidden="true">${stage.parents.length?'→':'+'}</span>`:'';
    return arrow+`<article class="stage-card"><div class="stage-top"><span>STAGE ${stage.id}</span><span>${q.plan_origin==='execution'?`${success}/${stage.tasks}`:'预览'}</span></div><h4>${h(operations[stage.operation] || stage.operation)}</h4><p>${stage.tasks} 个任务 · ${stage.parents.length?'上游 Stage '+stage.parents.join(', '):'源数据输入'}</p><code title="${h(stage.sql)}">${h(stage.sql)}</code></article>`;
  }).join('');
  return `${failure}<div class="plan-caption">${q.plan_origin==='execution'?'实际执行计划 · 完成数按最终选中的任务统计':'执行前计划预览 · 未提交到 Worker'}</div><div class="stage-graph" aria-label="Stage 依赖图">${cards}</div><details class="raw-plan"><summary>查看原始逻辑 / 物理计划</summary><pre>${h(q.plan)}</pre></details>`;
}
function renderLogs(q) {
  const rows=q.attempts.map(a=>`<tr><td>${h(a.identity)}</td><td>${h(a.worker)}</td><td>${h(a.state)}</td><td title="${h(a.detail)}">${h(a.detail || '—')}</td></tr>`).join('');
  return `${rows?`<div class="table-wrap"><table><thead><tr><th>ATTEMPT</th><th>WORKER</th><th>最后状态</th><th>说明</th></tr></thead><tbody>${rows}</tbody></table></div>`:''}<pre>${h(q.logs || q.error || (q.mode==='explain'?'仅预览计划，未生成 Worker Attempt 日志。':'正在等待执行日志…'))}</pre>`;
}
function renderStatistics(q) {
  const t=q.timings;
  if(!t)return queryEmpty('尚无已完成的执行统计',q.mode==='explain'?'本次只查看计划，没有执行统计。':'查询成功后显示阶段耗时与有效输出统计。',busy(q.status));
  const phases=[['初始化','setup_ns'],['阶段执行','stages_ns'],['结果取回','final_fetch_ns'],['最终发布','finish_ns'],['清理','cleanup_ns']];
  return `<div class="stat-grid"><div class="stat-box"><small>控制台端到端</small><strong>${duration(elapsed(q))}</strong></div><div class="stat-box"><small>Coordinator 执行</small><strong>${duration(t.total_ns/1e9)}</strong></div><div class="stat-box"><small>结果行数</small><strong>${h(q.result?.row_count ?? '—')}</strong></div></div><div class="phase-chart">${phases.map(([label,key])=>`<div class="phase"><span>${label}</span><progress class="phase-track" value="${Number(t[key] || 0)}" max="${Number(t.total_ns || 1)}" aria-label="${label}"></progress><span>${duration((t[key] || 0)/1e9)}</span></div>`).join('')}</div><p class="page-footnote result-toolbar">端到端含规划、进程启动和预览；阶段耗时是墙钟时间，不代表纯计算或纯存储耗时。</p><details class="raw-plan"><summary>有效 Stage 分区统计（行数 / 存储字节）</summary><pre>${h(q.stage_statistics || '未生成阶段诊断。查询结果仍可能有效。')}</pre></details>`;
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
  $('query-meta').innerHTML=`<span><code>${h(q.id.slice(0,8))}</code> · ${q.source?'PG 目录表':q.frontend==='pg'?'PG 固定表':'原生 SQL'} · ${q.mode==='explain'?'EXPLAIN':'执行'} · ${q.partitions} 分区</span><span>${clock(q.created_at)} · ${duration(elapsed(q))}</span>`;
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
    $('sql').value=q.sql;$('frontend').value=q.frontend;$('partitions').value=q.partitions;$('strategy').value=q.strategy;dirty=true;lineNumbers();updateSourceHint();setView('workbench');setTab(q.mode==='explain'?'plan':'result');}
  renderDetail();
}
async function submit(mode) {
  if(submitting)return;
  const sql=$('sql').value;
  if(!sql.trim()){notify('请先输入 SQL。');$('sql').focus();return;}
  submitting=true;$('explain').disabled=true;$('execute').disabled=true;notify('');
  try{
    const source=selectedSource;
    const binding=source?await resolveSource(source):null;
    const q=await api('/api/queries',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({sql,mode,source,binding_id:binding?.id,frontend:$('frontend').value,partitions:Number($('partitions').value),strategy:$('strategy').value})});
    selected=q.id;detail={...q,attempts:[],stages:[]};lastDetail='';setTab(mode==='explain'?'plan':'result');setView('workbench');renderDetail();await poll();
  }catch(error){notify(error.message);}finally{submitting=false;$('explain').disabled=false;$('execute').disabled=false;}
}
async function poll() {
  if(polling)return;
  polling=true;
  try{
    const next=await api('/api/state');
    if(state && state.session!==next.session){selected=null;detail=null;lastDetail='';schemaReady=false;selectedSource='';currentBinding=null;resolveVersion++;renderDetail();}
    state={...next,catalogs:next.catalogs || []};
    if(connectionLost){notify('');connectionLost=false;}
    renderSchema();renderMetrics();renderWorkers();renderHistory();
    $('refresh-label').textContent='每 2 秒刷新';
    if(selected){
      const id=selected;const q=await api('/api/queries/'+id);
      if(selected===id){const serialized=JSON.stringify(q);if(serialized!==lastDetail || busy(q.status)){detail=q;lastDetail=serialized;renderDetail();}}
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
lineNumbers();poll();setInterval(poll,2000);

$('catalog').addEventListener('change',()=>{directoryTables($('catalog').value);chooseSource($('catalog-table').value).catch(e=>notify(e.message));});
$('catalog-table').addEventListener('change',()=>chooseSource($('catalog-table').value).catch(e=>notify(e.message)));
$('refresh-source').addEventListener('click',()=>resolveSource().then(()=>notify('')).catch(e=>notify(e.message)));
document.addEventListener('click',event=>{const button=event.target.closest('[data-source]');if(button){$('catalog').value=button.dataset.source.split('.')[0];directoryTables($('catalog').value);$('catalog-table').value=button.dataset.source;setView('workbench');chooseSource(button.dataset.source).catch(e=>notify(e.message));}});
