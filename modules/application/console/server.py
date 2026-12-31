#!/usr/bin/env python3
"""Local Web bridge to independently deployed resident lemo services."""
from pathlib import Path as _ModulePath
import sys as _module_sys
_module_root = _ModulePath(__file__).resolve().parents[3]
_module_sys.path.insert(0, str(_module_root / "modules/application/runtime"))

import argparse
from contextlib import contextmanager
import math
import os
import shutil
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
from pathlib import Path
import re
import signal
import threading
import time
from urllib.parse import urlsplit
import uuid
from concurrent.futures import ThreadPoolExecutor

import duckdb_client
from diagnostics import plan_summary, parse_plan, attempts
from retention import SessionWorkspace
from resident import result_csv, Catalog, PgLibrary, observations, members, source_catalogs, process_info

ROOT=Path(__file__).resolve().parents[3]
WEB=Path(__file__).parent/'web'
MAPPINGS_SQL="""SELECT n.nspname,c.relname,o.option_value
FROM pg_catalog.pg_foreign_table f
JOIN pg_catalog.pg_class c ON c.oid=f.ftrelid
JOIN pg_catalog.pg_namespace n ON n.oid=c.relnamespace
JOIN pg_catalog.pg_foreign_server s ON s.oid=f.ftserver
CROSS JOIN LATERAL pg_catalog.pg_options_to_table(f.ftoptions) o
WHERE s.srvname='lemo' AND o.option_name='source'
ORDER BY n.nspname,c.relname"""
PG_SETTINGS_SQL="""SELECT name, current_setting(name) FROM pg_catalog.pg_settings
WHERE name IN ('listen_addresses','unix_socket_directories','port','max_connections','shared_buffers',
    'statement_timeout','ssl','password_encryption','lemo.query_partitions','lemo.query_result_batch_rows','lemo.query_result_batch_bytes',
    'config_file','hba_file')"""


class Console:
    peers = ()
    pool = None

    def __init__(self,opts):
        self.opts=opts
        self.master=opts.master
        self.config=None
        self.pg=None
        self.peers=opts.duckdb_endpoints
        if opts.frontend_dir and not opts.deployment_info:
            self._load_frontend()
        self.catalog=Catalog(opts.catalog) if opts.catalog else None
        self.workspace=SessionWorkspace(opts.workspace_root)
        self.root=self.workspace.root
        self.retention_seconds=opts.result_retention_seconds
        self.cleanup_interval=opts.cleanup_interval_seconds
        self.cleanup_event=threading.Event();self.cleanup_error=''
        self.retiring={};self.downloads=0
        self.started=time.time();self.closed=threading.Event();self.lock=threading.RLock()
        self.jobs={};self.query_threads=[];self.cancels={};self.gate=threading.Semaphore(2)
        self.workers=[];self.services=[];self.catalogs=[];self.mappings=[];self.executions=[];self.source_catalogs=[];self.compaction=None
        self.pg_settings={};self.pg_auth_rules=[];self.catalog_settings=[]
        self.errors={};self.sampler=threading.Thread(target=self._sample_loop,daemon=True)
        self.sampler.start()
        self.cleaner=threading.Thread(target=self._cleanup_loop,name="console-cleaner",daemon=True)
        self.cleaner.start()

    def _load_frontend(self):
        root = self.opts.frontend_dir
        path = root/'conf/frontend.json'
        config = json.loads(path.read_text())
        if config.get('managed_socket'):
            config['socket'] = str(root/'tmp/socket')
        if config.get('version')!=1 or config.get('portal_abi')!=2:
            raise ValueError('Expected a resident Portal frontend deployment')
        if self.master and self.master!=config['master']:
            raise ValueError('Web master must match the resident frontend deployment')
        pg=PgLibrary(config['install'])
        self.master=config['master']
        self.config=config
        self.pg=pg

    def _frontend(self):
        if self.pg is None:
            self._load_frontend()
        connection=self.pg.connect(self.config)
        try:
            # Verify that this PG actually loaded lemo; do not mistake an ordinary PG for frontend.
            stats=connection.query('SELECT pg_catalog.lemo_execution_stats()')[0][0]
            match=re.search(r'(?:^| )postmaster_pid=([1-9][0-9]*)(?: |$)',stats)
            pid=int(match.group(1)) if match else None
            if connection.query('SHOW lemo.frontend_pg_master_endpoint')!=[[self.master]]:
                raise ValueError('frontend master differs from configured master')
            settings=dict(connection.query(PG_SETTINGS_SQL))
            rules=connection.query("""SELECT type, array_to_string(database, ', '),
                array_to_string(user_name, ', '), coalesce(address, ''), coalesce(netmask, ''), auth_method
                FROM pg_catalog.pg_hba_file_rules WHERE error IS NULL ORDER BY rule_number""")
            addresses=settings['listen_addresses']
            port=settings['port']
            endpoints=[]
            for address in addresses.split(','):
                address=address.strip()
                if not address:continue
                if address=='*':address='0.0.0.0'
                if address=='localhost':address='127.0.0.1'
                endpoints.append(('['+address+']' if ':' in address else address)+':'+port)
            return {'endpoint':', '.join(endpoints) or '未启用 TCP','pid':pid,'settings':settings,'auth_rules':rules,
                    'mappings':[{'schema':schema,'relation':relation,'source':source}
                    for schema,relation,source in connection.query(MAPPINGS_SQL)]}
        finally:connection.close()

    def _master(self):
        workers=members(self.master)
        def sample_pid(worker):
            if not worker['online']:return
            try:worker['pid']=process_info(worker['endpoint'],worker['incarnation'])
            except Exception as error:worker['pid_error']=str(error)[:256]
        if not self.opts.deployment_info:
            with ThreadPoolExecutor(max_workers=8) as pool:list(pool.map(sample_pid,workers))
        executions,compaction=observations(self.master,include_monitor=True)
        return workers,executions,source_catalogs(self.master) if self.catalog else [],compaction

    def _duckdb_services(self, services, errors):
        from resident import rpc
        try:
            incarnation = rpc(self.master, timeout=1).incarnation
        except Exception as error:
            errors['frontend'] = str(error)
            incarnation = None
        pools = set()
        with ThreadPoolExecutor(max_workers=8) as executor:
            probes = [(peer, executor.submit(duckdb_client.probe, peer, incarnation)) for peer in self.peers]
            for peer, future in probes:
                service = dict(role='frontend', protocol='DuckDB', endpoint=peer, pid=None, sampled_at=time.time())
                try:
                    pools.add(future.result())
                    service.update(state='在线', detail='DuckDB Frontend Ready')
                except Exception as error:
                    errors[peer] = str(error)[:256]
                    service.update(state='不可达 / 探测失败', detail=errors[peer])
                services.append(service)
        if len(pools) > 1:
            errors['frontend'] = 'DuckDB Frontend 副本配置不一致'
        return next(iter(pools)) if len(pools) == 1 else None

    def _sample(self):
        services=[];errors={}
        with ThreadPoolExecutor(max_workers=3) as pool:
            work=[('master',self.master,pool.submit(self._master))]
            if self.opts.frontend_dir:
                work.append(('frontend',None,pool.submit(self._frontend)))
            if self.catalog:
                work.append(('catalog',self.opts.catalog,pool.submit(self.catalog.inventory)))
            for role,endpoint,future in work:
                service={'role':role}
                if role=='frontend':
                    service['protocol']='PostgreSQL'
                try:
                    value=future.result()
                    pid=value['pid'] if role=='frontend' else None
                    if role!='frontend':
                        try:pid=process_info(endpoint)
                        except Exception:pass
                    with self.lock:
                        if role=='frontend':
                            self.mappings=value['mappings'];self.pg_settings=value['settings'];self.pg_auth_rules=value['auth_rules']
                            endpoint=value['endpoint']
                        elif role=='catalog':self.catalog_settings,self.catalogs=value
                        else:self.workers,self.executions,self.source_catalogs,self.compaction=value
                    if role=='master' and value[3] and value[3]['mode']=='independent':
                        monitor=value[3]
                        services.append({'role':'compaction','endpoint':endpoint,'pid':monitor['pid'],
                                         'state':'已禁用' if not monitor['enabled'] else ('已启动' if monitor['pid'] else '未启动')})
                    services.append({**service,'endpoint':endpoint,'state':'在线','pid':pid,'detail':'只读服务接口校验','sampled_at':time.time()})
                except Exception as error:
                    errors[role]=str(error)
                    services.append({**service,'endpoint':endpoint,'state':'不可达 / 探测失败','pid':None,'detail':str(error)[:256],'sampled_at':time.time()})
                    if role=='master':
                        with self.lock:
                            self.compaction=None
                            self.workers=[{**w,'online':False,'stale':True,'pid':None} for w in self.workers]
        pool = self._duckdb_services(services, errors) if self.peers else None
        with self.lock:
            self.services=services
            self.errors=errors
            self.pool=pool

    def _sample_loop(self):
        while not self.closed.is_set():
            self._sample()
            self.closed.wait(2)

    def summary(self,job):
        return {k:v for k,v in job.items() if k not in ('folder','preview','compile_plan','backend_pid','_deadline','_readers','_pending_close','_pool')}

    def _local_startup_config(self, role):
        if not self.opts.deployment_info:
            return {}
        status_dir = self.opts.deployment_info.parent
        directory = status_dir.parent.parent/role
        runtime = directory/'tmp'
        try:
            data=json.loads((runtime/(role+'.startup.json')).read_text())
            # Keep the Console's diagnostic response contract separate from instance input names.
            fields = {old: data[new] for old, new in NAMES['fields'][role].items() if new in data}
            return {**fields,'config_file':str(directory/'conf'/(role+'.conf'))}
        except (OSError, ValueError, TypeError):
            return {}

    def _relation(self, table):
        # Only the configured Master namespace can supply managed table names.
        if self.peers:
            mapping = self.opts.duckdb_namespace
            if (mapping and self.pool and table['catalog'] + '.' + table['namespace'] == mapping[1]
                    and re.fullmatch(r'[a-z0-9_]{1,63}', table['table'])):
                return dict(schema=mapping[0], relation=table['table'])
            return None
        sources = {r['source'] for r in self.source_catalogs
                   if r['endpoint'] == self.opts.catalog and r['table'] == table['name']}
        return next((m for m in self.mappings if m['source'] in sources), None)

    def state(self):
        deployment=None
        deployment_error=None
        if self.opts.deployment_info:
            try:
                deployment=json.loads(self.opts.deployment_info.read_text())
            except (OSError, ValueError) as error:
                deployment_error=str(error)
        with self.lock:
            mappings=list(self.mappings)
            tables=[]
            for table in self.catalogs:
                relation=self._relation(table)
                tables.append({**table,'sql_schema':relation['schema'] if relation else None,'sql_relation':relation['relation'] if relation else None})
            executions=[self._execution(q) for q in self.executions]
            online={service['role'] for service in self.services if service['state']=='在线'}
            if deployment:
                active={worker['endpoint'] for worker in self.workers if worker['online']}
                deployment['missing_workers']=(sorted(set(deployment['workers'])-active) if 'master' in online else None)
            frontend_config=self.config or {}
            start_config=(deployment or {}).get('configuration',{})
            worker_config=dict(start_config.get('workers',{}))
            local_worker=self._local_startup_config('worker')
            if local_worker:
                endpoint=local_worker['listen']
                worker_config[endpoint]={**worker_config.get(endpoint,{}),**local_worker}
            configuration={
                'duckdb':dict(endpoints=self.peers,namespace=self.opts.duckdb_namespace) if self.peers else None,
                'postgresql':{**{key:frontend_config.get(key) for key in ('postgres_version','portal_abi','master','user')},
                              'settings':self.pg_settings if 'frontend' in online else {},
                              'auth_rules':self.pg_auth_rules if 'frontend' in online else [],
                              'mappings':mappings if 'frontend' in online else []} if self.opts.frontend_dir else None,
                'master':{**start_config.get('master',{}),**self._local_startup_config('master'),'endpoint':self.master,
                          'sources':self.source_catalogs if 'master' in online else []},
                'catalog':{**start_config.get('catalog',{}),**self._local_startup_config('metadata'),'endpoint':self.opts.catalog,
                           'directories':self.catalog_settings if 'catalog' in online else []} if self.catalog else None,
                'workers':worker_config,
                'console':self._local_startup_config('console'),
            }
            return {'session':self.root.name,'workspace':str(self.root),'demo':False,'pg_available':bool(self.pg and 'frontend' in online),
                    'frontend':'duckdb' if self.peers else 'pg' if self.opts.frontend_dir else None,
                    'frontend_ready':bool(self.pool) if self.peers else 'frontend' in online,'catalog_configured':self.catalog is not None,
                    'deployment':deployment,'deployment_error':deployment_error,'catalog_pg_available':self.catalog is not None,
                    'configuration':configuration,
                    'tables':[],'catalogs':tables,'workers':list(self.workers),
                    'worker_count':len(self.workers),'started_at':self.started,'services':list(self.services),
                    'processes':[],'queries':[self.summary(j) for j in reversed(list(self.jobs.values()))
                                 if j.get('_deadline',float('inf'))>time.monotonic()],
                    'executions':executions,'compaction':self.compaction,'errors':{**self.errors,**({'cleanup':self.cleanup_error} if self.cleanup_error else {})},
                    'resident':True,'history_limit':16,'result_retention_seconds':self.retention_seconds}

    def resolve_table(self,request):
        if self.catalog is None:
            raise ValueError('未配置 Catalog')
        source=request.get('table')
        with self.lock:
            table=next((t for t in self.catalogs if t['name']==source),None)
            relation=self._relation(table) if table else None
        if not table:raise ValueError('请选择 Catalog 当前列出的表')
        binding=self.catalog.describe(source)
        binding['queryable']=bool(relation)
        if relation:
            binding['mapping'].update(pg_schema=relation['schema'],pg_relation=relation['relation'])
        return binding

    def submit(self,request):
        sql=request.get('sql');mode=request.get('mode','execute');query_partitions=request.get('query_partitions',2)
        if not isinstance(sql,str) or not sql.strip() or len(sql.encode())>65536 or '\0' in sql:
            raise ValueError('请输入单条 SQL（最大 64 KiB）')
        if mode not in ('execute','explain'):
            raise ValueError('无效的操作')
        if 'partitions' in request:
            raise ValueError('请使用 query_partitions')
        if type(query_partitions) is not int or not 1<=query_partitions<=4096:
            raise ValueError('query_partitions 必须是 1 到 4096 之间的整数')
        with self.lock:
            if self.closed.is_set():raise ValueError('Web 已停止')
            if not self.pool and self.pg is None:raise ValueError('frontend 尚未就绪')
            if sum(j['status'] in ('queued','planning','running') for j in self.jobs.values())>=8:
                raise ValueError('等待中的 SQL 已达 8 条')
            self.query_threads[:]=[thread for thread in self.query_threads if thread.is_alive()]
            identity=uuid.uuid4().hex;folder=self.root/identity;folder.mkdir()
            job={'id':identity,'sql':sql,'frontend':'duckdb' if self.peers else 'pg','mode':mode,'query_partitions':query_partitions,'strategy':'shuffle',
                 'status':'queued','created_at':time.time(),'started_at':None,'finished_at':None,'error':'',
                 'preview_error':'','source':request.get('source',''),'binding':None,'folder':folder,
                 'execution_id':None,'sqlstate':'','compile_plan':'','backend_pid':None}
            if self.peers:
                job['_pool']=self.pool
            self.jobs[identity]=job
            thread=threading.Thread(target=self._run,args=(job,),daemon=True);self.query_threads.append(thread);thread.start()
            return self.summary(job)

    def _set(self,job,**values):
        with self.lock:
            job.update(values)
            if values.get('status') in ('succeeded','failed','interrupted'):
                job['_deadline']=time.monotonic()+self.retention_seconds
                job['expires_at']=job['finished_at']+self.retention_seconds
            temporary=job['folder']/'query.json.tmp'
            temporary.write_text(json.dumps(self.summary(job),ensure_ascii=False))
            temporary.replace(job['folder']/'query.json')
        if values.get('status') in ('succeeded','failed','interrupted'):self.cleanup_event.set()

    def _associate(self,job):
        try:
            records=observations(self.master)
            with self.lock:
                self.executions=records
                matches=[q for q in records if q['id']==job.get('execution_id')]
                if matches:job['execution_id']=matches[0]['id']
        except Exception:
            pass  # Observation failure must not change a query's actual result.

    def _run_duckdb(self, job):
        deadline = time.monotonic() + 120
        def check():
            if self.closed.is_set():
                raise InterruptedError('Web 已停止')
            if time.monotonic() >= deadline:
                raise TimeoutError('SQL 执行超时')

        with duckdb_client.Replicas(self.peers, job['_pool']) as client:
            check()
            read = client.execute(job['sql'], self.closed, query_partitions=job['query_partitions'],
                                  explain=job['mode'] == 'explain')
            if read.HasField('explanation'):
                self._set(job, mode='explain', compile_plan=read.explanation)
                return
            if not read.query_id:
                raise ValueError('提交状态未知，未收到查询编号，未重放 SQL')
            try:
                if job['mode'] == 'explain':
                    raise ValueError('计划预览意外返回查询编号')
                self._set(job, execution_id=read.query_id, status='running')
                client.wait(read.query_id, check)
                preview = client.preview(read, check, math.ceil(self.retention_seconds * 1000))
            except Exception:
                try:
                    client.release(read.query_id, cancel=True)
                except Exception:
                    pass
                raise
            finally:
                self._associate(job)
            # A retained result must stay available for subsequent downloads.
            with self.lock:
                job['preview'] = preview

    def _run(self,job):
        connection=None;cancel=None
        terminal={}
        with self.gate:
            try:
                if self.closed.is_set():raise RuntimeError('Web 已停止')
                self._set(job,status='planning',started_at=time.time())
                if self.peers:
                    self._run_duckdb(job)
                    terminal=dict(status='succeeded',finished_at=time.time())
                    return
                connection=self.pg.connect(self.config);job['backend_pid']=connection.pid
                cancel=connection.lib.PQgetCancel(connection.handle)
                with self.lock:
                    if self.closed.is_set():raise RuntimeError('Web 已停止')
                    self.cancels[job['id']]=cancel
                connection.query('SET default_transaction_read_only=on')
                connection.query('SET statement_timeout=120000')
                connection.query('SET lemo.query_partitions='+str(job['query_partitions']))
                # Compile-only is also a capability gate: one supported business SELECT, no task submission.
                plan=connection.query('SELECT pg_catalog.lemo_compile($1)',(job['sql'],))[0][0]
                self._set(job,compile_plan=plan)
                if job['mode']=='execute':
                    self._set(job,status='running')
                    connection.query('SET lemo.console_result_retention_ms='+str(math.ceil(self.retention_seconds*1000)))
                    columns=[];preview=[];count=0;preview_bytes=0
                    for fields,rows in connection.execute(job['sql']):
                        if not columns and fields:columns=fields
                        for row in rows:
                            count+=1
                            if len(preview)<100 and preview_bytes<=1024*1024:
                                preview_bytes+=len(json.dumps(row,ensure_ascii=False).encode())
                                if preview_bytes<=1024*1024:preview.append(row)
                    identity=connection.query("SELECT current_setting('lemo.session_last_query_id',true)")[0][0]
                    if not identity:raise ValueError('未取得查询结果 ID')
                    with self.lock:
                        job['execution_id']=identity
                        job['preview']={'columns':columns,'rows':preview,'row_count':str(count),'limit':100,
                                        'truncated':count>len(preview),'format':'csv'}
                terminal=dict(status='succeeded',finished_at=time.time())
            except Exception as error:
                terminal=dict(status='interrupted' if self.closed.is_set() else 'failed',finished_at=time.time(),
                              error=str(error)[-8192:],sqlstate=getattr(error,'sqlstate',''))
            finally:
                if connection:
                    # PG exposes the confirmed master ID; never infer it from PID or time.
                    if job['mode']=='execute' and not job['execution_id']:
                        try:
                            identity=connection.query("SELECT current_setting('lemo.session_last_query_id',true)")[0][0]
                            if identity:
                                with self.lock:job['execution_id']=identity
                        except Exception:pass
                    if job['execution_id']:self._associate(job)
                    with self.lock:self.cancels.pop(job['id'],None)
                    if cancel:connection.lib.PQfreeCancel(cancel)
                    connection.close()
                # Publish completion only after execution association and cleanup.
                self._set(job,**terminal)

    def _execution(self,q):
        own=next((j for j in self.jobs.values() if j.get('execution_id')==q['id'] and
                  j.get('_deadline',float('inf'))>time.monotonic()),None)
        if own:own['execution_id']=q['id']
        compaction=q.get('compaction')
        if own:
            sql=own['sql']
        elif compaction:
            sql=f"重写 {compaction['source']} 的 {compaction['input_files']} 个数据文件"
        else:
            sql='外部 frontend 查询（SQL 文本未采集）'
        return {**q,'mode':'execute','sql':sql,
                'sql_query_id':own['id'] if own else None,'frontend':own['frontend'] if own else None,'query_partitions':own['query_partitions'] if own else None,
                'plan_origin':'execution',**plan_summary(q['plan']),'stages':parse_plan(q['plan']),'attempts':attempts(q['events'],q.get('observed_at')),
                'logs':q['events'],'result':None,'binding':None,'observation_note':'最近 16 个释放查询；计划与事件各最多 32 KiB，可能截断'}

    def execution_detail(self,identity):
        records=observations(self.master)
        with self.lock:
            self.executions=records
            q=next((q for q in records if q['id']==identity),None)
            if not q:raise KeyError(identity)
            return self._execution(q)

    def detail(self,identity):
        with self.lock:
            job=self.jobs.get(identity)
            if self.closed.is_set() or not job or job.get('_deadline',float('inf'))<=time.monotonic():
                self.cleanup_event.set();raise KeyError(identity)
            result=self.summary(job)
            result.update(plan=job['compile_plan'],plan_origin='preview',stages=[],attempts=[],events='',logs='',
                          result=None,stage_statistics='',workspace=str(job['folder']))
            if job.get('execution_id'):
                q=next((q for q in self.executions if q['id']==job['execution_id']),None)
                if q:
                    result.update(plan=q['plan'],plan_origin='execution',stages=parse_plan(q['plan']),attempts=attempts(q['events'],q.get('observed_at')),
                                  logs=q['events'],stage_statistics=q['stage_statistics'],**plan_summary(q['plan']))
            if job['status']=='succeeded':result['result']=job.get('preview')
            return result

    @contextmanager
    def result_stream(self,identity):
        with self.lock:
            job=self.jobs.get(identity)
            if (self.closed.is_set() or not job or job['status']!='succeeded' or job['mode']!='execute' or
                    job.get('_deadline',float('inf'))<=time.monotonic()):
                self.cleanup_event.set()
                raise KeyError(identity)
            if job.get('_readers'):raise BlockingIOError('该结果正在下载，请稍后重试')
            job['_readers']=1;self.downloads+=1
        try:
            preview=job['preview']
            source = (duckdb_client.Replicas(self.peers, job['_pool']) if self.peers else self.master)
            stream=result_csv(source,job['execution_id'],preview['columns'],int(preview['row_count']),
                              job.setdefault('_pending_close',{}))
            try:
                # Open before HTTP success. Closing the generator drains the cursor on disconnect.
                header=next(stream)
                yield header,stream
            finally:
                stream.close()
        finally:
            with self.lock:
                job['_readers']=0;self.downloads-=1
            self.cleanup_event.set()

    def _retire_completed(self,now):
        with self.lock:
            for identity,job in list(self.jobs.items()):
                if job.get('_deadline',float('inf'))<=now:
                    self.retiring[identity]=self.jobs.pop(identity)
            self.query_threads[:]=[thread for thread in self.query_threads if thread.is_alive()]
            candidates=[(identity,job) for identity,job in self.retiring.items() if not job.get('_readers',0)]
        errors=[]
        for identity,job in candidates:
            try:
                shutil.rmtree(job['folder'])
            except FileNotFoundError as error:
                if job['folder'].exists():
                    errors.append(str(error)[:256]);continue
            except Exception as error:
                errors.append(str(error)[:256]);continue
            with self.lock:self.retiring.pop(identity,None)
        return errors

    def _cleanup_loop(self):
        next_sweep=0
        while True:
            self.cleanup_event.clear()
            errors=[]
            try:
                errors.extend(self._retire_completed(time.monotonic()))
                # Retiring jobs can span the session sweep deadline.
                now = time.monotonic()
                if now >= next_sweep:
                    next_sweep = now + self.cleanup_interval
                    errors.extend(self.workspace.collect_stale())
                with self.lock:
                    idle=not self.query_threads and not self.downloads
                if self.closed.is_set() and idle:
                    self.workspace.remove()
                    return
                delay = max(0, next_sweep - time.monotonic())
            except Exception as error:
                errors.append(str(error)[:256])
                delay = self.cleanup_interval
            with self.lock:self.cleanup_error='; '.join(errors)[:512]
            self.cleanup_event.wait(delay)

    def close(self):
        self.closed.set();self.cleanup_event.set()
        with self.lock:
            threads=tuple(self.query_threads)
            for cancel in self.cancels.values():
                if cancel:
                    import ctypes
                    buffer=ctypes.create_string_buffer(256)
                    self.pg.lib.PQcancel(cancel,buffer,256)
        for thread in threads:thread.join(timeout=5)
        self.sampler.join(timeout=10)
class Handler(BaseHTTPRequestHandler):
    server_version = 'lemo-console/1'

    def log_message(self, *_):
        pass

    def _host(self):
        port = self.server.server_address[1]
        return self.headers.get('Host') in (f'127.0.0.1:{port}',f'localhost:{port}')

    def _send(self, code, body, kind='application/json; charset=utf-8'):
        data = json.dumps(body,ensure_ascii=False).encode() if not isinstance(body,bytes) else body
        self.send_response(code)
        self.send_header('Content-Type',kind)
        self.send_header('Content-Length',str(len(data)))
        self.send_header('Cache-Control','no-store')
        self.send_header('X-Content-Type-Options','nosniff')
        self.send_header('Content-Security-Policy',"default-src 'self'; script-src 'self'; style-src 'self'; img-src 'self' data:; base-uri 'none'; frame-ancestors 'none'")
        self.end_headers()
        self.wfile.write(data)

    def do_GET(self):
        if not self._host():
            self._send(403,{'error':'Invalid Host'})
            return
        path = urlsplit(self.path).path
        try:
            if path=='/api/state':
                self._send(200,self.server.app.state())
            elif re.fullmatch(r'/api/queries/[0-9a-f]{32}',path):
                self._send(200,self.server.app.detail(path.rsplit('/',1)[1]))
            elif re.fullmatch(r'/api/executions/[A-Za-z0-9_-]{1,80}',path):
                self._send(200,self.server.app.execution_detail(path.rsplit('/',1)[1]))
            elif re.fullmatch(r'/api/queries/[0-9a-f]{32}/result',path):
                with self.server.app.result_stream(path.split('/')[3]) as (header,stream):
                    self.connection.settimeout(30)
                    self.protocol_version='HTTP/1.1'
                    self.close_connection=True
                    self.send_response(200)
                    self.send_header('Content-Type','text/csv; charset=utf-8')
                    self.send_header('Content-Disposition','attachment; filename="result.csv"')
                    self.send_header('Transfer-Encoding','chunked')
                    self.send_header('Connection','close')
                    self.send_header('Cache-Control','no-store')
                    self.send_header('X-Content-Type-Options','nosniff')
                    self.end_headers()
                    def send(block):
                        self.wfile.write(('%x\r\n'%len(block)).encode())
                        data=memoryview(block)
                        for offset in range(0,len(data),65536):
                            self.wfile.write(data[offset:offset+65536])
                        self.wfile.write(b'\r\n')
                    try:
                        send(header)
                        for block in stream:send(block)
                        self.wfile.write(b'0\r\n\r\n')
                    except (BrokenPipeError,ConnectionResetError):
                        self.close_connection=True
                    except Exception as error:
                        print('CSV stream aborted:', type(error).__name__, file=sys.stderr, flush=True)
                        # No terminating chunk on a failed fetch. Never append a second HTTP response.
                        self.close_connection=True
            elif path in ('/','/app.js','/style.css'):
                name, kind = {'/':('index.html','text/html; charset=utf-8'),'/app.js':('app.js','text/javascript; charset=utf-8'),
                              '/style.css':('style.css','text/css; charset=utf-8')}[path]
                self._send(200,(WEB/name).read_bytes(),kind)
            else:
                self._send(404,{'error':'Not found'})
        except BlockingIOError as error:
            self._send(409,{'error':str(error)})
        except KeyError:
            self._send(404,{'error':'查询不存在或尚无结果'})
        except (BrokenPipeError,ConnectionResetError):
            pass
        except Exception as error:
            self._send(500,{'error':str(error)})

    def do_POST(self):
        origin = self.headers.get('Origin')
        port = self.server.server_address[1]
        if not self._host() or (origin is not None and origin not in (f'http://127.0.0.1:{port}',f'http://localhost:{port}')):
            self._send(403,{'error':'仅允许本地同源请求'})
            return
        path = urlsplit(self.path).path
        if path not in ('/api/queries','/api/catalog/resolve'):
            self._send(404,{'error':'Not found'})
            return
        try:
            length = int(self.headers.get('Content-Length','0'))
            if not 0<length<=131072 or self.headers.get_content_type()!='application/json':
                raise ValueError('Expected JSON request, maximum 128 KiB')
            request = json.loads(self.rfile.read(length))
            if not isinstance(request,dict):
                raise ValueError('Expected JSON object')
            if path=='/api/catalog/resolve':
                self._send(200,self.server.app.resolve_table(request))
            else:
                self._send(202,self.server.app.submit(request))
        except (ValueError,json.JSONDecodeError) as error:
            self._send(400,{'error':str(error)})
        except Exception as error:
            self._send(500,{'error':str(error)})


def positive_seconds(value):
    seconds=float(value)
    if not math.isfinite(seconds) or seconds<=0:raise argparse.ArgumentTypeError('must be finite and positive')
    return seconds


import sys
sys.path.insert(0, str(ROOT/'scripts'))
from parameter_names import NAMES, normalize_arguments, validate_environment


def options(argv=None):
    parser=argparse.ArgumentParser(description=__doc__, allow_abbrev=False)
    frontend=parser.add_mutually_exclusive_group()
    frontend.add_argument('--console-frontend-directory', dest='frontend_dir',type=Path,help='Experimental PG deployment')
    frontend.add_argument('--console-duckdb-endpoints', dest='duckdb_endpoints',type=duckdb_client.endpoints,default=())
    parser.add_argument('--console-duckdb-namespace', dest='duckdb_namespace',type=duckdb_client.namespace)
    parser.add_argument('--console-metadata-endpoint', dest='catalog',help='Existing metadata Catalog service HOST:PORT')
    parser.add_argument('--console-master-endpoint', dest='master',help='Required without a ready frontend; must match the frontend when present')
    parser.add_argument('--console-deployment-info-file', dest='deployment_info',type=Path,help='Deployment status written by deploy_cluster.py')
    parser.add_argument('--console-port', dest='port',type=int,default=18765)
    parser.add_argument('--console-ready-file', dest='ready_file',type=Path)
    parser.add_argument('--console-workspace-directory', dest='workspace_root',type=Path,default=ROOT/'runs/console')
    parser.add_argument('--console-result-retention-ms', dest='result_retention_seconds', type=lambda value: positive_seconds(value)/1000, default=3600)
    parser.add_argument('--console-cleanup-interval-ms', dest='cleanup_interval_seconds', type=lambda value: positive_seconds(value)/1000, default=300)
    try:
        validate_environment(os.environ)
        inputs=normalize_arguments('console', sys.argv[1:] if argv is None else argv)
    except ValueError as error:
        parser.error(str(error))
    opts=parser.parse_args(inputs)
    if opts.duckdb_namespace and not (opts.duckdb_endpoints and opts.catalog):
        parser.error('DuckDB namespace requires frontend and metadata endpoints')
    if opts.result_retention_seconds>7*86400:parser.error('结果保留期不能超过 7 天')
    if not opts.master and (not opts.frontend_dir or opts.deployment_info):
        parser.error('--console-master-endpoint is required without an existing frontend or with --console-deployment-info-file')
    return opts


def main():
    opts=options();app=Console(opts);server=None
    try:
        server=ThreadingHTTPServer(('127.0.0.1',opts.port),Handler);server.daemon_threads=True;server.app=app
        info={'url':'http://127.0.0.1:'+str(server.server_address[1]),'workspace':str(app.root)}
        if opts.ready_file:
            opts.ready_file.parent.mkdir(parents=True,exist_ok=True)
            temporary=opts.ready_file.with_name(opts.ready_file.name+'.'+uuid.uuid4().hex+'.tmp')
            try:
                temporary.write_text(json.dumps(info))
                temporary.replace(opts.ready_file)
            finally:
                temporary.unlink(missing_ok=True)
        print(json.dumps(info),flush=True)
        def stop(*_):threading.Thread(target=server.shutdown,daemon=True).start()
        signal.signal(signal.SIGTERM,stop);signal.signal(signal.SIGINT,stop)
        server.serve_forever(poll_interval=.2)
    finally:
        if server:server.server_close()
        app.close()


if __name__=='__main__':main()
