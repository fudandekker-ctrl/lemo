#!/usr/bin/env python3
"""Loopback-only cspark test console. Run using the pinned DuckDB Python environment."""
import argparse
from concurrent.futures import ThreadPoolExecutor
from datetime import date, datetime
from decimal import Decimal
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
from pathlib import Path
import re
import shlex
import signal
import socket
import struct
import subprocess
import sys
import tempfile
import threading
import time
from urllib.parse import urlsplit
import uuid

import duckdb

ROOT = Path(__file__).resolve().parents[2]
WEB = Path(__file__).parent/'web'
sys.path.insert(0, str(ROOT/'tools/pg_frontend'))
from catalog import execution_args


def sql_string(value):
    return "'"+str(value).replace("'", "''")+"'"


def quote(value):
    return '"'+value.replace('\\', '\\\\').replace('"', '\\"')+'"'


def rpc(endpoint, command, payload=''):
    host, port = endpoint.rsplit(':', 1)
    data = payload.encode()
    with socket.create_connection((host, int(port)), timeout=1) as connection:
        connection.settimeout(1)
        connection.sendall(b'CSP1'+bytes([command])+struct.pack('>Q', len(data))+data)
        def read(n):
            result = bytearray()
            while len(result)<n:
                part = connection.recv(n-len(result))
                if not part:
                    raise RuntimeError('Worker response ended early')
                result.extend(part)
            return bytes(result)
        header = read(13)
        length = struct.unpack('>Q', header[5:])[0]
        if header[:4]!=b'CSP1' or length>8*1024*1024:
            raise RuntimeError('Invalid Worker response')
        body = read(length).decode()
        if header[4]:
            raise RuntimeError(body)
        return body


def tail(path, limit=128*1024):
    try:
        with path.open('rb') as f:
            f.seek(max(0, path.stat().st_size-limit))
            return f.read(limit).decode('utf8', errors='replace')
    except FileNotFoundError:
        return ''


def parse_plan(text):
    stages, current = [], None
    for line in text.splitlines():
        match = re.fullmatch(r'stage (\d+) (\w+)', line)
        if match:
            current = {'id': int(match[1]), 'operation': match[2], 'tasks': 0, 'parents': [], 'sql': ''}
            stages.append(current)
        elif current is not None:
            if re.match(r'  task \d+ ', line):
                current['tasks'] += 1
            elif line.startswith('    producer '):
                parent = int(line.split()[1])
                if parent not in current['parents']:
                    current['parents'].append(parent)
            elif line.startswith('sql '):
                try:
                    current['sql'] = shlex.split(line)[1]
                except (ValueError, IndexError):
                    current['sql'] = line[4:]
    return stages


def attempts(text):
    latest = {}
    for line in text.splitlines():
        try:
            parts = shlex.split(line)
            if len(parts)==5 and re.fullmatch(r'stage-\d+-task-\d+-attempt-\d+', parts[1]):
                latest[parts[1]] = {'identity': parts[1], 'worker': parts[2], 'state': parts[3], 'detail': parts[4]}
        except ValueError:
            pass
    return list(latest.values())


class Console:
    def __init__(self, opts):
        self.opts = opts
        self.binary = opts.binary.resolve()
        if not self.binary.is_file():
            raise ValueError('cspark binary does not exist: '+str(self.binary))
        if not 1<=opts.local_workers<=8 or not 2<=opts.threads<=128 or not 2<=opts.memory_bytes<=2**63-1:
            raise ValueError('Invalid local Worker configuration')
        base = ROOT/'runs/console'
        base.mkdir(parents=True, exist_ok=True)
        self.root = Path(tempfile.mkdtemp(prefix='session-', dir=base))
        self.lock = threading.RLock()
        self.closed = threading.Event()
        self.gate = threading.Semaphore(2)
        self.jobs = {}
        self.processes = set()
        self.query_threads = []
        self.workers = []
        self.table_files = {}
        self.tables = []
        self.catalogs = []
        self.bindings = {}
        self.resolve_gate = threading.Semaphore(2)
        self.catalog_config = None
        self.metrics = []
        self.sampler = None
        self.pg_available = False
        self.started = time.time()
        try:
            self._catalogs()
            self._sources()
            for endpoint in opts.worker:
                rpc(endpoint, 1)
                self.workers.append({'endpoint': endpoint, 'process': None, 'root': None, 'owned': False,
                                     'memory_budget': None, 'thread_budget': None})
            if not self.workers:
                for index in range(opts.local_workers):
                    self._worker(index)
            self.pg_available = self._pg_capable()
            self.sampler = threading.Thread(target=self._sample_loop, daemon=True)
            self.sampler.start()
        except BaseException:
            self.close()
            raise

    def _sources(self):
        if self.opts.demo:
            if self.opts.table:
                raise ValueError('--demo and --table are mutually exclusive')
            paths = [self.root/'orders-a.parquet', self.root/'orders-b.parquet']
            with duckdb.connect() as db:
                for i, path in enumerate(paths):
                    db.execute("COPY (SELECT CASE WHEN i%97=0 THEN NULL ELSE (i%64)::INTEGER END id, "
                               "CASE WHEN i%17=0 THEN NULL ELSE ((i*37)%12000-1000)::BIGINT END amount, "
                               "'customer-'||(i%8) AS \"label\", CASE WHEN i%13=0 THEN NULL ELSE i%2=0 END active, "
                               "DATE '2026-01-01'+(i%31)::INTEGER AS \"day\" FROM range("+str(i*10000)+","+str((i+1)*10000)+") t(i)) TO "+
                               sql_string(path)+" (FORMAT PARQUET)")
            self.table_files['orders'] = paths
        else:
            for value in self.opts.table:
                name, separator, path = value.partition('=')
                if not separator or not name or not path:
                    raise ValueError('--table requires NAME=FILE')
                self.table_files.setdefault(name, []).append(Path(path).resolve())
        if not self.table_files and not self.catalogs:
            raise ValueError('Choose --demo, --table or configured Catalog tables')
        with duckdb.connect() as db:
            for name, paths in self.table_files.items():
                for path in paths:
                    if not path.is_file():
                        raise ValueError('Missing table file: '+str(path))
                location = '['+','.join(sql_string(p) for p in paths)+']'
                schema = db.execute('DESCRIBE SELECT * FROM read_parquet('+location+')').fetchall()
                count = db.execute('SELECT count(*) FROM read_parquet('+location+')').fetchone()[0]
                self.tables.append({'name': name, 'rows': count, 'files': [str(p) for p in paths],
                                    'bytes': sum(p.stat().st_size for p in paths),
                                    'columns': [{'name': row[0], 'type': row[1], 'nullable': row[2]=='YES'} for row in schema]})

    def _catalogs(self):
        if not self.opts.catalog_config:
            if self.opts.catalog_table:
                raise ValueError('--catalog-table requires --catalog-config')
            return
        self.catalog_config = json.loads(self.opts.catalog_config.read_text())
        if self.catalog_config.get('version') != 1 or not isinstance(self.catalog_config.get('mounts'), dict):
            raise ValueError('Invalid Catalog mounts')
        if not 1 <= len(self.opts.catalog_table) <= 128 or len(set(self.opts.catalog_table)) != len(self.opts.catalog_table):
            raise ValueError('Register 1..128 distinct Catalog tables')
        for source in self.opts.catalog_table:
            parts = source.split('.')
            if len(parts) != 3 or any(not p or any(c in p for c in '=\0\r\n') for p in parts):
                raise ValueError('Catalog table must be catalog.namespace.table')
            mount = self.catalog_config['mounts'][parts[0]]
            if mount['kind'] not in ('internal','iceberg'):
                raise ValueError('Unsupported Catalog kind')
            self.catalogs.append({'name':source,'catalog':parts[0],'namespace':parts[1],
                                  'table':parts[2],'kind':mount['kind']})

    def resolve_table(self, request):
        source = request.get('table')
        if source not in [t['name'] for t in self.catalogs]:
            raise ValueError('请选择已配置的目录表')
        if not self.resolve_gate.acquire(blocking=False):
            raise ValueError('正在解析其他表，请稍后重试')
        identity = uuid.uuid4().hex
        folder = self.root/'resolutions'/identity
        try:
            self._command([sys.executable,str(ROOT/'tools/pg_frontend/catalog.py'),
                           '--config','-','--table',source,'--binary',str(self.binary),
                           '--extensions',str(self.opts.extensions),'--output',str(folder)],
                          self.root/('resolve-'+identity+'.log'),json.dumps(self.catalog_config))
            binding = json.loads((folder/'binding.json').read_text())
            with self.lock:
                self.bindings[identity] = binding
                if len(self.bindings)>128:
                    self.bindings.pop(next(iter(self.bindings)))
            return {'id':identity, **self.binding_view(binding)}
        except Exception as error:
            raise ValueError('表解析失败：'+str(error)) from error
        finally:
            self.resolve_gate.release()

    @staticmethod
    def binding_view(binding):
        snapshot = dict(binding['snapshot'])
        for key in ('catalog_revision','snapshot_id'):
            snapshot[key] = str(snapshot[key])
        return {'source':binding['source'],'kind':binding['kind'],'snapshot':snapshot,
                'mapping':binding['mapping'],'storage':binding['storage']}

    def _pg_capable(self):
        if not (self.opts.pg_deps/'install/bin/pg_config').is_file():
            return False
        table = next((t for t in self.tables if t['name']=='orders'), None)
        return bool(table and [(c['name'], c['type']) for c in table['columns']] ==
                    [('id','INTEGER'),('amount','BIGINT'),('label','VARCHAR'),('active','BOOLEAN'),('day','DATE')])

    def _worker(self, index):
        folder = self.root/('worker-'+str(index+1))
        folder.mkdir()
        log = (folder/'worker.log').open('w')
        env = dict(os.environ, CSPARK_WORKER_THREADS=str(self.opts.threads),
                   CSPARK_WORKER_MEMORY_BYTES=str(self.opts.memory_bytes), CSPARK_PROFILE_TASKS='1')
        try:
            process = subprocess.Popen([str(self.binary), 'serve', '127.0.0.1', '0', str(folder)], stdout=log, stderr=log, env=env)
        finally:
            log.close()
        node = {'endpoint': None, 'process': process, 'root': folder, 'owned': True,
                'memory_budget': self.opts.memory_bytes, 'thread_budget': self.opts.threads}
        self.workers.append(node)
        deadline = time.monotonic()+15
        while time.monotonic()<deadline:
            if (folder/'endpoint').exists():
                address = (folder/'endpoint').read_text().split()[0]
                rpc(address, 1)
                node['endpoint'] = address
                return
            if process.poll() is not None:
                raise RuntimeError(tail(folder/'worker.log'))
            time.sleep(.02)
        raise RuntimeError('Worker startup timed out')

    def _sample(self, node):
        result = {k: node[k] for k in ('endpoint','owned','memory_budget','thread_budget')}
        result.update(sampled_at=time.time(), online=False, rss_bytes=None, cpu_percent=None)
        try:
            incarnation = rpc(node['endpoint'], 1)
            slots, running, queued = map(int, rpc(node['endpoint'], 7, quote(incarnation)+'\n').split())
            if not 0<slots<=10000 or min(running,queued)<0 or running+queued>slots:
                raise RuntimeError('Invalid Worker capacity')
            stats = subprocess.run([str(self.binary),'worker-stats',node['endpoint']], capture_output=True, text=True, timeout=8, check=True)
            counters = json.loads(stats.stdout)
            if counters.get('incarnation')!=incarnation:
                raise RuntimeError('Worker restarted during capacity sample')
            result.update(online=True, incarnation=incarnation, slots=slots, running=running, queued=queued, stats=counters)
            if node['process']:
                ps = subprocess.run(['ps','-o','rss=,%cpu=','-p',str(node['process'].pid)], capture_output=True, text=True, timeout=2, check=True)
                values = ps.stdout.split()
                if len(values)==2:
                    result.update(rss_bytes=int(values[0])*1024, cpu_percent=float(values[1]))
        except Exception as error:
            result['error'] = str(error)
        return result

    def _sample_loop(self):
        with ThreadPoolExecutor(max_workers=min(8,len(self.workers))) as pool:
            while not self.closed.is_set():
                values = list(pool.map(self._sample, self.workers))
                with self.lock:
                    self.metrics = values
                self.closed.wait(2)

    def summary(self, job):
        return {k: job[k] for k in ('id','sql','frontend','mode','partitions','strategy','status','created_at','started_at','finished_at','error','preview_error','source','binding')}

    def state(self):
        with self.lock:
            return {'session': self.root.name, 'workspace': str(self.root), 'binary': str(self.binary),
                    'demo': self.opts.demo, 'pg_available': self.pg_available, 'tables': self.tables,
                    'catalogs':self.catalogs, 'catalog_pg_available':(self.opts.pg_deps/'install/bin/pg_config').is_file(),
                    'workers': self.metrics, 'worker_count': len(self.workers), 'started_at': self.started,
                    'queries': [self.summary(j) for j in reversed(list(self.jobs.values()))]}

    def submit(self, request):
        sql = request.get('sql')
        if not isinstance(sql,str) or not sql.strip() or len(sql.encode())>65536 or '\0' in sql:
            raise ValueError('请输入 SQL（最大 64 KiB）')
        mode, frontend = request.get('mode','execute'), request.get('frontend','native')
        partitions, strategy = request.get('partitions',2), request.get('strategy','shuffle')
        if mode not in ('execute','explain') or frontend not in ('native','pg'):
            raise ValueError('不支持的查询模式')
        if type(partitions) is not int or not 1<=partitions<=64 or strategy not in ('shuffle','broadcast-right','auto'):
            raise ValueError('分区数须为 1–64，连接策略须有效')
        source = request.get('source', '')
        binding = None
        if not isinstance(source,str) or (request.get('binding_id') is not None and not isinstance(request['binding_id'],str)):
            raise ValueError('无效的数据源或绑定')
        if source:
            if frontend != 'pg':
                raise ValueError('目录表使用 PG 动态入口')
            with self.lock:
                binding = self.bindings.get(request.get('binding_id'))
            if binding is None or binding['source'] != source:
                raise ValueError('表信息已失效，请重新解析')
            if not (self.opts.pg_deps/'install/bin/pg_config').is_file():
                raise ValueError('需要已准备的私有 PG 17.4')
        elif request.get('binding_id'):
            raise ValueError('绑定与数据源不匹配')
        if frontend=='pg' and not source and not self.pg_available:
            raise ValueError('PG 入口需要已准备的私有 PG 17.4 和固定五字段 orders 表')
        if frontend=='pg' and strategy!='shuffle':
            raise ValueError('PG 单表入口暂不支持连接策略')
        with self.lock:
            if self.closed.is_set():
                raise ValueError('测试控制台已停止')
            if sum(j['status'] in ('queued','planning','running') for j in self.jobs.values())>=8:
                raise ValueError('待执行查询已达 8 条，请等待完成')
            identity = uuid.uuid4().hex
            folder = self.root/identity
            folder.mkdir()
            job = {'id':identity,'sql':sql,'frontend':frontend,'mode':mode,'partitions':partitions,'strategy':strategy,
                   'status':'queued','created_at':time.time(),'started_at':None,'finished_at':None,'error':'','preview_error':'','folder':folder,
                   'source':source,'binding':self.binding_view(binding) if binding else None}
            if binding:
                (folder/'binding.json').write_text(json.dumps(binding,ensure_ascii=False,indent=2))
            self.jobs[identity] = job
            self._save(job)
            thread = threading.Thread(target=self._run, args=(identity,), daemon=True)
            self.query_threads.append(thread)
            thread.start()
            return self.summary(job)

    def _save(self, job):
        temporary = job['folder']/'query.json.tmp'
        temporary.write_text(json.dumps(self.summary(job),ensure_ascii=False,indent=2))
        temporary.replace(job['folder']/'query.json')

    def _set(self, job, **values):
        with self.lock:
            job.update(values)
            self._save(job)

    def _command(self, command, path, input_text=None):
        env = dict(os.environ, CSPARK_PROFILE_TASKS='1')
        with self.lock:
            if self.closed.is_set():
                raise RuntimeError('控制台关闭，查询已中断')
            log = path.open('w')
            try:
                process = subprocess.Popen(command, stdout=log, stderr=subprocess.STDOUT, env=env,
                                           stdin=subprocess.PIPE if input_text is not None else subprocess.DEVNULL)
            finally:
                log.close()
            self.processes.add(process)
        try:
            if input_text is not None:
                process.communicate(input_text.encode())
            else:
                process.wait()
            code = process.returncode
            if code:
                raise RuntimeError(tail(path,8192).strip() or '执行进程退出：'+str(code))
        finally:
            with self.lock:
                self.processes.discard(process)

    def _run(self, identity):
        job = self.jobs[identity]
        with self.gate:
            try:
                self._set(job,status='planning',started_at=time.time())
                folder = job['folder']
                options = ['--partitions',str(job['partitions'])]
                if job['binding']:
                    bound = folder/'query.bound'
                    self._command([sys.executable,str(ROOT/'tools/pg_frontend/compile.py'),'--sql',job['sql'],
                                   '--binding',str(folder/'binding.json'),'--output',str(bound),
                                   '--deps',str(self.opts.pg_deps),'--run-dir',str(folder/'pg-planner')],folder/'compile.log')
                    binding = json.loads((folder/'binding.json').read_text())
                    options = execution_args(binding,self.binary,self.opts.extensions,bound,partitions=job['partitions'])[2:]
                else:
                    for name, paths in self.table_files.items():
                        for path in paths:
                            options += ['--table',name+'='+str(path)]
                    if job['frontend']=='pg':
                        bound = folder/'query.bound'
                        self._command([sys.executable,str(ROOT/'tools/pg_frontend/compile.py'),'--sql',job['sql'],
                                       '--source','orders','--output',str(bound),'--deps',str(self.opts.pg_deps),'--run-dir',str(folder/'pg-planner')],folder/'compile.log')
                        options += ['--bound-plan',str(bound)]
                    else:
                        options += ['--sql',job['sql'],'--join-strategy',job['strategy']]
                self._command([str(self.binary),'explain',*options],folder/'explain.txt')
                if job['mode']=='execute':
                    self._set(job,status='running')
                    workers = [arg for node in self.workers for arg in ('--worker',node['endpoint'])]
                    self._command([str(self.binary),'sql',str(folder/'job'),*options,*workers],folder/'execute.log')
                    try:
                        result = self._preview(folder/'job/result.parquet')
                        (folder/'result.json').write_text(json.dumps(result,ensure_ascii=False))
                    except Exception as error:
                        # Preview is ancillary; never turn a published engine result into a failed query.
                        self._set(job,preview_error=str(error))
                self._set(job,status='succeeded',finished_at=time.time())
            except Exception as error:
                self._set(job,status='interrupted' if self.closed.is_set() else 'failed',error=str(error)[-8192:],finished_at=time.time())

    def _preview(self, path):
        with duckdb.connect() as db:
            count = db.execute('SELECT count(*) FROM read_parquet('+sql_string(path)+')').fetchone()[0]
            cursor = db.execute('SELECT * FROM read_parquet('+sql_string(path)+') LIMIT 100')
            columns = [{'name': d[0], 'type': str(d[1])} for d in cursor.description]
            def value(v):
                # Preserve BIGINT/DECIMAL precision in the browser; no float conversion.
                if isinstance(v,(int,Decimal)) and not isinstance(v,bool):
                    return str(v)
                if isinstance(v,(date,datetime)):
                    return v.isoformat()
                return v
            rows = [[value(v) for v in row] for row in cursor.fetchall()]
            return {'columns':columns,'rows':rows,'row_count':str(count),'limit':100,'truncated':count>100,'bytes':path.stat().st_size}

    def detail(self, identity):
        with self.lock:
            job = self.jobs.get(identity)
            if job is None:
                raise KeyError(identity)
            result = self.summary(job)
            folder = job['folder']
        actual = tail(folder/'job/plan.txt')
        plan = actual or tail(folder/'explain.txt')
        events = tail(folder/'job/events.log')
        result.update(plan=plan, plan_origin='execution' if actual else 'preview', stages=parse_plan(plan),
                      attempts=attempts(events), events=events,
                      logs='\n'.join(tail(folder/name) for name in ('compile.log','execute.log') if (folder/name).exists()),
                      stage_statistics=tail(folder/'job/stage-statistics.txt'), workspace=str(folder))
        for name, filename in [('result','result.json'),('timings','job/coordinator-timings.json')]:
            path = folder/filename
            try:
                result[name] = json.loads(path.read_text())
            except (FileNotFoundError,json.JSONDecodeError):
                result[name] = None
        return result

    def result_path(self, identity):
        with self.lock:
            job = self.jobs.get(identity)
            if not job or job['status']!='succeeded' or job['mode']!='execute':
                raise KeyError(identity)
            return job['folder']/'job/result.parquet'

    def close(self):
        self.closed.set()
        with self.lock:
            processes = list(self.processes)
        for process in processes:
            if process.poll() is None:
                process.terminate()
        for node in self.workers:
            process = node['process']
            if process and process.poll() is None:
                process.terminate()
                try:
                    process.wait(timeout=3)
                except subprocess.TimeoutExpired:
                    process.kill()
                    process.wait(timeout=3)
        for process in processes:
            try:
                process.wait(timeout=8)
            except subprocess.TimeoutExpired:
                process.kill()
                process.wait(timeout=3)

        for thread in self.query_threads:
            thread.join(timeout=3)
        if self.sampler is not None:
            self.sampler.join(timeout=10)


class Handler(BaseHTTPRequestHandler):
    server_version = 'cspark-console/1'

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
            elif re.fullmatch(r'/api/queries/[0-9a-f]{32}/result',path):
                result = self.server.app.result_path(path.split('/')[3])
                self.send_response(200)
                self.send_header('Content-Type','application/octet-stream')
                self.send_header('Content-Disposition','attachment; filename="result.parquet"')
                self.send_header('Content-Length',str(result.stat().st_size))
                self.send_header('X-Content-Type-Options','nosniff')
                self.end_headers()
                with result.open('rb') as f:
                    while chunk:=f.read(65536):
                        self.wfile.write(chunk)
            elif path in ('/','/app.js','/style.css'):
                name, kind = {'/':('index.html','text/html; charset=utf-8'),'/app.js':('app.js','text/javascript; charset=utf-8'),
                              '/style.css':('style.css','text/css; charset=utf-8')}[path]
                self._send(200,(WEB/name).read_bytes(),kind)
            else:
                self._send(404,{'error':'Not found'})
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


def options(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    candidates = [p for p in [ROOT/'build/cspark',*ROOT.glob('runs/*/cspark')] if p.is_file()]
    default_binary = max(candidates,key=lambda p:p.stat().st_mtime) if candidates else ROOT/'build/cspark'
    default_pg = ROOT/'.deps/p01'
    if not default_pg.exists() and (ROOT.parent/'cspark-p01/.deps/p01/install/bin/pg_config').exists():
        default_pg = ROOT.parent/'cspark-p01/.deps/p01'
    parser.add_argument('--binary',type=Path,default=default_binary)
    parser.add_argument('--demo',action='store_true')
    parser.add_argument('--table',action='append',default=[])
    parser.add_argument('--catalog-config',type=Path)
    parser.add_argument('--catalog-table',action='append',default=[])
    parser.add_argument('--extensions',type=Path,default=ROOT/'.deps/duckdb_extensions')
    parser.add_argument('--worker',action='append',default=[])
    parser.add_argument('--local-workers',type=int,default=2)
    parser.add_argument('--threads',type=int,default=4,help='Total DuckDB thread budget per owned Worker')
    parser.add_argument('--memory-bytes',type=int,default=512000000,help='Total DuckDB memory budget per owned Worker')
    parser.add_argument('--pg-deps',type=Path,default=default_pg)
    parser.add_argument('--port',type=int,default=18765)
    parser.add_argument('--ready-file',type=Path)
    return parser.parse_args(argv)


def main():
    opts = options()
    app = Console(opts)
    server = None
    try:
        server = ThreadingHTTPServer(('127.0.0.1',opts.port),Handler)
        server.daemon_threads = True
        server.app = app
        info = {'url':'http://127.0.0.1:'+str(server.server_address[1]),'pid':os.getpid(),'workspace':str(app.root)}
        if opts.ready_file:
            opts.ready_file.parent.mkdir(parents=True,exist_ok=True)
            opts.ready_file.write_text(json.dumps(info))
        print(json.dumps(info),flush=True)
        def stop(*_):
            threading.Thread(target=server.shutdown,daemon=True).start()
        signal.signal(signal.SIGTERM,stop)
        signal.signal(signal.SIGINT,stop)
        server.serve_forever(poll_interval=.2)
    finally:
        if server:
            server.server_close()
        app.close()


if __name__=='__main__':
    main()
