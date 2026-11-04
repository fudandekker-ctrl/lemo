"""Owned single-host deployment for the fixed nightly workload.

All public operations are called by run_tests.py. Check mode never creates a
container or a remote directory. Preparation builds but does not submit SQL.
"""
from datetime import datetime, timezone
import hashlib
import json
import os
from pathlib import Path
import re
import shlex
import shutil
import subprocess
import tarfile
import time
import uuid

from nightly_report import preview, read, write, validate_config
from nightly_compare import assemble

ROOT = Path(__file__).resolve().parents[1]
DEFAULT_SITE = ROOT / 'scripts/nightly/site.json'


def digest(path):
    return hashlib.sha256(Path(path).read_bytes()).hexdigest()


def site_config(path=None):
    site = read(path or os.environ.get('CSPARK_NIGHTLY_SITE', DEFAULT_SITE))
    for key in ('dataset','dependencies','grpc_archives','spark','java','oracle_python','remote_parent','pg_archive'):
        value = site[key]
        if not re.fullmatch(r'/[A-Za-z0-9_./-]+',value) or '..' in Path(value).parts:
            raise ValueError('unsafe site path: '+key)
    if not re.fullmatch(r'[A-Za-z0-9_.-]+',site['host']) or site['user'] != 'root':
        raise ValueError('invalid host/user')
    if any(not re.fullmatch(r'sha256:[0-9a-f]{64}',v) for v in site['images'].values()):
        raise ValueError('images must use immutable IDs')
    if len(set(site['ports'].values())) != len(site['ports']) or any(type(p)!=int or not 1024<p<65536 for p in site['ports'].values()):
        raise ValueError('ports must be distinct unprivileged ports')
    resources = site['resources']
    for cpus in [resources['control_cpus'],resources['spark_worker_cpus'],*resources['worker_cpus']]:
        if not re.fullmatch(r'\d+-\d+',cpus):
            raise ValueError('CPU ranges required')
    return site


class Remote:
    def __init__(self, site):
        self.site=site
        self.prefix=[]
        self.environment=dict(os.environ)
        identity=site.get('identity_file')
        self.options=['-o','BatchMode=yes','-o','ConnectTimeout=8','-o','StrictHostKeyChecking=yes',
                      '-o','ControlMaster=auto','-o','ControlPersist=60','-o','ControlPath='+str(Path.home()/'.ssh/cspark-nightly-%C')]
        if identity:
            self.options += ['-i',str(Path(identity).expanduser()),'-o','IdentitiesOnly=yes']
        elif site.get('auth_file'):
            path=Path(site['auth_file']).expanduser()
            if path.stat().st_mode & 0o077:
                raise ValueError('nightly auth file must have mode 0600')
            auth=read(path)
            if site['host'] not in auth['hosts'] or auth['user']!=site['user']:
                raise ValueError('auth does not authorize this host')
            executable=shutil.which('sshpass')
            if not executable:
                raise ValueError('sshpass is required for temporary password authentication')
            self.prefix=[executable,'-e']
            self.environment['SSHPASS']=auth['password']
            self.options[self.options.index('BatchMode=yes')]='BatchMode=no'
        self.target=site['user']+'@'+site['host']

    def run(self,args,*,input=None,timeout=60,binary=False,check=True):
        command=[*self.prefix,'ssh',*self.options,self.target,shlex.join(list(map(str,args)))]
        result=subprocess.run(command,input=input,capture_output=True,text=not binary,
                              env=self.environment,timeout=timeout)
        if check and result.returncode:
            error=(result.stdout+result.stderr).decode(errors='replace') if binary else result.stdout+result.stderr
            raise RuntimeError('remote operation failed: '+error[-4000:])
        return result.stdout

    def upload(self,source,target):
        with Path(source).open('rb') as stream:
            command=[*self.prefix,'ssh',*self.options,self.target,shlex.join(['sh','-c','cat > '+shlex.quote(target)])]
            subprocess.run(command,stdin=stream,capture_output=True,env=self.environment,timeout=300,check=True)

    def download(self,source,target):
        Path(target).write_bytes(self.run(['cat',source],binary=True,timeout=300))


def preflight(site):
    remote=Remote(site)
    expected=read(ROOT/'scripts/nightly/dataset.json')
    text=remote.run(['cat',site['dataset']+'/manifest.json'])
    if hashlib.sha256(text.encode()).hexdigest()!=site['dataset_manifest_sha256'] or json.loads(text)!=expected:
        raise ValueError('SF10 manifest differs from pinned data')
    checks=[]
    for table in expected['tables']:
        if not re.fullmatch('[a-z_]+',table['name']):raise ValueError('invalid table name')
        for f in table['files']:
            checks.append(f['sha256']+'  '+f['file'])
    remote.run(['sh','-c','cd '+shlex.quote(site['dataset'])+' && sha256sum -c -'],input='\n'.join(checks)+'\n',timeout=300)
    sql_pins=read(ROOT/'scripts/tpcds/query-manifest.json')['query_sha256']
    remote.run(['sh','-c','cd '+shlex.quote(site['dataset'])+' && sha256sum -c -'],
               input='\n'.join(sha+'  queries/'+name for name,sha in sql_pins.items())+'\n',timeout=60)
    pins=read(ROOT/'scripts/grpc-sources.json')
    remote.run(['sh','-c','cd '+shlex.quote(site['grpc_archives'])+' && sha256sum -c -'],input='\n'.join(p['sha256']+'  '+p['archive'] for p in pins)+'\n',timeout=120)
    hashes=remote.run(['sha256sum',site['java']+'/bin/java',site['oracle_python']+'/_duckdb.abi3.so',site['pg_archive']]).splitlines()
    from bootstrap_pg import SHA256
    if [line.split()[0] for line in hashes] != [site['java_sha256'],site['oracle_module_sha256'],SHA256]:
        raise ValueError('Java/oracle/PG archive checksum mismatch')
    release=remote.run(['cat',site['spark']+'/RELEASE'])
    if not release.startswith('Spark 3.5.2 (git revision bb7846dd487)'):
        raise ValueError('Spark version differs')
    jars=remote.run(['sh','-c','cd '+shlex.quote(site['spark'])+' && find jars -maxdepth 1 -type f -print0 | sort -z | xargs -0 sha256sum | sha256sum'],timeout=120).split()[0]
    if jars!=site['spark_jars_sha256']:raise ValueError('Spark jars checksum mismatch')
    for image in set(site['images'].values()):
        data=json.loads(remote.run(['docker','image','inspect',image]))[0]
        if data['Id']!=image or data['Architecture']!='amd64':raise ValueError('runtime image differs')
    memory=remote.run(['cat','/proc/meminfo'])
    available=int(re.search(r'^MemAvailable:\s+(\d+)',memory,re.M)[1])*1024
    loads=remote.run(['cat','/proc/loadavg']).split()
    if available<site['minimum_available_gib']*1024**3 or float(loads[1])>site['maximum_load5']:
        raise ValueError('host is busy: insufficient memory or elevated five-minute load; do not lower workload to pass')
    sockets=remote.run(['ss','-lnt'])
    for port in site['ports'].values():
        if re.search(r':'+str(port)+r'\s',sockets):raise ValueError('nightly port already occupied: '+str(port))
    # These dependencies are mounted read-only; the remote runner proves provenance.
    remote.run(['test','-f',site['dependencies']+'/duckdb/libduckdb.so'])
    facts={'host':site['host'],'time':datetime.now(timezone.utc).isoformat(),
           'hardware':remote.run(['lscpu']),'os_release':remote.run(['cat','/etc/os-release']),
           'memory':memory,'load':loads,
           'disk':remote.run(['df','-Pk',site['remote_parent']]),'spark_release':release,
           'spark_jars_sha256':jars,'dataset_sha256':site['dataset_manifest_sha256']}
    print('Nightly remote preflight OK: data, images, fixed archives, capacity and ports; no containers/SQL started',flush=True)
    return facts


def snapshot(root,directory):
    from run_tests import source_fingerprint
    files=subprocess.check_output(['git','ls-files','-co','--exclude-standard','-z'],cwd=root).decode().split('\0')
    before = source_fingerprint(root)
    manifest={}
    with tarfile.open(directory/'source.tar.gz','w:gz') as archive:
        for name in sorted(set(filter(None,files))):
            path=root/name
            if not path.is_file():continue
            if path.is_symlink() or not path.resolve().is_relative_to(root.resolve()):
                raise ValueError('source symlink is not supported: '+name)
            manifest[name]=digest(path)
            archive.add(path,arcname=name,recursive=False)
    write(directory/'source-manifest.json',manifest)
    subprocess.run(['git','bundle','create',str(directory/'source.bundle'),'HEAD'],cwd=root,check=True,capture_output=True)
    after = source_fingerprint(root)
    if before != after or any(digest(root/name)!=value for name,value in manifest.items()):
        raise ValueError('checkout changed while snapshotting; retry after edits stop')
    return after


def make_config(root,site,directory,run_id,source_sha,facts):
    manifest=read(root/'scripts/nightly/dataset.json')
    metadata={'time':facts['time'],'series':'sf10-single-host-16-slots-v1',
              'environment':{'host':site['host'],'topology':'single host, two Workers, two Spark Executors','images':site['images'],
                  'cpu_model':re.search(r'^Model name:\s+(.+)',facts['hardware'],re.M)[1],
                  'logical_cpus':int(re.search(r'^CPU\(s\):\s+(\d+)',facts['hardware'],re.M)[1]),
                  'host_memory_kib':int(re.search(r'^MemTotal:\s+(\d+)',facts['memory'],re.M)[1]),
                  'os_release':facts['os_release']},
              'resources':site['resources'], 'dataset':{'scale':10,'path':site['dataset'],'manifest_sha256':site['dataset_manifest_sha256'],
                  'query_manifest_sha256':digest(root/'scripts/tpcds/query-manifest.json'),
                  'tables':len(manifest['tables']),'rows':sum(t['rows'] for t in manifest['tables']),
                  'parquet_bytes':sum(t['parquet_bytes'] for t in manifest['tables'])},
              'procedure':['snapshot current checkout including uncommitted source; isolated Release build through runner',
                           'same read-only SF10 Parquet; repository SQL hashes verified',
                           'alternate engine first each round; R0 warmup, R1–R3 formal; no cache clearing',
                           'cspark PG request through full receipt vs Spark spark.sql.collect; startup excluded',
                           'AQE on; 16 partitions; 300s query/task budget; exact numeric and duplicate-sensitive comparison; ORDER BY ties accepted only when proven',
                           'DuckDB 2.0.0 same-file oracle; no numerical tolerance; failed attempts explicitly counted'],
              'cohorts':read(root/'scripts/nightly/cohorts.json')}
    return {'output':str(directory.relative_to(root)),'driver':'builtin-nightly',
            'main_commit':subprocess.check_output(['git','rev-parse','HEAD'],cwd=root,text=True).strip(),
            'source_sha256':source_sha,'queries':list(range(1,100)),'rounds':[0,1,2,3],
            'engines':['cspark','spark'],'nightly':metadata,'run_id':run_id}


class Deployment:
    def __init__(self,site,directory,run_id):
        self.site,self.directory,self.run_id=site,directory,run_id
        self.remote=Remote(site)
        self.base=site['remote_parent']+'/cspark-nightly-'+run_id
        self.owned=[]

    def docker(self,*args,timeout=90):
        return self.remote.run(['docker',*args],timeout=timeout)

    def launch(self,role,image,args,cpus,memory,mounts,env=None,user=None,network='host'):
        name='cspark-nightly-'+self.run_id+'-'+role
        start,end=map(int,cpus.split('-'))
        command=['run','-d','--name',name,'--label','cspark.nightly='+self.run_id,
                 '--network',network,'--cpuset-cpus',cpus,'--cpus',str(end-start+1),
                 '--memory',memory,'--memory-swap',memory,'--pids-limit','2048',
                 '--log-opt','max-size=20m','--log-opt','max-file=2']
        for src,dst,ro in mounts:
            command+=['--mount','type=bind,src='+src+',dst='+dst+(',readonly' if ro else '')]
        for key,value in (env or {}).items():command+=['-e',key+'='+str(value)]
        if user:command+=['--user',str(user)]
        self.owned.append(name)
        write(self.directory/'owned.json',self.owned)
        self.docker(*command,image,*args)
        return name

    def wait(self,filename,seconds,containers):
        deadline=time.monotonic()+seconds
        while time.monotonic()<deadline:
            result=self.remote.run(['sh','-c','if test -f '+self.base+'/harness-error; then cat '+self.base+'/harness-error; elif test -f '+self.base+'/'+filename+'; then echo READY; fi'])
            if result.strip()=='READY':return
            if result.strip():raise RuntimeError(result[-6000:])
            for name in containers:
                state=self.docker('inspect','--format','{{.State.Running}} {{.State.OOMKilled}}',name).strip()
                if state!='true false':raise RuntimeError('container exited or OOM: '+name)
            time.sleep(3)
        raise TimeoutError('nightly stage timed out: '+filename)

    def cleanup(self):
        outcomes=[]
        for name in reversed(self.owned):
            try:
                # Unknown launch ACKs must not delete somebody else's container.
                state=json.loads(self.docker('inspect',name))[0]
                if state['Config']['Labels'].get('cspark.nightly')!=self.run_id:
                    raise ValueError('ownership label differs')
                log_error=None
                try:
                    log=self.docker('logs','--tail','1000',name)
                    (self.directory/(name+'.log')).write_text(log)
                except Exception as error:
                    log_error=str(error)
                self.docker('rm','-f',name)
                outcomes.append({'name':name,'removed':True,'log_error':log_error})
            except Exception as error:outcomes.append({'name':name,'error':str(error)})
        write(self.directory/'cleanup.json',outcomes)
        return all(v.get('removed') for v in outcomes)

    def prepare(self,root,config,build_jobs,facts):
        base=self.base
        self.remote.run(['mkdir',base])  # refuse collisions, including stale directories
        self.remote.run(['mkdir',base+'/source',base+'/release',base+'/logs',base+'/results',base+'/spark-results',base+'/oracle',base+'/classes',base+'/events',base+'/conf',base+'/worker',base+'/results/telemetry',base+'/spark-local',base+'/spark-work'])
        for file in ('source.tar.gz','source.bundle'):
            self.remote.upload(self.directory/file,base+'/'+file)
        self.remote.run(['tar','-xzf',base+'/source.tar.gz','-C',base+'/source'],timeout=300)
        # Remove tracked files deleted in the source checkout: git reset recreates only index,
        # not worktree files; the archive is the sole filesystem snapshot.
        r=self.site['resources']
        build=self.launch('build',self.site['images']['build'],['sleep','infinity'],r['control_cpus'],self.site['build_memory'],
                          [(base,'/work',False),(self.site['dependencies'],'/deps',True),(self.site['grpc_archives'],'/grpc-cache',True),(self.site['pg_archive'],'/pg-source.tar.bz2',True),(self.site['spark'],'/spark',True),(self.site['java'],'/java',True)],network='none')
        self.docker('exec','-w','/work/source',build,'sh','-c',
                    'git init -q && git fetch -q /work/source.bundle HEAD && git reset --mixed -q FETCH_HEAD',timeout=300)
        # No dependency installation in shared paths; build PG against this snapshot's patch.
        pg_digest=digest(root/'patches/postgresql/0001-portal-engine.patch')
        pg='/work/source/.deps/test-runner/pg-'+pg_digest[:12]
        self.docker('exec',build,'mkdir','-p',pg)
        self.docker('exec',build,'cp','/pg-source.tar.bz2',pg+'/postgresql-17.4.tar.bz2')
        command=['python3','scripts/run_tests.py','--tests','module_boundaries','--prepare-target','cspark','--prepare-target','cspark_pg',
                 '--duckdb-root','/deps/duckdb','--cache-from','/grpc-cache','--build-type','Release',
                 '--jobs','1','--build-jobs',str(build_jobs),'--prepare-timeout','14400']
        for mode in ('--list','--prepare-only'):
            result=self.docker('exec','-w','/work/source',build,*command,mode,timeout=30000)
            (self.directory/('build-list.log' if mode=='--list' else 'build-prepare.log')).write_text(result)
        # Compare remote snapshot identity with the sending checkout before packaging.
        receipt=json.loads(self.docker('exec',build,'cat','/work/source/build/test-runner/test-runner.json'))
        if receipt['source_sha256']!=config['source_sha256']:raise ValueError('remote source snapshot differs')
        write(self.directory/'build-receipt.json',receipt)
        self.docker('exec','-w','/work/source',build,'python3','scripts/deploy_cluster.py','pack','--source','/work/source',
                    '--build','/work/source/build/test-runner','--pg-deps',pg,'--duckdb-root','/deps/duckdb','--output','/work/release.tar.gz',timeout=1800)
        self.docker('exec',build,'tar','-xzf','/work/release.tar.gz','-C','/work/release',timeout=300)
        self.docker('exec',build,'chmod','-R','a+rX','/work/release')
        self.remote.run(['chmod','777',base,base+'/results',base+'/results/telemetry',base+'/logs',base+'/worker'])
        run={'run_id':self.run_id,'master_endpoint':self.site['host']+':'+str(self.site['ports']['master']),
             'manifest':read(root/'scripts/nightly/dataset.json'),'oracle_module_sha256':self.site['oracle_module_sha256']}
        write(self.directory/'run.json',run)
        self.remote.upload(self.directory/'run.json',base+'/run.json')
        compiler_output=self.docker('exec',build,'/java/bin/java','-cp','/spark/jars/*','scala.tools.nsc.Main',
                                    '-usejavacp','-d','/work/classes','/work/source/scripts/nightly/FullRunner.scala',timeout=300)
        (self.directory/'spark-compile.log').write_text(compiler_output)
        self.docker('exec',build,'/java/bin/jar','cf','/work/full-runner.jar','-C','/work/classes','.')
        self.remote.download(base+'/release/manifest.json',self.directory/'release-manifest.json')
        self.docker('rm','-f',build)
        self.owned.remove(build)
        print('Nightly isolated build/package prepared; no SQL executed',flush=True)

    def execute(self,config):
        s,r,b=self.site,self.site['resources'],self.base
        mounts=[(b,'/work',False),(s['dataset'],'/work/dataset',True)]
        env={'LD_LIBRARY_PATH':'/work/release/lib:/work/release/pg/install/lib','USER':'bench','LOGNAME':'bench','HOME':'/home/bench','CSPARK_PG_RPC_TIMEOUT_MS':'360000'}
        master=config['nightly']['environment']['host']+':'+str(s['ports']['master'])
        args=['/work/release/bin/cspark','coordinator-serve',master,'/work/results/master','--frontend-role','bench','--aqe','on','--task-timeout-ms','300000','--admission-timeout-ms','300000']
        for table in read(self.directory/'run.json')['manifest']['tables']:
            for f in table['files']:args+=['--shared-table',table['name']+'=/work/dataset/'+f['file']]
        control=self.launch('control',s['images']['cspark'],args,r['control_cpus'],r['control_memory'],mounts,env,1001)
        workers=[]
        for i in range(2):
            we=dict(env,CSPARK_WORKER_RESOURCE_MODE='shared',CSPARK_WORKER_SLOTS=str(r['slots']),CSPARK_WORKER_THREADS=str(r['threads']),CSPARK_WORKER_MEMORY_BYTES=str(r['worker_execution_bytes']))
            workers.append(self.launch('worker'+str(i),s['images']['cspark'],['/work/release/bin/cspark','join-worker',master,s['host']+':'+str(s['ports']['worker'+str(i)]),'/work/worker/state'+str(i),'--heartbeat-ms','1000'],r['worker_cpus'][i],r['worker_memory'],mounts,we,1001))
        # The client waits for two registered idle Workers before signalling ready.
        self.docker('exec','-d',control,'sh','-c','exec python3 /work/source/scripts/nightly/cspark_client.py > /work/logs/cspark.log 2>&1')
        self.wait('cspark.ready',180,[control,*workers])
        sm=[(b,b,False),(s['dataset'],b+'/dataset',True),(s['spark'],'/spark',True),(s['java'],'/java',True)]
        se={'JAVA_HOME':'/java','SPARK_HOME':'/spark','SPARK_CONF_DIR':b+'/conf','HADOOP_CONF_DIR':b+'/conf','SPARK_LOCAL_IP':s['host'],'SPARK_LOCAL_DIRS':b+'/spark-local','SPARK_WORKER_DIR':b+'/spark-work','SPARK_SCALA_VERSION':'2.12','SPARK_DAEMON_JAVA_OPTS':'-XX:ParallelGCThreads=2 -XX:ConcGCThreads=1'}
        endpoint='spark://'+s['host']+':'+str(s['ports']['spark_master'])
        sc=self.launch('spark-control',s['images']['spark'],['/java/bin/java','-Xmx1g','-cp','/spark/jars/*','org.apache.spark.deploy.master.Master','--host',s['host'],'--port',str(s['ports']['spark_master']),'--webui-port',str(s['ports']['spark_master_ui'])],r['control_cpus'],r['control_memory'],sm,se)
        sw=self.launch('spark-worker',s['images']['spark'],['/java/bin/java','-Dspark.home=/spark','-Xmx1g','-cp','/spark/jars/*','org.apache.spark.deploy.worker.Worker','--host',s['host'],'--port',str(s['ports']['spark_worker']),'--webui-port',str(s['ports']['spark_worker_ui']),'--cores','16','--memory','32g','--work-dir',b+'/spark-work',endpoint],r['spark_worker_cpus'],r['spark_worker_memory'],sm,se)
        submit=['/spark/bin/spark-submit','--master',endpoint,'--class','FullRunner','--driver-memory',r['driver_memory']]
        conf={'spark.executor.memory':r['executor_memory'],'spark.executor.cores':'8','spark.executor.instances':'2','spark.cores.max':'16','spark.default.parallelism':'16','spark.sql.shuffle.partitions':'16','spark.sql.files.minPartitionNum':'16','spark.sql.adaptive.enabled':'true','spark.sql.ansi.enabled':'false','spark.sql.session.timeZone':'UTC','spark.driver.host':s['host'],'spark.driver.bindAddress':s['host'],'spark.ui.port':str(s['ports']['spark_driver_ui']),'spark.eventLog.enabled':'true','spark.eventLog.dir':'file://'+b+'/events','spark.sql.warehouse.dir':'file://'+b+'/warehouse','spark.hadoop.fs.defaultFS':'file:///','spark.executor.extraJavaOptions':'-XX:ParallelGCThreads=4 -XX:ConcGCThreads=2'}
        for k,v in conf.items():submit+=['--conf',k+'='+v]
        submit+=['--driver-java-options','-XX:ParallelGCThreads=4 -XX:ConcGCThreads=2',b+'/full-runner.jar',b]
        write(self.directory/'spark-command.json',submit)
        self.docker('exec','-d',sc,'sh','-c','exec '+shlex.join(submit)+' > '+b+'/logs/spark.log 2>&1')
        self.wait('spark.ready',180,[sc,sw])
        for round_id in range(4):
            for engine in (['cspark','spark'] if round_id%2==0 else ['spark','cspark']):
                print('Nightly %s R%d'%(engine,round_id),flush=True)
                self.remote.run(['touch',b+'/turn-'+engine+'-'+str(round_id)])
                self.wait(engine+'-round'+str(round_id)+'.done',33000,[control,*workers,sc,sw])
        # Oracle runs only after both timed workloads. Free their resource reservations.
        for name in [control,*workers,sc,sw]:self.docker('stop','--time','30',name)
        oracle=self.launch('oracle',s['images']['cspark'],['python3','/work/source/scripts/nightly/oracle.py'],r['spark_worker_cpus'],'48g',mounts+[(s['oracle_python'],'/oracle-python',True)],{'PYTHONPATH':'/oracle-python'})
        # An exited-successful oracle is allowed once its done marker exists.
        self.wait('oracle.done',33000,[oracle])
        data=self.remote.run(['tar','-czf','-','--exclude=results/frontend','--exclude=results/socket','--exclude=results/password','--exclude=oracle/temp','-C',b,'results','spark-results','oracle','logs'],binary=True,timeout=600)
        bundle=self.directory/'evidence.tar.gz';bundle.write_bytes(data)
        with tarfile.open(bundle) as archive:
            for member in archive.getmembers():
                if Path(member.name).is_absolute() or '..' in Path(member.name).parts or not (member.isfile() or member.isdir()):
                    raise ValueError('unsafe evidence archive')
            archive.extractall(self.directory)
        assemble(self.directory,config)
        write(self.directory/'nightly-config.json',config)
        report=preview(self.directory,config)
        (self.directory/'report.html').write_text((self.directory/'nightly.html').read_text())
        return report


def workflow(root=ROOT,*,check_only=False,prepare_only=False,build_jobs=4,site_path=None):
    root=Path(root).resolve()
    site=site_config(site_path)
    facts=preflight(site)
    if check_only:return facts
    run_id=datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%Sz').lower()+'-'+uuid.uuid4().hex[:8]
    directory=root/'runs/nightly'/run_id
    if not directory.resolve().is_relative_to(root/'runs'):raise ValueError('nightly output escapes checkout')
    directory.mkdir(parents=True,exist_ok=False)
    write(directory/'host-preflight.json',facts)
    source_sha=snapshot(root,directory)
    config=make_config(root,site,directory,run_id,source_sha,facts)
    validate_config(config)
    write(directory/'nightly-config.json',config)
    deployment=Deployment(site,directory,run_id)
    lockname='cspark-nightly-'+site['host']
    # Host-wide flock is held by a persistent SSH subprocess across all stages.
    remote=deployment.remote
    lock_cmd=[*remote.prefix,'ssh',*remote.options,remote.target,shlex.join(['flock','-n',site['remote_parent']+'/'+lockname+'.lock','sh','-c','echo LOCKED; cat >/dev/null'])]
    lock=subprocess.Popen(lock_cmd,stdin=subprocess.PIPE,stdout=subprocess.PIPE,stderr=subprocess.PIPE,env=remote.environment)
    try:
        if lock.stdout.readline().strip()!=b'LOCKED':raise RuntimeError('another nightly owns this host')
        deployment.prepare(root,config,build_jobs,facts)
        if prepare_only:
            write(directory/'state.json',{'status':'prepared','remote':deployment.base,'sql_executed':False})
        else:
            deployment.execute(config)
            write(directory/'state.json',{'status':'preview','remote':deployment.base})
    except BaseException as error:
        write(directory/'state.json',{'status':'incomplete','error':str(error),'remote':deployment.base})
        raise
    finally:
        cleaned=deployment.cleanup()
        if lock.stdin:lock.stdin.close()
        try:lock.wait(timeout=15)
        except subprocess.TimeoutExpired:lock.terminate();lock.wait(timeout=15)
        if not cleaned:print('Nightly cleanup needs attention: '+str(directory/'cleanup.json'),flush=True)
    print('Nightly evidence (not archived): '+str(directory),flush=True)
    return directory
