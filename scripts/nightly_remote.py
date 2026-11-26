"""Owned single-host deployment for the fixed nightly workload.

All public operations are called by run_tests.py. Check mode never creates a
container or a remote directory. Preparation builds but does not submit SQL.
"""
from datetime import datetime, timezone
import hashlib
import inspect
import ipaddress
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
import threading
import html
import copy
from urllib.parse import urlsplit

from nightly_resources import cpu_list, memory_bytes

from nightly_report import preview, read, write, validate_config
from nightly_compare import assemble
from parameter_names import canonical_environment

ROOT = Path(__file__).resolve().parents[1]
DEFAULT_SITE = ROOT / 'scripts/nightly/site.json'


def digest(path):
    return hashlib.sha256(Path(path).read_bytes()).hexdigest()


def site_config(path=None):
    site = read(path or os.environ.get('CSPARK_NIGHTLY_SITE', DEFAULT_SITE))
    site.setdefault('downloads_dir', site['remote_parent'] + '/cspark-downloads')
    if site.get('planning_engine', 'duckdb') not in ('spark', 'duckdb'):
        raise ValueError('planning_engine must be spark or duckdb')
    for key in ('spark_baseline_allow_build_image_difference', 'spark_baseline_allow_cpu_affinity_difference'):
        if type(site.get(key, False)) is not bool:
            raise ValueError(key + ' must be boolean')
    for key in ('dataset','dependencies','grpc_archives','spark','java','oracle_python','remote_parent','pg_archive','java_tzdb', *[k for k in ('grpc_install','extensions','duckdb_root','hdfspp_root','hdfspp_archive_cache','hdfs_writer_git_bundle','downloads_dir','dependency_cache','cppgc_dependency_cache') if k in site]):
        value = site[key]
        if not re.fullmatch(r'/[A-Za-z0-9_./-]+',value) or '..' in Path(value).parts:
            raise ValueError('unsafe site path: '+key)
    if 'hdfs_dataset' in site:
        dataset = site['hdfs_dataset']
        if not re.fullmatch(r'hdfs://[a-z0-9.-]+/(?:[A-Za-z0-9_-]+/)+', dataset['prefix']):
            raise ValueError('HDFS dataset requires a nameservice and an exact directory prefix')
        for key in ('hadoop', 'conf'):
            value = dataset[key]
            if not re.fullmatch(r'/[A-Za-z0-9_./-]+', value) or '..' in Path(value).parts:
                raise ValueError('unsafe HDFS dataset path: '+key)
    if not re.fullmatch(r'[A-Za-z0-9_.-]+',site['host']) or site['user'] != 'root':
        raise ValueError('invalid host/user')
    if any(not re.fullmatch(r'sha256:[0-9a-f]{64}',v) for v in site['images'].values()):
        raise ValueError('images must use immutable IDs')
    if site.get('grpc_prefix') and (not re.fullmatch(r'/[A-Za-z0-9_./-]+',site['grpc_prefix']) or '..' in Path(site['grpc_prefix']).parts):
        raise ValueError('unsafe read-only gRPC prefix')
    for name, service in site.get('service_containers', {}).items():
        if (not re.fullmatch(r'cspark-[A-Za-z0-9_.-]+', name)
                or not re.fullmatch(r'[0-9a-f]{64}', service.get('id', ''))
                or service.get('role') not in ('hdfs', 'idle-tool', 'inactive')):
            raise ValueError('service exemption requires exact container identity and role')
    if len(set(site['ports'].values())) != len(site['ports']) or any(type(p)!=int or not 1024<p<65536 for p in site['ports'].values()):
        raise ValueError('ports must be distinct unprivileged ports')
    if type(site.get('compiler_cache', False)) is not bool:
        raise ValueError('compiler_cache must be a boolean')
    for key in ('build_cpus', 'build_jobs'):
        if key in site and (type(site[key]) is not int or site[key] < 1):
            raise ValueError(key + ' must be a positive integer')
    if memory_bytes(site['build_memory']) <= 0:
        raise ValueError('build_memory must be positive')
    resources = site['resources']
    for cpus in [resources['control_cpus'],resources['spark_worker_cpus'],*resources['worker_cpus']]:
        if not cpu_list(cpus):
            raise ValueError('CPU lists required')
    return site


def build_parallelism(site, override=None):
    jobs = site.get('build_jobs', 4) if override is None else override
    if type(jobs) is not int or jobs < 1:
        raise ValueError('build_jobs must be a positive integer')
    return jobs


def compiler_cache_settings(site):
    if not site.get('compiler_cache', False):
        return None
    # All worktrees use /work/source inside containers. Keep ccache's normal
    # path/compiler/header checks, sharing only its own managed result store.
    root = site['remote_parent'] + '/cspark-ccache-v1/' + site['images']['build'].split(':')[1]
    return {'root': root, 'mount': (root, '/compiler-cache', False),
            'environment': {'CCACHE_DIR': '/compiler-cache',
                            'CCACHE_STATSLOG': '/work/ccache-stats.log'}}


class Remote:
    def __init__(self, site):
        self.site=site
        self.prefix=[]
        self.environment=dict(os.environ)
        identity=site.get('identity_file')
        self.options=['-o','BatchMode=yes','-o','ConnectTimeout=8','-o','StrictHostKeyChecking=yes',
                      '-o','ControlMaster=auto','-o','ControlPersist=60','-o','ControlPath='+str(Path.home()/'.ssh/cspark-nightly-%C')]
        if site.get('ssh_namespace'):
            if not re.fullmatch('[a-z0-9-]{1,32}',site['ssh_namespace']):raise ValueError('invalid SSH namespace')
            self.options[-1]='ControlPath='+str(Path.home()/('.ssh/cspark-'+site['ssh_namespace']+'-%C'))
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
            # Bundled preparation inputs can exceed 1 GiB. Budget at least
            # one second per MiB plus setup, retaining the small-file limit.
            size = os.fstat(stream.fileno()).st_size
            timeout = max(300, 60 + (size + 1024 * 1024 - 1) // (1024 * 1024))
            subprocess.run(command,stdin=stream,capture_output=True,env=self.environment,timeout=timeout,check=True)

    def download(self,source,target):
        Path(target).write_bytes(self.run(['cat',source],binary=True,timeout=300))


def java_mounts(site):
    return [(site['java'],'/java',True),
            (site['java_tzdb'],'/usr/share/javazi-1.8/tzdb.dat',True)]


def resource_helper(site, source, request):
    command=['python3','-u','-c',source,json.dumps(request)]
    image=site.get('resource_helper_image')
    if image:
        if not re.fullmatch(r'sha256:[0-9a-f]{64}',image):
            raise ValueError('resource helper image must use an immutable ID')
        # The same host PID identity, network observations, registry and flock
        # remain authoritative; the container supplies only Python's runtime.
        command=['docker','run','--rm','-i','--pid=host','--network=host',
                 '--mount','type=bind,src='+site['remote_parent']+',dst='+site['remote_parent'],
                 '--mount','type=bind,src=/usr/bin/docker,dst=/usr/bin/docker,readonly',
                 '--mount','type=bind,src=/var/run/docker.sock,dst=/var/run/docker.sock',
                 image,*command]
    return command


def verify_hdfs_dataset(remote, site, checks):
    dataset = site['hdfs_dataset']
    authority = urlsplit(dataset['prefix']).netloc
    hdfs = ['env', 'JAVA_HOME='+site['java'], 'HADOOP_CONF_DIR='+dataset['conf'],
            dataset['hadoop']+'/bin/hdfs']
    states = remote.run([*hdfs, 'haadmin', '-ns', authority, '-getAllServiceState'])
    active = re.findall(r'^([A-Za-z0-9_.-]+):(\d+)\s+active\s*$', states, re.M)
    if len(active) != 1:
        raise ValueError('expected one active NameNode for '+authority)
    host, port = active[0]
    addresses = {row.split()[0] for row in remote.run(['getent', 'ahostsv4', host]).splitlines() if row.strip()}
    if len(addresses) != 1 or not 1 <= int(port) <= 65535:
        raise ValueError('expected one IPv4 RPC address for '+host)
    endpoint = str(ipaddress.IPv4Address(addresses.pop()))+':'+port
    prefix = 'hdfs://'+endpoint+urlsplit(dataset['prefix']).path
    # Hash the exact files through the same NameNode that both workloads will use.
    verify = '''
set -o pipefail
expected=${@: -2:1}
file=${@: -1}
actual=$("${@:1:$#-2}" "$file" | sha256sum) || exit 1
if [[ ${actual%% *} != "$expected" ]]; then
    echo "HDFS SHA-256 mismatch: $file" >&2
    exit 1
fi
'''
    remote.run(['xargs', '-r', '-n2', '-P4', 'bash', '-c', verify, 'verify-hdfs',
                *hdfs, 'dfs', '-cat'],
               input='\n'.join(sha+'  '+prefix+file for sha, file in checks)+'\n', timeout=600)
    return endpoint


def preflight(site):
    remote=Remote(site)
    if site.get('object_source'):
        from bootstrap_duckdb_extensions import PLATFORM_PINS
        if not site.get('extensions'):raise ValueError('object source requires pinned extensions')
        for name, sha in PLATFORM_PINS['linux_amd64'].items():
            archive=site['extensions']+'/'+name+'.gz'
            remote.run(['sha256sum','-c','-'],input=sha+'  '+archive+'\n',timeout=60)
            remote.run(['sh','-c','gzip -dc '+shlex.quote(archive)+' | cmp - '+shlex.quote(site['extensions']+'/'+name+'.duckdb_extension')],timeout=60)
    expected=read(ROOT/'scripts/nightly/dataset.json')
    text=remote.run(['cat',site['dataset']+'/manifest.json'])
    if hashlib.sha256(text.encode()).hexdigest()!=site['dataset_manifest_sha256'] or json.loads(text)!=expected:
        raise ValueError('SF10 manifest differs from pinned data')
    checks=[]
    for table in expected['tables']:
        if not re.fullmatch('[a-z_]+',table['name']):raise ValueError('invalid table name')
        for f in table['files']:
            checks.append((f['sha256'], f['file']))
    remote.run(['sh','-c','cd '+shlex.quote(site['dataset'])+' && sha256sum -c -'],
               input='\n'.join(sha+'  '+file for sha, file in checks)+'\n',timeout=300)
    hdfs_endpoint = verify_hdfs_dataset(remote, site, checks) if site.get('hdfs_dataset') else None
    sql_pins=read(ROOT/'scripts/tpcds/query-manifest.json')['query_sha256']
    remote.run(['sh','-c','cd '+shlex.quote(site['dataset'])+' && sha256sum -c -'],
               input='\n'.join(sha+'  queries/'+name for name,sha in sql_pins.items())+'\n',timeout=60)
    hashes=remote.run(['sha256sum',site['java']+'/bin/java',site['oracle_python']+'/_duckdb.abi3.so',site['pg_archive'],site['java_tzdb']]).splitlines()
    from bootstrap_pg import SHA256
    if [line.split()[0] for line in hashes] != [site['java_sha256'],site['oracle_module_sha256'],SHA256,site['java_tzdb_sha256']]:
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
    loads=remote.run(['cat','/proc/loadavg']).split()
    # Capacity is reserved atomically by admission, not inferred from host load.
    sockets=remote.run(['ss','-lnt'])
    for port in (site['ports'].values() if site.get('_allocation') else []):
        if re.search(r':'+str(port)+r'\s',sockets):raise ValueError('nightly port already occupied: '+str(port))
    facts={'host':site['host'],'time':datetime.now(timezone.utc).isoformat(),
           'hardware':remote.run(['lscpu']),'os_release':remote.run(['cat','/etc/os-release']),
           'memory':memory,'load':loads,
           'disk':remote.run(['df','-Pk',site['remote_parent']]),'spark_release':release,
           'spark_jars_sha256':jars,'dataset_sha256':site['dataset_manifest_sha256']}
    if hdfs_endpoint:
        facts['hdfs_rpc_endpoint'] = hdfs_endpoint
    print('Nightly remote preflight OK: data, images, fixed archives and allocated ports; no containers/SQL started',flush=True)
    return facts


def sync_build_source(snapshot, workspace, delta=False):
    """Synchronize only manifested sources; retain this nightly's deps and Ninja state."""
    import hashlib
    import json
    from pathlib import Path
    import shutil
    snapshot, workspace = Path(snapshot), Path(workspace)
    marker = workspace / 'nightly-build-owner.json'
    owner = {'owner': 'cspark-nightly-build', 'version': 1}
    if workspace.is_symlink():
        raise ValueError('nightly build workspace must not be a symlink')
    if workspace.exists():
        if json.loads(marker.read_text()) != owner:
            raise ValueError('unowned nightly build workspace')
    else:
        workspace.mkdir()
        marker.write_text(json.dumps(owner))
    source = workspace / 'source'
    if source.is_symlink():
        raise ValueError('nightly source directory must not be a symlink')
    source.mkdir(exist_ok=True)
    manifest = json.loads((snapshot / 'source-manifest.json').read_text())
    previous = workspace / 'source-manifest.json'
    old = json.loads(previous.read_text()) if previous.exists() else {}
    for name in set(old) | set(manifest):
        relative = Path(name)
        if (relative.is_absolute() or '..' in relative.parts or
                relative.parts[0] in ('.deps', 'build', 'runs', '.git') or
                not (source / relative).resolve().is_relative_to(source.resolve())):
            raise ValueError('unsafe cached source path: ' + name)
    for name in old.keys() - manifest.keys():
        (source / name).unlink(missing_ok=True)
    for name, checksum in manifest.items():
        incoming, target = snapshot / 'source' / name, source / name
        if incoming.is_file():
            if hashlib.sha256(incoming.read_bytes()).hexdigest() != checksum:
                raise ValueError('snapshot source checksum mismatch: ' + name)
        elif not delta:
            raise ValueError('missing snapshot source: ' + name)
        if target.is_file() and hashlib.sha256(target.read_bytes()).hexdigest() == checksum:
            continue
        if not incoming.is_file():
            raise ValueError('cached source differs from delta base: ' + name)
        target.parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(incoming, target)
        target.chmod(incoming.stat().st_mode)
    previous.write_text(json.dumps(manifest, sort_keys=True))


def snapshot(root,directory,previous=None,include_bundle=True):
    from run_tests import source_fingerprint
    files=subprocess.check_output(['git','ls-files','-co','--exclude-standard','-z'],cwd=root).decode().split('\0')
    before = source_fingerprint(root)
    manifest={}
    with tarfile.open(directory/'source.tar.gz','w:gz') as archive:
        for name in sorted(set(filter(None,files))):
            # Runtime evidence and managed caches are never source inputs, even
            # when a file below one of these roots was committed to Git.
            if Path(name).parts[0] in ('.deps', 'build', 'runs', '.git'):
                continue
            if Path(name).parts[0] == 'downloads' and name not in (
                    'downloads/manifest.json', 'downloads/README.md', 'downloads/python/requirements-cp312.txt'):
                continue
            path=root/name
            if not path.is_file():continue
            if path.is_symlink() or not path.resolve().is_relative_to(root.resolve()):
                raise ValueError('source symlink is not supported: '+name)
            manifest[name]=digest(path)
            if previous is None or previous.get(name) != manifest[name]:
                archive.add(path,arcname=name,recursive=False)
    write(directory/'source-manifest.json',manifest)
    if include_bundle:
        subprocess.run(['git','bundle','create',str(directory/'source.bundle'),'HEAD'],cwd=root,check=True,capture_output=True)
    after = source_fingerprint(root)
    if before != after or any(digest(root/name)!=value for name,value in manifest.items()):
        raise ValueError('checkout changed while snapshotting; retry after edits stop')
    return after


def make_config(root,site,directory,run_id,source_sha,facts):
    manifest=read(root/'scripts/nightly/dataset.json')
    metadata={'time':facts['time'],'series':'sf10-single-host-dynamic-resources-v2',
              'environment':{'host':site['host'],'topology':'single host, two Workers, two Spark Executors','images':site['images'],
                  'cpu_model':re.search(r'^Model name:\s+(.+)',facts['hardware'],re.M)[1],
                  'logical_cpus':int(re.search(r'^CPU\(s\):\s+(\d+)',facts['hardware'],re.M)[1]),
                  'host_memory_kib':int(re.search(r'^MemTotal:\s+(\d+)',facts['memory'],re.M)[1]),
                  'os_release':facts['os_release']},
              'resources':site['resources'], 'dataset':{'scale':10,'path':site['dataset'],'manifest_sha256':site['dataset_manifest_sha256'],
                  'query_manifest_sha256':digest(root/'scripts/tpcds/query-manifest.json'),
                  'tables':len(manifest['tables']),'rows':sum(t['rows'] for t in manifest['tables']),
                  'parquet_bytes':sum(t['parquet_bytes'] for t in manifest['tables'])},
              'procedure':['snapshot current checkout including uncommitted source; verify prepared Release artifacts; build only when explicitly requested',
                           'same read-only SF10 Parquet; repository SQL hashes verified',
                           'alternate engine first each round; R0 warmup, R1–R3 formal; no cache clearing',
                           'cspark PG request through full receipt vs Spark spark.sql.collect; startup excluded',
                           'AQE on; 16 partitions; 300s query/task budget; exact numeric and duplicate-sensitive comparison; ORDER BY ties accepted only when proven',
                           'DuckDB 2.0.0 same-file oracle; no numerical tolerance; failed attempts explicitly counted'],
              'cohorts':read(root/'scripts/nightly/cohorts.json'),
              'planning_engine':site.get('planning_engine', 'duckdb')}
    if site.get('hdfs_dataset'):
        metadata['series'] = 'sf10-hdfs-single-host-dynamic-resources-v1'
        metadata['environment']['hdfs_rpc_endpoint'] = facts['hdfs_rpc_endpoint']
        metadata['dataset'].update(path=site['hdfs_dataset']['prefix'], oracle_path=site['dataset'])
        metadata['procedure'][1] = 'cspark and Spark scan fixed HDFS files; local oracle copy and SQL hashes verified'
    if metadata['planning_engine'] == 'spark':
        metadata['series'] += '-spark-planning'
        metadata['procedure'].append('cspark uses the C++ Spark planning engine; unsupported SQL fails without fallback')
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
        if args and args[0]=='logs':
            # Docker preserves container stdout/stderr separately. Runtime
            # diagnostics use stderr; Remote.run normally returns stdout only.
            return self.remote.run(['sh','-c',shlex.join(['docker',*args])+' 2>&1'],timeout=timeout)
        return self.remote.run(['docker',*args],timeout=timeout)

    def launch(self,role,image,args,cpus,memory,mounts,env=None,user=None,network='host'):
        name='cspark-nightly-'+self.run_id+'-'+role
        count=len(cpu_list(cpus))
        command=['run','-d','--name',name,'--label','cspark.nightly='+self.run_id,
                 '--network',network,'--cpuset-cpus',cpus,'--cpus',str(count),
                 '--memory',memory,'--memory-swap',memory,'--pids-limit','2048',
                 '--log-opt','max-size=20m','--log-opt','max-file=2']
        for src,dst,ro in mounts:
            command+=['--mount','type=bind,src='+src+',dst='+dst+(',readonly' if ro else '')]
        for key,value in (env or {}).items():command+=['-e',key+'='+str(value)]
        if user:command+=['--user',str(user)]
        self.owned.append(name)
        write(self.directory/'owned.json',self.owned)
        if self.site.get('_allocation'):
            source=(Path(__file__).parent/'nightly_resources.py').read_text()
            request={'action':'launch','remote_parent':self.site['remote_parent'],
                     'run_id':self.run_id,'command':[*command,image,*args]}
            self.remote.run(resource_helper(self.site,source,request),timeout=120)
        else:
            self.docker(*command,image,*args)
        return name

    def wait(self,filename,seconds,containers):
        if getattr(self, 'progress', None):
            self.progress.stage = '等待 '+filename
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
                    log=self.docker('logs', *([] if getattr(self, 'trace', False) else ['--tail', '1000']), name)
                    (self.directory/(name+'.log')).write_text(log)
                except Exception as error:
                    log_error=str(error)
                self.docker('rm','-f',name)
                outcomes.append({'name':name,'removed':True,'log_error':log_error})
            except Exception as error:outcomes.append({'name':name,'error':str(error)})
        write(self.directory/'cleanup.json',outcomes)
        return all(v.get('removed') for v in outcomes)

    def build_step(self, build, command, mode):
        log = self.directory / ((mode + '-prepare.log') if mode in ('environment', 'build') else ('dependency-preflight.log' if mode == '--preflight-only' else 'build-list.log' if mode == '--list' else 'build-prepare.log'))
        report_directory = 'runs/dev-prepare/nightly-' + uuid.uuid4().hex
        try:
            result = self.docker('exec', '-w', '/work/source', build, *command, mode,
                                 '--report-dir', report_directory, timeout=30000)
        except Exception as error:
            log.write_text(str(error))
            try:
                # Copy this invocation's runner evidence before removing its container.
                latest = '/work/source/' + report_directory
                files = self.docker('exec', build, 'ls', latest).splitlines()
                evidence = self.directory / 'build-runner'
                evidence.mkdir(exist_ok=True)
                for name in files:
                    if name in ('report.json', 'report.html') or re.fullmatch(r'command-[0-9]+\.log', name):
                        (evidence / name).write_text(self.docker('exec', build, 'cat', latest + '/' + name))
                details = []
                for path in sorted(evidence.glob('command-*.log')):
                    lines = path.read_text().splitlines()
                    for index, line in enumerate(lines):
                        if 'CMake Error' in line or 'fatal error:' in line or line.startswith('FAILED:'):
                            details.append('\n'.join(lines[index:index + 8]))
                raise RuntimeError(str(error) + '\nBuild diagnostics: ' + str(evidence) + '\n' + '\n'.join(details)[-4000:]) from error
            except RuntimeError:
                raise
            except Exception as collection_error:
                raise RuntimeError(str(error) + '\nDiagnostic collection failed: ' + str(collection_error)) from error
        log.write_text(result)
        return report_directory

    def collect_compiler_cache(self, build):
        settings = compiler_cache_settings(self.site)
        if settings is None:
            return
        report = {'root': settings['root'], 'image': self.site['images']['build'],
                  'scope': 'this preparation; per-run CCACHE_STATSLOG',
                  'version': getattr(self, 'compiler_cache_version', None)}
        try:
            report['statistics'] = json.loads(self.docker(
                'exec', build, 'ccache', '--print-log-stats', '--format=json'))
            self.remote.download(self.base + '/ccache-stats.log', self.directory / 'ccache-stats.log')
        except Exception as error:
            report['collection_error'] = str(error)
        try:
            write(self.directory / 'compiler-cache.json', report)
        except OSError as error:
            print('Could not save compiler cache diagnostics: ' + str(error), flush=True)

    def prepare(self,root,config,build_jobs,facts):
        base=self.base
        self.remote.run(['sha256sum', '-c', '-'], input=
                        digest(root / 'downloads/manifest.json') + '  ' + self.site['downloads_dir'] + '/manifest.json\n')
        self.remote.run(['mkdir',base])  # refuse collisions, including stale directories
        self.remote.run(['mkdir',base+'/source',base+'/release',base+'/logs',base+'/results',base+'/spark-results',base+'/oracle',base+'/classes',base+'/events',base+'/conf',base+'/worker',base+'/results/telemetry',base+'/spark-local',base+'/spark-work'])
        for file in ('source.tar.gz','source.bundle','source-manifest.json'):
            self.remote.upload(self.directory/file,base+'/'+file)
        self.remote.run(['tar','-xzf',base+'/source.tar.gz','-C',base+'/source'],timeout=300)
        # Resource admission serializes preparation for this checkout identity.
        # Image identity separates compiler/toolchain caches; runner still verifies pins.
        workspace = (self.site['remote_parent']+'/cspark-nightly-build-'+self.site['images']['build'].split(':')[1]
                     + '-' + hashlib.sha256(str(Path(root).resolve()).encode()).hexdigest()[:16])
        sync_script = inspect.getsource(sync_build_source)+chr(10)+'sync_build_source(*__import__("sys").argv[1:])'+chr(10)
        marker = json.dumps({'owner':'cspark-nightly-build','version':1})
        setup = ('if mkdir '+shlex.quote(workspace)+'; then printf %s '+shlex.quote(marker)+
                 ' > '+shlex.quote(workspace+'/nightly-build-owner.json')+'; else test ! -L '+shlex.quote(workspace)+
                 ' && test "$(cat '+shlex.quote(workspace+'/nightly-build-owner.json')+')" = '+shlex.quote(marker)+' || exit 1; fi; mkdir -p '+shlex.quote(workspace+'/source'))
        self.remote.run(['sh','-c',setup])
        write(self.directory/'build-workspace.json',{'path':workspace,'image':self.site['images']['build'],
                                                   'mode':'incremental','source_sha256':config['source_sha256']})
        # Remove tracked files deleted in the source checkout: git reset recreates only index,
        # not worktree files; the archive is the sole filesystem snapshot.
        dependency_mounts = [
            (self.site.get(key), target, True) for key, target in (
                ('dependencies', '/deps'), ('grpc_archives', '/grpc-cache'),
                ('duckdb_root', '/duckdb-install'), ('hdfspp_root', '/hdfspp-install'),
                ('hdfspp_archive_cache', '/hdfspp-archives'))
        ]
        dependency_mounts.append((self.site.get('grpc_prefix') or self.site.get('grpc_install'),
                                  '/grpc-install', True))
        configured = [mount for mount in dependency_mounts if mount[0]]
        available = set(self.remote.run([
            'sh', '-c', 'for path do if test -d "$path"; then printf "%s\\n" "$path"; fi; done',
            'nightly-dependencies', *(path for path, _, _ in configured)
        ]).splitlines())
        # Check all configured inputs in the container even if a host bind source
        # is absent. Docker would otherwise stop at the first missing mount.
        dependency_cache = self.site.get('dependency_cache', self.site['remote_parent'] + '/cspark-native-packages-v1')
        cppgc_cache = self.site.get('cppgc_dependency_cache', self.site['remote_parent'] + '/cspark-cppgc-packages-v1')
        duckdb_cache = self.site['remote_parent'] + '/cspark-duckdb-packages-v1'
        self.remote.run(['mkdir', '-p', dependency_cache, cppgc_cache, duckdb_cache])
        mounts = [(self.site['downloads_dir'], '/downloads', True),
                  (dependency_cache, '/native-cache', False), (cppgc_cache, '/cppgc-cache', False),
                  (duckdb_cache, '/duckdb-cache', True), (base,'/work',False), (base,'/snapshot',True),
                  (workspace+'/source','/work/source',False), (workspace,'/build-cache',False),
                  (self.site['pg_archive'],'/pg-source.tar.bz2',True), (self.site['spark'],'/spark',True)]
        cache_settings = compiler_cache_settings(self.site)
        if cache_settings:
            self.remote.run(['mkdir', '-p', cache_settings['root']])
            mounts.append(cache_settings['mount'])
        mounts += [mount for mount in configured if mount[0] in available]
        if self.site.get('hdfs_writer_git_bundle'):
            mounts.append((self.site['hdfs_writer_git_bundle'], '/hdfs-native.bundle', True))
        r=self.site['resources']
        build=self.launch('build',self.site['images']['build'],['sleep','infinity'],
                          self.site.get('_build_cpu_affinity', r['control_cpus']),
                          self.site['build_memory'],mounts+java_mounts(self.site),
                          env={**(cache_settings['environment'] if cache_settings else {}),
                               'CSPARK_DOWNLOADS_DIR': '/downloads'}, network='host')
        self.docker('exec',build,'python3','-c',sync_script,'/snapshot','/build-cache',timeout=300)
        self.docker('exec','-w','/work/source',build,'sh','-c',
                    'git init -q && git fetch -q /work/source.bundle HEAD && git reset --mixed -q FETCH_HEAD',timeout=300)
        command=['python3','scripts/prepare_dev.py',
                 '--downloads-dir','/downloads',
                 '--pg-source-archive','/pg-source.tar.bz2','--dependency-reuse','auto',
                 '--dependency-cache','/native-cache','--cppgc-dependency-cache','/cppgc-cache',
                 '--cache-from','/duckdb-cache',
                 '--cache-from','/grpc-cache','--cache-from','/deps',
                 '--build-type','Release',
                 '--jobs','1','--build-jobs',str(build_jobs),'--prepare-timeout','14400']
        if config.get('build_keep_going'):
            command += ['--build-keep-going']
        source = self.site.get('object_source', {})
        environment = source.get('environment', {})
        backend = environment.get('CSPARK_HDFS_READ_BACKEND', '')
        hdfs_read = any(uri.startswith('hdfs://') for uri in
                        (source.get('prefix', ''), environment.get('CSPARK_RESULT_ROOT', '')))
        # Site configuration supplies locations and requested features only.
        # prepare_dev/run_tests owns all reuse, provenance and build decisions.
        for configured_path, option, mounted_path in (
                (self.site.get('duckdb_root'), '--duckdb-root', '/duckdb-install'),
                (self.site.get('grpc_prefix') or self.site.get('grpc_install'), '--grpc-prefix', '/grpc-install'),
                (self.site.get('hdfspp_root'), '--hdfspp-root', '/hdfspp-install'),
                (self.site.get('hdfspp_archive_cache'), '--hdfspp-archive-cache', '/hdfspp-archives')):
            if configured_path:
                command += [option, mounted_path]
        if self.site.get('hdfspp_root') or self.site.get('hdfs_dataset') or backend == 'libhdfspp' or (not backend and hdfs_read):
            command += ['--with-hdfspp']
        if config.get('duckdb_parquet_diagnostics'):
            command += ['--duckdb-parquet-diagnostics']
        if cache_settings:
            command += ['--compiler-cache', 'ccache']
            self.compiler_cache_version = self.docker('exec', build, 'ccache', '--version').strip()
            self.docker('exec', build, 'python3', '-c',
                        'from pathlib import Path; Path("/work/ccache-stats.log").touch(exist_ok=False)')
        if environment.get('CSPARK_HDFS_RESULT_WRITE') == 'native':
            command += ['--with-hdfs-writer']
        if self.site.get('hdfs_writer_git_bundle'):
            command += ['--hdfs-writer-git-bundle','/hdfs-native.bundle']

        if getattr(self, 'progress', None):
            self.progress.update('统一编译入口预检依赖及缓存；尚未启动编译')
        preflight_directory = self.build_step(build, command, '--preflight-only')
        preflight_report = json.loads(self.docker('exec', build, 'cat',
                                                 '/work/source/' + preflight_directory + '/report.json'))
        write(self.directory/'build-dependencies.json', preflight_report['dependency_preflight'])
        if getattr(self, 'progress', None):
            self.progress.update('统一编译入口准备依赖并增量构建；不执行 SQL')

        compiler_output=self.docker('exec',build,'/java/bin/java','-cp','/spark/jars/*','scala.tools.nsc.Main',
                                    '-usejavacp','-d','/work/classes','/work/source/scripts/nightly/FullRunner.scala',timeout=300)
        (self.directory/'spark-compile.log').write_text(compiler_output)
        self.docker('exec',build,'/java/bin/jar','cf','/work/full-runner.jar','-C','/work/classes','.')
        try:
            self.build_step(build, [*command, '--phase'], 'all')

        finally:
            self.collect_compiler_cache(build)

        # Compare remote snapshot identity with the sending checkout before packaging.
        receipt=json.loads(self.docker('exec',build,'cat','/work/source/build/test-runner/test-runner.json'))
        if receipt['source_sha256']!=config['source_sha256']:raise ValueError('remote source snapshot differs')
        write(self.directory/'build-receipt.json',receipt)
        self.docker('exec','-w','/work/source',build,'python3','modules/application/deployment/deploy_cluster.py','pack','--source','/work/source',
                    '--build','/work/source/build/test-runner','--pg-deps',receipt['dependencies']['pg'],'--duckdb-root',receipt['dependencies']['duckdb'],'--output','/work/release.tar.gz','--without-metadata',timeout=1800)
        self.docker('exec',build,'tar','-xzf','/work/release.tar.gz','-C','/work/release',timeout=300)
        self.docker('exec',build,'chmod','-R','a+rX','/work/release')
        self.remote.run(['chmod','777',base,base+'/results',base+'/results/telemetry',base+'/logs',base+'/worker'])
        run={'run_id':self.run_id,'master_endpoint':self.site['host']+':'+str(self.site['ports']['master']),
             'manifest':read(root/'scripts/nightly/dataset.json'),'oracle_module_sha256':self.site['oracle_module_sha256']}
        write(self.directory/'run.json',run)
        self.remote.upload(self.directory/'run.json',base+'/run.json')
        self.remote.download(base+'/release/manifest.json',self.directory/'release-manifest.json')
        write(self.directory/'prepared-artifacts.json', {'spark_jar_sha256':self.remote.run(['sha256sum',base+'/full-runner.jar']).split()[0]})
        self.docker('rm','-f',build)
        self.owned.remove(build)
        print('Nightly isolated build/package prepared; no SQL executed',flush=True)

    def start_compute(self, config, mounts, env, source):
        site = self.site
        resources = site['resources']
        host = site['host']
        master = f'{host}:{site["ports"]["master"]}'
        native_env = {canonical_environment(key): value for key, value in env.items()
                      if key.startswith(('CSPARK_', 'LEMO_'))}
        container_env = {key: value for key, value in env.items()
                         if not key.startswith(('CSPARK_', 'LEMO_'))}
        runtime_filter = config.get('runtime_filter')
        options = {'--planning-engine': site.get('planning_engine', 'duckdb'),
                   '--aqe': 'off' if runtime_filter is not None else 'on',
                   '--task-timeout-ms': 300000, '--admission-timeout-ms': 300000}
        if runtime_filter is not None:
            options['--native-optimizer-rule'] = 'runtime-filter=' + runtime_filter
        tables = read(self.directory/'run.json')['manifest']['tables']
        shared_tables = {}
        if source:
            options['--object-table'] = [f'{table["name"]}={source["prefix"]}{file["file"]}'
                                         for table in tables for file in table['files']]
            if site.get('extensions'):
                options['--extensions'] = '/extensions'
        else:
            shared_tables = {table['name']: ['/work/dataset/' + file['file'] for file in table['files']]
                             for table in tables}
        master_config = dict(listen=master, advertise_host=host, state_directory='/work/results/master',
                             frontend_roles=['bench'], metadata=None, shared_tables=shared_tables,
                             options=options, environment=native_env)
        instances = [('control', 'master', master_config, resources['control_cpus'],
                      resources['control_memory'], mounts)]
        for index in range(2):
            name = f'worker{index}'
            worker_config = dict(master=master, listen=f'{host}:{site["ports"][name]}', advertise_host=host,
                                 state_directory=f'/work/worker/state{index}', slots=resources['slots'],
                                 threads=resources['threads'], memory_bytes=resources['worker_execution_bytes'],
                                 options={'--heartbeat-ms': 1000},
                                 environment={**native_env, 'LEMO_WORKER_RESOURCE_MODE': 'shared'})
            instances.append((name, 'worker', worker_config, resources['worker_cpus'][index],
                              resources['worker_memory'],
                              [mount for mount in mounts if mount[1] != '/work/dataset'] if source else mounts))
        for name, role, settings, _, _, _ in instances:
            relative = Path('instances') / name
            local = self.directory / relative / 'conf' / (role + '.conf')
            local.parent.mkdir(parents=True)
            write(local, settings)
            remote = f'{self.base}/{relative.as_posix()}'
            self.remote.run(['install', '-d', '-m', '755', remote + '/conf'])
            # The unprivileged launcher writes its snapshot into the instance directory.
            self.remote.run(['chown', '1001:1001', remote])
            self.remote.run(['chmod', '755', remote])
            self.remote.upload(local, remote + '/conf/' + local.name)
            self.remote.run(['chmod', '644', remote + '/conf/' + local.name])
        return [self.launch(name, site['images']['cspark'],
                            ['python3', '/work/release/modules/application/runtime/start_role.py', role,
                             '--instance-dir', '/work/instances/' + name],
                            cpus, memory, role_mounts, container_env, 1001)
                for name, role, _, cpus, memory, role_mounts in instances]

    def execute(self,config):
        self.trace = config.get('mode') == 'cspark-trace'
        s,r,b=self.site,self.site['resources'],self.base
        mounts=[(b,'/work',False),(s['dataset'],'/work/dataset',True)]
        if getattr(self, 'prepared_base', None):
            mounts += [(self.prepared_base+'/release','/work/release',True),
                       (self.prepared_base+'/source','/work/source',True)]
        env={'LD_LIBRARY_PATH':'/work/release/lib:/work/release/pg/install/lib','USER':'bench','LOGNAME':'bench','HOME':'/home/bench','CSPARK_PG_RPC_TIMEOUT_MS':'360000','TMPDIR':'/work/worker'}
        source = s.get('object_source')
        if source:
            if config.get('mode') != 'cspark-trace':raise ValueError('object source requires selected-query observation')
            prefix = source['prefix']
            if not prefix.startswith(('s3://','hdfs://')) or not prefix.endswith('/') or any(c in prefix for c in '?#[*\\\r\n'):
                raise ValueError('invalid exact object source prefix')
            allowed={'CSPARK_S3_ENDPOINT','CSPARK_S3_URL_STYLE','CSPARK_S3_USE_SSL','AWS_REGION','CSPARK_HDFS_ENDPOINT','CSPARK_HDFS_AUTHORITY','CSPARK_HDFS_USER',
                     'CSPARK_HDFS_READ_BACKEND','CSPARK_HDFS_RPC_ENDPOINT','CSPARK_HDFS_RESULT_WRITE','HADOOP_CONF_DIR','CSPARK_STORAGE_MODE','CSPARK_RESULT_ROOT'}
            if not set(source.get('environment',{})) <= allowed:raise ValueError('unsupported object source environment')
            env.update(source.get('environment',{}))
            if not s.get('extensions'):raise ValueError('object source requires a verified extensions directory')
            mounts.append((s['extensions'],'/extensions',True))
        elif s.get('hdfs_dataset'):
            prefix = s['hdfs_dataset']['prefix']
            source = {'prefix': prefix}
            env.update(CSPARK_HDFS_READ_BACKEND='libhdfspp',
                       CSPARK_HDFS_AUTHORITY=urlsplit(prefix).netloc,
                       CSPARK_HDFS_RPC_ENDPOINT=config['nightly']['environment']['hdfs_rpc_endpoint'])
        if source:
            env['CSPARK_EXTENSION_DIRECTORY']='/extensions'
        if config.get('mode') == 'cspark-trace':
            env['CSPARK_SHUFFLE_PARQUET_EXPERIMENT'] = config.get('parquet_experiment','baseline')
            for key, value in config.get('shuffle_output_budgets', {}).items():
                env['CSPARK_SHUFFLE_OUTPUT_' + key.upper() + '_BYTES'] = str(value)
        env = {canonical_environment(key): value for key, value in env.items()}
        workload=self.start_compute(config,mounts,env,source)
        control=workload[0]
        # The client waits for two registered idle Workers before signalling ready.
        self.docker('exec','-d',*[arg for key,value in env.items() if key.startswith('LEMO_')
                                 for arg in ('-e',f'{key}={value}')],control,
                    'sh','-c','exec python3 /work/source/scripts/nightly/cspark_client.py > /work/logs/cspark.log 2>&1')
        self.wait('cspark.ready',180,workload)
        once=config.get('mode') in ('cspark-single-round', 'cspark-trace')
        if not once:
            sm=[(b,b,False),(s['dataset'],b+'/dataset',True),(s['spark'],'/spark',True),*java_mounts(s)]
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
            workload += [sc,sw]
        for round_id in config['rounds']:
            for engine in (['cspark'] if once else ['cspark','spark'] if round_id%2==0 else ['spark','cspark']):
                print('Nightly %s R%d'%(engine,round_id),flush=True)
                self.remote.run(['touch',b+'/turn-'+engine+'-'+str(round_id)])
                self.wait(engine+'-round'+str(round_id)+'.done',33000,workload)
        # Oracle runs only after both timed workloads. Free their resource reservations.
        for name in workload:self.docker('stop','--time','30',name)
        if not config.get('trace_skip_oracle'):
            oracle=self.launch('oracle',s['images']['cspark'],['python3','/work/source/scripts/nightly/oracle.py'],r['spark_worker_cpus'],'48g',mounts+[(s['oracle_python'],'/oracle-python',True)],{'PYTHONPATH':'/oracle-python'})
            self.wait('oracle.done',33000,[oracle])
        data=self.remote.run(['tar','-czf','-','--exclude=results/frontend','--exclude=results/socket','--exclude=results/password','--exclude=oracle/temp','-C',b,'results','spark-results','oracle','logs'],binary=True,timeout=600)
        bundle=self.directory/'evidence.tar.gz';bundle.write_bytes(data)
        with tarfile.open(bundle) as archive:
            for member in archive.getmembers():
                if Path(member.name).is_absolute() or '..' in Path(member.name).parts or not (member.isfile() or member.isdir()):
                    raise ValueError('unsafe evidence archive')
            archive.extractall(self.directory)
        write(self.directory/'nightly-config.json',config)
        if once:
            from nightly_compare import assemble_cspark_once
            report=assemble_cspark_once(self.directory,config)
        else:
            assemble(self.directory,config)
            report=preview(self.directory,config)
        if config.get('mode') == 'cspark-trace':
            return report
        (self.directory/'report.html').write_text((self.directory/'nightly.html').read_text())
        return report


class Progress:
    """A live report exists from startup, including on failure; no implicit archive."""
    def __init__(self, directory, interval=60):
        self.directory = directory
        self.interval = interval
        self.guard = threading.Lock()
        self.stage = '初始化'
        self.stop = threading.Event()
        self.thread = threading.Thread(target=self.loop, daemon=True)

    def update(self, stage, terminal=False):
        with self.guard:
            self._update(stage, terminal)

    def _update(self, stage, terminal=False):
        self.stage = stage
        temporary = self.directory/'state.json.tmp'
        write(temporary, {'status': stage, 'time': datetime.now(timezone.utc).isoformat()})
        temporary.replace(self.directory/'state.json')
        path = self.directory/'nightly.html'
        if not (self.directory/'nightly.json').exists() and not (self.directory/'cspark-single-round.json').exists() and (not terminal or not path.exists()):
            path.write_text('<!doctype html><meta charset="utf-8"><h1>Nightly 状态</h1><p>'+html.escape(stage)+'</p><p>尚未归档；运行中页面不是最终 SQL 结论。</p>')
        print('Nightly: '+stage+' | Report: '+str(path), flush=True)

    def loop(self):
        while not self.stop.wait(self.interval):
            self.update(self.stage)

    def __enter__(self):
        self.update(self.stage)
        self.thread.start()
        return self

    def __exit__(self, *args):
        self.stop.set()
        self.thread.join()


class ResourceLease:
    def __init__(self,remote,site,root,run_id,prepare,once,exclusive):
        self.remote=remote
        self.site=copy.deepcopy(site)
        self.process=None
        r=site['resources']
        control=len(cpu_list(r['control_cpus']))
        workers=[len(cpu_list(c)) for c in r['worker_cpus']]
        execution=max(sum(workers),len(cpu_list(r['spark_worker_cpus'])))
        memory=(memory_bytes(site['build_memory']) if prepare else
                max(sum(memory_bytes(r['worker_memory']) for _ in workers)+memory_bytes(r['control_memory'])
                    +(0 if once else memory_bytes(r['spark_worker_memory'])+memory_bytes(r['control_memory'])),
                    memory_bytes('48g')))
        self.control=control
        self.workers=workers
        self.request={'run_id':run_id,'host':site['host'],'remote_parent':site['remote_parent'],
                      'exclusive':exclusive,'cpu_count':site.get('build_cpus', control) if prepare else control+execution,
                      'memory':memory,'disk':memory_bytes(site.get('minimum_run_disk','32g')),
                      'host_reserve':memory_bytes(site.get('host_memory_reserve','16g')),
                      'port_names':list(site['ports']), 'wait_seconds':site.get('resource_wait_seconds',600),
                      'service_containers':site.get('service_containers',{}),
                      'build_key':hashlib.sha256(str(root).encode()).hexdigest() if prepare else None}

    def acquire(self,progress):
        source=(Path(__file__).parent/'nightly_resources.py').read_text()
        command=[*self.remote.prefix,'ssh',*self.remote.options,self.remote.target,
                 shlex.join(resource_helper(self.site,source,self.request))]
        self.process=subprocess.Popen(command,stdin=subprocess.PIPE,stdout=subprocess.PIPE,
                                      stderr=subprocess.PIPE,env=self.remote.environment)
        while True:
            line=self.process.stdout.readline()
            if not line:
                error=self.process.stderr.read().decode(errors='replace')
                raise RuntimeError('remote resource admission failed: '+error[-2000:])
            event=json.loads(line)
            if 'allocated' not in event:
                progress.update('等待远端资源：'+event.get('waiting','资源不足'))
                continue
            allocation=event['allocated']
            site=self.site
            site['_allocation']=allocation
            site['ports']=allocation['ports']
            cpus=allocation['cpus']
            fmt=lambda values: ','.join(map(str,values))
            if self.request['build_key']:
                site['_build_cpu_affinity']=fmt(cpus)
            else:
                site['resources']['control_cpus']=fmt(cpus[:self.control])
                remaining=cpus[self.control:]
                offset=0
                groups=[]
                for count in self.workers:
                    groups.append(fmt(remaining[offset:offset+count]));offset+=count
                site['resources']['worker_cpus']=groups
                site['resources']['spark_worker_cpus']=fmt(remaining)
            return site

    def close(self):
        if self.process is None:
            return
        if self.process.stdin:
            self.process.stdin.close()
        try:
            self.process.wait(timeout=45)
        except subprocess.TimeoutExpired:
            self.process.terminate()
            self.process.wait(timeout=15)
        if self.process.stdout:self.process.stdout.close()
        if self.process.stderr:self.process.stderr.close()


def prepared_input(root, path=None):
    pointer = Path(path) if path else root/'runs/nightly/prepared.json'
    if not pointer.exists():
        raise ValueError('没有已登记的制品；执行阶段不会自动编译。请先运行 --nightly --prepare-only，再预检并运行；用户要求跑 nightly 已包含必要构建授权，无需再次确认。也可用 --nightly-prepared 指定已准备目录')
    directory = pointer if pointer.is_dir() else Path(read(pointer)['directory'])
    if not directory.is_dir():
        raise ValueError('准备目录不存在；请先运行 --nightly --prepare-only，或指定有效的 --nightly-prepared 目录；执行阶段不会自动编译')
    state = read(directory/'state.json')
    if state.get('status') != 'prepared':
        raise ValueError('制品尚未准备完成；请核对准备报告，完成 --nightly --prepare-only 后再运行；执行阶段不会自动编译')
    manifest = read(directory/'source-manifest.json')
    # Require exact build inputs; report-only changes do not require recompilation.
    prefixes = ('cmake/', 'modules/', 'patches/')
    expected = {k:v for k,v in manifest.items() if k.startswith(prefixes) or k=='CMakeLists.txt'}
    actual_names = {str(p.relative_to(root)) for name in prefixes for p in (root/name).rglob('*') if p.is_file()}
    actual_names.add('CMakeLists.txt')
    if set(expected) != actual_names or any(digest(root/k)!=v for k,v in expected.items()):
        raise ValueError('制品源码与当前构建输入不一致；请先运行 --nightly --prepare-only，再预检并运行；执行阶段不隐式重编译')
    report_only = {'scripts/nightly_report.py', 'scripts/nightly_compare.py'}
    for name, checksum in manifest.items():
        if name.startswith('scripts/') and name not in report_only:
            if not (root/name).is_file() or digest(root/name) != checksum:
                raise ValueError('Prepared runtime script changed: '+name+'; run --nightly --prepare-only')
    launcher = 'modules/application/runtime/start_role.py'
    release = read(directory/'release-manifest.json')['files']
    if release.get(launcher) != digest(root/launcher):
        raise ValueError('制品缺少当前角色启动脚本；请先运行 --nightly --prepare-only')
    return directory, state


def workflow(root=ROOT,*,downloads_dir=None,check_only=False,prepare_only=False,build_jobs=None,site_path=None,prepared=None,cspark_once=False,spark_baseline=None,trace_queries=None,shuffle_memory_bytes=None,shuffle_disk_bytes=None,runtime_filter=None,exclusive=False,parquet_diagnostics=False,parquet_experiment=None,trace_skip_oracle=False,build_keep_going=False):
    root=Path(root).resolve()
    if trace_skip_oracle and not trace_queries:
        raise ValueError('--trace-skip-oracle requires --tpcds-trace')
    if parquet_experiment is not None and (not trace_queries or not parquet_diagnostics or parquet_experiment not in ('baseline','no-bloom','no-dictionary','no-statistics')):
        raise ValueError('Parquet experiments require diagnostic trace artifacts')
    if runtime_filter is not None and (not trace_queries or runtime_filter not in ('on','off')):
        raise ValueError('Runtime filter override requires trace mode and on/off')
    budgets={key:value for key,value in (('memory',shuffle_memory_bytes),('disk',shuffle_disk_bytes)) if value is not None}
    if budgets and (not trace_queries or any(not isinstance(v,int) or not 0<=v<=2**63-1 for v in budgets.values())):
        raise ValueError('Shuffle output budget overrides require trace mode and unsigned INT64 budgets')
    if cspark_once and not spark_baseline:
        raise ValueError('cspark 单轮报告需要 --spark-baseline 指向已有完整 nightly 的 Spark 结果；不会重跑 Spark')
    site=site_config(site_path)
    build_jobs=build_parallelism(site, build_jobs)
    if downloads_dir is not None:
        value = str(downloads_dir)
        if not re.fullmatch(r'/[A-Za-z0-9_./-]+', value) or '..' in Path(value).parts:
            raise ValueError('downloads-dir must be an absolute remote host path')
        site['downloads_dir'] = value
    if trace_queries and site.get('object_source'):
        site.pop('hdfs_dataset', None)
    try:
        selected = None if prepare_only else prepared_input(root, prepared)
        if selected:
            prepared_config=read(selected[0]/'nightly-config.json')
            if bool(prepared_config.get('duckdb_parquet_diagnostics')) != parquet_diagnostics:
                raise ValueError('Prepared DuckDB diagnostic mode differs; prepare/select a matching artifact')
            if site.get('hdfs_dataset'):
                release = read(selected[0]/'release-manifest.json')['files']
                if 'third_party/hdfspp/sdk-receipt.json' not in release:
                    raise ValueError('HDFS 数据源需要含 libhdfspp 的制品；请先运行 --nightly --prepare-only')
            if not (trace_queries or cspark_once):
                helper = 'scripts/nightly/FullRunner.scala'
                if digest(root/helper) != read(selected[0]/'source-manifest.json').get(helper):
                    raise ValueError('Spark 驱动已变化，请先运行 --nightly --prepare-only')
        # Execution traces queue first: another valid lock owner may still be
        # using the fixed ports. Read-only checks never acquire a host lock.
        from nightly_readiness import verify
        facts=verify(Remote(site), root, site, *selected) if check_only else None
    except Exception as error:
        failed = root/'runs/nightly'/('failed-'+uuid.uuid4().hex[:12])
        failed.mkdir(parents=True, exist_ok=False)
        with Progress(failed) as progress:
            progress.update('预检失败：'+str(error))
        raise
    if check_only:return facts
    run_id=datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%Sz').lower()+'-'+uuid.uuid4().hex[:8]
    directory=root/'runs/nightly'/run_id
    directory.mkdir(parents=True,exist_ok=False)
    deployment=Deployment(site,directory,run_id)
    remote=deployment.remote
    lease=ResourceLease(remote,site,root,run_id,prepare_only,cspark_once or bool(trace_queries),exclusive)
    with Progress(directory) as progress:
        deployment.progress = progress
        try:
            progress.update('动态申请远端资源：' + ('性能独占' if exclusive else '共享验证'))
            site=lease.acquire(progress)
            deployment.site=site
            write(directory/'resource-allocation.json',site['_allocation'])
            progress.update('准备环境并校验固定输入' if prepare_only else '快速核对已准备环境；不编译、不重扫数据')
            from nightly_readiness import capture, require_unchanged, verify, publish
            environment_stamp = None
            if prepare_only:
                # A prior successful byte verification can be reused while all
                # file identities and configuration remain unchanged.
                pointer = root/'runs/nightly/prepared.json'
                try:
                    previous = Path(read(pointer)['directory'])
                    previous_state = read(previous/'state.json')
                    facts = verify(remote, root, site, previous, previous_state, include_release=False)
                    environment_stamp = read(previous/'ready-environment.json')['environment']
                except (OSError, ValueError, KeyError, RuntimeError):
                    environment_stamp = capture(remote, root, site)
                    facts = preflight(site)
                    require_unchanged(environment_stamp, capture(remote, root, site))
                source_sha=snapshot(root,directory)
            else:
                # Execution consumes the prepared environment. It never scans
                # SF10/JAR bytes again, compiles, or synchronizes a new snapshot.
                facts=verify(remote, root, site, *selected)
                old, _ = selected
                shutil.copyfile(old/'source-manifest.json', directory/'source-manifest.json')
                source_sha=read(old/'nightly-config.json')['source_sha256']
            write(directory/'host-preflight.json',facts)
            config=make_config(root,site,directory,run_id,source_sha,facts)
            config['duckdb_parquet_diagnostics']=parquet_diagnostics
            config['build_keep_going']=bool(prepare_only and build_keep_going)
            if parquet_experiment is not None:config['parquet_experiment']=parquet_experiment
            config['nightly']['resources']['allocation']=site['_allocation']
            validate_config(config)
            if cspark_once:
                config.update(mode='cspark-single-round', engines=['cspark'], rounds=[0], spark_baseline=str(Path(spark_baseline).resolve()))
                config['spark_baseline_allow_build_image_difference'] = site.get('spark_baseline_allow_build_image_difference', False)
                config['spark_baseline_allow_cpu_affinity_difference'] = site.get('spark_baseline_allow_cpu_affinity_difference', False)
            if trace_queries:
                config.update(mode='cspark-trace', engines=['cspark'], rounds=[0], queries=trace_queries, trace=True)
                config['nightly']['environment']['topology'] = 'single host, two cspark Workers'
                config['shuffle_output_budgets']=budgets
                if runtime_filter is not None:
                    config['runtime_filter'] = runtime_filter
                if trace_skip_oracle:
                    config['trace_skip_oracle'] = True
                config['nightly']['procedure'] = [
                    'selected SF10 SQL trace once on cspark; no Spark workload or nightly archive',
                    'fixed read-only data and SQL pins; prepared Release artifact; startup excluded from SQL timing',
                    'AQE on' if runtime_filter is None else 'AQE off; runtime-filter='+runtime_filter,
                    'DuckDB oracle skipped; result comparison not verified' if trace_skip_oracle else
                    'DuckDB 2.0.0 same-file oracle; exact numeric and duplicate-sensitive comparison']
            write(directory/'nightly-config.json',config)
            if prepare_only:
                progress.update('显式构建与打包；不执行 SQL')
                deployment.prepare(root,config,build_jobs,facts)
                publish(remote, root, site, directory, deployment.base, environment_stamp, facts)
                progress.stop.set()
                progress.thread.join()
                progress.update('prepared')
                write(directory/'state.json',{'status':'prepared','remote':deployment.base,'host':site['host'],'sql_executed':False})
                write(root/'runs/nightly/prepared.json',{'directory':str(directory)})
            else:
                progress.update('核验并部署现成制品；不编译')
                old, state = selected
                if state.get('host') != site['host']:raise ValueError('制品属于不同主机')
                base=state['remote']
                remote.run(['mkdir',deployment.base])
                remote.run(['mkdir',*[deployment.base+'/'+n for n in ('source','release','logs','results','results/telemetry','spark-results','oracle','classes','events','conf','worker','spark-local','spark-work')]])
                deployment.prepared_base = base
                # Sources and release are read-only mounts of the ready package.
                # Only the tiny Spark driver JAR needs the per-run host pathname.
                remote.run(['cp',base+'/full-runner.jar',deployment.base+'/full-runner.jar'])
                remote.run(['chmod','777',deployment.base,*[deployment.base+'/'+n for n in ('results','results/telemetry','logs','worker')]])
                run = {'run_id':run_id,'master_endpoint':site['host']+':'+str(site['ports']['master']),'manifest':read(root/'scripts/nightly/dataset.json'),'oracle_module_sha256':site['oracle_module_sha256'],
                       'rounds':config['rounds'], 'queries':config['queries'], 'trace': bool(trace_queries)}
                if site.get('hdfs_dataset'):
                    run['spark_parquet_prefix'] = 'hdfs://'+facts['hdfs_rpc_endpoint']+urlsplit(site['hdfs_dataset']['prefix']).path
                write(directory/'run.json',run)
                remote.upload(directory/'run.json',deployment.base+'/run.json')
                progress.update('执行选定 SQL trace，跳过 oracle' if trace_skip_oracle else
                                '执行选定 SQL trace，随后 oracle；非 nightly' if trace_queries else '执行 cspark 99 SQL 单轮，随后 oracle；非完整 nightly' if cspark_once else '执行双引擎 99 SQL / R0–R3，随后 oracle 和报告')
                if trace_queries:
                    from nightly.resource_sampling import ResourceSampling
                    with ResourceSampling(site, directory):
                        deployment.execute(config)
                else:
                    deployment.execute(config)
                progress.stop.set()
                progress.thread.join()
                if cspark_once or trace_queries:
                    report=read(directory/'cspark-single-round.json')
                    verified = ('oracle 未运行' if trace_skip_oracle else
                                'oracle 相同 %d/%d' % (report['oracle_matched'], len(config['queries'])))
                    progress.update('完成：cspark 成功 %d/%d，%s；非完整 nightly，未归档' %
                                    (report['succeeded'], len(config['queries']), verified), terminal=True)
                else:
                    report=read(directory/'nightly.json')
                    count=sum(q['cspark']['success'] for q in report['queries'])
                    progress.update('完成：cspark 正式轮成功 %d/99；请查看最终结果，未归档'%count,terminal=True)
        except BaseException as error:
            progress.update('失败或中断：'+str(error))
            raise
        finally:
            if not deployment.cleanup():
                progress.update('已结束；清理异常，请查看 cleanup.json', terminal=True)
            lease.close()
    if trace_queries:
        from tpcds_trace import render_trace
        render_trace(directory)
    print('Report: '+str(directory/'nightly.html'),flush=True)
    return directory
