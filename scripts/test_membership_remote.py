"""Explicitly selected, resource-capped remote wire acceptance; never run by all.

Configuration contains owned paths/image IDs and SSH control sockets, no passwords.
"""
import hashlib
import json
import os
from pathlib import Path
import re
import shlex
import subprocess
import tarfile
import time
import unittest

from nightly_remote import build_cache_options, cache_container_arguments

ROOT = Path(__file__).resolve().parents[1]
from grpc_transport import _messages
from rpc_fixture import channel, call
from bootstrap_grpc import archive_verified

def run(argv, **kwargs):
    return subprocess.run(list(map(str, argv)), check=True, **kwargs)

def ssh(config, host, argv, **kwargs):
    return run(['ssh', '-S', config['ssh_dir'] + '/' + host, '-o', 'BatchMode=yes', '-o', 'ConnectTimeout=8',
                'root@' + host, shlex.join(list(map(str, argv)))], **kwargs)

def output(config, host, argv):
    return ssh(config, host, argv, text=True, capture_output=True, timeout=30).stdout.strip()

def digest(path):
    return hashlib.sha256(Path(path).read_bytes()).hexdigest()

def transfer(config, source, source_args, target, target_args):
    a=['ssh','-S',config['ssh_dir']+'/'+source,'-o','BatchMode=yes','root@'+source,shlex.join(source_args)]
    b=['ssh','-S',config['ssh_dir']+'/'+target,'-o','BatchMode=yes','root@'+target,shlex.join(target_args)]
    with subprocess.Popen(a,stdout=subprocess.PIPE) as sender:
        result=subprocess.run(b,stdin=sender.stdout,timeout=300)
        sender.stdout.close()
        if sender.wait()!=0 or result.returncode:raise RuntimeError('owned artifact transfer failed')

def rpc(endpoint, body):
    with channel('%s:%s' % endpoint) as connection:
        response = call(connection, 6, 'LEMO_CLUSTER 1 ' + body)
    if response.status: raise RuntimeError(response.body.decode())
    return response.body.decode()

class RemoteMembership(unittest.TestCase):
    def test_capped_remote_membership(self):
        self.assertIn('LEMO_MEMBERSHIP_REMOTE_CONFIG',os.environ,'explicit remote configuration required')
        config=json.loads(Path(os.environ['LEMO_MEMBERSHIP_REMOTE_CONFIG']).read_text())
        master,load=config['master'],config['load'];remote=config['root'];out=ROOT/config['output']
        generated = Path(_messages().__file__)
        pins = json.loads((ROOT/'scripts/grpc-sources.json').read_text())
        archive_cache = ROOT/'.deps/grpc-downloads'
        for pin in pins:
            self.assertTrue(archive_verified(archive_cache/pin['archive'], pin), 'prepare pinned gRPC archives locally first')
        self.assertTrue(remote.startswith('/tmp/lemo-membership-') and len(remote.split('/'))==3)
        self.assertTrue(out.resolve().is_relative_to((ROOT/'runs').resolve()))
        out.mkdir(parents=True,exist_ok=False)
        names={role:config['name']+'-'+role for role in ('build','master','load')}
        started=[];history=[];success=False
        def log(message):print(message,flush=True)
        def docker(host,args):return output(config,host,['docker',*args])
        def phase(name,active=12000,**extra):
            value=dict(name=name,active=active,**extra);text=json.dumps(value)
            # stdin avoids shell interpretation of the JSON.
            ssh(config,load,['sh','-c','cat > '+remote+'/load/phase.tmp && mv '+remote+'/load/phase.tmp '+remote+'/load/phase.json'],input=text,text=True,timeout=20)
        def sample(name):
            text=rpc(endpoint,'members');lines=text.splitlines();counts={}
            for line in lines[1:]:
                state=shlex.split(line)[4];counts[state]=counts.get(state,0)+1
            stats=json.loads(output(config,load,['cat',remote+'/load/stats.json']))
            resources={h:docker(h,['stats','--no-stream','--format','{{json .}}',names[r]]) for h,r in [(master,'master'),(load,'load')]}
            row=dict(time=time.time(),phase=name,members=counts,load=stats,resources=resources)
            history.append(row);(out/'samples.json').write_text(json.dumps(history,indent=2)+'\n')
            for h,r in [(master,'master'),(load,'load')]:
                self.assertEqual(docker(h,['inspect','--format','{{.State.Running}} {{.State.OOMKilled}}',names[r]]),'true false')
            log('%s members=%s heartbeats=%s errors=%s p99_ms=%s'%(name,counts,stats.get('heartbeats',0),stats.get('errors',0),stats.get('latency_ms',{}).get('0.99')))
            return row
        def until(name,predicate,seconds):
            deadline=time.monotonic()+seconds
            while True:
                row=sample(name)
                if predicate(row):return row
                self.assertLess(time.monotonic(),deadline,'membership convergence deadline: '+name)
                time.sleep(5)
        def hold(name,seconds,alive):
            end=time.monotonic()+seconds
            while time.monotonic()<end:
                row=sample(name);self.assertEqual(row['members'].get('alive',0),alive,'healthy members expired: '+name)
                time.sleep(5)
        try:
            # The isolated load image must already contain the pinned Python runtime.
            docker(load,['run','--rm','--read-only','--network','none','--cpus','0.75','--memory','768m',
                         '--pids-limit','128',config.get('load_image',config['build_image']),'python3','-c',
                         "import importlib.metadata as m; assert m.version('grpcio')=='1.76.0'; assert m.version('protobuf')=='6.33.0'"])
            # New owned roots; existing checkouts, builds and containers are read-only.
            for host in {master,load}:
                ssh(config,host,['sh','-c','test ! -e '+remote+' && mkdir -m 700 '+remote+' && mkdir '+remote+'/source '+remote+'/deps '+remote+'/release '+remote+'/state '+remote+'/load'],timeout=20)
            files=sorted(set(run(['git','ls-files','-co','--exclude-standard'],cwd=ROOT,text=True,capture_output=True).stdout.splitlines()))
            manifest={name:digest(ROOT/name) for name in files if (ROOT/name).is_file()}
            manifest['scripts/transport_pb2.py']=digest(generated)
            manifest['scripts/values_pb2.py']=digest(generated.with_name('values_pb2.py'))
            (out/'source-manifest.json').write_text(json.dumps(manifest,indent=2)+'\n')
            bundle=out/'source.tar.gz'
            with tarfile.open(bundle,'w:gz') as archive:
                for name in manifest:archive.add(generated.parent/Path(name).name if name in ('scripts/transport_pb2.py','scripts/values_pb2.py') else ROOT/name,arcname=name,recursive=False)
            with bundle.open('rb') as stream:ssh(config,load,['tar','-xzf','-','-C',remote+'/source'],stdin=stream,timeout=120)
            grpc_bundle=out/'grpc-sources.tar'
            with tarfile.open(grpc_bundle,'w') as archive:
                for pin in pins:archive.add(archive_cache/pin['archive'],arcname=pin['archive'],recursive=False)
            with grpc_bundle.open('rb') as stream:
                ssh(config,load,['sh','-c','mkdir '+remote+'/deps/grpc-downloads && tar -xf - -C '+remote+'/deps/grpc-downloads'],stdin=stream,timeout=300)
            dep=config['dependency_source'];pg=dep+'/source/.deps/pg-portal';duck=dep+'/unified-source/.deps/duckdb-2.0.0'
            transfer(config,master,['tar','-cf','-','-C',duck,'duckdb.h','libduckdb.so','duckdb-shared-libs-linux-amd64.tar.gz','v2.0.0-source.tar.gz','source/src/include','source/extension/core_functions/include/core_functions/scalar/generic_functions.hpp'],
                     load,['sh','-c','mkdir '+remote+'/deps/duckdb && tar -xf - -C '+remote+'/deps/duckdb'])
            transfer(config,master,['tar','-cf','-','-C',pg,'portal-build.json','install'],
                     load,['sh','-c','mkdir '+remote+'/deps/pg && tar -xf - -C '+remote+'/deps/pg'])
            cache_site = dict(config, images={'build': config['build_image']})
            caches = build_cache_options(cache_site)
            ssh(config, load, ['mkdir', '-p', *(path for path, _, _ in caches['mounts'])])
            log('PREPARE isolated Linux build: 1 CPU, 2 GiB, one build job; dependencies read-only')
            docker(load,['run','-d','--name',names['build'],'--label','lemo.membership-test='+config['name'],
                         '--cpus','1','--memory','2g','--memory-swap','2g','--pids-limit','128','--network','none',
                         '--mount','type=bind,src='+remote+'/source,dst=/work','--mount','type=bind,src='+remote+'/deps,dst=/deps,readonly',
                         *cache_container_arguments(caches), '-w','/work',config['build_image'],'sleep','infinity']);started.append((load,'build'))
            build_args=['python3','scripts/run_tests.py','--tests','cluster_registry','--prepare-only','--prepare-target','cluster_membership_server_fixture',
                        '--duckdb-root','/deps/duckdb','--pg-deps','/deps/pg','--cache-from','/deps/grpc-downloads',*caches['arguments'],'--build-jobs','1','--jobs','1','--build-type','Release']
            for extra in (['--list'],[]):
                with (out/('prepare-list.log' if extra else 'prepare.log')).open('w') as stream:
                    ssh(config,load,['docker','exec',names['build'],'nice','-n','15',*[arg for arg in build_args if not extra or arg!='--prepare-only'],*extra],stdout=stream,stderr=subprocess.STDOUT,timeout=1800)
            binary=remote+'/source/build/test-runner/cluster_membership_server_fixture'
            libs=docker(load,['exec',names['build'],'ldd','/work/build/test-runner/cluster_membership_server_fixture'])
            self.assertNotIn('not found',libs);(out/'ldd.txt').write_text(libs+'\n')
            ssh(config,load,['cp',binary,remote+'/release/server'],timeout=30)
            for soname,path in re.findall(r'\s*(\S+) => (/\S+) \(',libs):
                if re.fullmatch(r'lib(c|m|dl|rt|pthread|resolv|util)\.so(?:\..*)?',soname):continue
                docker(load,['cp','-L',names['build']+':'+path,remote+'/release/'+soname])
            transfer(config,load,['tar','-cf','-','-C',remote+'/release','.'],master,['tar','-xf','-','-C',remote+'/release'])
            runtime=['--network','host','--read-only','--ulimit','nofile=65536:65536','--pids-limit','128','--label','lemo.membership-test='+config['name']]
            docker(master,['run','-d','--name',names['master'],*runtime,'--cpus','1','--memory','1g','--memory-swap','1g',
                           '--mount','type=bind,src='+remote+'/release,dst=/release,readonly','--mount','type=bind,src='+remote+'/state,dst=/state',
                           '-e','LD_LIBRARY_PATH=/release',config['master_image'],'/release/server',master,'/state/master']);started.append((master,'master'))
            deadline=time.monotonic()+20;endpoint=None
            while endpoint is None:
                text=docker(master,['logs',names['master']]);match=re.search(r'endpoint=(\S+):(\d+)',text)
                if match:endpoint=(match[1],int(match[2]));break
                self.assertLess(time.monotonic(),deadline,'master startup failed: '+text);time.sleep(1)
            phase('ramp-1000',1000)
            docker(load,['run','-d','--name',names['load'],*runtime,'--cpus','0.75','--memory','768m','--memory-swap','768m',
                         '--mount','type=bind,src='+remote+'/source/scripts,dst=/scripts,readonly','--mount','type=bind,src='+remote+'/load,dst=/state',
                         '-e','LEMO_RPC_PYTHON_MODULE_DIRECTORY=/scripts',config.get('load_image',config['build_image']),'python3','/scripts/membership_wire_load.py','--master',master,'--port',str(endpoint[1]),'--bind',load,
                         '--count','12000','--rate','200','--root','/state','--prefix',config['name']]);started.append((load,'load'))
            deadline=time.monotonic()+30
            while 'READY' not in docker(load,['logs',names['load']]):
                self.assertLess(time.monotonic(),deadline,'load startup deadline');time.sleep(1)
            time.sleep(2)
            for count in (1000,5000,12000):
                name='ramp-'+str(count);phase(name,count)
                until(name,lambda row:row['members'].get('alive',0)==count,120)
                hold(name,20,count)
            baseline=sample('baseline');self.assertEqual(baseline['load'].get('generation_changes',0),0,'healthy nodes were unnecessarily replaced')
            # Silence only our senders; never change shared host firewall or qdisc.
            phase('short-gap',pause_fraction=1);hold('short-gap',15,12000)
            phase('short-gap-recovery');hold('short-gap-recovery',20,12000)
            phase('reconnect',reconnect_epoch=1,reconnect_fraction=.1);hold('reconnect',20,12000)
            self.assertEqual(sample('reconnect-check')['load'].get('generation_changes',0),0)
            phase('lease-expiry',pause_fraction=.1,reconnect_epoch=1)
            until('lease-expiry',lambda row:row['members'].get('lost',0)==1200,90)
            self.assertEqual(history[-1]['members'].get('alive'),10800,'healthy peers affected by subset outage')
            phase('lease-recovery',reconnect_epoch=1)
            until('lease-recovery',lambda row:row['members'].get('alive',0)==12000,60)
            hold('recovered-steady',20,12000)
            self.assertGreaterEqual(history[-1]['load'].get('generation_changes',0),1200)
            success=True
        finally:
            cleanup=[]
            for host,role in reversed(started):
                try:
                    logs=docker(host,['logs',names[role]]);(out/(role+'.log')).write_text(logs)
                    # Exact owned names only. Keep directories, artifacts and reports.
                    output(config,host,['docker','stop','--time','8',names[role]])
                    state=docker(host,['inspect',names[role]])
                    (out/(role+'-container.json')).write_text(state+'\n')
                    docker(host,['rm',names[role]]);cleanup.append(dict(host=host,role=role,stopped=True))
                except Exception as error:cleanup.append(dict(host=host,role=role,error=str(error)))
            (out/'result.json').write_text(json.dumps(dict(passed=success,cleanup=cleanup,config={k:v for k,v in config.items() if k!='ssh_dir'},samples=len(history)),indent=2)+'\n')
            self.assertTrue(all(item.get('stopped') for item in cleanup),'owned process cleanup incomplete')
