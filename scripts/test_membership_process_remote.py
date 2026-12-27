"""Explicit owned remote process scale observation. No SQL or shared host changes."""
import hashlib
import json
import os
from pathlib import Path
import subprocess
import tarfile
import time
import unittest
from remote_fixture_storage import docker_environment
import uuid
from nightly_remote import Remote, site_config, build_cache_options, cache_container_arguments

ROOT = Path(__file__).resolve().parents[1]

class ProcessMembership(unittest.TestCase):
    def test_1000_real_workers(self):
        self.assertEqual(os.environ.get('LEMO_MEMBERSHIP_PROCESS_REMOTE'), '1', 'explicit remote opt-in required')
        storage = docker_environment(os.environ)
        site = site_config()
        remote = Remote(site)
        caches = build_cache_options(site)
        remote.run(['mkdir', '-p', *(path for path, _, _ in caches['mounts'])])
        tag = 'lemo-membership-process-'+time.strftime('%Y%m%dT%H%M%S', time.gmtime())+'-'+uuid.uuid4().hex[:6]
        out = ROOT/'runs'/tag
        out.mkdir(parents=True)
        base = os.environ.get('LEMO_MEMBERSHIP_PROCESS_RESUME', '/mnt/disk1/'+tag)
        self.assertRegex(base, r'^/mnt/disk1/lemo-membership-process-[A-Za-z0-9-]+$')
        name = tag
        suffix=os.environ.get('LEMO_MEMBERSHIP_STATE_SUFFIX', 'state')
        self.assertRegex(suffix, r'^[a-z0-9-]+$')
        state_path = base + '/' + suffix
        started = False
        result = {'passed': False, 'remote': base, 'source_commit': subprocess.check_output(['git','rev-parse','HEAD'],cwd=ROOT,text=True).strip()}
        def docker(args, timeout=60):
            return remote.run(['docker', *args], timeout=timeout)
        try:
            (out/'host.txt').write_text(remote.run(['sh','-c','uptime; free -m; df -h /mnt/disk1']))
            files = subprocess.check_output(['git','ls-files','-co','--exclude-standard'],cwd=ROOT,text=True).splitlines()
            manifest = {p: hashlib.sha256((ROOT/p).read_bytes()).hexdigest() for p in sorted(set(files)) if (ROOT/p).is_file()}
            (out/'source-manifest.json').write_text(json.dumps(manifest,indent=2))
            archive = out/'source.tar.gz'
            with tarfile.open(archive,'w:gz') as tar:
                for path in manifest:
                    tar.add(ROOT/path, arcname=path, recursive=False)
            if 'LEMO_MEMBERSHIP_PROCESS_RESUME' not in os.environ:
                remote.run(['mkdir','-m','700',base])
                remote.run(['mkdir',base+'/source',base+'/state'])
            else:
                remote.run(['test','-f',base+'/source/scripts/membership_process_load.py'])
                remote.run(['test','!', '-e',state_path+'/result.json'])
            if suffix != 'state':
                remote.run(['mkdir', state_path])
            remote.upload(archive, base+'/source.tar.gz')
            remote.run(['tar','-xzf',base+'/source.tar.gz','-C',base+'/source'])
            docker(['run','-d','--name',name,'--label','lemo.membership-process='+tag,
                    '--network','host','--cpus','8','--memory','16g','--memory-swap','16g','--pids-limit',os.environ.get('LEMO_MEMBERSHIP_PIDS_LIMIT','60000'),
                    '--ulimit','nofile=65536:65536',
                    '--mount','type=bind,src='+base+'/source,dst=/work',
                    '--mount','type=bind,src='+state_path+',dst=/state',
                    '--mount','type=bind,src='+site['dependencies']+',dst=/deps,readonly',
                    '--mount','type=bind,src='+site['grpc_archives']+',dst=/grpc-cache,readonly',
                    '-e','LEMO_WORKER_ENGINE_THREADS=1','-e','LEMO_WORKER_SLOTS=1','-e','LEMO_WORKER_ENGINE_MEMORY_BYTES=16000000',
                    *cache_container_arguments(caches), '-w','/work',site['images']['build'],'sleep','infinity'])
            started = True
            command = ['python3','scripts/run_tests.py','--tests','cluster_registry',
                       '--prepare-target','lemo','--prepare-target','cluster_membership_server_fixture',
                       '--duckdb-root','/deps/duckdb','--pg-deps','/deps/pg',
                       '--cache-from','/grpc-cache', *caches['arguments'], '--build-jobs','8','--jobs','1','--prepare-timeout','3600']
            for label, mode in [('list','--list'),('prepare','--prepare-only')]:
                print('REMOTE', label, base, flush=True)
                try:
                    text = docker(['exec',name,*command,mode],timeout=7200)
                except Exception as error:
                    (out/(label+'.log')).write_text(str(error))
                    raise
                (out/(label+'.log')).write_text(text)
            docker(['update','--cpus','4',name])
            print('REMOTE running 1/10/100/1000 real Worker processes', flush=True)
            # Process output goes to owned remote files, keeping progress observable.
            docker(['exec','-d',*storage,name,'sh','-c','python3 scripts/membership_process_load.py > /state/progress.log 2>&1; echo $? > /state/exit-code'])
            deadline = time.monotonic()+1200
            while True:
                progress = remote.run(['tail','-n','2',state_path+'/progress.log'])
                print(progress.strip(), flush=True)
                state = remote.run(['sh','-c','test ! -f '+state_path+'/exit-code || cat '+state_path+'/exit-code'])
                if state.strip():
                    result['probe_exit_code'] = int(state.strip())
                    break
                if time.monotonic()>deadline:
                    raise RuntimeError('remote observation deadline')
                time.sleep(15)
            remote.download(state_path+'/result.json',out/'result.json')
            result['passed'] = json.loads((out/'result.json').read_text())['passed']
            self.assertTrue(result['passed'], '1000-process membership failed; see '+str(out/'result.json'))
        finally:
            if started:
                (out/'container.json').write_text(docker(['inspect',name]))
                (out/'progress.log').write_text(remote.run(['cat',state_path+'/progress.log'],check=False))
                raw = remote.run(['cat',state_path+'/result.json'],check=False)
                if raw:
                    (out/'result.json').write_text(raw)
                for label in ('master','worker-0000'):
                    content=remote.run(['cat',state_path+'/'+label+'.log'],check=False)
                    (out/(label+'.log')).write_text(content)
                docker(['stop','--time','25',name])
                (out/'container-stopped.json').write_text(docker(['inspect',name]))
                docker(['rm',name])
                result['container_removed'] = True
            (out/'controller.json').write_text(json.dumps(result,indent=2)+'\n')
            print('REMOTE REPORT',out/'controller.json',flush=True)
