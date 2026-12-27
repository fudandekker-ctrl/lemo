"""Explicit owned remote production Task dispatch comparison."""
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

class ProcessScheduler(unittest.TestCase):
    def test_100_1000_task_dispatch(self):
        self.assertEqual(os.environ.get('LEMO_SCHEDULER_PROCESS_REMOTE'), '1', 'explicit remote opt-in required')
        storage = docker_environment(os.environ)
        site = site_config()
        remote = Remote(site)
        caches = build_cache_options(site)
        remote.run(['mkdir', '-p', *(path for path, _, _ in caches['mounts'])])
        tag = 'lemo-scheduler-process-'+time.strftime('%Y%m%dT%H%M%S', time.gmtime())+'-'+uuid.uuid4().hex[:6]
        out = ROOT/'runs'/tag
        out.mkdir(parents=True)
        base = os.environ.get('LEMO_SCHEDULER_PROCESS_RESUME', '/mnt/disk1/'+tag)
        self.assertRegex(base, r'^/mnt/disk1/lemo-(membership|scheduler)-process-[A-Za-z0-9-]+$')
        name = tag
        suffix=os.environ.get('LEMO_SCHEDULER_STATE_SUFFIX', 'state')
        self.assertRegex(suffix, r'^[a-z0-9-]+$')
        state_path = base + '/' + suffix
        started = False
        master_name=name+'-master'
        master_started=False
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
            if 'LEMO_SCHEDULER_PROCESS_RESUME' not in os.environ:
                remote.run(['mkdir','-m','700',base])
                remote.run(['mkdir',base+'/source',base+'/state'])
            else:
                remote.run(['test','-f',base+'/source/scripts/membership_process_load.py'])
                remote.run(['test','!', '-e',state_path+'/result.json'])
            if suffix != 'state':
                remote.run(['mkdir', state_path])
            remote.upload(archive, base+'/source.tar.gz')
            remote.run(['tar','-xzf',base+'/source.tar.gz','-C',base+'/source'])
            docker(['run','-d','--name',name,'--label','lemo.scheduler-process='+tag,
                    '--network','host','--cap-drop','DAC_OVERRIDE','--cap-drop','DAC_READ_SEARCH','--cpus','8','--memory',os.environ.get('LEMO_SCHEDULER_MEMORY','32g'),'--memory-swap',os.environ.get('LEMO_SCHEDULER_MEMORY','32g'),'--pids-limit',os.environ.get('LEMO_SCHEDULER_PIDS_LIMIT','120000'),
                    '--ulimit','nofile=65536:65536',
                    '--mount','type=bind,src='+base+'/source,dst=/work',
                    '--mount','type=bind,src='+state_path+',dst=/state',
                    '--mount','type=bind,src=/proc,dst=/host-proc,readonly',
                    '--mount','type=bind,src=/sys/fs/cgroup,dst=/host-cgroup,readonly',
                    '-e','LEMO_BENCH_WORKER_MEMORY='+os.environ.get('LEMO_SCHEDULER_MEMORY','32g'),
                    '-e','LEMO_SCHEDULER_ROUNDS='+os.environ.get('LEMO_SCHEDULER_ROUNDS','3'),
                    '--mount','type=bind,src='+site['dependencies']+',dst=/deps,readonly',
                    '--mount','type=bind,src='+site['grpc_archives']+',dst=/grpc-cache,readonly',
                    *cache_container_arguments(caches), '-w','/work',site['images']['build'],'sleep','infinity'])
            started = True
            checks=['cluster_registry','master_control','master_result_progress','master_batch_finalization',
                    'master_busy_admission','master_offer_alignment','master_result_prepublication',
                    'transport_channel_cache','transport_endpoint_reuse','transport_lifecycle_burst','module_boundaries']
            command = ['python3','scripts/run_tests.py','--tests',*checks,
                       '--prepare-target','lemo','--prepare-target','cluster_service_fixture',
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
            verify=[arg for index,arg in enumerate(command) if arg!='--prepare-target' and (index==0 or command[index-1]!='--prepare-target')]
            native_report='runs/scheduler-process-validation-'+tag
            verify+=['--execute-only','--report-dir',native_report]
            print('REMOTE validating integrated scheduler/transport behavior',flush=True)
            try:
                (out/'validation.log').write_text(docker(['exec',name,*verify],timeout=600))
            finally:
                raw=remote.run(['cat',base+'/source/'+native_report+'/report.json'],check=False)
                if raw:(out/'native-validation.json').write_text(raw)
            docker(['exec',name,'/work/build/test-runner/cluster_service_fixture','--prepare-scale-source','/state/scale-long.parquet'],timeout=120)
            docker(['update','--cpus','16',name])
            docker(['run','-d','--name',master_name,'--label','lemo.scheduler-process='+tag,
                    '--network','host','--cpus','2','--memory','4g','--memory-swap','4g','--pids-limit','512',
                    '--mount','type=bind,src='+base+'/source,dst=/work,readonly',
                    '--mount','type=bind,src='+state_path+',dst=/state',
                    '--mount','type=bind,src='+site['dependencies']+',dst=/deps,readonly',
                    *storage,'-e','LEMO_QUERY_RESULT_ARCHIVE_RETENTION_MS=180000','-e','LEMO_SCALE_MEMBERSHIP=1',site['images']['build'],'sh','-c',
                    'exec /work/build/test-runner/cluster_service_fixture /state/master /state/data.parquet 127.0.0.1 > /state/master-process.log 2>&1'])
            master_started=True
            master_state=json.loads(docker(['inspect',master_name]))[0]
            remote.run(['python','-c',"open("+repr(state_path+'/master-host-pid')+",'w').write("+repr(str(master_state['State']['Pid']))+")"])
            deadline=time.monotonic()+30
            while True:
                text=remote.run(['cat',state_path+'/master-process.log'],check=False)
                if 'coordinator=' in text:
                    endpoint=text.split('coordinator=',1)[1].split()[0]
                    remote.run(['python','-c',"open("+repr(state_path+'/master-endpoint')+",'w').write("+repr(endpoint)+")"])
                    break
                if time.monotonic()>deadline:raise RuntimeError('master startup deadline '+text[-2000:])
                time.sleep(.2)
            print('REMOTE running 100/1000 Worker short/long task comparison', flush=True)
            # Process output goes to owned remote files, keeping progress observable.
            docker(['exec','-d',*storage,'-e','LEMO_WORKER_ENGINE_THREADS=1','-e','LEMO_WORKER_SLOTS=1',
                    '-e','LEMO_WORKER_ENGINE_MEMORY_BYTES=64000000',name,'sh','-c','python3 scripts/scheduler_process_load.py > /state/progress.log 2>&1; echo $? > /state/exit-code'])
            deadline = time.monotonic()+5400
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
            self.assertTrue(result['passed'], 'scheduler comparison failed; see '+str(out/'result.json'))
        finally:
            if master_started:
                (out/'master-container.json').write_text(docker(['inspect',master_name]))
                docker(['stop','--time','10',master_name])
                (out/'master-container-stopped.json').write_text(docker(['inspect',master_name]))
                docker(['rm',master_name])
                result['master_container_removed']=True
            if started:
                (out/'container.json').write_text(docker(['inspect',name]))
                (out/'progress.log').write_text(remote.run(['cat',state_path+'/progress.log'],check=False))
                raw = remote.run(['cat',state_path+'/result.json'],check=False)
                if raw:
                    (out/'result.json').write_text(raw)
                for label in ('master-process','worker-0000'):
                    content=remote.run(['cat',state_path+'/'+label+'.log'],check=False)
                    (out/(label+'.log')).write_text(content)
                for artifact in ('samples.json','master/logs/scheduling.log'):
                    content=remote.run(['cat',state_path+'/'+artifact],check=False)
                    (out/Path(artifact).name).write_text(content)
                docker(['stop','--time','25',name])
                (out/'container-stopped.json').write_text(docker(['inspect',name]))
                docker(['rm',name])
                result['container_removed'] = True
            (out/'controller.json').write_text(json.dumps(result,indent=2)+'\n')
            print('REMOTE REPORT',out/'controller.json',flush=True)
