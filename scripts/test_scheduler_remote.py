"""Explicit three-host scheduler acceptance through resource-capped owned containers.

No credentials in configuration. SSH sockets are established by the operator.
Never connect remotely from an unfiltered all/system test selection.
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
from remote_fixture_storage import storage_environment

from test_membership_remote import ssh, output, transfer

from nightly_remote import build_cache_options, cache_container_arguments

ROOT = Path(__file__).resolve().parents[1]


class RemoteScheduler(unittest.TestCase):
    def test_three_host_scheduler(self):
        self.assertIn('LEMO_SCHEDULER_REMOTE_CONFIG', os.environ, 'explicit remote configuration required')
        storage = [key + '=' + value for key, value in storage_environment(os.environ).items()]
        config = json.loads(Path(os.environ['LEMO_SCHEDULER_REMOTE_CONFIG']).read_text())
        master, build = config['master'], config['build']
        workers = config['workers']
        hosts = sorted(set([master, build, *workers]))
        self.assertEqual(len(hosts), 3)
        remote = config['root']
        self.assertRegex(remote, r'^/tmp/lemo-taskset-[a-z0-9-]+$')
        self.assertRegex(config['name'], r'^lemo-taskset-[a-z0-9-]+$')
        out = (ROOT / config['output']).resolve()
        self.assertTrue(out.is_relative_to((ROOT / 'runs').resolve()))
        out.mkdir(parents=True, exist_ok=False)
        owned, samples, phases = [], [], []
        names = {'build': config['name'] + '-build', 'master': config['name'] + '-master'}
        names.update({host: config['name'] + '-w' + str(index) for index, host in enumerate(workers)})
        success = False
        query_failures = []
        release_root = remote

        def docker(host, args):
            return output(config, host, ['docker', *args])

        def log(text):
            print(text, flush=True)

        def inspect(host, name):
            value = json.loads(docker(host, ['inspect', name]))[0]
            self.assertEqual(value['Config']['Labels'].get('lemo.taskset-test'), config['name'])
            return value

        def start(host, name, image, args, cpus, memory, mounts, env=(), network='host'):
            argv = ['run', '-d', '--name', name, '--label', 'lemo.taskset-test=' + config['name'],
                    '--cpus', str(cpus), '--cpu-shares', '128', '--memory', memory, '--memory-swap', memory,
                    '--pids-limit', '128', '--network', network, '--read-only', '--tmpfs', '/tmp:rw,size=64m',
                    '--log-opt', 'max-size=10m', '--log-opt', 'max-file=1']
            for source, target, readonly in mounts:
                argv += ['--mount', 'type=bind,src=' + source + ',dst=' + target + (',readonly' if readonly else '')]
            for value in env:
                argv += ['-e', value]
            argv += [image, *args]
            # Register the unique name before launch so a lost ACK is cleaned up.
            owned.append((host, name))
            docker(host, argv)
            return inspect(host, name)

        def endpoint(host, name, label):
            deadline = time.monotonic() + 30
            while time.monotonic() < deadline:
                state = inspect(host, name)
                text = docker(host, ['logs', name])
                self.assertTrue(state['State']['Running'], text)
                found = re.search(re.escape(label) + r'=(\S+):(\d+)', text)
                if found:
                    return found[1] + ':' + found[2]
                time.sleep(.25)
            self.fail('endpoint startup deadline: ' + name)

        query_ids = {}
        def cli(*args):
            label=None
            if args[0]=='cluster-submit':
                label=args[2];args=(*args[:2],*args[3:])
            elif args[0] in ('cluster-status','cluster-result','cluster-cancel','cluster-release'):
                args=(*args[:2],query_ids.get(args[2],args[2]),*args[3:])
            text=docker(master, ['exec', names['master'], '/release/lemo', *map(str, args)])
            if label is not None:query_ids[label]=text.split('query_id=',1)[1].splitlines()[0]
            for label,identity in sorted(query_ids.items(),key=lambda pair:len(pair[1]),reverse=True):text=text.replace(identity,label)
            return text

        def members():
            text = cli('cluster-members', address)
            result = []
            for line in text.splitlines()[1:]:
                fields = shlex.split(line)
                result.append(dict(id=fields[0], state=fields[4], slots=int(fields[5]),
                                   reserved=int(fields[8]), occupied=int(fields[9]), endpoint=fields[3]))
            return result

        def wait(predicate, seconds=90):
            deadline = time.monotonic() + seconds
            while time.monotonic() < deadline:
                value = predicate()
                if value:
                    return value
                time.sleep(.2)
            self.fail('remote state convergence deadline')

        def status(query):
            return shlex.split(cli('cluster-status', address, query))

        def finish(query, expected='succeeded'):
            row = wait(lambda: (row if (row := status(query))[2] in ('succeeded', 'failed', 'cancelled') else None), 180)
            self.assertEqual(row[2], expected, row)

        def capture(phase):
            row = dict(phase=phase, time=time.time(), members=members(), containers={})
            for host, name in [(master, names['master']), *[(host, names[host]) for host in workers]]:
                state = inspect(host, name)
                self.assertTrue(state['State']['Running'])
                self.assertFalse(state['State']['OOMKilled'])
                # cgroup accounting includes CPU throttling imposed by our cap.
                pid = state['State']['Pid']
                usage = output(config, host, ['cat', '/proc/' + str(pid) + '/stat'])
                rss = output(config, host, ['cat', '/proc/' + str(pid) + '/status'])
                row['containers'][host] = dict(name=name, stat=usage,
                    memory=[line for line in rss.splitlines() if line.startswith(('VmRSS:', 'VmHWM:', 'Threads:'))],
                    limits={key: state['HostConfig'].get(key) for key in ('NanoCpus', 'Memory', 'MemorySwap', 'CpuShares')})
            samples.append(row)
            (out / 'samples.json').write_text(json.dumps(samples, indent=2) + '\n')
            return row

        def ready_counts():
            text = cli('cluster-diagnostics', address)
            rows = [shlex.split(line) for line in text.splitlines() if re.match(r'^\d+ ', line)]
            return {row[1]: int(row[2]) for row in rows}

        def run_batch(label, queries, tasks):
            before = members()
            self.assertTrue(all(member['reserved'] == 0 for member in before), before)
            for member in before:
                cli('cluster-drain', address, member['id'])
            ids = [label + '-q' + str(i) for i in range(queries)]
            for query in ids:
                cli('cluster-submit', address, query, '--query-native-plan-file','/state/fixture.native','--query-principal','many', '--query_partitions', tasks)
            wait(lambda: all(ready_counts().get(query) == tasks for query in ids))
            queued_sample = capture(label + '-queued')
            start_time = time.monotonic()
            for member in before:
                cli('cluster-resume', address, member['id'])
            peak_reserved = 0
            while True:
                rows = {query: status(query) for query in ids}
                current = members()
                peak_reserved = max(peak_reserved, sum(member['reserved'] for member in current))
                self.assertTrue(all(member['occupied'] <= member['slots'] and member['reserved'] <= member['slots'] for member in current), current)
                if all(row[2] in ('succeeded','failed','cancelled') for row in rows.values()):
                    break
                self.assertLess(time.monotonic() - start_time, 180, rows)
                time.sleep(.2)
            wall = time.monotonic() - start_time
            completed_sample = capture(label + '-completed')
            failed = {query:row for query,row in rows.items() if row[2]!='succeeded'}
            query_failures.extend(failed.values())
            for query in ids:
                if query in failed: continue
                path = '/state/' + query + '.parquet'
                cli('cluster-result', address, query, path)
                checked = docker(master, ['exec', names['master'], '/release/fixture', '--check-result', path, str(tasks)])
                self.assertEqual(checked, 'verified_rows=' + str(tasks))
            # Actual grants, rather than completion order, establish FIFO.
            logs = output(config, master, ['sh', '-c', 'cat ' + remote + '/state/master/logs/scheduling.log'])
            grants = [json.loads(line) for line in logs.splitlines()]
            labels={identity:label for label,identity in query_ids.items()}
            selected = [row for row in grants if row.get('event')=='dispatch' and labels.get(row['request_id']) in ids]
            order = [labels[row['request_id']] for row in selected]
            fifo = order == sorted(order, key=ids.index)
            self.assertTrue(fifo, 'dispatches overtook a pending higher-priority TaskSet')
            if not failed:
                self.assertEqual(order, [query for query in ids for _ in range(tasks)])
            waits = sorted(row['wait_ns'] / 1e6 for row in selected)
            def cpu_ticks(sample):
                fields = sample['containers'][master]['stat'].rsplit(')',1)[1].split()
                return int(fields[11]) + int(fields[12])
            ticks = int(output(config,master,['getconf','CLK_TCK']))
            master_cpu = (cpu_ticks(completed_sample)-cpu_ticks(queued_sample))/ticks
            phases.append(dict(name=label, queries=queries, tasks_per_query=tasks, total_tasks=queries*tasks,
                               master_cpu_seconds=master_cpu,
                               master_memory=completed_sample['containers'][master]['memory'],
                               wall_seconds=wall, tasks_per_second=(queries-len(failed))*tasks/wall, peak_reserved=peak_reserved,
                               status='failed' if failed else 'passed', query_status=rows, granted_tasks=len(selected),
                               ready_to_reserve_ms={str(q): waits[min(len(waits)-1, int((len(waits)-1)*q))] for q in (.5,.95,.99)} if waits else {},
                               result_rows=(queries-len(failed))*tasks, fifo=fifo))
            (out / 'phases.json').write_text(json.dumps(phases, indent=2) + '\n')
            log('%s %s queries=%s tasks=%s wall=%.3fs peak_reserved=%s failures=%s' %
                ('FAIL' if failed else 'PASS', label, queries, queries*tasks, wall, peak_reserved, failed))
            for query in ids:
                cli('cluster-release', address, query)
            wait(lambda: all(member['reserved'] == 0 for member in members()))

        try:
            # Pre-existing workloads, images, dependencies and builds stay read-only.
            for host in hosts:
                initial = output(config, host, ['docker', 'ps', '--format', '{{.ID}} {{.Names}}'])
                (out / (host + '-containers-before.txt')).write_text(initial + '\n')
                ssh(config, host, ['sh', '-c', 'test ! -e ' + remote + ' && mkdir -m 700 ' + remote +
                                  ' && mkdir ' + remote + '/source ' + remote + '/release ' + remote + '/state'], timeout=20)
            if config.get('reuse'):
                reuse = config['reuse']
                release_root = reuse['root']
                self.assertRegex(release_root, r'^/tmp/lemo-taskset-[a-z0-9-]+$')
                source = json.loads((ROOT/reuse['source_manifest']).read_text())
                # Runtime, fixture and build sources must match the tested artifact.
                for name, checksum in source.items():
                    if name.startswith(('src/','include/','modules/','patches/','cmake/')) or name=='CMakeLists.txt':
                        self.assertEqual(hashlib.sha256((ROOT/name).read_bytes()).hexdigest(),checksum,'artifact drift: '+name)
                self.assertIn('Result: passed',(ROOT/reuse['native_log']).read_text())
                def hashes(text):
                    return {Path(line.split()[1]).name:line.split()[0] for line in text.splitlines() if line.strip()}
                expected = hashes((ROOT/reuse['release_manifest']).read_text())
                for host in hosts:
                    actual = output(config,host,['sh','-c','sha256sum '+release_root+'/release/*'])
                    self.assertEqual(hashes(actual),expected,'prepared release changed: '+host)
                (out/'reused-artifact.json').write_text(json.dumps(reuse,indent=2)+'\n')
                log('REUSE exact Linux-tested release; runtime/fixture sources and every host checksum match')
            else:
                # main's gRPC transport builds from pinned archives offline in
                # the owned checkout, never from another checkout's build tree.
                pins = json.loads((ROOT/'scripts/grpc-sources.json').read_text())
                cache = ROOT/'.deps/grpc-downloads'
                grpc_bundle = out/'grpc-sources.tar'
                with tarfile.open(grpc_bundle,'w') as archive:
                    for pin in pins:
                        path = cache/pin['archive']
                        self.assertEqual(hashlib.sha256(path.read_bytes()).hexdigest(),pin['sha256'],
                                         'prepare fixed gRPC archives locally through the runner first')
                        archive.add(path,arcname=pin['archive'],recursive=False)
                files = subprocess.check_output(['git', 'ls-files', '-co', '--exclude-standard'], cwd=ROOT, text=True).splitlines()
                manifest = {name: hashlib.sha256((ROOT/name).read_bytes()).hexdigest()
                            for name in sorted(set(files)) if (ROOT/name).is_file()}
                (out / 'source-manifest.json').write_text(json.dumps(manifest, indent=2) + '\n')
                with tarfile.open(out / 'source.tar.gz', 'w:gz') as archive:
                    for name in manifest:
                        archive.add(ROOT/name, arcname=name, recursive=False)
                with (out / 'source.tar.gz').open('rb') as stream:
                    ssh(config, build, ['tar', '-xzf', '-', '-C', remote + '/source'], stdin=stream, timeout=120)
                with grpc_bundle.open('rb') as stream:
                    ssh(config,build,['sh','-c','mkdir -p '+remote+'/source/.deps/grpc-downloads && tar -xf - -C '+
                        remote+'/source/.deps/grpc-downloads'],stdin=stream,timeout=300)
                cache_site = dict(config, images={'build': config['images'][build]})
                caches = build_cache_options(cache_site)
                ssh(config, build, ['mkdir', '-p', *(path for path, _, _ in caches['mounts'])])
                start(build, names['build'], config['images'][build], ['sleep', 'infinity'], 1, '2g',
                      [(remote+'/source','/work',False),(config['dependencies'],'/deps',True), *caches['mounts']],
                      env=[key + '=' + value for key, value in caches['environment'].items()], network='none')
                native = ['python3','scripts/run_tests.py','--tests','master_control','cluster_registry','scheduler_retry','network_cluster',
                          '--duckdb-root','/deps/duckdb','--pg-deps','/deps/pg',*caches['arguments'],'--build-jobs','1','--jobs','1','--build-type','Release']
                for label, extra in [('list',['--list']), ('prepare',['--prepare-only','--prepare-target','lemo','--prepare-target','cluster_service_fixture']), ('native',[])]:
                    log('REMOTE ' + label + ': isolated build/test, 1 CPU / 2 GiB')
                    with (out / (label + '.log')).open('w') as stream:
                        ssh(config, build, ['docker','exec','-w','/work',names['build'],'nice','-n','15','ionice','-c','3',*native,*extra],
                            stdout=stream,stderr=subprocess.STDOUT,timeout=2400)
                # Bundle the exact tested binary and its resolved non-glibc libraries.
                libraries = {}
                for binary, target in [('lemo','lemo'),('cluster_service_fixture','fixture')]:
                    path = '/work/build/test-runner/' + binary
                    libs = docker(build, ['exec',names['build'],'ldd',path])
                    self.assertNotIn('not found', libs)
                    (out / (target + '-ldd.txt')).write_text(libs + '\n')
                    docker(build,['cp',names['build']+':'+path,remote+'/release/'+target])
                    for soname, path in re.findall(r'\s*(\S+) => (/\S+) \(', libs):
                        if not re.fullmatch(r'lib(c|m|dl|rt|pthread|resolv|util)\.so(?:\..*)?',soname):
                            libraries[soname] = path
                for soname, path in libraries.items():
                    docker(build,['cp','-L',names['build']+':'+path,remote+'/release/'+soname])
                checksums = output(config,build,['sh','-c','sha256sum '+remote+'/release/*'])
                (out/'release-sha256.txt').write_text(checksums+'\n')
                for host in hosts:
                    if host != build:
                        transfer(config,build,['tar','-cf','-','-C',remote+'/release','.'],host,['tar','-xf','-','-C',remote+'/release'])
            mounts = lambda host: [(release_root+'/release','/release',True),(remote+'/state','/state',False)]
            start(master,names['master'],config['images'][master],
                  ['nice','-n','19','/release/fixture','/state/master','/state/data.parquet',master],.5,'512m',mounts(master),
                  env=[*storage,'LEMO_QUERY_RESULT_ARCHIVE_RETENTION_MS=180000','LD_LIBRARY_PATH=/release'])
            address = endpoint(master,names['master'],'coordinator')
            docker(master,['exec',names['master'],'/release/fixture','--query-plan','/state/fixture.native'])
            for host in workers:
                start(host,names[host],config['images'][host],
                      ['nice','-n','19','/release/lemo','worker',address,host+':0','/state/worker','--worker-heartbeat-interval-ms','250'],
                      .25 if host.endswith('.192') else .5,'512m',mounts(host),
                      env=[*storage,'LD_LIBRARY_PATH=/release','LEMO_WORKER_SLOTS=1','LEMO_WORKER_ENGINE_THREADS=1',
                           'LEMO_WORKER_ENGINE_MEMORY_BYTES=64000000','LEMO_WORKER_ENGINE_MAX_TEMP_BYTES=64000000'])
                endpoint(host,names[host],'worker')
                docker(host,['exec',names[host],'/release/fixture','--prepare-source','/state/data.parquet'])
            wait(lambda: len([member for member in members() if member['state']=='alive']) == 2)
            capture('baseline')
            for label, queries, tasks in config.get('cases', [('warmup',1,16),('single-128',1,128),('single-512',1,512),
                                          ('single-2048',1,2048),('multi-4x128',4,128)]):
                run_batch(label,queries,tasks)
            cli('cluster-submit',address,'cancel-inflight','--query-native-plan-file','/state/fixture.native','--query-principal','slow')
            wait(lambda: any(member['reserved'] for member in members()))
            cli('cluster-cancel',address,'cancel-inflight')
            finish('cancel-inflight','cancelled')
            wait(lambda: all(member['reserved']==0 for member in members()))
            cli('cluster-release',address,'cancel-inflight')
            phases.append(dict(name='cancel-inflight',cancelled=True,reservations_released=True))
            run_batch('after-cancel',1,16)
            wait(lambda: 'LEMO_QUERIES 1 0' in cli('cluster-diagnostics',address).splitlines(), seconds=300)
            capture('final')
            success = not query_failures
            self.assertFalse(query_failures, 'remote query failures with unchanged limits: ' + repr(query_failures))
        finally:
            cleanup = []
            # Evidence is retained, including partial build and failed queries.
            for host, name in reversed(owned):
                try:
                    state = inspect(host,name)
                    (out/(name+'-before-stop.json')).write_text(json.dumps(state,indent=2)+'\n')
                    (out/(name+'.log')).write_text(docker(host,['logs',name])+'\n')
                    docker(host,['stop','--time','8',name])
                    (out/(name+'-stopped.json')).write_text(docker(host,['inspect',name])+'\n')
                    docker(host,['rm',name])
                    cleanup.append(dict(host=host,name=name,stopped=True))
                except Exception as error:
                    cleanup.append(dict(host=host,name=name,error=str(error)))
            for host in hosts:
                try:
                    remaining=output(config,host,['docker','ps','--format','{{.ID}} {{.Names}}'])
                    (out/(host+'-containers-after.txt')).write_text(remaining+'\n')
                except Exception as error:
                    cleanup.append(dict(host=host,error=str(error)))
            (out/'result.json').write_text(json.dumps(dict(passed=success,cleanup=cleanup,phases=phases,
                config={key:value for key,value in config.items() if key!='ssh_dir'},remote_evidence=remote),indent=2)+'\n')
            self.assertTrue(all(item.get('stopped') for item in cleanup),'owned container cleanup incomplete')
