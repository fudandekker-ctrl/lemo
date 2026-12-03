"""Optional perf attachment to the installed, owned Master; never launches SQL."""
import json
import select
import shlex
import subprocess

# The site host uses Python 2. SQL-window CLOCK_MONOTONIC bounds are recorded
# by lemo_client.py; postprocessing must exclude startup and auxiliary EXPLAIN.
COLLECTOR = r'''
import json,os,select,signal,subprocess,sys,time
base,name,run_id=sys.argv[1:4]
controller_seconds=int(sys.argv[4]) if len(sys.argv)>4 else 900
if controller_seconds<1:raise ValueError("CPU profile requires a positive controller budget")
info=json.loads(subprocess.check_output(['docker','inspect',name]))[0]
if info['Config']['Labels'].get('lemo.nightly')!=run_id or not info['State']['Running']:
    raise RuntimeError('CPU profile target is not this deployment running Master')
pid=int(info['State']['Pid'])
out=base+'/results/cpu-profile'
os.mkdir(out)
command=['perf','record','--no-buildid-cache','-e','cpu-clock:u','-F','99',
         '--call-graph','dwarf,16384','-p',str(pid),'-o',out+'/perf.data']
record=None;decoder=None
def interrupted(signum,frame):raise RuntimeError('CPU profile collector interrupted')
signal.signal(signal.SIGHUP,interrupted)
signal.signal(signal.SIGTERM,interrupted)
def wait_child(child,seconds):
    deadline=time.time()+seconds
    while child.poll() is None:
        if time.time()>=deadline:raise RuntimeError('CPU profiler child deadline exceeded')
        time.sleep(.05)
    return child.returncode
status={'pid':pid,'container_id':info['Id'],'container':name,'run_id':run_id,
        'controller_seconds':controller_seconds,'command':command,'frequency_hz':99,'event':'cpu-clock:u',
        'version':subprocess.check_output(['perf','--version']).decode('utf-8','replace').strip(),
        'scope':'Master process only; filter samples using SQL profile_begin_ns/profile_end_ns'}
try:
    with open(out+'/record.stderr','w') as err:
        record=subprocess.Popen(command,stdout=err,stderr=err)
        time.sleep(.5)
        if record.poll() is not None:raise RuntimeError('perf record exited before SQL')
        print('READY');sys.stdout.flush()
        if not select.select([sys.stdin],[],[],controller_seconds)[0]:
            raise RuntimeError('CPU profile controller deadline exceeded')
        record.send_signal(signal.SIGINT)
        wait_child(record,15)
        status['record_exit_code']=record.returncode
        if record.returncode not in (0,-signal.SIGINT):raise RuntimeError('perf record failed')
    with open(out+'/perf-script.txt','w') as output,open(out+'/script.stderr','w') as err:
        decoder=subprocess.Popen(['perf','script','--ns','--symfs',
            '/proc/'+str(pid)+'/root','-i',out+'/perf.data'],stdout=output,stderr=err)
        status['script_exit_code']=wait_child(decoder,25)
    if status['script_exit_code']:raise RuntimeError('perf script failed')
    status['status']='complete'
except BaseException as error:
    status['status']='failed';status['error']=str(error)
    raise
finally:
    for child in (record,decoder):
        if child is not None and child.poll() is None:
            child.terminate()
            try:wait_child(child,2)
            except RuntimeError:child.kill();child.wait()
    with open(out+'/profile.json','w') as output:json.dump(status,output,indent=2)
'''


class CPUProfile:
    def __init__(self, deployment, config):
        self.deployment, self.enabled = deployment, bool(config.get('cpu_profile'))
        self.controller_seconds = 900 * max(1, len(config.get('rounds', [0])))
        self.process = None
        self.files = []

    def __enter__(self):
        if not self.enabled:
            return self
        deployment = self.deployment
        names = [name for name in deployment.owned if name.endswith('-control')]
        if len(names) != 1:
            raise ValueError('CPU profiling requires one owned Master container')
        remote = deployment.remote
        stdout = (deployment.directory / 'cpu-profile.stdout').open('w+')
        stderr = (deployment.directory / 'cpu-profile.stderr').open('w')
        self.files = [stdout, stderr]
        try:
            self.process = subprocess.Popen([*remote.prefix, 'ssh', *remote.options, remote.target,
                shlex.join(['python', '-u', '-c', COLLECTOR, deployment.base, names[0], deployment.run_id, str(self.controller_seconds)])],
                stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=stderr, env=remote.environment)
            if not select.select([self.process.stdout], [], [], 20)[0]:
                raise RuntimeError('CPU profiler did not become ready')
            ready = self.process.stdout.readline()
            stdout.write(ready.decode(errors='replace'));stdout.flush()
            if ready.strip() != b'READY':
                raise RuntimeError('CPU profiler failed before SQL; see cpu-profile.stderr')
        except BaseException:
            if self.process:
                self.__exit__(RuntimeError, None, None)
            else:
                for stream in self.files:
                    stream.close()
            raise
        return self

    def __exit__(self, exc_type, *unused):
        if not self.process:
            return False
        error = None
        try:
            self.process.stdin.close()
            try:
                code = self.process.wait(timeout=45)
            except subprocess.TimeoutExpired:
                error = 'CPU profiler did not finish within 45 seconds'
                self.process.terminate()
                try:
                    code = self.process.wait(timeout=5)
                except subprocess.TimeoutExpired:
                    self.process.kill()
                    code = self.process.wait(timeout=5)
            if code:
                error = error or 'CPU profiler failed; see cpu-profile.stderr'
        except BaseException as failure:
            error = error or str(failure)
            try:
                if self.process.poll() is None:
                    self.process.kill()
                    self.process.wait(timeout=5)
            except Exception as cleanup_failure:
                error += '; controller cleanup: ' + str(cleanup_failure)
            if isinstance(failure, KeyboardInterrupt):
                raise
        finally:
            self.process.stdout.close()
            for stream in self.files:
                stream.close()
            (self.deployment.directory / 'cpu-profile-controller.json').write_text(
                json.dumps({'status': 'failed' if error else 'complete', 'error': error}, indent=2)+'\n')
        if error and exc_type is None:
            raise RuntimeError(error)
        return False
