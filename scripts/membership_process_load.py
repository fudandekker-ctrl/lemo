"""Owned real-Worker membership capacity probe; invoked by membership_process_remote."""
import json
import os
from pathlib import Path
import shlex
import signal
import subprocess
import time


def cgroup():
    values={}
    for name in ('pids.current','pids.max','pids.events'):
        for path in (Path('/sys/fs/cgroup/pids')/name,Path('/sys/fs/cgroup')/name):
            if path.exists():
                values[name]=path.read_text().strip();break
    return values

def main():
    root = Path('/state')
    binary = '/work/build/test-runner/cspark'
    samples = []
    processes = []
    logs = []
    result = {'passed': False, 'topology': 'one Linux host, separate C++ processes, TCP loopback',
              'heartbeat_ms': 10000, 'samples': samples}
    def launch(args, name):
        log = (root / (name + '.log')).open('w')
        logs.append(log)
        process = subprocess.Popen(args, stdout=log, stderr=subprocess.STDOUT)
        processes.append(process)
        return process
    def stats(process):
        try:
            status = Path('/proc/%d/status' % process.pid).read_text()
            values = dict(line.split(':', 1) for line in status.splitlines() if ':' in line)
            stat = Path('/proc/%d/stat' % process.pid).read_text().split(') ', 1)[1].split()
            return {'pid': process.pid, 'cpu_seconds': (int(stat[11])+int(stat[12]))/os.sysconf('SC_CLK_TCK'),
                    'rss_kib': int(values.get('VmRSS', '0 kB').split()[0]),
                    'threads': int(values['Threads']), 'fds': len(list(Path('/proc/%d/fd' % process.pid).iterdir()))}
        except (OSError, KeyError):
            return {'pid': process.pid, 'exit': process.poll()}
    def sample(phase, expected):
        begin = time.monotonic()
        response = subprocess.run([binary, 'cluster-members', endpoint], capture_output=True, text=True, timeout=15)
        elapsed = (time.monotonic()-begin)*1000
        rows = response.stdout.splitlines()[1:]
        counts = {}
        for line in rows:
            state = shlex.split(line)[4]
            counts[state] = counts.get(state, 0)+1
        row = {'time': time.time(), 'phase': phase, 'expected': expected, 'members': counts,
               'members_cli_ms': elapsed, 'cli_code': response.returncode, 'cli_error': response.stderr[-2000:],
               'cgroup':cgroup(), 'master': stats(processes[0]), 'workers': [stats(p) for p in processes[1:]]}
        samples.append(row)
        (root/'result.json').write_text(json.dumps(result, indent=2)+'\n')
        print(phase, expected, counts, 'cli_ms', round(elapsed, 2), flush=True)
        return row
    try:
        master = launch(['/work/build/test-runner/cluster_membership_server_fixture', '127.0.0.1', '/state/master'], 'master')
        deadline = time.monotonic()+20
        while True:
            text = (root/'master.log').read_text()
            if 'endpoint=' in text:
                endpoint = text.split('endpoint=', 1)[1].split()[0]
                break
            if master.poll() is not None or time.monotonic()>deadline:
                raise RuntimeError('master startup failed: '+text[-2000:])
            time.sleep(.1)
        sample('empty', 0)
        for count in (1, 10, 100, 1000):
            begin = time.monotonic()
            for i in range(len(processes)-1, count):
                launch([binary, 'join-worker', endpoint, '127.0.0.1:0', '/state/worker-%04d' % i], 'worker-%04d' % i)
                time.sleep(.02)
            deadline = time.monotonic()+120
            while True:
                row = sample('join', count)
                dead = [p.pid for p in processes if p.poll() is not None]
                if dead:
                    raise RuntimeError('processes exited during join: '+repr(dead[:20]))
                if row['members'].get('alive', 0) == count:
                    result.setdefault('join_seconds', {})[str(count)] = time.monotonic()-begin
                    break
                if time.monotonic()>deadline:
                    raise RuntimeError('membership convergence deadline')
                time.sleep(3)
            # 1000-node steady state covers multiple default 60-second leases.
            end = time.monotonic()+(180 if count == 1000 else 30)
            while time.monotonic()<end:
                time.sleep(5)
                row = sample('steady', count)
                if row['members'].get('alive', 0) != count or any(p.poll() is not None for p in processes):
                    raise RuntimeError('healthy membership or process lost')
        result['passed'] = True
    except BaseException as error:
        result['error'] = repr(error)
        result['failure_cgroup']=cgroup()
        result['failure_processes']=[stats(p) for p in processes]
        print('FAILED', repr(error), flush=True)
    finally:
        for p in reversed(processes):
            if p.poll() is None:
                p.send_signal(signal.SIGTERM)
        deadline = time.monotonic()+20
        for p in processes:
            try:
                p.wait(timeout=max(.01, deadline-time.monotonic()))
            except subprocess.TimeoutExpired:
                p.kill()
                p.wait()
        result['cleanup'] = [{'pid': p.pid, 'returncode': p.returncode} for p in processes]
        for log in logs:
            log.close()
        (root/'result.json').write_text(json.dumps(result, indent=2)+'\n')
    return 0 if result['passed'] else 1

if __name__ == '__main__':
    raise SystemExit(main())
