"""Remote nightly admission. One short registry lock; leases outlive SSH failures.

The legacy host flock is held shared for ordinary runs, exclusive for performance
runs. This also keeps old runners (which hold it exclusively) safely interoperable.
Only this helper writes the registry; no workload or foreign container is stopped.
"""
import contextlib
import fcntl
import json
import os
from pathlib import Path
import re
import select
import subprocess
import sys
import time


def cpu_list(value):
    result = set()
    for part in value.split(','):
        bounds = list(map(int, part.split('-')))
        if len(bounds) == 1:
            result.add(bounds[0])
        elif len(bounds) == 2 and bounds[0] <= bounds[1]:
            result.update(range(bounds[0], bounds[1] + 1))
        else:
            raise ValueError('invalid CPU list')
    if not result or min(result) < 0:
        raise ValueError('empty/negative CPU list')
    return sorted(result)


def memory_bytes(value):
    match = re.fullmatch(r'(\d+)([kKmMgG]?)', str(value))
    if not match:
        raise ValueError('invalid memory size')
    return int(match[1]) * (1024 ** ('kmg'.find(match[2].lower()) + 1) if match[2] else 1)


def choose(request, records, cpus, total, available, disk_free, occupied_ports, *, reasons=None):
    """Pure admission policy; caller serializes observation, choice and publication."""
    def wait(reason):
        if reasons is not None:
            reasons.append(reason)
        return None

    def capacity(resource, free, required):
        return wait(f'{resource} {free / 2**30:.2f} GiB, need {required / 2**30:.2f} GiB')

    if request['exclusive'] and records or any(r['exclusive'] for r in records):
        return wait('exclusive reservation conflict')
    if request.get('build_key') and any(r.get('build_key') == request['build_key'] for r in records):
        return wait('build workspace in use')
    reserved = sum(r['memory'] for r in records)
    needed = request['memory'] + request['host_reserve']
    if needed + reserved > total:
        return capacity('unreserved memory', total - reserved, needed)
    if needed > available:
        return capacity('available memory', available, needed)
    disk = disk_free - sum(r['disk'] for r in records)
    if request['disk'] > disk:
        return capacity('unreserved disk', disk, request['disk'])
    used = {c for r in records for c in r['cpus']}
    free = [c for c in cpus if c not in used]
    if len(free) < request['cpu_count']:
        return wait(f"free CPUs {len(free)}, need {request['cpu_count']}")
    used_ports = set(occupied_ports) | {p for r in records for p in r['ports'].values()}
    ports = [p for p in range(32000, 61000) if p not in used_ports][:len(request['port_names'])]
    if len(ports) != len(request['port_names']):
        return wait('not enough free ports')
    return dict(request, cpus=free[:request['cpu_count']],
                ports=dict(zip(request['port_names'], ports)))


def identity(pid):
    try:
        # Field 22, with comm allowed to contain spaces or parentheses.
        start = Path('/proc/%d/stat' % pid).read_text().rsplit(')', 1)[1].split()[19]
        return Path('/proc/sys/kernel/random/boot_id').read_text().strip() + ':' + start
    except FileNotFoundError:
        return None


def containers(run_id=None):
    args = ['docker', 'ps', '-a', '--format', '{{.Names}}']
    if run_id:
        args += ['--filter', 'label=lemo.nightly=' + run_id]
    return subprocess.check_output(args, text=True, timeout=30).splitlines()


def foreign_containers(request, owned=()):
    """Exact, revalidated storage/tool identities may accompany a performance run.

    Never stop them or waive a resource lease. An ID change or any work in a
    declared idle tool makes it foreign again; arbitrary name prefixes do not.
    """
    permitted = request.get('service_containers', {})
    names = containers()
    foreign = [name for name in permitted if name not in names]
    for name in names:
        if not name.startswith('lemo-') or name in owned:
            continue
        expected = permitted.get(name)
        if not expected or expected.get('role') not in ('hdfs', 'idle-tool', 'inactive'):
            foreign.append(name)
            continue
        info = json.loads(subprocess.check_output(['docker', 'inspect', name], text=True, timeout=30))[0]
        acceptable = info['Id'] == expected['id']
        if expected['role'] == 'inactive':
            acceptable = acceptable and not info['State']['Running'] and info['State'].get('Status') == 'exited' and info['State'].get('Pid') == 0
        elif expected['role'] == 'hdfs':
            acceptable = acceptable and info['State']['Running']
            acceptable = acceptable and info['Config']['Cmd'] in [
                ['/hadoop/bin/hdfs', role] for role in ('namenode', 'datanode', 'journalnode')]
        else:
            processes = subprocess.check_output(['docker', 'top', name, '-eo', 'pid,comm'], text=True, timeout=30).splitlines()[1:]
            acceptable = acceptable and info['State']['Running'] and info['Config']['Cmd'] == ['sleep', 'infinity'] and [p.split(None,1)[1].strip() for p in processes] == ['sleep']
        if not acceptable:
            foreign.append(name)
    return foreign


def atomic_write(path, records):
    temporary = path.with_suffix('.tmp')
    temporary.write_text(json.dumps(records))
    os.replace(temporary, path)


@contextlib.contextmanager
def registry(base):
    with (base / 'registry.lock').open('a') as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        path = base / 'leases.json'
        records = json.loads(path.read_text()) if path.exists() else []
        if not isinstance(records, list):
            raise ValueError('invalid resource registry; refusing admission')
        yield records
        atomic_write(path, records)


def prune(records):
    # A dead connection is not evidence of stopped containers. Fail closed if
    # docker inspection fails, or if any container owned by that lease remains.
    records[:] = [r for r in records if identity(r['pid']) == r['process_identity']
                  or containers(r['run_id'])]


def guarded_launch(request):
    """Fence container creation against a released/dead admission channel."""
    base=Path(request['remote_parent'])/'lemo-nightly-resources'
    with registry(base) as records:
        lease=next((r for r in records if r['run_id']==request['run_id']),None)
        if lease is None or identity(lease['pid'])!=lease['process_identity']:
            raise RuntimeError('resource lease lost before container launch')
        if lease.get('service_containers') and lease['exclusive']:
            if foreign_containers(lease, containers(lease['run_id'])):
                raise RuntimeError('foreign workload or changed service before container launch')
        # Keep the registry locked until Docker has accepted creation. On an
        # unknown ACK the ownership label keeps the reservation from recycling.
        subprocess.run(['docker',*request['command']],check=True,timeout=90)


def tcp_listeners(text):
    return [int(fields[1].rsplit(':',1)[1],16) for line in text.splitlines()[1:]
            if (fields:=line.split())[3]=='0A']


def observe(request):
    mem=dict(re.findall(r'^(MemTotal|MemAvailable):\s+(\d+)',Path('/proc/meminfo').read_text(),re.M))
    ports=[]
    for name in ('tcp','tcp6'):
        path=Path('/proc/net')/name
        if path.exists():ports.extend(tcp_listeners(path.read_text()))
    disk=os.statvfs(request['remote_parent'])
    return (cpu_list(Path('/sys/devices/system/cpu/online').read_text().strip()),
            int(mem['MemTotal'])*1024,int(mem['MemAvailable'])*1024,
            disk.f_bavail*disk.f_frsize,ports)


def serve(request):
    if not re.fullmatch(r'[a-zA-Z0-9_-]+', request['run_id']):
        raise ValueError('invalid run identity')
    base = Path(request['remote_parent']) / 'lemo-nightly-resources'
    base.mkdir(mode=0o700, exist_ok=True)
    if base.is_symlink():
        raise ValueError('resource registry must not be a symlink')
    host_lock = Path(request['remote_parent']) / ('lemo-nightly-' + request['host'] + '.lock')
    deadline = time.monotonic() + request.get('wait_seconds', 600)
    lease = None
    reason = 'admission deadline reached'
    with host_lock.open('a') as gate:
        operation = fcntl.LOCK_EX if request['exclusive'] else fcntl.LOCK_SH
        while time.monotonic() < deadline:
            try:
                fcntl.flock(gate, operation | fcntl.LOCK_NB)
                gate_ready = True
            except BlockingIOError:
                gate_ready = False
            reasons = []
            if gate_ready:
                with registry(base) as records:
                    prune(records)
                    if request.get('resume'):
                        previous = next((r for r in records if r['run_id'] == request['run_id']), None)
                        if (previous is None or not previous.get('handed_off')
                                or identity(previous['pid']) == previous['process_identity']):
                            raise RuntimeError('deployment lease is missing, active or not handed off')
                        fields = ('host', 'remote_parent', 'exclusive', 'cpu_count', 'memory',
                                  'disk', 'port_names', 'service_containers', 'build_key')
                        if any(previous.get(key) != request.get(key) for key in fields):
                            raise RuntimeError('deployment resource request differs')
                        lease = dict(previous, pid=os.getpid(), process_identity=identity(os.getpid()), handed_off=False)
                        records[records.index(previous)] = lease
                        break
                    # Explicit performance runs also wait for other lemo
                    # test harnesses that do not participate in this registry.
                    foreign = foreign_containers(request) if request['exclusive'] else []
                    if not (request['exclusive'] and foreign):
                        lease = choose(request, records, *observe(request), reasons=reasons)
                    else:
                        reasons.append('foreign containers block exclusive reservation')
                    if lease:
                        lease.update(pid=os.getpid(), process_identity=identity(os.getpid()),
                                     concurrent_runs_at_admission=[r['run_id'] for r in records])
                        records.append(lease)
                if lease:
                    break
                fcntl.flock(gate, fcntl.LOCK_UN)
            reason = reasons[0] if reasons else 'host lock in use'
            print(json.dumps({'waiting': reason, 'run_id': request['run_id']}), flush=True)
            # EOF during admission cancels without leaving a reservation.
            readable, _, _ = select.select([sys.stdin], [], [], 5)
            if readable:
                return
        if not lease:
            raise TimeoutError('remote resources unavailable within admission deadline: ' + reason)
        try:
            print(json.dumps({'allocated': lease}), flush=True)
            instruction = sys.stdin.readline()
            if instruction.strip() == 'handoff':
                with registry(base) as records:
                    current = next(r for r in records if r['run_id'] == lease['run_id'])
                    if not containers(lease['run_id']):
                        raise RuntimeError('cannot hand off an empty deployment')
                    current['handed_off'] = True
        finally:
            with registry(base) as records:
                if not containers(request['run_id']):
                    records[:] = [r for r in records if r['run_id'] != request['run_id']]
                # Otherwise retain reservation for the next admission to inspect.


if __name__ == '__main__':
    request=json.loads(sys.argv[1])
    if request.get('action')=='launch':guarded_launch(request)
    else:serve(request)
