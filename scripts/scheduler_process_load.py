"""Remote 100/1000 production Worker comparison; invoked only by the runner."""
import json
import os
from pathlib import Path
import shlex
import signal
import statistics
import subprocess
import threading
import time

ROOT=Path('/state')
BIN='/work/build/test-runner/lemo'
FIXTURE='/work/build/test-runner/cluster_service_fixture'


def proc_stats(root,pid):
    status=dict(line.split(':',1) for line in (root/str(pid)/'status').read_text().splitlines() if ':' in line)
    fields=(root/str(pid)/'stat').read_text().split(') ',1)[1].split()
    return dict(cpu_seconds=(int(fields[11])+int(fields[12]))/os.sysconf('SC_CLK_TCK'),
                rss_kib=int(status['VmRSS'].split()[0]),hwm_kib=int(status['VmHWM'].split()[0]),threads=int(status['Threads']))


def percentile(values,q):
    values=sorted(values)
    return values[min(len(values)-1,max(0,__import__('math').ceil(len(values)*q)-1))] if values else None


def main():
    rounds=int(os.environ.get('LEMO_SCHEDULER_ROUNDS','3'))
    if not 1 <= rounds <= 3: raise ValueError('LEMO_SCHEDULER_ROUNDS must be 1..3')
    processes=[];logs=[];samples=[];stop=threading.Event();phase={'name':'startup'}
    result={'passed':False,'task_count':1024,'long_parquet_rows_per_task':10000000,'rounds':[],'measured_rounds_per_workload':rounds,
            'topology':'one Linux host, separate master/Worker CPU quotas, real production C++ Worker processes',
            'master_cpu_quota':2,'worker_group_cpu_quota':16,'worker_memory_limit':os.environ.get('LEMO_BENCH_WORKER_MEMORY'),'slots_per_worker':1}
    def save():
        (ROOT/'result.json').write_text(json.dumps(result,indent=2)+'\n')
    def cli(*args,timeout=30):
        p=subprocess.run([BIN,*map(str,args)],capture_output=True,text=True,timeout=timeout)
        if p.returncode:raise RuntimeError(repr(args)+': '+p.stderr[-2000:])
        return p.stdout
    endpoint=(ROOT/'master-endpoint').read_text().strip()
    master_pid=int((ROOT/'master-host-pid').read_text())
    def sample():
        try:
            row=dict(time=time.time(),phase=phase['name'],master=proc_stats(Path('/host-proc'),master_pid))
            memory=Path('/sys/fs/cgroup/memory/memory.usage_in_bytes')
            if memory.exists():row['worker_memory_bytes']=int(memory.read_text())
            usage=Path('/sys/fs/cgroup/cpuacct/cpuacct.usage')
            if usage.exists():row['worker_cpu_ns']=int(usage.read_text())
            for line in (Path('/host-proc')/str(master_pid)/'cgroup').read_text().splitlines():
                _,controllers,path=line.split(':',2)
                if 'cpu' in controllers.split(','):
                    file=Path('/host-cgroup/cpu')/path.lstrip('/')/'cpu.stat'
                    if file.exists():row['master_cpu_stat']={k:int(v) for k,v in (x.split() for x in file.read_text().splitlines())}
            samples.append(row)
        except (OSError,KeyError) as error:
            samples.append(dict(time=time.time(),phase=phase['name'],error=repr(error)))
    def monitor():
        while not stop.is_set():sample();stop.wait(.5)
    thread=threading.Thread(target=monitor,daemon=True);thread.start()
    def members():
        rows=[shlex.split(line) for line in cli('cluster-members',endpoint).splitlines()[1:]]
        return rows
    def events(query):
        paths=list((ROOT/'master/tmp').glob('session-*/'+query+'/events.log'))
        if len(paths)!=1:return []
        path=paths[0]
        rows=[]
        for line in path.read_text().splitlines():
            try:rows.append(json.loads(line))
            except ValueError:pass
        return rows
    def run(count,kind,repeat,tasks=1024):
        label='%s-%s-r%s'%(count,kind,repeat)
        phase['name']=label
        before=proc_stats(Path('/host-proc'),master_pid)
        begin_wall=time.time();begin=time.monotonic()
        text=cli('cluster-submit',endpoint,'--query-native-plan-file',ROOT/'fixture.native','--query-principal','scale-'+kind,'--query_partitions',tasks)
        query=text.split('query_id=',1)[1].split()[0]
        row=dict(name=label,workers=count,workload=kind,repeat=repeat,tasks=tasks,query_id=query,submitted_unix=begin_wall)
        result['rounds'].append(row);save()
        deadline=time.monotonic()+300
        while True:
            try:
                state=shlex.split(cli('cluster-status',endpoint,query))
            except (RuntimeError,subprocess.TimeoutExpired) as error:
                row.setdefault('status_poll_errors',[]).append(dict(time=time.time(),error=str(error)))
                save();print('STATUS_POLL_ERROR',label,str(error),flush=True)
                if len(row['status_poll_errors'])>=10 or time.monotonic()>deadline:raise
                time.sleep(.5);continue
            if state[2] in ('succeeded','failed','cancelled'):break
            if time.monotonic()>deadline:raise RuntimeError('query observation deadline '+query)
            time.sleep(.5)
        row.update(state=state[2],status=state,wall_seconds=time.monotonic()-begin)
        after=proc_stats(Path('/host-proc'),master_pid)
        row['master_cpu_seconds']=after['cpu_seconds']-before['cpu_seconds']
        row['master_cpu_cores']=row['master_cpu_seconds']/row['wall_seconds']
        # Give existing asynchronous diagnostic writer time to flush; not part of timing.
        time.sleep(1)
        scheduling=ROOT/'master/logs/scheduling.log'
        schedule_lines=[line for path in scheduling.parent.glob('scheduling.log*') if path.is_file() for line in path.read_text().splitlines() if line.strip()]
        grants=[json.loads(line) for line in schedule_lines]
        grants=[x for x in grants if x.get('event')=='dispatch' and x.get('query_id')==query]
        if not grants:
            grants=[x for x in [json.loads(line) for line in schedule_lines] if x.get('event')=='dispatch' and x.get('request_id')==query]
        attempt_events=events(query)
        (ROOT/(label+'-events.json')).write_text(json.dumps(attempt_events))
        (ROOT/(label+'-dispatch.json')).write_text(json.dumps(grants))
        waits=[x['wait_ns']/1e6 for x in grants]
        row['dispatch_records']=len(grants)
        row['dispatch_ready_wait_ms']={str(q):percentile(waits,q) for q in (.5,.95,.99)}
        timestamps=[x['timestamp_ms'] for x in grants]
        if timestamps:
            span=(max(timestamps)-min(timestamps))/1000
            row['first_to_last_dispatch_seconds']=span
            row['dispatches_per_second_in_span']=(len(grants)-1)/span if span else None
            row['submission_to_first_dispatch_ms']=min(timestamps)-begin_wall*1000
            row['submission_to_last_dispatch_ms']=max(timestamps)-begin_wall*1000
        dispatch_by_task={(x['stage_id'],x['task_id'],x['attempt_id']):x for x in grants}
        ack=[];durations=[];running=set();selected=set()
        for event in attempt_events:
            if event.get('event')!='attempt_state':continue
            key=(event.get('stage_id'),event.get('task_id'),event.get('attempt_id'))
            if event.get('state')=='running' and key not in running:
                running.add(key)
                if key in dispatch_by_task:ack.append(event['timestamp_ms']-dispatch_by_task[key]['timestamp_ms'])
            if event.get('state')=='selected':
                selected.add(key)
                if 'duration_ns' in event:durations.append(event['duration_ns']/1e6)
        row['master_observed_accepted']=len(running);row['selected_attempts']=len(selected)
        row['reserve_to_master_ack_ms']={str(q):percentile(ack,q) for q in (.5,.95,.99)}
        row['master_observed_attempt_duration_ms']={str(q):percentile(durations,q) for q in (.5,.95,.99)}
        own=[s['master'] for s in samples if s.get('phase')==label and 'master' in s]
        row['master_peak_sampled_rss_mib']=max([s['rss_kib'] for s in own] or [after['rss_kib']])/1024
        row['master_hwm_mib']=after['hwm_kib']/1024
        row['successful_tasks_per_second']=tasks/row['wall_seconds'] if state[2]=='succeeded' else None
        if state[2]=='succeeded':
            path=ROOT/(label+'.parquet')
            cli('cluster-result',endpoint,query,path,timeout=120)
            check=subprocess.run([FIXTURE,'--check-result',str(path),str(tasks)],capture_output=True,text=True,timeout=30)
            row['result_check']=check.stdout.strip();row['result_checked']=check.returncode==0
            if check.returncode:raise RuntimeError(check.stderr)
            if len(grants)<tasks or len(selected)!=tasks:raise RuntimeError('incomplete dispatch/selection diagnostics '+label)
        else:
            row['result_checked']=False
            if repeat==0:raise RuntimeError('fixture preflight failed: '+repr(state))
        save();print('ROUND',json.dumps(row),flush=True)
        cli('cluster-release',endpoint,query,timeout=120)
        deadline=time.monotonic()+60
        while any(int(x[8]) or int(x[9]) for x in members()):
            if time.monotonic()>deadline:raise RuntimeError('resources not released')
            time.sleep(.5)
        phase['name']='between-rounds';time.sleep(2)
    try:
        subprocess.run([FIXTURE,'--query-plan',str(ROOT/'fixture.native')],check=True)
        for count in (100,1000):
            phase['name']='join-'+str(count)
            for index in range(len(processes),count):
                log=(ROOT/('worker-%04d.log'%index)).open('w');logs.append(log)
                p=subprocess.Popen([BIN,'worker',endpoint,'127.0.0.1:0',str(ROOT/('worker-%04d'%index))],stdout=log,stderr=subprocess.STDOUT)
                processes.append(p);time.sleep(.02)
            deadline=time.monotonic()+180
            while True:
                rows=members();alive=sum(x[4]=='alive' for x in rows)
                print('MEMBERS',count,alive,flush=True)
                if any(p.poll() is not None for p in processes):raise RuntimeError('Worker process exited')
                if alive==count:break
                if time.monotonic()>deadline:raise RuntimeError('membership convergence deadline')
                time.sleep(3)
            phase['name']='idle-'+str(count);time.sleep(15)
            run(count,'short',0,16)
            run(count,'long',0,16)
            for repeat in range(1,rounds+1):
                order=('short','long') if (repeat+(count==1000))%2 else ('long','short')
                for kind in order:run(count,kind,repeat)
        phase['name']='result-cleanup'
        deadline=time.monotonic()+300
        while 'LEMO_QUERIES 1 0' not in cli('cluster-diagnostics',endpoint).splitlines():
            if time.monotonic()>deadline:raise RuntimeError('remote results not released')
            time.sleep(1)
        result['passed']=all(x['state']=='succeeded' and x['result_checked'] for x in result['rounds'])
    except BaseException as error:
        result['error']=repr(error)
        result['worker_processes_at_failure']=len(processes)
        result['worker_threads_at_failure']=[proc_stats(Path('/proc'),p.pid).get('threads') for p in processes if p.poll() is None]
        for name in ('pids.current','pids.max','pids.events'):
            path=Path('/sys/fs/cgroup/pids')/name
            if path.exists():result[name]=path.read_text()
        print('FAILED',repr(error),flush=True)
    finally:
        phase['name']='cleanup'
        for p in processes:
            if p.poll() is None:p.send_signal(signal.SIGTERM)
        deadline=time.monotonic()+25
        for p in processes:
            try:p.wait(timeout=max(.01,deadline-time.monotonic()))
            except subprocess.TimeoutExpired:p.kill();p.wait()
        result['worker_exit_codes']=[p.returncode for p in processes]
        stop.set();thread.join(timeout=3)
        (ROOT/'samples.json').write_text(json.dumps(samples,indent=2)+'\n')
        for log in logs:log.close()
        save()
    return 0 if result['passed'] else 1

if __name__=='__main__':raise SystemExit(main())
