#!/usr/bin/env python3
"""Merge a collected query directory into a Chrome/Perfetto timeline.

Never infer remote clock synchronization, completeness, or CPU attribution from
wall-clock overlap. Missing components are retained as explicit findings.
"""
import argparse
import json
import shlex
import re
from pathlib import Path
from server_trace import load_server_trace

CONTROL = ('aqe_decision aqe_record aqe_activate task_build task_admission task_prepare '
           'task_reserve task_worker_check task_prepare_callback task_request_save task_submit '
           'result_status result_validate result_select result_checkpoint result_publish '
           'result_apply result_collect result_commit result_lifecycle scheduler_turn '
           'scheduler_refresh scheduler_ready dag_poll').split()


def summarize(directory, worker_roots=()):
    events, findings, components = [], [], []
    query = directory.name
    execution_ids = set()
    running_attempts=set()
    event_log = directory / 'events.log'
    if event_log.exists():
        for line in event_log.read_text().splitlines():
            if line.strip():
                match=re.match(r'^"([^"\n]+)"\s+stage-',line)
                if match:
                    execution_ids.add(match.group(1))
                    attempt=re.match(r'^"[^"\n]+"\s+(stage-[0-9]+-task-[0-9]+-attempt-[0-9]+)\s+\S+\s+(\S+)',line)
                    if attempt and (attempt.group(2) in ('pending','running','selected') or ' started_ms=' in line):running_attempts.add(attempt.group(1))
    execution_id = next(iter(execution_ids)) if len(execution_ids) == 1 else None
    if len(execution_ids) > 1:
        findings.append('inconsistent_execution_identity')

    def span(owner, name, begin, end):
        if end < begin:
            findings.append('invalid_interval:' + owner + ':' + name)
            return
        events.append(dict(name=name, cat=owner, ph='X', pid=owner, tid=name,
                           ts=begin / 1000, dur=(end-begin) / 1000,
                           args=dict(query_id=query, execution_id=execution_id, clock='local_epoch_plus_monotonic')))

    service_path=directory/'query-service-timings.json'
    lifecycle_path=directory/'query-lifecycle.json'
    def read_json(path):
        if not path.exists():return {}
        try:
            value=json.loads(path.read_text())
            if not isinstance(value,dict):raise ValueError('object required')
            return value
        except (ValueError,OSError):
            findings.append('invalid_json:'+path.name);return {}
    service=read_json(service_path)
    lifecycle=read_json(lifecycle_path)
    gateway=read_json(directory/'gateway-timings.json')
    def timeline(value,filename):
        if not isinstance(value,dict):findings.append('invalid_timeline:'+filename);return []
        if 'spans' not in value:findings.append('missing_spans:'+filename)
        rows=value.get('spans',[])
        if not isinstance(rows,list):findings.append('invalid_timeline:'+filename);return []
        valid=[]
        for row in rows:
            if not isinstance(row,list) or len(row)!=3 or not isinstance(row[0],(str,int)) or not all(type(v) is int and v>=0 for v in row[1:]):
                findings.append('invalid_span:'+filename);continue
            valid.append(row)
        return valid
    phases={s[0] for s in timeline(service.get('timeline',{}),'query-service-timings.json')} if service else set()
    execution_ids.update(v for v in (service.get('execution_id'),lifecycle.get('execution_id')) if v)
    if len(execution_ids)>1 and 'inconsistent_execution_identity' not in findings:findings.append('inconsistent_execution_identity')
    execution_id=service.get('execution_id') or lifecycle.get('execution_id') or execution_id
    never_submitted=gateway.get('submission_attempted') is False
    execution_entered='execution' in phases or (directory/'coordinator-timings.json').exists()
    if service and service.get('outcome') not in ('succeeded','failed','cancelled'):findings.append('missing:service_terminal_outcome')
    if execution_entered and not event_log.exists():findings.append('missing:events.log')
    queued_cancel=lifecycle.get('outcome')=='cancelled' and lifecycle.get('started_ms')==0
    for filename, owner, key in [
        ('gateway-timings.json', 'gateway', 'timeline'),
        ('query-service-timings.json', 'master', 'timeline'),
        ('coordinator-intervals.json', 'master', None),
        ('control-intervals.json', 'master.control', None),
    ]:
        path = directory / filename
        if not path.exists():
            if (never_submitted and filename!='gateway-timings.json') or (filename.startswith(('coordinator-', 'control-')) and service and not execution_entered) or (filename=='query-service-timings.json' and queued_cancel):
                components.append(filename+':not_entered');continue
            findings.append('missing:' + filename)
            continue
        value = read_json(path)
        if key:
            value = value.get(key,{})
        if not isinstance(value,dict):findings.append('invalid_timeline:'+filename);continue
        if value.get('dropped_spans', 0):
            findings.append('dropped:' + filename)
        components.append(filename)
        for name, begin, end in timeline(value,filename):
            if filename == 'control-intervals.json':
                if type(name) is not int or not 0<=name<len(CONTROL) or type(value.get('epoch_ns')) is not int:
                    findings.append('invalid_control_span');continue
                name = CONTROL[name]
                begin += value['epoch_ns']
                end += value['epoch_ns']
            span(owner, name, begin, end)
    expected = set(running_attempts)
    task_log = directory / 'task-timings.log'
    if task_log.exists():
        for line in task_log.read_text().splitlines():
            try:expected.add(shlex.split(line)[0])
            except (ValueError,IndexError):findings.append('invalid:task-timings.log')
    elif execution_entered:
        components.append('task-timings.log:use_raw_worker_intervals')
    if expected and execution_id is None:
        findings.append('missing:execution_identity')
    observed = set()
    for root in worker_roots:
        for path in root.rglob('*.intervals'):
            lines = path.read_text().splitlines()
            if not lines:
                continue
            try:
                header = shlex.split(lines[0])
                if len(header)!=5 or header[0]!='CSPARK_WORKER_INTERVALS' or header[1] not in ('1','2'):continue
                if header[3]!=execution_id:continue
                task=header[4]
                if task in observed:findings.append('duplicate_attempt:'+task)
                observed.add(task)
                if header[2]!='1':findings.append('incomplete_attempt:'+task)
                rows=lines[1:]
                if header[1]=='2':
                    footer=rows.pop().split() if rows else []
                    if len(footer)!=2 or footer[0]!='CSPARK_WORKER_END' or int(footer[1])!=len(rows):
                        findings.append('truncated_attempt:'+task)
                elif not rows or not rows[-1].startswith('attempt '):findings.append('truncated_attempt:'+task)
                for line in rows:
                    name,begin,end=line.split()
                    span('worker:'+str(root)+':'+task,name,int(begin),int(end))
            except (ValueError,IndexError):findings.append('invalid_worker_file:'+path.name)
    for task in sorted(expected - observed):
        findings.append('missing_worker_attempt:' + task)
    server=load_server_trace(directory.parent)
    request_ids=server['query_requests'].get(query,set())
    if not request_ids:findings.append('missing:server_request_boundaries')
    findings.extend(server['query_findings'].get(query,[]))
    for identity in sorted(request_ids):
        request=server['requests'].get(identity)
        if not request:continue
        span('pg', 'server_request',request['begin_ns'],request['end_ns'])
        span('pg', 'request_processing',request['begin_ns'],request['dispatch_end_ns'])
        if request['end_ns']>request['dispatch_end_ns']:
            span('pg', 'response_pending',request['dispatch_end_ns'],request['end_ns'])
    return dict(version=2, query_id=query, execution_id=execution_id, boundary='server_request',
                outcome=service.get('outcome',lifecycle.get('outcome',gateway.get('outcome','unknown'))),
                complete=not findings, components=components, findings=findings,
                server_requests=sorted(request_ids), clock_alignment='not_cross_host_verified',
                traceEvents=sorted(events,key=lambda e:e['ts']),
                interpretation='Inclusive wall spans; do not add nested or concurrent durations. '
                               'response_pending may include waiting for Flush/Sync, not server CPU. '
                               'Remote spans are not a synchronized critical path.')


def summarize_root(directory,worker_roots=()):
    server=load_server_trace(directory)
    queries={}
    for path in sorted(directory.iterdir()):
        if path.is_dir() and any((path/name).exists() for name in ('gateway-timings.json','query-lifecycle.json','query-service-timings.json')):
            queries[path.name]=summarize(path,worker_roots)
    for name in server['query_requests']:
        if name not in queries:queries[name]=summarize(directory/name,worker_roots)
    findings=list(server['findings'])
    for name,value in queries.items():findings.extend(name+':'+issue for issue in value['findings'])
    if not server['requests']:findings.append('missing:server_requests')
    events=[event for value in queries.values() for event in value['traceEvents'] if event['cat']!='pg']
    for identity,row in server['requests'].items():
        for name,begin,end in [('server_request',row['begin_ns'],row['end_ns']),('request_processing',row['begin_ns'],row['dispatch_end_ns']),('response_pending',row['dispatch_end_ns'],row['end_ns'])]:
            events.append(dict(name=name,cat='pg',ph='X',pid='pg:'+row['backend'],tid=identity,ts=begin/1000,dur=(end-begin)/1000,args=row))
    return dict(version=2,boundary='server_request',requests=list(server['requests'].values()),queries=queries,
                findings=sorted(set(findings)),complete=not findings,finalized_backends=server['finalized_backends'],
                clock_alignment='not_cross_host_verified',traceEvents=sorted(events,key=lambda e:e['ts']))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('directory', type=Path)
    parser.add_argument('--workers', type=Path, nargs='*', default=[])
    args = parser.parse_args()
    if list(args.directory.glob('frontend-*.jsonl')):
        result=summarize_root(args.directory,args.workers)
    else:
        result = summarize(args.directory, args.workers)
    target = args.directory / 'query-trace.json'
    target.write_text(json.dumps(result, indent=2) + '\n')
    print(target)
    print(('complete' if result['complete'] else 'incomplete') + ': ' + ', '.join(result['findings']))


if __name__ == '__main__':
    main()
