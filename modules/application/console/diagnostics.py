"""Decode bounded diagnostic text emitted by the compute master."""
import json
import re
import shlex

def parse_plan(text):
    stages, current = [], None
    summary = any(line.startswith("summary stages ") for line in text.splitlines())
    for line in text.splitlines():
        match = re.fullmatch(r'stage (\d+) (\w+)', line)
        if match:
            current = {'id': int(match[1]), 'operation': match[2], 'tasks': None if summary else 0, 'parents': [], 'sql': ''}
            stages.append(current)
        elif current is not None:
            if line.startswith('task_count '):
                try:current['tasks']=int(line.split()[1])
                except (ValueError,IndexError):pass
            elif summary and line.startswith('input_summary '):
                try:
                    fields=shlex.split(line)[1:];row=dict(zip(fields[::2],fields[1::2]))
                    parent=int(row['producer_stage_id'])
                    if int(row['kind'])!=0 and parent not in current['parents']:current['parents'].append(parent)
                except (ValueError,IndexError,KeyError):pass
            elif not summary and re.match(r'\s*task \d+(?: |$)', line):
                current['tasks'] += 1
            elif not summary and line.lstrip().startswith('producer '):
                try:parent = int(line.split()[1])
                except (ValueError,IndexError):continue
                if parent not in current['parents']:
                    current['parents'].append(parent)
            elif line.startswith('sql '):
                try:
                    current['sql'] = shlex.split(line)[1]
                except (ValueError, IndexError):
                    current['sql'] = line[4:]
    return stages


def plan_summary(text):
    match=re.search(r'(?m)^summary stages (\d+) tasks (\d+)$',text)
    if not match:return {}
    return {'planned_stages':int(match[1]),'planned_tasks':int(match[2])}


def attempts(text, observed_at=None):
    latest = {}
    for line in text.splitlines():
        try:
            event = None
            if line.lstrip().startswith('{'):
                event = json.loads(line)
                if event.get('log_version') != 1 or event.get('event') != 'attempt_state':continue
                parts = [event['query_id'], event['task'], event['worker'], event['state'], event['message']]
                if type(event['stage_round']) is not int or event['stage_round'] < 0:continue
                attributes = {'round': event['stage_round']}
                for key in ('started_ms', 'finished_ms', 'duration_ns'):
                    if key in event:
                        value = event[key]
                        if type(value) is not int or value < 0:raise ValueError('invalid event timing')
                        attributes[key] = value
            else:
                parts = shlex.split(line)
                if len(parts)<5:continue
                attributes={}
                for item in parts[5:]:
                    key,sep,value=item.partition('=')
                    if sep and value.isdigit():attributes[key]=int(value)
            if not re.fullmatch(r'stage-\d+-task-\d+-attempt-\d+', parts[1]):continue
            row={'identity':parts[1],'worker':parts[2],'state':parts[3],'detail':parts[4],
                 'stage_round':attributes.get('round',0),'started_at':None,'finished_at':None,'duration_ns':None}
            if attributes.get('started_ms'):row['started_at']=attributes['started_ms']/1000
            if attributes.get('finished_ms'):row['finished_at']=attributes['finished_ms']/1000
            if 'duration_ns' in attributes:row['duration_ns']=str(attributes['duration_ns'])
            row['elapsed_seconds']=None
            if row['duration_ns'] is not None:row['elapsed_seconds']=int(row['duration_ns'])/1e9
            elif row['started_at'] and not row['finished_at'] and observed_at is not None:
                row['elapsed_seconds']=max(0,observed_at-row['started_at'])
            row['query_id']=parts[0]
            row['request_id']=event.get('request_id') if event else None
            row['master_session']=event.get('master_session') if event else None
            for key in ('stage_id','task_id','attempt_id','worker_id','incarnation','registration'):
                row[key]=event.get(key) if event else None
            latest[(row['master_session'],parts[0],parts[1],row['stage_round'])]=row
        except (ValueError,IndexError,KeyError,TypeError,AttributeError):
            pass
    for row in latest.values():row['clock_source']='master' if row['started_at'] else 'unknown'
    return list(latest.values())
