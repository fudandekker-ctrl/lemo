"""Decode bounded diagnostic text emitted by the compute master."""
import re
import shlex

def parse_plan(text):
    stages, current = [], None
    for line in text.splitlines():
        match = re.fullmatch(r'stage (\d+) (\w+)', line)
        if match:
            current = {'id': int(match[1]), 'operation': match[2], 'tasks': 0, 'parents': [], 'sql': ''}
            stages.append(current)
        elif current is not None:
            if re.match(r'\s*task \d+(?: |$)', line):
                current['tasks'] += 1
            elif line.lstrip().startswith('producer '):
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


def attempts(text, observed_at=None, task_timings=''):
    latest = {}
    for line in text.splitlines():
        try:
            parts = shlex.split(line)
            if len(parts)<5 or not re.fullmatch(r'stage-\d+-task-\d+-attempt-\d+', parts[1]):continue
            attributes={}
            for item in parts[5:]:
                key,sep,value=item.partition('=')
                if sep and value.isdigit():attributes[key]=int(value)
            row={'identity':parts[1],'worker':parts[2],'state':parts[3],'detail':parts[4],
                 'stage_round':attributes.get('round',0),'started_at':None,'finished_at':None,'duration_ns':None}
            if attributes.get('started_ms'):row['started_at']=attributes['started_ms']/1000
            if attributes.get('finished_ms'):row['finished_at']=attributes['finished_ms']/1000
            if 'duration_ns' in attributes:row['duration_ns']=str(attributes['duration_ns'])
            row['elapsed_seconds']=None
            if row['duration_ns'] is not None:row['elapsed_seconds']=int(row['duration_ns'])/1e9
            elif row['started_at'] and not row['finished_at'] and observed_at is not None:
                row['elapsed_seconds']=max(0,observed_at-row['started_at'])
            latest[(parts[1],row['stage_round'])]=row
        except (ValueError,IndexError):
            pass
    for line in task_timings.splitlines():
        try:
            p=shlex.split(line)
            if len(p)!=11 or p[2:5]!=['CSPARK_ATTEMPT_TIMINGS','1','1']:continue
            row=latest.get((p[0],int(p[1])))
            if row is None:continue
            values=list(map(int,p[5:]))
            if any(v<0 for v in values) or values[2]<sum(values[3:]):continue
            row.update(started_at=values[0]/1000,finished_at=values[1]/1000,duration_ns=p[7],elapsed_seconds=values[2]/1e9,
                       worker_timings={'input_ns':p[8],'compute_ns':p[9],'publication_ns':p[10]},clock_source='worker')
        except (ValueError,IndexError):continue
    for row in latest.values():row.setdefault('clock_source','master' if row['started_at'] else 'unknown')
    return list(latest.values())
