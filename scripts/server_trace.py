"""Read PG outer protocol records; preserve request, Portal and Query identities."""
import json
from collections import defaultdict


def load_server_trace(root):
    requests, received, links, events, findings = {}, set(), [], [], []
    operation_queries={}
    for path in root.glob('*/gateway-timings.json'):
        try:
            gateway=json.loads(path.read_text())
            operation=gateway.get('operation_id');query=gateway.get('query_id') or path.parent.name
            if operation:
                if operation in operation_queries and operation_queries[operation]!=query:findings.append('inconsistent_operation_identity:'+operation)
                operation_queries[operation]=query
        except (ValueError,AttributeError,OSError):
            findings.append('invalid_gateway_identity:'+path.parent.name)
    request_files, file_findings, finalized = {}, defaultdict(list), []
    for path in sorted(root.glob('frontend-*.jsonl')):
        file_received=set(); footer=None
        def issue(message):
            message=message+':'+path.name
            findings.append(message);file_findings[path.name].append(message)
        with path.open() as source:
            for number,line in enumerate(source,1):
                if number>200000:
                    issue('limit');break
                try:
                    row=json.loads(line)
                    if not isinstance(row,dict):raise ValueError('record is not an object')
                    if row.get('dropped_events',0):issue('dropped')
                    kind=row.get('kind')
                    if kind=='receive':
                        identity=row['request_id']
                        if not isinstance(identity,str):raise ValueError('identity')
                        if identity in received:issue('duplicate_receive:'+identity)
                        received.add(identity);file_received.add(identity);request_files[identity]=path.name
                    elif kind=='request':
                        identity=row['request_id']
                        if not all(isinstance(row[k],str) for k in ('backend','request_id','outcome','delivery','statement','portal')):raise ValueError('request strings')
                        if not all(type(row[k]) is int and row[k]>=0 for k in ('begin_ns','dispatch_end_ns','end_ns','message')):raise ValueError('request numbers')
                        if identity in requests:issue('duplicate_request:'+identity)
                        if not row['begin_ns']<=row['dispatch_end_ns']<=row['end_ns']:issue('invalid_request_interval:'+identity)
                        requests[identity]=row;request_files[identity]=path.name;events.append((row['begin_ns'],0,row))
                    elif kind in ('portal','link'):
                        if not all(isinstance(row[k],str) for k in ('backend','request_id','portal')):raise ValueError('link strings')
                        if kind=='link' and not isinstance(row.get('operation_id',row.get('query_id')),str):raise ValueError('query identity')
                        if type(row['at_ns']) is not int:raise ValueError('link time')
                        events.append((row['at_ns'],1,row))
                    elif kind=='exit':footer=row
                except (ValueError,KeyError,TypeError):issue('invalid_record:'+str(number))
        if footer is not None:
            finalized.append(path.name)
            if footer.get('requests_seen')!=len(file_received):issue('receive_count_mismatch')
            if any(request_files.get(identity)==path.name for identity in requests.keys()-file_received):issue('missing_receive')
        for identity in file_received-requests.keys():issue('unclosed_request:'+identity)
    associations=defaultdict(set);statements={};portals={}
    for _,_,row in sorted(events,key=lambda item:(item[0],item[1])):
        kind=row['kind'];backend=row['backend'];request=row['request_id']
        portal=(backend,row.get('portal',''))
        if kind=='request' and row['outcome']=='succeeded':
            if row['message']==ord('P'):statements[(backend,row['statement'])]=request
            elif row['message']==ord('B'):
                portals[portal]={request}
                parent=statements.get((backend,row['statement']))
                if parent:portals[portal].add(parent)
        elif kind=='portal':
            if request not in portals.get(portal,set()):portals[portal]={request}
        elif kind=='link':
            operation=row.get('operation_id',row.get('query_id'))
            query=operation_queries.get(operation,operation);associations[query].add(request)
            associations[query].update(portals.get(portal,set()));links.append(row)
    query_findings={}
    for query,ids in associations.items():
        issues=[]
        for identity in ids:
            if identity not in requests:issues.append('missing_linked_request:'+query+':'+identity)
            issues.extend(issue for issue in file_findings.get(request_files.get(identity),[])
                          if not issue.startswith('unclosed_request:') or any(issue.startswith('unclosed_request:'+linked+':') for linked in ids))
        query_findings[query]=sorted(set(issues))
    return dict(requests=requests,query_requests=dict(associations),findings=sorted(set(findings)),links=links,
                query_findings=query_findings,finalized_backends=finalized,
                request_count=len(requests),received_count=len(received))
