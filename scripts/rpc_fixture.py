"""Test-local text notation for existing fixtures; the wire is exclusively typed gRPC."""
from dataclasses import dataclass
from google.protobuf.json_format import MessageToJson
from pathlib import Path
import os
import re
import shlex
import subprocess
import time
import threading
import grpc
from grpc_transport import channel, call as typed_call, _messages
import importlib

# Labels belong only to fixture notation; production IDs come from Submit.
_QUERY_LABELS = {}
_QUERY_LABELS_LOCK = threading.Lock()

def _endpoint(connection):
    target = connection if isinstance(connection, str) else connection._channel.target().decode()
    return target.removeprefix('dns:///')

def bind_query(connection, label, identity):
    with _QUERY_LABELS_LOCK:
        _QUERY_LABELS[(_endpoint(connection), label)] = identity

def query_id(connection, label):
    with _QUERY_LABELS_LOCK:
        return _QUERY_LABELS.get((_endpoint(connection), label), label)

def label_text(connection, text):
    with _QUERY_LABELS_LOCK:
        pairs = [(identity, label) for (endpoint, label), identity in _QUERY_LABELS.items() if endpoint == _endpoint(connection)]
    for identity, label in sorted(pairs, key=lambda pair: len(pair[0]), reverse=True):
        text = text.replace(identity, label)
    return text

@dataclass
class Reply:
    status: int = 0
    body: bytes = b''


def quote(value):
    return '"' + str(value).replace('\\', '\\\\').replace('"', '\\"') + '"'


def values():
    _messages()
    return importlib.import_module('values_pb2')


def convert(mode, data, cls=None):
    root = Path(__file__).resolve().parents[1]
    binary = Path(os.environ.get('CSPARK_WIRE_FIXTURE', root/'build/test-runner/protocol_wire_fixture'))
    if not binary.is_file():
        binary = root/'build/protocol_wire_fixture'
    result = subprocess.run([str(binary), mode], input=data.encode() if isinstance(data,str) else data,
                            capture_output=True, check=True).stdout
    return cls.FromString(result) if cls else result.decode()


class Tokens:
    def __init__(self,text): self.items=iter(shlex.split(text))
    def text(self): return next(self.items)
    def number(self): return int(self.text())
    def end(self):
        if next(self.items,None) is not None: raise ValueError('trailing fixture arguments')


def schema(tokens):
    v=values();result=[]
    for _ in range(tokens.number()):
        result.append(v.ColumnField(id=tokens.number(),name=tokens.text(),type=v.DataType(kind=tokens.number(),precision=tokens.number(),scale=tokens.number()),nullable=bool(tokens.number())))
    return result


def schema_text(fields):
    return str(len(fields))+'\n'+''.join('%s %s %s %s %s %s\n' % (f.id,quote(f.name),f.type.kind,f.type.precision,f.type.scale,int(f.nullable)) for f in fields)


def identity(key):
    match=re.fullmatch(r'q([0-9a-f]+)-stage-(\d+)-task-(\d+)-attempt-(\d+)',key)
    if not match: raise ValueError('invalid fixture task key')
    return values().TaskIdentity(query_id=bytes.fromhex(match[1]).decode(),stage_id=int(match[2]),task_id=int(match[3]),attempt_id=int(match[4]))


def inventory_text(v):
    config=convert('encode-resources',v.resource_config.SerializeToString())
    return 'CSPARK_WORKER_INVENTORY 4 %s %s %s %s %s %s %s %s %s %s %s %s %s %s %s' % (
        quote(v.worker_id),quote(v.duckdb_version),v.task_protocol,v.remote_protocol,quote(v.hash_semantics),v.slots,v.threads,v.memory_bytes,
        len(v.active_attempts),' '.join(map(quote,v.active_attempts)),v.resource_revision,int(v.resource_ready),quote(config),v.result_lease_protocol,v.task_status_protocol)


def manifest_text(v):return convert('encode-manifest',v.SerializeToString())
def plan_text(v):return convert('encode-plan',v.SerializeToString())


def metadata_table(t):
    return _messages().MetadataTable(catalog=t.text(),ns=t.text(),name=t.text())

def metadata_table_text(t):return ' '.join(map(quote,[t.catalog,t.ns,t.name]))+' '

def metadata_read_text(v):
    return metadata_table_text(v.table)+' '.join(map(quote,[v.transaction_id,v.table_id,v.metadata]))+' %s %s %s\n%s%s %s' % (
        v.snapshot,v.schema_id,v.revision,schema_text(v.schema),len(v.files),' '.join(map(quote,v.files)))

def catalog_snapshot_text(v):
    return 'CSPARK_CATALOG 1 ok\n%s %s %s %s\n%s' % (quote(v.table_id),quote(v.name),v.revision,quote(v.metadata_uri),schema_text(v.schema))

def catalog_commit(t):
    m=_messages();v=m.CatalogCommit(request_id=t.text(),table_id=t.text(),name=t.text(),expected_revision=t.number(),metadata_uri=t.text())
    v.schema.extend(schema(t));return v


def call(connection, command, body='', timeout=5):
    if isinstance(body,bytes):body=body.decode()
    m=_messages();v=values()
    service='Transport';method='Health';request=m.Empty();format_response=lambda r:r.incarnation
    try:
        if command==18:
            method='ProcessInfo';format_response=lambda r:'CSPARK_PROCESS 1 %s %s' % (r.pid,r.incarnation)
        elif command==5:
            method='Stats';format_response=lambda r:'%s %s %s' % (r.files_sent,r.bytes_sent,r.executions)
        elif command==6:
            t=Tokens(body);magic=t.text();version=t.number();verb=t.text()
            if magic=='CSPARK_CLUSTER':
                if version!=1:raise ValueError('unsupported fixture cluster version')
                service='Cluster'
                if verb in ('diagnostics','members','sources','observe'):
                    method={'diagnostics':'Diagnostics','members':'Members','sources':'Sources','observe':'Observe'}[verb]
                    if verb=='diagnostics':format_response=lambda r:r.text
                    elif verb=='members':format_response=lambda r:'CSPARK_MEMBERS 1 %s\n' % len(r.members)+'\n'.join('%s %s %s %s %s %s %s %s %s %s' % (quote(x.worker_id),quote(x.incarnation),quote(x.registration),quote(x.endpoint.host+':'+str(x.endpoint.port)),x.state,x.slots,x.threads,x.memory_bytes,x.reserved,x.occupied) for x in r.members)
                    elif verb=='sources':format_response=lambda r:'CSPARK_SOURCES 1 %s\n' % len(r.sources)+'\n'.join(' '.join(map(quote,[x.source,x.endpoint,x.table])) for x in r.sources)
                    else:format_response=lambda r:'CSPARK_OBSERVATIONS 2 %s %s\n' % (r.observed_at_ms,len(r.queries))+'\n'.join(' '.join(map(quote,[x.id,x.state,x.phase]))+' %s %s %s ' % (x.created_ms,x.started_ms,x.finished_ms)+' '.join(map(quote,[x.detail,x.execution_plan,x.events,x.coordinator_timings,x.stage_statistics,x.task_timings])) for x in r.queries)
                elif verb in ('register','register_with_lease'):
                    worker,incarnation,endpoint=t.text(),t.text(),t.text();host,port=endpoint.rsplit(':',1)
                    method='RegisterWorker';request=m.WorkerRegistrationRequest(worker_id=worker,incarnation=incarnation,endpoint=v.Endpoint(host=host,port=int(port)))
                    format_response=lambda r:quote(r.registration)+(' '+str(r.lease_ms) if verb=='register_with_lease' else '')
                elif verb in ('heartbeat','heartbeat_report'):
                    args=dict(worker_id=t.text(),incarnation=t.text(),registration=t.text())
                    method={'heartbeat':'Heartbeat','heartbeat_report':'HeartbeatReport'}[verb]
                    if verb=='heartbeat_report':request=m.HeartbeatReportRequest(**args,inventory=convert('decode-inventory',t.text(),v.WorkerInventory))
                    else:request=m.HeartbeatRequest(**args)
                    format_response=lambda r:r.state
                elif verb in ('drain','resume'):
                    method='DrainWorker';request=m.DrainWorkerRequest(worker_id=t.text(),enabled=verb=='drain');format_response=lambda r:r.state
                elif verb in ('submit_plan','submit_cursor_plan','submit_write_plan'):
                    assert t.number()==1
                    label=t.text();args=dict(partitions=t.number(),principal=t.text(),submission_version=1);text=t.text()
                    if verb=='submit_write_plan':method='SubmitWritePlan';request=convert('decode-statement',text,m.SubmitWritePlanRequest);request.operation_id=label;request.submission_version=1;request.partitions=args['partitions'];request.principal=args['principal']
                    else:method='SubmitCursorPlan' if verb=='submit_cursor_plan' else 'SubmitPlan';request=m.SubmitPlanRequest(**args,plan=convert('decode-plan',text,v.NativeQuery))
                    format_response=lambda r:(bind_query(connection,label,r.query_id) or 'accepted')
                elif verb=='read_context':
                    assert t.number()==1;principal=t.text();names=[t.text() for _ in range(t.number())]
                    method='ReadContext';request=m.ReadContextRequest(principal=principal,sources=names)
                    format_response=lambda r:'CSPARK_READ_CONTEXT 1 %s ' % len(r.bindings)+' '.join(quote(convert('encode-source-binding',x.SerializeToString())) for x in r.bindings)
                elif verb in ('status','query_status','cancel','release','write_result'):
                    if verb=='write_result':assert t.number()==1
                    method={'status':'QueryArtifact','query_status':'QueryStatus','cancel':'CancelQuery','release':'ReleaseQuery','write_result':'WriteResult'}[verb];request=m.QueryId(request_id=query_id(connection,t.text()))
                    if verb=='status':format_response=lambda r:'CSPARK_QUERY 1 %s %s %s %s %s' % (r.state,quote(r.detail),quote(r.key),r.bytes,quote(r.sha256))
                    elif verb=='query_status':format_response=lambda r:MessageToJson(r,preserving_proto_field_name=True)
                    elif verb=='write_result':format_response=lambda r:'CSPARK_WRITE_RESULT 1 %s %s %s %s %s' % (quote(r.operation),quote(r.table_id),quote(r.metadata),r.rows,r.revision)
                    else:format_response=lambda r:r.state
                elif verb in ('open_result','fetch_batch','close_result'):
                    version=t.number();args=dict(request_id=query_id(connection,t.text()),cursor_id=t.text())
                    if verb=='open_result':
                        assert version==1;method='OpenResult';request=m.OpenResultRequest(**args,limits=m.ResultLimits(rows=t.number(),bytes=t.number()))
                        format_response=lambda r:MessageToJson(r,preserving_proto_field_name=True)
                    elif verb=='close_result':assert version==1;method='CloseResult';request=m.CloseResultRequest(**args);format_response=lambda r:r.state
                    else:
                        assert version in (1,2);method='FetchBatch';request=m.FetchBatchRequest(**args,sequence=t.number())
                        format_response=lambda r:MessageToJson(r,preserving_proto_field_name=True)
                        if version==1:
                            t.end();until=time.monotonic()+timeout
                            while True:
                                response=typed_call(connection,service,method,request,timeout)
                                if not response.HasField('pending'):return Reply(0,label_text(connection,format_response(response)).encode())
                                if time.monotonic()>=until:raise TimeoutError('fixture fetch deadline')
                                time.sleep(.005)
                else:raise ValueError('unsupported fixture cluster verb '+verb)
            elif magic=='CSPARK_CATALOG':
                if version!=1:raise ValueError('unsupported fixture catalog version')
                service='Catalog'
                simple={'committed':'Committed','write-request':'WriteRequest','write-state':'WriteState','abort-write':'AbortWrite','published-files-v2':'PublishedFiles','published-files':'PublishedFiles','owned-files':'OwnedFiles','references':'References','reference-index':'ReferenceIndex','fence-orphan-files':'FenceOrphanFiles'}
                if verb in ('commit','begin-write','abort-write-request'):
                    method={'commit':'Commit','begin-write':'BeginWrite','abort-write-request':'AbortWriteRequest'}[verb];request=catalog_commit(t)
                elif verb=='load':
                    method='Load';request=m.CatalogLoadRequest(name=t.text());revision=t.number()
                    if revision:request.revision=revision
                elif verb in simple:method=simple[verb];request=m.CatalogId(request_id=t.text())
                elif verb=='rebase-write':
                    method='RebaseWrite';a=Tokens(t.text());b=Tokens(t.text());[a.text() for _ in range(3)];[b.text() for _ in range(3)];request=m.RebaseWriteRequest(previous=catalog_commit(a),next=catalog_commit(b));a.end();b.end()
                elif verb in ('reserve-files','seal-references'):
                    method='ReserveFiles' if verb=='reserve-files' else 'SealReferences';request=m.CatalogFileList(request_id=t.text());request.uris.extend(t.text() for _ in range(t.number()))
                elif verb in ('record-published-file','record-published-file-v2'):
                    method='RecordPublishedFile';request=m.CatalogPublishedFile(request_id=t.text(),file=m.PublishedFile(uri=t.text(),bytes=t.number()))
                    if verb.endswith('-v2'):request.file.sha256=t.text()
                elif verb in ('snapshot-references','snapshot-reference-index'):
                    method='SnapshotReferences' if verb=='snapshot-references' else 'SnapshotReferenceIndex';request=m.CatalogRevisionRequest(table_id=t.text(),revision=t.number())
                elif verb=='backfill-references':
                    method='BackfillReferences';request=m.BackfillReferencesRequest(table_id=t.text(),revision=t.number(),metadata_uri=t.text());request.uris.extend(t.text() for _ in range(t.number()))
                else:raise ValueError('unsupported fixture catalog verb '+verb)
                def format_response(r):
                    if method in ('Commit','Load','Committed'):return catalog_snapshot_text(r.snapshot) if r.HasField('snapshot') else 'CSPARK_CATALOG 1 absent'
                    if method=='WriteRequest':
                        if not r.HasField('request'):return 'CSPARK_CATALOG 1 absent'
                        x=r.request;return catalog_snapshot_text(m.CatalogSnapshot(table_id=x.table_id,name=x.name,revision=x.expected_revision+1,metadata_uri=x.metadata_uri,schema=x.schema))
                    if method in ('BeginWrite','RebaseWrite','WriteState','AbortWrite','AbortWriteRequest'):return 'CSPARK_CATALOG 1 '+(['prepared','committed','aborted'][r.state] if r.HasField('state') else 'absent')
                    if method in ('PublishedFiles','FenceOrphanFiles'):return 'CSPARK_CATALOG 1 '+('published' if method=='PublishedFiles' else 'fenced')+' %s\n' % len(r.files)+''.join('%s %s %s\n' % (quote(x.uri),x.bytes,quote(x.sha256 or '-')) for x in r.files)
                    if method=='OwnedFiles':return 'CSPARK_CATALOG 1 files %s\n' % len(r.values)+'\n'.join(map(quote,r.values))
                    if method in ('References','SnapshotReferences'):return 'CSPARK_CATALOG 1 references %s\n' % len(r.uris)+'\n'.join(map(quote,r.uris)) if r.sealed else 'CSPARK_CATALOG 1 unsealed'
                    return 'CSPARK_CATALOG 1 '+{'ReserveFiles':'reserved','RecordPublishedFile':'recorded','SealReferences':'sealed','BackfillReferences':'backfilled'}.get(method,'ok')
            elif magic=='CSPARK_METADATA':
                service='Metadata'
                if verb=='catalogs':method='ListCatalogs'
                elif verb in ('catalog-describe','catalog-refresh','namespaces'):
                    method={'catalog-describe':'DescribeCatalog','catalog-refresh':'RefreshCatalog','namespaces':'ListNamespaces'}[verb];request=m.MetadataName(name=t.text())
                elif verb in ('tables','namespace-describe'):method='ListTables' if verb=='tables' else 'DescribeNamespace';request=m.MetadataNamespaceRequest(catalog=t.text(),ns=t.text())
                elif verb in ('table-describe','table-exists'):method='DescribeTable' if verb=='table-describe' else 'TableExists';request=metadata_table(t)
                elif verb=='table-layout':method='DescribeLayout';request=m.MetadataLayoutRequest(table=metadata_table(t),metadata_uri=t.text())
                elif verb=='create':method='CreateTable';request=m.MetadataCreateRequest(table=metadata_table(t),operation=t.text());request.schema.extend(schema(t))
                elif verb=='begin-read':method='BeginReadTransaction';request=m.MetadataBeginReadTransactionRequest(table=metadata_table(t),transaction_id=t.text(),revision=t.number())
                elif verb in ('commit-read','abort-read'):method='CommitReadTransaction' if verb=='commit-read' else 'AbortReadTransaction';request=m.MetadataReadTransactionRequest(table=metadata_table(t),transaction_id=t.text())
                else:raise ValueError('unsupported fixture metadata verb '+verb)
                def format_response(r):
                    if method in ('CreateTable','BeginReadTransaction'):return metadata_read_text(r)
                    if method=='TableExists':return str(int(r.value))
                    if method=='DescribeTable':
                        x=r.table;return metadata_table_text(x.table)+' '.join(map(quote,[x.table_id,x.format,x.ownership,x.metadata,x.location]))+' %s %s %s\n%s' % (x.revision,x.snapshot,x.schema_id,schema_text(x.schema))
                    return 'ok'
            else:raise ValueError('unknown fixture protocol')
            t.end()
        elif command!=1:
            service='Worker'
            if command==14:
                method='Timings';request=m.Empty()
                format_response=lambda r:'CSPARK_WORKER_TIMINGS 5 '+' '.join(str(getattr(r,k)) for k in ('completed_attempts','total_ns','input_fetch_ns','task_execute_ns','publication_ns','source_fetch_ns','exchange_fetch_ns','unknown_fetch_ns','source_bytes','exchange_bytes','unknown_bytes','process_user_ns','process_system_ns'))
            else:
                t=Tokens(body);incarnation=t.text();args=dict(incarnation=incarnation)
                if command in (7,16):method='Capacity' if command==7 else 'Inventory';request=m.WorkerSession(**args);format_response=(lambda r:'%s %s %s' % (r.slots,r.running,r.queued)) if command==7 else inventory_text
                elif command==2:
                    # Saved task notation stays inside this test adapter.
                    suffix=body[body.index('CSPARK_REMOTE'):];method='SubmitTask';request=m.SubmitTaskRequest(**args,task=convert('decode-remote',suffix,v.RemoteTask));format_response=lambda r:r.state
                elif command in (3,8,17):
                    method={3:'TaskStatus',8:'CancelTask',17:'AttemptTimings'}[command];request=m.TaskRequest(**args,identity=identity(t.text()))
                    if command==3:
                        format_response=lambda r:'%s %s %s %s%s' % (r.state,r.executions,quote(r.detail),quote(manifest_text(r.result) if r.HasField('result') else ''),' '+str(r.failed_input) if r.HasField('failed_input') else '')
                    elif command==8:format_response=lambda r:r.state
                    else:format_response=lambda r:'CSPARK_ATTEMPT_TIMINGS 1 %s %s %s %s %s %s %s' % (int(r.ready),r.started_ms,r.finished_ms,r.total_ns,r.input_fetch_ns,r.task_execute_ns,r.publication_ns)
                elif command==9:method='CloseQuery';request=m.QueryRequest(**args,query_id=t.text());format_response=lambda r:r.state
                elif command==19:
                    action=t.text()
                    if action=='get':method='Resources';request=m.WorkerSession(**args)
                    elif action=='set':method='ConfigureResources';request=m.ConfigureResourcesRequest(**args,expected_revision=t.number(),request_id=t.text(),config=convert('decode-resources',t.text(),v.WorkerResourceConfig))
                    else:raise ValueError('invalid resource fixture operation')
                    format_response=lambda r:convert('encode-resource-status',r.SerializeToString())
                elif command==20:method='OutputMetadata';request=m.OutputMetadataRequest(**args,result=convert('decode-manifest',t.text(),v.ResultManifest));format_response=lambda r:'CSPARK_OUTPUT_HASHES 1 %s ' % len(r.sha256)+' '.join(map(quote,r.sha256))
                elif command==21:
                    action=t.text();method={'hold':'RetainResult','renew':'RenewResult','renew_query':'RenewResults','release':'ReleaseResult','release_query':'ReleaseResults'}[action]
                    if action=='hold':
                        duration,index,digest,manifest=t.number(),t.number(),t.text(),t.text();request=m.RetainResultRequest(**args,lease_ms=duration,output=index,sha256=digest,result=convert('decode-manifest',manifest,v.ResultManifest))
                    else:
                        request=m.ResultLeaseRequest(**args)
                        if action.startswith('renew'):request.lease_ms=t.number()
                        if action.endswith('query'):request.query_id=t.text()
                        else:request.key=t.text()
                    format_response=lambda r:r.state
                elif command in (10,11,12,13):
                    method='ReleasePublication' if command in (10,11) else 'ReconcilePublication';request=m.PublicationRequest(**args)
                    if command in (11,13):request.previous_incarnation=t.text()
                    query,key=t.text(),t.text();request.identity.CopyFrom(identity(key));assert request.identity.query_id==query;format_response=lambda r:r.state
                else:raise ValueError('unsupported fixture worker command '+str(command))
                if command!=2:t.end()
        response=typed_call(connection,service,method,request,timeout)
        result=format_response(response)
        if service=='Cluster':result=label_text(connection,result)
        return Reply(0,result.encode())
    except grpc.RpcError as error:
        if error.code() in (grpc.StatusCode.UNAVAILABLE,grpc.StatusCode.DEADLINE_EXCEEDED,grpc.StatusCode.CANCELLED):raise
        detail=error.details()
        if command==6 and body.startswith('CSPARK_CATALOG '):
            kind={grpc.StatusCode.ABORTED:'revision-conflict',grpc.StatusCode.ALREADY_EXISTS:'conflict'}.get(error.code(),'error')
            return Reply(0,('CSPARK_CATALOG 1 '+kind+' '+quote(detail)).encode())
        if command==6 and body.startswith('CSPARK_METADATA '):
            code={grpc.StatusCode.ALREADY_EXISTS:2,grpc.StatusCode.NOT_FOUND:3,grpc.StatusCode.DATA_LOSS:4,grpc.StatusCode.UNIMPLEMENTED:6,grpc.StatusCode.PERMISSION_DENIED:7}.get(error.code(),1)
            return Reply(0,('CSPARK_METADATA_ERROR %s %s' % (code,quote(detail))).encode())
        return Reply(2 if error.code() in (grpc.StatusCode.NOT_FOUND,grpc.StatusCode.FAILED_PRECONDITION) else 1,detail.encode())


def rpc(endpoint,command,body='',timeout=5):
    with channel(endpoint) as connection:response=call(connection,command,body,timeout)
    assert response.status==0,response.body.decode()
    return response.body.decode()


def observe_queries(endpoint):
    """Read the production in-memory query observation interface."""
    with channel(endpoint) as connection:
        response = typed_call(connection, 'Cluster', 'Observe')
    return {query.id: query for query in response.queries}
