"""Read-only service adapters and a native libpq client; never deploy services."""
import ctypes as C
import json
from pathlib import Path
import shlex
import sys
import time


def messages():
    import sys
    sys.path.insert(0,str(Path(__file__).resolve().parents[3]/'modules/application/runtime'))
    from grpc_transport import _messages
    return _messages()


def rpc(endpoint, service='Transport', method='Health', request=None, timeout=3):
    import sys
    sys.path.insert(0,str(Path(__file__).resolve().parents[3]/'modules/application/runtime'))
    from grpc_transport import channel,call
    with channel(endpoint) as connection:
        return call(connection,service,method,request,timeout)


def process_info(endpoint, incarnation=None):
    value=rpc(endpoint,'Transport','ProcessInfo')
    if value.pid<=0 or not value.incarnation:raise ValueError('Invalid process identity')
    if incarnation is not None and value.incarnation!=incarnation:raise ValueError('Worker incarnation changed')
    return value.pid


class Tokens:
    # Local diagnostic file notation, independent of the network protocol.
    def __init__(self, wire):self.values=iter(shlex.split(wire))
    def text(self):return next(self.values)
    def number(self):return int(self.text())
    def end(self):
        if next(self.values,None) is not None:raise ValueError('Trailing diagnostic data')


def observations(master, *, include_monitor=False):
    value=rpc(master,'Cluster','Observe')
    if len(value.queries)>32:raise ValueError('Observation count exceeded')
    result=[]
    for row in value.queries:
        q={'id':row.id,'status':row.state,'phase':row.phase,'observed_at':value.observed_at_ms/1000,
           'created_at':row.created_ms/1000 or None,'started_at':row.started_ms/1000 or None,'finished_at':row.finished_ms/1000 or None,
           'error':row.detail,'plan':row.execution_plan,'events':row.events,'stage_statistics':row.stage_statistics}
        if row.HasField('compaction'):
            c=row.compaction
            q['compaction']={'automatic':c.automatic,'source':c.source,
                             'operation_id':c.operation_id,'input_files':c.input_files}
        result.append(q)
    records=sorted(result,key=lambda q:q['created_at'],reverse=True)
    if not include_monitor:
        return records
    monitor=None
    if value.HasField('compaction'):
        c=value.compaction
        monitor={'mode':c.mode,'enabled':c.enabled,'pid':c.selector_pid if c.HasField('selector_pid') else None,
                 'queued':c.queued,'running':c.running,'reserved_slots':c.reserved_slots,'slot_limit':c.slot_limit,
                 'pending_tables':c.pending_tables if c.HasField('pending_tables') else None}
    return records,monitor


def members(master):
    value=rpc(master,'Cluster','Members')
    if len(value.members)>65536:raise ValueError('Membership count exceeded')
    nodes=[]
    for row in value.members:
        node={'worker_id':row.worker_id,'incarnation':row.incarnation,'registration':row.registration,
              'endpoint':row.endpoint.host+':'+str(row.endpoint.port),'membership':row.state,'slots':row.slots,
              'thread_budget':row.threads,'memory_budget':row.memory_bytes,'reserved':row.reserved,'occupied':row.occupied}
        node.update(owned=False,online=row.state in ('alive','draining'),running=row.occupied,queued=0,
                    rss_bytes=None,cpu_percent=None,stats={},pid=None)
        nodes.append(node)
    return nodes


def source_catalogs(master):
    return [{'source':row.source,'endpoint':row.endpoint,'table':row.table} for row in rpc(master,'Cluster','Sources').sources]


class Catalog:
    def __init__(self,endpoint):self.endpoint=endpoint
    def call(self,method,request=None):return rpc(self.endpoint,'Metadata',method,request)
    @staticmethod
    def schema(fields):
        if not 0<len(fields)<=1000:raise ValueError('Invalid Catalog schema size')
        kinds={0:'int64',1:'decimal',2:'boolean',3:'text',4:'date',5:'int32',6:'double',7:'int16',8:'float',9:'uuid',10:'blob',11:'timestamp',12:'time',13:'timestamptz',14:'int8',15:'uint8',16:'uint16',17:'uint32',18:'uint64'}
        return [{'field_id':f.id,'name':f.name,'type':kinds[f.type.kind],'precision':f.type.precision,'scale':f.type.scale,'nullable':f.nullable} for f in fields]
    def inventory(self):
        m=messages();catalogs=[];tables=[]
        for catalog in self.call('ListCatalogs').catalogs:
            catalogs.append({'name':catalog.name,'type':catalog.type,'managed':catalog.managed,
                             'version':str(catalog.configuration_version)})
            for ns in self.call('ListNamespaces',m.MetadataName(name=catalog.name)).namespaces:
                for row in self.call('ListTables',m.MetadataNamespaceRequest(catalog=catalog.name,ns=ns.name)).tables:
                    tables.append({'name':'.'.join((row.catalog,row.ns,row.name)),'catalog':row.catalog,'namespace':row.ns,'table':row.name,'kind':'internal'})
                    if len(tables)>1000:raise ValueError('Catalog browser limit is 1000 tables')
        return catalogs,tables
    def layout(self,source,metadata_uri):
        parts=source.split('.')
        if len(parts)!=3:raise ValueError('Expected catalog.namespace.table')
        m=messages();value=self.call('DescribeLayout',m.MetadataLayoutRequest(table=m.MetadataTable(catalog=parts[0],ns=parts[1],name=parts[2]),metadata_uri=metadata_uri))
        layout=value.layout
        if len(layout.specs)>1000:raise ValueError('Too many partition specifications')
        specs=[]
        for spec in layout.specs:
            if len(spec.fields)>1000:raise ValueError('Too many partition fields')
            specs.append({'id':spec.spec_id,'fields':[{'source_id':f.source_id,'field_id':f.field_id,'name':f.name,'transform':f.transform} for f in spec.fields]})
        return {'table_id':value.table.table_id,'revision':str(value.table.revision),'snapshot_id':str(value.table.snapshot),
                'default_spec_id':layout.default_spec_id,'specs':specs}
    def describe(self,source):
        parts=source.split('.')
        if len(parts)!=3:raise ValueError('Expected catalog.namespace.table')
        m=messages();value=self.call('DescribeTable',m.MetadataTable(catalog=parts[0],ns=parts[1],name=parts[2])).table
        names=[value.table.catalog,value.table.ns,value.table.name]
        info={'table_id':value.table_id,'format':value.format,'ownership':value.ownership,'metadata_uri':value.metadata,'location':value.location,
              'catalog_revision':str(value.revision),'snapshot_id':str(value.snapshot),'schema_id':value.schema_id}
        binding={'source':'.'.join(names),'kind':'internal','snapshot':info,'location':info['location'],
                 'storage':info['format'],'mapping':{'fields':self.schema(value.schema),'pg_schema':names[0]+'.'+names[1],'pg_relation':names[2]}}
        try:
            layout=self.layout(source,info['metadata_uri'])
            if (layout['table_id'],layout['revision'],layout['snapshot_id'])!=(info['table_id'],info['catalog_revision'],info['snapshot_id']):
                raise ValueError('Table layout differs from described snapshot')
            binding['layout']=layout
        except Exception as error:binding['layout_error']=str(error)
        return binding


class PgError(RuntimeError):
    def __init__(self,message,state='XX000'): super().__init__(message);self.sqlstate=state


class PgLibrary:
    def __init__(self,install):
        files=list((Path(install)/'lib').glob('libpq.dylib'))+list((Path(install)/'lib').glob('libpq.so*'))
        if not files: raise ValueError('Resident PG libpq not found')
        self.lib=C.CDLL(str(files[0]))
        signatures={
            'PQconnectdbParams':([C.POINTER(C.c_char_p),C.POINTER(C.c_char_p),C.c_int],C.c_void_p),
            'PQstatus':([C.c_void_p],C.c_int),'PQfinish':([C.c_void_p],None),
            'PQerrorMessage':([C.c_void_p],C.c_char_p),'PQbackendPID':([C.c_void_p],C.c_int),
            'PQexec':([C.c_void_p,C.c_char_p],C.c_void_p),
            'PQsendQueryParams':([C.c_void_p,C.c_char_p,C.c_int,C.c_void_p,C.POINTER(C.c_char_p),C.c_void_p,C.c_void_p,C.c_int],C.c_int),
            'PQsetSingleRowMode':([C.c_void_p],C.c_int),'PQgetResult':([C.c_void_p],C.c_void_p),
            'PQresultStatus':([C.c_void_p],C.c_int),'PQclear':([C.c_void_p],None),
            'PQnfields':([C.c_void_p],C.c_int),'PQntuples':([C.c_void_p],C.c_int),
            'PQfname':([C.c_void_p,C.c_int],C.c_char_p),'PQftype':([C.c_void_p,C.c_int],C.c_uint),
            'PQgetisnull':([C.c_void_p,C.c_int,C.c_int],C.c_int),
            'PQgetvalue':([C.c_void_p,C.c_int,C.c_int],C.c_char_p),
            'PQresultErrorField':([C.c_void_p,C.c_int],C.c_char_p),
            'PQgetCancel':([C.c_void_p],C.c_void_p),'PQfreeCancel':([C.c_void_p],None),
            'PQcancel':([C.c_void_p,C.c_char_p,C.c_int],C.c_int)}
        for name,(args,result) in signatures.items():
            fn=getattr(self.lib,name);fn.argtypes=args;fn.restype=result
    def connect(self,config): return PgConnection(self.lib,config)


class PgConnection:
    def __init__(self,lib,config):
        self.lib=lib;self.handle=None
        params={'host':config['socket'],'port':str(config['port']),'user':config['user'],
                'dbname':config.get('database','postgres'),'connect_timeout':'3',
                'application_name':'lemo-web','client_encoding':'UTF8'}
        keys=(C.c_char_p*(len(params)+1))(*[s.encode() for s in params],None)
        vals=(C.c_char_p*(len(params)+1))(*[s.encode() for s in params.values()],None)
        self.handle=lib.PQconnectdbParams(keys,vals,0)
        if not self.handle or lib.PQstatus(self.handle)!=0:
            message=lib.PQerrorMessage(self.handle).decode(errors='replace') if self.handle else 'Connection failed'
            self.close();raise PgError(message,'08006')
        self.pid=lib.PQbackendPID(self.handle)
    def close(self):
        if self.handle:self.lib.PQfinish(self.handle);self.handle=None
    def execute(self,sql,params=()):
        values=(C.c_char_p*len(params))(*[p.encode() for p in params]) if params else None
        if not self.lib.PQsendQueryParams(self.handle,sql.encode(),len(params),None,values,None,None,0):
            raise PgError(self.lib.PQerrorMessage(self.handle).decode(errors='replace'),'08006')
        if not self.lib.PQsetSingleRowMode(self.handle): raise PgError('Cannot stream PG results')
        failure=None
        while True:
            result=self.lib.PQgetResult(self.handle)
            if not result:break
            try:
                status=self.lib.PQresultStatus(result)
                if status not in (1,2,9):
                    message=self.lib.PQresultErrorField(result,ord('M')) or b'PG query failed'
                    state=self.lib.PQresultErrorField(result,ord('C')) or b'XX000'
                    failure=PgError(message.decode(errors='replace'),state.decode())
                    continue
                count=self.lib.PQnfields(result)
                types={16:'BOOLEAN',20:'BIGINT',23:'INTEGER',25:'TEXT',1043:'VARCHAR',1082:'DATE',1700:'NUMERIC'}
                columns=[{'name':self.lib.PQfname(result,i).decode(),'type':types.get(self.lib.PQftype(result,i),'PG type '+str(self.lib.PQftype(result,i)))} for i in range(count)]
                rows=[[None if self.lib.PQgetisnull(result,row,col) else self.lib.PQgetvalue(result,row,col).decode() for col in range(count)] for row in range(self.lib.PQntuples(result))]
                yield columns,rows
            finally:self.lib.PQclear(result)
        if failure:raise failure
    def query(self,sql,params=()):
        rows=[]
        for _,batch in self.execute(sql,params):rows.extend(batch)
        return rows


def result_batches(invoke, identity, descriptor, expected_rows=None):
    """Validate and reassemble the same bounded wire batches for preview and CSV."""
    m = messages()
    from values_pb2 import TYPEKIND_BOOLEAN
    limits = descriptor.limits
    sequence = count = total = 0
    row_buffer = bytearray()
    while True:
        reply = invoke('FetchBatch', m.FetchBatchRequest(**identity, sequence=sequence), timeout=65)
        if reply.HasField('error'):
            raise ValueError(reply.error.message)
        batch = reply.batch
        if (not reply.HasField('batch') or reply.sequence != sequence or batch.sequence != sequence or
                batch.columns != len(descriptor.schema) or len(batch.rows) > limits.rows or
                batch.ByteSize() + 32 > limits.bytes):
            raise ValueError('结果批次不匹配')
        sequence += 1
        rows = batch.rows
        if batch.row_size:
            if (batch.end or rows or not batch.row_fragment or batch.row_offset != len(row_buffer) or
                    batch.row_size > 64 * 1024 * 1024 or total not in (0, batch.row_size) or
                    len(row_buffer) + len(batch.row_fragment) > batch.row_size):
                raise ValueError('结果行分片不匹配')
            total = batch.row_size
            row_buffer.extend(batch.row_fragment)
            if len(row_buffer) < total:
                continue
            rows = [m.ResultRow.FromString(bytes(row_buffer))]
            row_buffer.clear()
            total = 0
        elif total or batch.row_offset or batch.row_fragment or (not rows and not batch.end):
            raise ValueError('结果行不完整')
        block = []
        for row in rows:
            if len(row.cells) != len(descriptor.schema) or (expected_rows is not None and count >= expected_rows):
                raise ValueError('结果大小不匹配')
            values = []
            for field, cell in zip(descriptor.schema, row.cells):
                value = cell.value if cell.HasField('value') else None
                if value is not None and field.type.kind == TYPEKIND_BOOLEAN:
                    value = {b'true': b't', b'false': b'f'}[value]
                values.append(value)
            block.append(values)
            count += 1
        yield block
        if batch.end:
            if expected_rows is not None and count != expected_rows:
                raise ValueError('结果行数不匹配')
            return


def result_csv(source, query_id, columns, expected_rows, pending_close):
    """Reopen a completed query by its confirmed ID. Never resubmit SQL."""
    import uuid
    import threading
    import grpc
    from grpc_transport import channel, call
    m = messages()
    identity = dict(request_id=query_id, cursor_id='web-' + uuid.uuid4().hex)
    limits = m.ResultLimits(rows=1024, bytes=1024 * 1024)

    def line(values):
        return b','.join(b'\\N' if v is None else b'"' + v.replace(b'"', b'""') + b'"'
                         for v in values) + b'\r\n'

    # Only legacy PG jobs receive a Master address. DuckDB uses the original
    # pool identity for the entire download, including renewals and retries.
    legacy = isinstance(source, str)
    with channel(source) if legacy else source as connection:
        def invoke(method, request, timeout=5):
            if legacy:
                return call(connection, 'Cluster', method, request, timeout)
            return connection.resume(method, request, timeout)

        def close_pending():
            if not pending_close:
                return
            for attempt in range(3):
                try:
                    reply = invoke('CloseResult', m.CloseResultRequest(**pending_close), timeout=3)
                    if reply.state != 'closed':
                        raise ValueError('未确认关闭结果游标')
                    pending_close.clear()
                    return
                except grpc.RpcError as error:
                    if error.code() == grpc.StatusCode.INVALID_ARGUMENT and 'unknown result cursor' in error.details():
                        pending_close.clear()  # Open was not admitted or the service restarted.
                        return
                    if attempt == 2:
                        raise
                    time.sleep(.05 * (attempt + 1))
        close_pending()
        stopped = threading.Event()
        def renew():
            # A stalled browser or remote read can outlast the consumer lease.
            from contextlib import nullcontext
            # Use a separate replica selection on this thread. WaitQuery renews
            # the Master lease and returns immediately for a completed query.
            with nullcontext() if legacy else connection.new_reader() as reader:
                while not stopped.wait(1):
                    try:
                        if legacy:
                            invoke('QueryStatus', m.QueryId(request_id=query_id), timeout=1)
                        else:
                            reader.resume('WaitQuery', m.WaitQueryRequest(request_id=query_id, wait_ms=1), timeout=1)
                    except Exception:
                        pass  # FetchBatch remains authoritative about availability.
        renewal = threading.Thread(target=renew, daemon=True)
        try:
            pending_close.update(identity)
            descriptor = invoke('OpenResult', m.OpenResultRequest(**identity, limits=limits))
            if not descriptor.token or descriptor.limits != limits or len(descriptor.schema) != len(columns):
                raise ValueError('结果描述已改变')
            if not legacy and Catalog.schema(descriptor.schema) != columns:
                raise ValueError('结果字段已改变')
            renewal.start()
            header = line(c['name'].encode() for c in columns)
            for block in result_batches(invoke, identity, descriptor, expected_rows):
                if header is not None:
                    yield header
                    header = None
                if block:
                    yield b''.join(line(values) for values in block)
        finally:
            stopped.set()
            if renewal.ident is not None:
                renewal.join()
            unwinding = sys.exc_info()[0] is not None
            try:
                close_pending()
            except Exception:
                # A disconnected browser must not produce another HTTP response.
                if not unwinding:
                    raise
