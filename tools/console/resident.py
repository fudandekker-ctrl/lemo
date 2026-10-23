"""Read-only service adapters and a native libpq client; never deploy services."""
import ctypes as C
import json
from pathlib import Path
import shlex
import socket
import struct


def quote(value):
    return '"'+str(value).replace('\\','\\\\').replace('"','\\"')+'"'


def rpc(endpoint, body='', command=6, timeout=3, decode_errors='strict'):
    host, port = endpoint.rsplit(':',1)
    with socket.create_connection((host,int(port)),timeout=timeout) as connection:
        connection.settimeout(timeout)
        data=body.encode()
        connection.sendall(b'CSP1'+bytes([command])+struct.pack('!Q',len(data))+data)
        def read(n):
            result=bytearray()
            while len(result)<n:
                part=connection.recv(n-len(result))
                if not part: raise ConnectionError('Service response ended early')
                result.extend(part)
            return result
        header=read(13)
        size=struct.unpack('!Q',header[5:])[0]
        if header[:4]!=b'CSP1' or size>8*1024*1024: raise ValueError('Invalid service response')
        result=read(size).decode(errors=decode_errors)
        if header[4]: raise RuntimeError(result)
        return result


def process_info(endpoint, incarnation=None):
    wire=Tokens(rpc(endpoint,command=18))
    if (wire.text(),wire.text())!=('CSPARK_PROCESS','1'):raise ValueError('Unsupported process response')
    pid=wire.number();session=wire.text();wire.end()
    if pid<=0 or not session:raise ValueError('Invalid process identity')
    if incarnation is not None and session!=incarnation:raise ValueError('Worker incarnation changed')
    return pid


class Tokens:
    def __init__(self, wire): self.values=iter(shlex.split(wire))
    def text(self): return next(self.values)
    def number(self): return int(self.text())
    def end(self):
        if next(self.values,None) is not None: raise ValueError('Trailing service response')


def observations(master):
    wire=Tokens(rpc(master,'CSPARK_CLUSTER 1 observe',decode_errors='replace'))
    if wire.text()!='CSPARK_OBSERVATIONS':raise ValueError('Unsupported observation interface')
    version=wire.number()
    if version not in (1,2):raise ValueError('Unsupported observation version')
    observed_at=wire.number()/1000 if version==2 else None
    count=wire.number()
    if not 0<=count<=32: raise ValueError('Observation count exceeded')
    result=[]
    for _ in range(count):
        q=dict(zip(('id','status','phase'),(wire.text() for _ in range(3))))
        q['observed_at']=observed_at
        q.update(zip(('created_at','started_at','finished_at'),(wire.number()/1000 or None for _ in range(3))))
        q.update(zip(('error','plan','events','timing_wire','stage_statistics'),(wire.text() for _ in range(5))))
        q['task_timings']=wire.text() if version==2 else ''
        try: q['timings']=json.loads(q.pop('timing_wire'))
        except json.JSONDecodeError: q['timings']=None
        result.append(q)
    wire.end()
    return sorted(result,key=lambda q:q['created_at'],reverse=True)


def members(master):
    wire=Tokens(rpc(master,'CSPARK_CLUSTER 1 members'))
    if (wire.text(),wire.text())!=('CSPARK_MEMBERS','1'): raise ValueError('Unsupported membership response')
    count=wire.number()
    if not 0<=count<=10000: raise ValueError('Membership count exceeded')
    nodes=[]
    for _ in range(count):
        node=dict(zip(('worker_id','incarnation','registration','endpoint','membership'),(wire.text() for _ in range(5))))
        node.update(zip(('slots','thread_budget','memory_budget','reserved','occupied'),(wire.number() for _ in range(5))))
        node.update(owned=False,online=node['membership'] in ('alive','draining'),running=node['occupied'],queued=0,
                    rss_bytes=None,cpu_percent=None,stats={},pid=None)
        nodes.append(node)
    wire.end()
    return nodes


def source_catalogs(master):
    wire=Tokens(rpc(master,'CSPARK_CLUSTER 1 sources'))
    if (wire.text(),wire.text())!=('CSPARK_SOURCES','1'):raise ValueError('Unsupported source mapping interface')
    rows=[]
    for _ in range(wire.number()):rows.append(dict(zip(('source','endpoint','table'),(wire.text() for _ in range(3)))))
    wire.end()
    return rows


class Catalog:
    def __init__(self, endpoint): self.endpoint=endpoint
    def call(self, body):
        result=rpc(self.endpoint,'CSPARK_METADATA 1 '+body)
        if result.startswith('CSPARK_METADATA_ERROR'): raise RuntimeError('Catalog request failed: '+result)
        return Tokens(result)
    @staticmethod
    def schema(wire):
        count=wire.number()
        if not 0<count<=1000: raise ValueError('Invalid Catalog schema size')
        result=[]
        kinds={0:'int64',1:'decimal',2:'boolean',3:'text',4:'date',5:'int32'}
        for _ in range(count):
            field={'field_id':wire.number(),'name':wire.text(),'type':kinds[wire.number()],
                   'precision':wire.number(),'scale':wire.number(),'nullable':bool(wire.number())}
            result.append(field)
        return result
    def tables(self):
        wire=self.call('catalogs');count=wire.number();catalogs=[]
        for _ in range(count):
            identity,name,kind,location=(wire.text() for _ in range(4))
            revision,managed=wire.number(),wire.number()
            catalogs.append(name)
        wire.end();tables=[]
        for catalog in catalogs:
            wire=self.call('namespaces '+quote(catalog));spaces=[]
            for _ in range(wire.number()):
                wire.text();spaces.append(wire.text())
                for _ in range(wire.number()): wire.text();wire.text()
            wire.end()
            for ns in spaces:
                wire=self.call('tables '+quote(catalog)+' '+quote(ns))
                for _ in range(wire.number()):
                    c,n,t=(wire.text() for _ in range(3))
                    tables.append({'name':'.'.join((c,n,t)),'catalog':c,'namespace':n,'table':t,'kind':'internal'})
                    if len(tables)>1000: raise ValueError('Catalog browser limit is 1000 tables')
                wire.end()
        return tables
    def layout(self, source, metadata_uri):
        parts=source.split('.')
        if len(parts)!=3:raise ValueError('Expected catalog.namespace.table')
        wire=self.call('table-layout '+' '.join(map(quote,parts))+' '+quote(metadata_uri))
        if (wire.text(),wire.number())!=('CSPARK_TABLE_LAYOUT',2):raise ValueError('Invalid table layout version')
        result={'table_id':wire.text(),'revision':str(wire.number()),'snapshot_id':str(wire.number()),
                'default_spec_id':wire.number(),'specs':[]}
        count=wire.number()
        if not 0<=count<=1000:raise ValueError('Too many partition specifications')
        for _ in range(count):
            spec={'id':wire.number(),'fields':[]}
            width=wire.number()
            if not 0<=width<=1000:raise ValueError('Too many partition fields')
            for _ in range(width):spec['fields'].append({'source_id':wire.number(),'field_id':wire.number(),'name':wire.text(),'transform':wire.text()})
            result['specs'].append(spec)
        wire.end()
        return result

    def describe(self, source):
        parts=source.split('.')
        if len(parts)!=3: raise ValueError('Expected catalog.namespace.table')
        wire=self.call('table-describe '+' '.join(map(quote,parts)))
        names=[wire.text() for _ in range(3)]
        info=dict(zip(('table_id','format','ownership','metadata_uri','location'),(wire.text() for _ in range(5))))
        info.update(catalog_revision=str(wire.number()),snapshot_id=str(wire.number()),schema_id=wire.number())
        fields=self.schema(wire);wire.end()
        binding={'source':'.'.join(names),'kind':'internal','snapshot':info,'location':info['location'],
                 'storage':info['format'],'mapping':{'fields':fields,'pg_schema':names[0]+'.'+names[1],'pg_relation':names[2]}}
        try:
            layout=self.layout(source,info['metadata_uri'])
            if (layout['table_id'],layout['revision'],layout['snapshot_id'])!=(info['table_id'],info['catalog_revision'],info['snapshot_id']):
                raise ValueError('Table layout differs from described snapshot')
            binding['layout']=layout
        except Exception as error:
            binding['layout_error']=str(error)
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
                'application_name':'cspark-web','client_encoding':'UTF8'}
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
