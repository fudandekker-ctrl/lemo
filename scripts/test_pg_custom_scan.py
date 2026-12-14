#!/usr/bin/env python3
"""PG lifecycle gate only: synthetic provider, not a distributed frontend claim."""
import getpass
import json
from pathlib import Path
import shutil
import socket
import struct
import subprocess
import tempfile
import time
ROOT=Path(__file__).resolve().parents[1]


def packet(kind,data=b''):
    return kind+struct.pack('!I',len(data)+4)+data


class Client:
    def __init__(self,path,*,deadline=None):
        self.path=path;self.deadline=deadline;self.socket=socket.socket(socket.AF_UNIX)
        try:
            self.refresh_timeout()
            self.socket.connect(str(path))
            data=b'user\0'+getpass.getuser().encode()+b'\0database\0postgres\0client_encoding\0UTF8\0\0'
            self.refresh_timeout()
            self.socket.sendall(struct.pack('!II',len(data)+8,196608)+data)
            self.key=None;self.read_until(b'Z')
        except BaseException:
            self.socket.close()
            raise
    def refresh_timeout(self):
        if self.deadline is not None:
            remaining=self.deadline-time.monotonic()
            if remaining<=0:raise TimeoutError('PG client deadline exceeded')
            self.socket.settimeout(remaining)
    def receive(self,n):
        result=b''
        while len(result)<n:
            self.refresh_timeout()
            part=self.socket.recv(n-len(result))
            if not part:raise RuntimeError('PG connection closed')
            result+=part
        return result
    def read_until(self,terminal,*,command_tags=None):
        rows=[];errors=[];description=None
        while True:
            kind=self.receive(1);data=self.receive(struct.unpack('!I',self.receive(4))[0]-4)
            if kind==b'K':self.key=struct.unpack('!II',data)
            if kind==b'E':errors.append(dict((f[:1].decode(),f[1:].decode()) for f in data.split(b'\0') if f))
            if kind==b'C' and command_tags is not None:
                command_tags.append(data.rstrip(b'\0').decode())
            if kind==b'T':description=data
            if kind==b'D':
                count=struct.unpack('!H',data[:2])[0];offset=2;row=[]
                for _ in range(count):
                    size=struct.unpack('!i',data[offset:offset+4])[0];offset+=4
                    row.append(None if size<0 else data[offset:offset+size].decode());offset+=max(size,0)
                rows.append(row)
            if kind==terminal or (terminal==b's' and kind in (b'C',b'E')):
                return rows,errors,description,kind
    def query(self,sql,*,command_tags=None):
        self.refresh_timeout()
        self.socket.sendall(packet(b'Q',sql.encode()+b'\0'))
        if command_tags is None:
            return self.read_until(b'Z')
        return self.read_until(b'Z',command_tags=command_tags)
    def cancel(self):
        with socket.socket(socket.AF_UNIX) as channel:
            channel.connect(str(self.path));channel.sendall(struct.pack('!IIII',16,80877102,*self.key))
    def close(self):
        self.socket.sendall(packet(b'X'));self.socket.close()


def main():
    import argparse
    p=argparse.ArgumentParser(description=__doc__);p.add_argument('deps',type=Path)
    args=p.parse_args();install=args.deps.resolve()/'install'
    root=Path(tempfile.mkdtemp(prefix='pg-custom-scan-',dir=ROOT/'runs'));build=root/'extension';build.mkdir()
    shutil.copyfile(ROOT/'modules/frontend/postgres/tests/pg_scan_probe.c',build/'lemo_scan_probe.c')
    (build/'Makefile').write_text('MODULES = lemo_scan_probe\nPGXS := $(shell $(PG_CONFIG) --pgxs)\ninclude $(PGXS)\n')
    def run(argv):
        result=subprocess.run(list(map(str,argv)),capture_output=True,text=True)
        if result.returncode:raise RuntimeError(str(argv)+'\n'+result.stdout+result.stderr)
        return result.stdout
    assert run([install/'bin/pg_config','--version']).strip()=='PostgreSQL 17.4'
    run(['make','-C',build,'PG_CONFIG='+str(install/'bin/pg_config')])
    run([install/'bin/initdb','-D',root/'data','-A','trust','--no-locale','--encoding=UTF8','--no-sync'])
    sockets=Path(tempfile.mkdtemp(prefix='lemo-probe-sock-'))
    with (root/'data/postgresql.conf').open('a') as config:
        config.write("\nshared_preload_libraries='"+str(build/'lemo_scan_probe')+"'\nlisten_addresses=''\nunix_socket_directories='"+str(sockets)+"'\nport=55439\n")
    clients=[];started=False;success=False
    try:
        run([install/'bin/pg_ctl','-D',root/'data','-l',root/'postgres.log','-w','start']);started=True
        client=Client(sockets/'.s.PGSQL.55439');clients.append(client)
        def query(sql):
            rows,errors,description,_=client.query(sql)
            if errors:raise AssertionError((sql,errors))
            return rows
        query('CREATE SCHEMA lemo_test; CREATE TABLE lemo_test.lemo_probe(n BIGINT)')
        query("CREATE FUNCTION lemo_probe_stats() RETURNS text AS '"+str(build/'lemo_scan_probe')+"','lemo_probe_stats' LANGUAGE C")
        stats=lambda:list(map(int,query('SELECT lemo_probe_stats()')[0][0].split()))
        query('EXPLAIN SELECT n FROM lemo_test.lemo_probe');assert stats()[0]==0
        parse=b'cached\0SELECT n AS value FROM lemo_test.lemo_probe\0'+struct.pack('!H',0)
        bind=b'portal\0cached\0'+struct.pack('!HHH',0,0,0)
        execute=lambda n:packet(b'E',b'portal\0'+struct.pack('!I',n))
        client.socket.sendall(packet(b'P',parse)+packet(b'B',bind)+packet(b'D',b'Pportal\0')+execute(2)+packet(b'H'))
        first,errors,desc,kind=client.read_until(b's');assert not errors and first==[[None],['1']] and desc and kind==b's'
        client.socket.sendall(execute(3)+packet(b'H'));second,errors,_,kind=client.read_until(b's')
        assert second==[['2'],['3'],['4']] and not errors and kind==b's'
        client.socket.sendall(execute(0)+packet(b'H'));rest,errors,_,kind=client.read_until(b's');assert rest==[[None if i%7==0 else str(i)] for i in range(5,130)] and kind==b'C' and not errors
        client.socket.sendall(packet(b'S'));client.read_until(b'Z');assert stats()[:3]==[1,3,0],stats()
        query('PREPARE saved AS SELECT n FROM lemo_test.lemo_probe');query('EXECUTE saved');query('EXECUTE saved');assert stats()[0]==3
        query('SET lemo_probe.fail_at=17');_,errors,_,_=client.query('SELECT n FROM lemo_test.lemo_probe')
        assert errors and errors[0]['C']=='22000';assert stats()[2]==0
        query('SET lemo_probe.fail_at=-1; SET lemo_probe.delay_ms=1000')
        client.socket.sendall(packet(b'Q',b'SELECT n FROM lemo_test.lemo_probe\0'));time.sleep(.1);client.cancel()
        _,errors,_,_=client.read_until(b'Z');assert errors and errors[0]['C']=='57014';assert stats()[2]==0
        query("SET statement_timeout='50ms'")
        _,errors,_,_=client.query('SELECT n FROM lemo_test.lemo_probe');assert errors and errors[0]['C']=='57014'
        query('SET statement_timeout=0; SET lemo_probe.delay_ms=0');assert query('SELECT 42')==[['42']]
        other=Client(sockets/'.s.PGSQL.55439');clients.append(other)
        assert other.query('SELECT n FROM lemo_test.lemo_probe')[0]==[[None if i%7==0 else str(i)] for i in range(130)]
        text=run([install/'bin/psql','-X','-A','-t','-v','ON_ERROR_STOP=1','-h',sockets,'-p','55439','-d','postgres','-c','SELECT n FROM lemo_test.lemo_probe'])
        assert text.splitlines()==["" if i%7==0 else str(i) for i in range(130)]
        success=True
        print(json.dumps({'status':'passed','scope':'test-only PG CustomScan lifecycle gate','checks':['EXPLAIN no submit','64-row source batches','Portal Execute 2/3/rest single submission','cached plan reuse','NULL rows','error recovery','CancelRequest','statement_timeout','second client session','psql text result'],'artifacts':str(root),'distributed_execution':False}))
    finally:
        for client in clients:
            try:client.close()
            except OSError:pass
        if started:run([install/'bin/pg_ctl','-D',root/'data','-m','immediate','-w','stop'])
        shutil.rmtree(sockets)
        if success:
            shutil.copy2(root/'data/postgresql.conf', root/'postgresql.conf')
            shutil.rmtree(root/'data')
            shutil.rmtree(build)


if __name__=='__main__':main()
