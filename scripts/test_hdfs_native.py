#!/usr/bin/env python3
"""Pinned Hadoop protobuf TCP fault fixture; no shared HDFS service is modified."""
import os
import pathlib
import socketserver
import struct
import subprocess
import sys
import tempfile
import threading
sys.path.insert(0, str(pathlib.Path(sys.argv[2])/'install/python'))
import hdfs_pb2 as H
import datatransfer_pb2 as T
import ClientNamenodeProtocol_pb2 as N
import RpcHeader_pb2 as R
import ProtobufRpcEngine_pb2 as P
from google.protobuf.internal.encoder import _VarintBytes
from google.protobuf.internal.decoder import _DecodeVarint

def exact(stream, count):
    data=stream.read(count)
    if len(data)!=count: raise EOFError()
    return data

def delimited(stream, cls):
    prefix=bytearray()
    while True:
        byte=exact(stream,1);prefix.extend(byte)
        if byte[0]<128:break
        if len(prefix)>10:raise ValueError('invalid protobuf length')
    length,_=_DecodeVarint(prefix,0)
    return cls.FromString(exact(stream,length))

def packet(data,offset,sequence,last):
    header=T.PacketHeaderProto(offsetInBlock=offset,seqno=sequence,lastPacketInBlock=last,dataLen=len(data)).SerializeToString()
    return struct.pack('!IH',len(data)+4,len(header))+header+data

def frame(message):
    data=message.SerializeToString();return _VarintBytes(len(data))+data

def decode(data, position, cls):
    length,start=_DecodeVarint(data,position)
    return cls.FromString(data[start:start+length]),start+length

class Server(socketserver.ThreadingTCPServer):
    allow_reuse_address=True
    request_queue_size=32
    daemon_threads=True

class Data(socketserver.StreamRequestHandler):
    def handle(self):
        owner=self.server.owner
        gated=False
        try:
            exact(self.rfile,3) # DataTransfer version + READ_BLOCK opcode
            request=delimited(self.rfile,T.OpReadBlockProto)
            parallel=owner.mode in ('parallel','parallel-cancel','held-parallel')
            if parallel and request.len>1:
                gated=True
                with owner.lock:
                    owner.active+=1
                    owner.maximum_active=max(owner.maximum_active,owner.active)
                    if owner.active>=8:
                        owner.marker.touch();owner.gate.set()
                if owner.mode!='parallel':
                    while self.rfile.read(4096):pass # no reply until cancellation closes TCP
                    return
                if not owner.gate.wait(3):
                    owner.errors.append('same-file positioned reads did not overlap')
                    return
            elif owner.mode not in ('success','session','parallel','parallel-cancel','held-parallel','short-read','changed-read'):
                owner.marker.touch()
                while self.rfile.read(4096):pass # persistent backend stall, until client closes
                return
            block=request.header.baseHeader.block.blockId
            with owner.lock:owner.block_reads.append((block,request.offset,request.len))
            begin=(block-1)*1024+request.offset
            count=request.len if owner.mode!='short-read' or request.len==1 and begin==0 else max(0,request.len-1)
            data=bytes(index%251 for index in range(begin,begin+count))
            if owner.mode=='changed-read' and request.len>1:owner.changed=True
            response=T.BlockOpResponseProto(status=T.SUCCESS,readOpChecksumInfo=T.ReadOpChecksumInfoProto(
                checksum=T.ChecksumProto(type=H.CHECKSUM_NULL,bytesPerChecksum=512),chunkOffset=request.offset))
            self.wfile.write(frame(response)+packet(data,request.offset,0,False)+packet(b'',request.offset+len(data),1,True));self.wfile.flush()
            if owner.mode=='short-read' and request.len>1:return # force EOF before the requested range is complete
            delimited(self.rfile,T.ClientReadStatusProto)
        except (EOFError,ConnectionError):pass
        finally:
            if gated:
                with owner.lock:
                    owner.active-=1
                    if owner.maximum_active>=8 and owner.active==0:
                        pathlib.Path(str(owner.marker)+'.drained').touch()

class Name(socketserver.StreamRequestHandler):
    def handle(self):
        owner=self.server.owner
        try:
            assert exact(self.rfile,7)[:4]==b'hrpc'
            exact(self.rfile,struct.unpack('!I',exact(self.rfile,4))[0]) # connection context
            while True:
                data=exact(self.rfile,struct.unpack('!I',exact(self.rfile,4))[0])
                rpc,pos=decode(data,0,R.RpcRequestHeaderProto)
                request,pos=decode(data,pos,P.RequestHeaderProto)
                method=request.methodName
                if method=='getFileInfo':
                    args,_=decode(data,pos,N.GetFileInfoRequestProto)
                    if args.src=='/stall' and owner.mode=='stat':
                        owner.marker.touch();continue
                    response=N.GetFileInfoResponseProto()
                    response.fs.CopyFrom(H.HdfsFileStatusProto(fileType=H.HdfsFileStatusProto.IS_FILE,path=b'',length=8192,
                        permission={'perm':420},owner='reader',group='reader',modification_time=1234567890123,
                        access_time=0,fileId=78 if owner.changed else 77,blocksize=8192))
                elif method=='getBlockLocations':
                    with owner.lock:owner.opens+=1
                    if owner.mode=='open':owner.marker.touch();continue
                    response=N.GetBlockLocationsResponseProto()
                    blocks=response.locations;blocks.fileLength=8192;blocks.underConstruction=False;blocks.isLastBlockComplete=True
                    for index in range(8 if owner.mode in ('success','session','parallel','parallel-cancel','held-parallel','short-read','changed-read') else 1):
                        block=blocks.blocks.add(offset=index*1024,corrupt=False)
                        block.b.CopyFrom(H.ExtendedBlockProto(poolId='contract',blockId=index+1,generationStamp=1,numBytes=1024 if owner.mode in ('success','session','parallel','parallel-cancel','held-parallel','short-read','changed-read') else 8192))
                        block.blockToken.identifier=b'';block.blockToken.password=b'';block.blockToken.kind='';block.blockToken.service=''
                        block.locs.add().id.CopyFrom(H.DatanodeIDProto(ipAddr='127.0.0.1',hostName='localhost',datanodeUuid='contract',xferPort=owner.data.server_address[1],infoPort=0,ipcPort=0))
                else:raise AssertionError(method)
                result=frame(R.RpcResponseHeaderProto(callId=rpc.callId,status=R.RpcResponseHeaderProto.SUCCESS))+frame(response)
                self.wfile.write(struct.pack('!I',len(result))+result);self.wfile.flush()
        except (EOFError,ConnectionError):pass
        except Exception as error:
            owner.errors.append(repr(error));print("NameNode fixture error:",repr(error),flush=True)

class Fixture:
    def __init__(self,mode,marker):
        self.mode=mode;self.marker=marker;self.errors=[];self.block_reads=[]
        self.lock=threading.Lock();self.gate=threading.Event();self.active=0;self.maximum_active=0;self.changed=False
        self.data=Server(('127.0.0.1',0),Data);self.name=Server(('127.0.0.1',0),Name)
        for server in [self.data,self.name]:
            server.owner=self;threading.Thread(target=server.serve_forever,daemon=True).start()
    def close(self):
        for server in [self.name,self.data]:server.shutdown();server.server_close()

cases = [(None, 'session'), ('', 'session'), ('libhdfspp', 'session')]
cases += [(None, mode) for mode in ['success','parallel','parallel-cancel','held-parallel','short-read',
                                   'changed-read','stat','open','read','worker-stat','worker-open','worker-read','held-read']]
with tempfile.TemporaryDirectory(prefix='cspark-hdfs-native-') as temporary:
    for selection, mode in cases:
        root=pathlib.Path(temporary)/(mode+'-'+str(selection));root.mkdir()
        fixture=Fixture(mode if mode=='held-parallel' else mode.removeprefix('worker-').removeprefix('held-'),root/'entered')
        try:
            try:
                environment=dict(os.environ)
                environment.pop('CSPARK_HDFS_READ_BACKEND', None)
                if selection is not None:environment['CSPARK_HDFS_READ_BACKEND']=selection
                subprocess.run([sys.argv[1], '127.0.0.1:'+str(fixture.name.server_address[1]), mode, str(fixture.marker)],check=True,timeout=12,env=environment)
            except subprocess.SubprocessError:
                print('Fixture',mode,'maximum_active',fixture.maximum_active,'reads',fixture.block_reads,'errors',fixture.errors,flush=True)
                raise
            assert not fixture.errors,fixture.errors
            if mode in ('parallel','parallel-cancel','held-parallel'):
                assert fixture.maximum_active>=8,fixture.maximum_active
                assert fixture.active==0,fixture.active
            if mode=='success':
                assert {block for block,offset,count in fixture.block_reads}==set(range(1,9)),fixture.block_reads
        finally:fixture.close()
print('Native caller-buffer reads, same-file overlap, short reads, multi-read cancellation/cleanup and Task isolation passed')
