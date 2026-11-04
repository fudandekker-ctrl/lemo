"""Lightweight Worker wire fixture, launched only by the remote runner fixture.

No DuckDB instances, SQL, task submissions, host firewall changes or OS faults.
"""
import argparse
import asyncio
from collections import Counter, deque
import json
from pathlib import Path
import random
import shlex
import time

import grpc
from grpc_transport import _messages, OPTIONS, method_descriptor, message_class
import importlib


def quote(value):
    return '"' + value.replace('\\', '\\\\').replace('"', '\\"') + '"'

class Load:
    def __init__(self, args):
        self.args = args;self.root = Path(args.root);self.phase = {'active': 0}
        self.counters = Counter();self.latencies = deque(maxlen=50000)
        self.nodes = [];self.tasks = [];self.changed = asyncio.Event()
        self.semaphore = asyncio.Semaphore(8);self.next_register = 0
        self.messages = _messages()
        self.values = importlib.import_module("values_pb2")
        self.started = time.monotonic();self.stopping = False;self.last_epoch = 0

    def inventory(self, node):
        resources = 'CSPARK_RESOURCES 1 "shared" 2 4 64000000 0 0 0'
        return ('CSPARK_WORKER_INVENTORY 4 ' + quote(node['id']) +
                ' "v2.0.0" 5 10 "duckdb_hash_2_0_0" 2 4 64000000 0 1 1 ' + quote(resources) + ' 1 1')

    def inventory_value(self,node):
        v=self.values
        return v.WorkerInventory(worker_id=node['id'],duckdb_version='v2.0.0',task_protocol=5,remote_protocol=10,
            hash_semantics='duckdb_hash_2_0_0',slots=2,threads=4,memory_bytes=64000000,resource_revision=1,resource_ready=True,
            resource_config=v.WorkerResourceConfig(mode='shared',slots=2,threads=4,memory_bytes=64000000),result_lease_protocol=1,task_status_protocol=1)

    async def serve(self,node,method,request,context):
        if method=='Health':return self.messages.HealthResponse(incarnation=node['inc'])
        if request.incarnation!=node['inc']:await context.abort(grpc.StatusCode.FAILED_PRECONDITION,'fixture incarnation changed')
        if method=='Inventory':
            self.counters['inventory']+=1
            return self.inventory_value(node)
        if method=='CloseQuery':return self.messages.Ack(state='closed')
        await context.abort(grpc.StatusCode.UNIMPLEMENTED,'unsupported fixture method')

    async def rpc(self,node,body):
        if node.pop('reconnect',False) and node['channel'] is not None:
            await node['channel'].close();node['channel']=None
        if node['channel'] is None:
            node['channel']=grpc.aio.insecure_channel('%s:%s' % (self.args.master,self.args.port),options=OPTIONS)
            self.counters['channels']+=1
        tokens=shlex.split(body);verb=tokens[0];m=self.messages
        if verb=='register_with_lease':
            method='RegisterWorker';host,port=tokens[3].rsplit(':',1)
            request=m.WorkerRegistrationRequest(worker_id=tokens[1],incarnation=tokens[2],endpoint=self.values.Endpoint(host=host,port=int(port)))
        elif verb=='heartbeat_report':
            method='HeartbeatReport';request=m.HeartbeatReportRequest(worker_id=tokens[1],incarnation=tokens[2],registration=tokens[3],inventory=self.inventory_value(node))
        elif verb=='members':method='Members';request=m.Empty()
        else:raise ValueError('unsupported load fixture operation')
        descriptor=method_descriptor('Cluster',method)
        operation=node['channel'].unary_unary('/cspark.wire.Cluster/'+method,
            request_serializer=message_class(descriptor.input_type).SerializeToString,
            response_deserializer=message_class(descriptor.output_type).FromString)
        begin=time.monotonic()
        try:
            response=await operation(request,timeout=1,wait_for_ready=True)
            self.latencies.append((time.monotonic()-begin)*1000)
            if method=='RegisterWorker':return quote(response.registration)+' '+str(response.lease_ms)
            if method=='HeartbeatReport':return response.state
            return 'CSPARK_MEMBERS 1 %s\n' % len(response.members)+'\n'.join('%s %s %s %s %s %s %s %s %s %s' % (
                quote(x.worker_id),quote(x.incarnation),quote(x.registration),quote(x.endpoint.host+':'+str(x.endpoint.port)),x.state,
                x.slots,x.threads,x.memory_bytes,x.reserved,x.occupied) for x in response.members)
        except Exception:
            await node['channel'].close();node['channel']=None
            raise

    async def node_loop(self, node):
        await asyncio.sleep(random.uniform(0, 2))
        failures = 0
        while not self.stopping:
            if node['index'] >= self.phase.get('active', 0):
                await asyncio.sleep(5);continue
            if node['index'] < int(self.phase.get('pause_fraction', 0) * self.phase.get('active', 0)):
                self.counters['suppressed_heartbeats'] += 1
                await asyncio.sleep(random.uniform(8, 12));continue
            try:
                if not node['registration']:
                    async with self.semaphore:
                        now = time.monotonic();when = max(now, self.next_register)
                        self.next_register = when + 1 / self.args.rate
                        await asyncio.sleep(max(0, when - now))
                        text = await self.rpc(node, 'register_with_lease ' + ' '.join(map(quote, [node['id'], node['inc'], node['endpoint']])))
                    registration, lease = shlex.split(text)
                    if node['old_registration'] and registration != node['old_registration']:self.counters['generation_changes'] += 1
                    node['registration'] = registration;node['old_registration'] = registration
                    self.counters['registered'] += 1
                else:
                    text = await self.rpc(node, 'heartbeat_report ' + ' '.join(map(quote, [node['id'], node['inc'], node['registration'], self.inventory(node)])))
                    if text == 'reregister':
                        node['registration'] = '';self.counters['reregister'] += 1
                        await asyncio.sleep(random.uniform(.125, .25));continue
                    if text != 'accepted':raise ValueError(text)
                    self.counters['heartbeats'] += 1
                failures = 0
                await asyncio.sleep(random.uniform(8, 12))
            except (OSError, ValueError, asyncio.TimeoutError, grpc.RpcError) as error:
                self.counters['errors'] += 1
                key = 'busy' if 'status=3' in str(error) else 'timeouts' if isinstance(error, asyncio.TimeoutError) else 'other_errors'
                self.counters[key] += 1
                failures = min(8, failures + 1)
                ceiling = min(30, 2 * 2 ** (failures - 1))
                await asyncio.sleep(random.uniform(ceiling / 2, ceiling))

    async def run(self):
        self.root.mkdir(parents=True, exist_ok=True)
        for i in range(self.args.count):
            node = dict(index=i, id='wire-%s-%05d' % (self.args.prefix, i), inc='inc-0',
                        registration='', old_registration='', channel=None)
            server = grpc.aio.server(options=OPTIONS)
            for service,methods in [('Transport',['Health']),('Worker',['Inventory','CloseQuery'])]:
                handlers={}
                for method in methods:
                    descriptor=method_descriptor(service,method)
                    async def handle(request,context,n=node,method=method):return await self.serve(n,method,request,context)
                    handlers[method]=grpc.unary_unary_rpc_method_handler(handle,
                        request_deserializer=message_class(descriptor.input_type).FromString,
                        response_serializer=message_class(descriptor.output_type).SerializeToString)
                server.add_generic_rpc_handlers((grpc.method_handlers_generic_handler('cspark.wire.'+service,handlers),))
            port = server.add_insecure_port(self.args.bind + ':0')
            if not port: raise RuntimeError('cannot bind simulated Worker')
            await server.start()
            node['server'] = server;node['endpoint'] = '%s:%s' % (self.args.bind, port)
            self.nodes.append(node);self.tasks.append(asyncio.create_task(self.node_loop(node)))
        print('READY %s logical Workers' % len(self.nodes), flush=True)
        try:
            while True:
                phase = json.loads((self.root / 'phase.json').read_text())
                if phase.get('stop'):break
                if phase != self.phase:
                    self.phase = phase;self.changed.set()
                    reconnect = phase.get('reconnect_epoch', 0)
                    if reconnect != self.last_epoch:
                        self.last_epoch = reconnect
                        for node in self.nodes[:int(phase.get('active', 0) * phase.get('reconnect_fraction', .1))]:
                            node['reconnect']=True
                await asyncio.sleep(1);self.changed.clear()
                samples = sorted(self.latencies)
                stats = dict(self.counters, elapsed=time.monotonic()-self.started,
                             local_registered=sum(bool(n['registration']) for n in self.nodes),
                             active=self.phase.get('active', 0), phase=self.phase.get('name'),
                             latency_ms={str(q):samples[min(len(samples)-1, int(len(samples)*q))] if samples else None for q in (.5,.95,.99)})
                temporary=self.root/'stats.tmp';temporary.write_text(json.dumps(stats));temporary.replace(self.root/'stats.json')
        finally:
            self.stopping=True
            for task in self.tasks:task.cancel()
            await asyncio.gather(*self.tasks, return_exceptions=True)
            for node in self.nodes:
                if node['channel'] is not None: await node['channel'].close()
            await asyncio.gather(*(n['server'].stop(0) for n in self.nodes))

if __name__ == '__main__':
    p=argparse.ArgumentParser();p.add_argument('--master',required=True);p.add_argument('--port',type=int,required=True)
    p.add_argument('--bind',required=True);p.add_argument('--count',type=int,default=12000);p.add_argument('--rate',type=int,default=200)
    p.add_argument('--root',required=True);p.add_argument('--prefix',required=True)
    args=p.parse_args();asyncio.run(Load(args).run())
