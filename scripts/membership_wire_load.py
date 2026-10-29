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
import struct
import time

HEADER = struct.Struct('!4sBQ')

def quote(value):
    return '"' + value.replace('\\', '\\\\').replace('"', '\\"') + '"'

async def packet(reader):
    magic, status, size = HEADER.unpack(await reader.readexactly(13))
    if magic != b'CSP1' or size > 8 * 1024 * 1024:
        raise ValueError('invalid fixture frame')
    return status, (await reader.readexactly(size)).decode()

async def send(writer, command, body):
    data = body.encode();writer.write(HEADER.pack(b'CSP1', command, len(data)) + data)
    await writer.drain()

class Load:
    def __init__(self, args):
        self.args = args;self.root = Path(args.root);self.phase = {'active': 0}
        self.counters = Counter();self.latencies = deque(maxlen=50000)
        self.nodes = [];self.tasks = [];self.changed = asyncio.Event()
        self.semaphore = asyncio.Semaphore(8);self.next_register = 0
        self.started = time.monotonic();self.stopping = False;self.last_epoch = 0

    def inventory(self, node):
        resources = 'CSPARK_RESOURCES 1 "shared" 2 4 64000000 0 0 0'
        return ('CSPARK_WORKER_INVENTORY 4 ' + quote(node['id']) +
                ' "v2.0.0" 5 7 "duckdb_hash_2_0_0" 2 4 64000000 0 1 1 ' + quote(resources) + ' 1 1')

    async def serve(self, node, reader, writer):
        try:
            while True:
                command, body = await packet(reader)
                if command == 1:
                    await send(writer, 0, body if body == 'CSPARK_RPC_REUSE 1' else node['inc'])
                elif command == 16 and shlex.split(body) == [node['inc']]:
                    self.counters['inventory'] += 1
                    await send(writer, 0, self.inventory(node))
                elif command == 9:
                    await send(writer, 0, 'closed')
                else:
                    await send(writer, 2, 'fixture incarnation changed or unsupported command')
        except (OSError, EOFError, asyncio.IncompleteReadError, ValueError):
            pass
        finally:
            writer.close()

    async def rpc(self, node, body):
        async def call():
            if node['writer'] is None:
                node['reader'], node['writer'] = await asyncio.open_connection(self.args.master, self.args.port)
                await send(node['writer'], 1, 'CSPARK_RPC_REUSE 1')
                status, text = await packet(node['reader'])
                if status or text != 'CSPARK_RPC_REUSE 1':raise ValueError('reuse negotiation')
                self.counters['connections'] += 1
            await send(node['writer'], 6, 'CSPARK_CLUSTER 1 ' + body)
            status, text = await packet(node['reader'])
            if status:raise ValueError('status=%s %s' % (status, text))
            return text
        if node.pop('reconnect',False):
            if node['writer']:node['writer'].close()
            node['writer']=node['reader']=None
        begin = time.monotonic()
        try:
            value = await asyncio.wait_for(call(), 1)
            self.latencies.append((time.monotonic() - begin) * 1000)
            return value
        except Exception:
            if node['writer']:node['writer'].close()
            node['writer'] = node['reader'] = None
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
            except (OSError, ValueError, asyncio.TimeoutError, asyncio.IncompleteReadError) as error:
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
                        registration='', old_registration='', reader=None, writer=None)
            server = await asyncio.start_server(lambda r,w,n=node:self.serve(n,r,w), self.args.bind, 0)
            node['server'] = server;node['endpoint'] = '%s:%s' % (self.args.bind, server.sockets[0].getsockname()[1])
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
                if node['writer']:node['writer'].close()
                node['server'].close()
            await asyncio.gather(*(n['server'].wait_closed() for n in self.nodes))

if __name__ == '__main__':
    p=argparse.ArgumentParser();p.add_argument('--master',required=True);p.add_argument('--port',type=int,required=True)
    p.add_argument('--bind',required=True);p.add_argument('--count',type=int,default=12000);p.add_argument('--rate',type=int,default=200)
    p.add_argument('--root',required=True);p.add_argument('--prefix',required=True)
    args=p.parse_args();asyncio.run(Load(args).run())
