"""Small real-master interoperability check for the remote gRPC load fixture."""
import asyncio
import json
from pathlib import Path
import shlex
import sys
import tempfile
from types import SimpleNamespace
import unittest

import grpc

from membership_wire_load import Load, quote


class MembershipWire(unittest.IsolatedAsyncioTestCase):
    async def test_registration_reports_and_reconnect(self):
        with tempfile.TemporaryDirectory(prefix='cspark-membership-wire-') as directory:
            root = Path(directory)
            with (root / 'master.log').open('wb') as log:
                master = await asyncio.create_subprocess_exec(
                    BINARY, '127.0.0.1', str(root / 'master'),
                    stdout=asyncio.subprocess.PIPE, stderr=log)
                task = None
                try:
                    line = await asyncio.wait_for(master.stdout.readline(), 15)
                    self.assertTrue(line.startswith(b'endpoint='), line)
                    host, port = line.decode().strip().split('=', 1)[1].rsplit(':', 1)
                    load_root = root / 'load'
                    load_root.mkdir()
                    phase = load_root / 'phase.json'
                    phase.write_text(json.dumps({'active': 2}))
                    load = Load(SimpleNamespace(master=host, port=int(port), bind='127.0.0.1',
                                                count=2, rate=200, root=load_root, prefix='smoke'))
                    task = asyncio.create_task(load.run())
                    async def registered():
                        while len(load.nodes) != 2 or not all(n['registration'] for n in load.nodes):
                            if task.done():
                                await task
                            await asyncio.sleep(.05)
                    await asyncio.wait_for(registered(), 10)
                    self.assertEqual(load.counters['inventory'], 2)
                    node = load.nodes[0]
                    members = await load.rpc(node, 'members')
                    rows = members.splitlines()[1:]
                    self.assertEqual(len(rows), 2)
                    self.assertTrue(all(shlex.split(row)[4] == 'alive' for row in rows))
                    def heartbeat(registration):
                        return 'heartbeat_report ' + ' '.join(map(quote, [
                            node['id'], node['inc'], registration, load.inventory(node)]))
                    self.assertEqual(await load.rpc(node, heartbeat(node['registration'])), 'accepted')
                    node['reconnect'] = True
                    self.assertEqual(await load.rpc(node, heartbeat(node['registration'])), 'accepted')
                    self.assertEqual(await load.rpc(node, heartbeat('stale-registration')), 'reregister')
                    from grpc_transport import method_descriptor, message_class
                    descriptor = method_descriptor('Cluster', 'HeartbeatReport')
                    operation = node['channel'].unary_unary('/cspark.wire.Cluster/HeartbeatReport',
                        request_serializer=message_class(descriptor.input_type).SerializeToString,
                        response_deserializer=message_class(descriptor.output_type).FromString)
                    invalid = load.messages.HeartbeatReportRequest(worker_id=node['id'],
                        incarnation=node['inc'], registration=node['registration'],
                        inventory=load.inventory_value(node))
                    invalid.inventory.worker_id = 'wrong-inventory-owner'
                    with self.assertRaises(grpc.aio.AioRpcError) as failure:
                        await operation(invalid, timeout=1)
                    self.assertEqual(failure.exception.code(), grpc.StatusCode.INVALID_ARGUMENT)
                    invalid.inventory.CopyFrom(load.inventory_value(node))
                    invalid.incarnation = 'stale-incarnation'
                    self.assertEqual((await operation(invalid, timeout=1)).state, 'reregister')
                    self.assertEqual(await load.rpc(node, heartbeat(node['registration'])), 'accepted')
                finally:
                    if task is not None:
                        task.cancel()
                        await asyncio.gather(task, return_exceptions=True)
                    master.terminate()
                    try:
                        await asyncio.wait_for(master.wait(), 10)
                    except asyncio.TimeoutError:
                        master.kill()
                        await master.wait()
                        self.fail('owned membership master did not stop')


if __name__ == '__main__':
    BINARY = sys.argv.pop(1)
    unittest.main()
