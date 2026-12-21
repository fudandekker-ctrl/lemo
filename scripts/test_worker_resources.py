#!/usr/bin/env python3
"""Exercise owned loopback Workers, using the shared gRPC transport."""
import argparse
import json
import os
from pathlib import Path
import shlex
import subprocess
import tempfile
import time


def quote(value):
    # std::quoted escapes only backslash and quote, preserving literal newlines.
    return '"' + value.replace('\\', '\\\\').replace('"', '\\"') + '"'


import grpc
from grpc_transport import channel, call as typed_call, _messages
from rpc_fixture import rpc, convert, identity, values


class Worker:
    def __init__(self, executable, root, memory, threads, max_temp=None, existing=False):
        self.root = root
        self.probe = Path(executable).parent / "worker_server_fixture"
        self.root.mkdir(exist_ok=existing)
        if existing: (self.root / 'endpoint').unlink(missing_ok=True)
        self.log = (root / 'worker.log').open('a' if existing else 'w')
        env = {key: value for key, value in os.environ.items()
               if not key.startswith('LEMO_WORKER_')}
        env.update(LEMO_WORKER_ENGINE_MEMORY_BYTES=memory, LEMO_WORKER_ENGINE_THREADS=threads)
        if max_temp is not None:
            env['LEMO_WORKER_ENGINE_MAX_TEMP_BYTES'] = max_temp
        self.process = subprocess.Popen([str(Path(executable).parent / 'worker_server_fixture'), 'serve', '127.0.0.1', '0', str(root)],
                                        stdout=self.log, stderr=self.log, env=env)

    def ready(self):
        deadline = time.monotonic() + 15
        while time.monotonic() < deadline:
            endpoint_file = self.root / 'endpoint'
            if endpoint_file.exists():
                self.endpoint, self.session = endpoint_file.read_text().split()
                rpc(self.endpoint, 1, '')
                capacity=json.loads(subprocess.check_output([str(self.probe),'capacity',self.endpoint],text=True))
                assert capacity['running']==0 and capacity['queued']==0 and capacity['slots']>0,capacity
                return self
            if self.process.poll() is not None:
                raise RuntimeError((self.root / 'worker.log').read_text())
            time.sleep(.02)
        raise RuntimeError('Worker readiness timeout')

    def stop(self):
        if self.process.poll() is None:
            self.process.terminate()
            try:
                self.process.wait(timeout=5)
            except subprocess.TimeoutExpired:
                self.process.kill()
                self.process.wait(timeout=5)
        self.log.close()

    def call(self, command, payload):
        return rpc(self.endpoint, command, quote(self.session) + '\n' + payload)

    def resources(self):
        return shlex.split(self.call(19, 'get'))

    def configure(self, revision, request, mode, slots, threads, memory, spill, partial):
        config = f'LEMO_RESOURCES 1 "{mode}" {slots} {threads} {memory} 1 {spill} {partial}'
        return shlex.split(self.call(19, f'set {revision} {quote(request)} {quote(config)}'))

    def applied(self, revision):
        deadline = time.monotonic() + 15
        while time.monotonic() < deadline:
            status = self.resources()
            if status[4] == 'applied' and int(status[2]) == revision:
                return status
            assert status[4] not in ('failed', 'unavailable'), status
            time.sleep(.01)
        raise RuntimeError('resource update timeout: ' + repr(self.resources()))

    def submit(self, query, mode):
        remote = convert('resource-task', quote(query) + ' ' + mode)
        key = 'q' + query.encode().hex() + '-stage-0-task-0-attempt-0'
        self.call(2, remote)
        return key

    def wait(self, key, expected):
        deadline = time.monotonic() + 15
        while time.monotonic() < deadline:
            status = self.call(3, key)
            state = status.split()[0]
            if state not in ('queued', 'running'):
                assert state == expected, status
                return status
            time.sleep(.01)
        raise RuntimeError('task timeout: ' + key)

    def task_root(self, key):
        return self.root / ('session-' + self.session) / 'tasks' / key


def short_requests(worker, label):
    messages = _messages()
    for index in range(20):
        query = label + str(index)
        task = convert('resource-task', quote(query) + ' constant')
        key = 'q' + query.encode().hex() + '-stage-0-task-0-attempt-0'
        yield (messages.SubmitTaskRequest(incarnation=worker.session,
                                         task=convert('decode-remote', task, values().RemoteTask)),
               messages.TaskRequest(incarnation=worker.session, identity=identity(key)))


def check_full_worker(worker, connection, request):
    submit, status = request
    assert worker.call(7, '') == '2 2 0'
    for method, body, code in (
            ('SubmitTask', submit, grpc.StatusCode.RESOURCE_EXHAUSTED),
            ('TaskStatus', status, grpc.StatusCode.NOT_FOUND)):
        try:
            typed_call(connection, 'Worker', method, body)
        except grpc.RpcError as error:
            assert error.code() == code, error
            if method == 'SubmitTask':
                assert 'capacity busy' in error.details(), error
        else:
            raise AssertionError(f'{method} unexpectedly succeeded on a full Worker')
    assert worker.call(7, '') == '2 2 0'


def observe_short_tasks(connection, requests, background):
    # One outstanding request. Durations include loopback RPC and polling.
    samples = []
    start = time.monotonic_ns()
    for submit, status in requests:
        begin = time.monotonic_ns()
        typed_call(connection, 'Worker', 'SubmitTask', submit)
        while True:
            result = typed_call(connection, 'Worker', 'TaskStatus', status)
            if result.state not in ('queued', 'running'):
                break
            assert time.monotonic_ns() - begin < 15_000_000_000, result
            time.sleep(.001)
        assert result.state == 'succeeded' and result.executions == 1 and result.HasField('result'), result
        wait_capacity(connection, submit.incarnation, background)
        samples.append(time.monotonic_ns() - begin)
    return {'elapsed_ns': time.monotonic_ns() - start, 'latency_ns': samples}


def check_slot_recovery(worker, keys, expected):
    mixed = list(short_requests(worker, 'mixed'))
    idle = list(short_requests(worker, 'idle'))
    with channel(worker.endpoint) as connection:
        check_full_worker(worker, connection, mixed[0])
        worker.call(8, keys[0])
        worker.wait(keys[0], 'cancelled')
        assert worker.call(3, keys[1]).startswith('running '), 'cancel affected another connection'
        # Retry the identical rejected Attempt only after the first execution exits.
        wait_capacity(connection, worker.session, 1)
        loaded = observe_short_tasks(connection, mixed, 1)
        assert worker.call(3, keys[1]).startswith('running ')
        assert (worker.task_root(keys[1]) / 'resources.txt').read_text() == expected
        worker.call(8, keys[1])
        worker.wait(keys[1], 'cancelled')
        wait_capacity(connection, worker.session, 0)
        unloaded = observe_short_tasks(connection, idle, 0)
    return {'one_long': loaded, 'idle': unloaded}


def wait_capacity(connection, session, background):
    request = _messages().WorkerSession(incarnation=session)
    deadline = time.monotonic() + 5
    while True:
        capacity = typed_call(connection, 'Worker', 'Capacity', request)
        if (capacity.slots, capacity.running, capacity.queued) == (2, background, 0):
            return
        assert time.monotonic() < deadline, (capacity, background)
        time.sleep(.001)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('executable', type=Path)
    args = parser.parse_args()
    executable = args.executable.resolve()
    with tempfile.TemporaryDirectory(prefix='lemo-resources-') as directory:
        root = Path(directory)
        for index, (memory, threads) in enumerate([
                ('0', '4'), ('256MB', '4'), ('-1', '4'), ('+2', '4'), (' 2', '4'),
                ('18446744073709551616', '4'), ('256000000', '0'),
                ('256000000', '4294967295'), ('256000000', ''), ('256000000', '2x')]):
            worker = Worker(executable, root / ('invalid-' + str(index)), memory, threads)
            try:
                assert worker.process.wait(timeout=10) != 0, 'invalid budget accepted'
                assert 'LEMO_WORKER_' in (worker.root / 'worker.log').read_text()
            finally:
                worker.stop()
        for index, maximum in enumerate(['', '-1', '+1', '1MB', ' 2', '9223372036854775808']):
            worker = Worker(executable, root / ('invalid-temp-' + str(index)), '64000000', '1', maximum)
            try:
                assert worker.process.wait(timeout=10) != 0, 'invalid spill budget accepted'
                assert 'LEMO_WORKER_ENGINE_MAX_TEMP_BYTES' in (worker.root / 'worker.log').read_text()
            finally:
                worker.stop()
        worker = Worker(executable, root / 'valid', '128000001', '5', '67108864')
        try:
            worker.ready()
            # Occupy both slots concurrently, inspect their actual instance settings,
            # then cancel both and prove both slots can execute again.
            keys = [worker.submit('long' + str(i),
                    'long')
                    for i in range(2)]
            deadline = time.monotonic() + 10
            expected = 'resource_revision 1\nthreads 5\nmemory_bytes 128000001\nmax_temp_bytes 67108864\n'
            while time.monotonic() < deadline:
                records = [worker.task_root(key) / 'resources.txt' for key in keys]
                if all(path.exists() and path.read_text() == expected for path in records):
                    if all(worker.call(3, key).startswith('running ') for key in keys):
                        break
                time.sleep(.01)
            else:
                raise RuntimeError('both configured slots did not run concurrently')
            admission = check_slot_recovery(worker, keys, expected)
            for i in range(2):
                key = worker.submit('after' + str(i), 'constant')
                worker.wait(key, 'succeeded')
            key = worker.submit('shutdown', 'long')
            deadline = time.monotonic() + 5
            while not worker.call(3, key).startswith('running '):
                assert time.monotonic() < deadline
                time.sleep(.01)
            worker.process.terminate()
            assert worker.process.wait(timeout=5) == 0, 'Worker did not gracefully cancel during shutdown'
        finally:
            worker.stop()
        worker = Worker(executable, root / 'dynamic', '64000000', '2', '64000000')
        try:
            worker.ready()
            original_session = worker.session
            key = worker.submit('online', 'long')
            deadline = time.monotonic() + 5
            while not (worker.task_root(key) / 'resources.txt').exists():
                assert time.monotonic() < deadline
                time.sleep(.01)
            worker.configure(1, 'online-1', 'shared', 2, 2, 128000000, 64000000, 1)
            worker.applied(2)
            assert worker.call(3, key).startswith('running '), 'online SET stopped the active task'
            assert worker.session == original_session
            # Idempotent retry succeeds; stale revision with another identity fails.
            assert worker.configure(1, 'online-1', 'shared', 2, 2, 128000000, 64000000, 1)[2] == '2'
            try:
                worker.configure(1, 'stale', 'shared', 2, 2, 128000000, 64000000, 1)
                raise RuntimeError('stale resource revision accepted')
            except AssertionError as error:
                assert 'stale resource revision' in str(error)
            # A thread-count change must wait outside engine locks. The task
            # stays live and its cancellation/status RPCs must remain usable.
            state = worker.configure(2, 'threads-2', 'shared', 2, 3, 128000000, 64000000, 1)
            assert state[4] == 'draining', state
            assert worker.resources()[4] == 'draining'
            assert worker.call(3, key).startswith('running ')
            assert worker.session == original_session
            try:
                worker.submit('duringdrain', 'constant')
                raise RuntimeError('thread update admitted a new task while draining')
            except AssertionError as error:
                assert 'capacity busy' in str(error), error
            worker.call(8, key)
            worker.wait(key, 'cancelled')
            worker.applied(3)
            key = worker.submit('switch', 'long')
            deadline = time.monotonic() + 5
            while not worker.call(3, key).startswith('running '):
                assert time.monotonic() < deadline
                time.sleep(.01)
            # A thread-budget update waits for the active task, rather than killing it.
            state = worker.configure(3, 'threads-3', 'shared', 2, 2, 128000000, 64000000, 0)
            assert state[4] == 'draining', state
            assert worker.call(3, key).startswith('running ')
            worker.call(8, key)
            worker.wait(key, 'cancelled')
            worker.applied(4)
            key = worker.submit('sharedoutput', 'constant')
            worker.wait(key, 'succeeded')
            record = (worker.task_root(key) / 'resources.txt').read_text()
            assert 'threads 2\n' in record and 'memory_bytes 128000000\n' in record, record
            assert 'max_temp_bytes 64000000\n' in record, record
            output = worker.task_root(key) / 'output'
            files = {str(p.relative_to(output)): p.read_bytes() for p in output.rglob('*') if p.is_file()}
            worker.configure(4, 'shared-4', 'shared', 3, 3, 128000000, 64000000, 1)
            worker.applied(5)
            # Replay an older completed request after a newer configuration was applied.
            assert worker.configure(1, 'online-1', 'shared', 2, 2, 128000000, 64000000, 1)[2] == '2'
            assert worker.resources()[2] == '5'
            assert worker.session == original_session and files
            assert files == {str(p.relative_to(output)): p.read_bytes() for p in output.rglob('*') if p.is_file()}, 'switch deleted published output'
            keys = [worker.submit('newslot' + str(i), 'long') for i in range(3)]
            deadline = time.monotonic() + 10
            expected = ('resource_revision 5\nthreads 3\nmemory_bytes 128000000\n'
                        'max_temp_bytes 64000000\n')
            while time.monotonic() < deadline:
                records = [worker.task_root(key) / 'resources.txt' for key in keys]
                if all(path.exists() and path.read_text() == expected for path in records):
                    if all(worker.call(3, key).startswith('running ') for key in keys):
                        break
                time.sleep(.01)
            else:
                raise RuntimeError('all three reconfigured slots did not run concurrently')
            for key in keys:
                worker.call(8, key)
                worker.wait(key, 'cancelled')
        finally:
            worker.stop()
        # Persisted resource configuration survives a new process/incarnation.
        worker = Worker(executable, root / 'dynamic', '64000000', '2', existing=True)
        try:
            worker.ready()
            state = worker.applied(5)
            assert shlex.split(state[7]) == ['LEMO_RESOURCES', '1', 'shared', '3', '3',
                                             '128000000', '1', '64000000', '1'], state
            assert worker.session != original_session
        finally:
            worker.stop()
        # Stop while a running task holds a drain boundary. Both in-place
        # thread updates must resume the saved target.
        mode = 'shared'
        pending_root = root / ('pending-' + mode)
        worker = Worker(executable, pending_root, '64000000', '2', '64000000')
        try:
            worker.ready()
            previous_session = worker.session
            key = worker.submit('pendingdrain',
                'long')
            deadline = time.monotonic() + 5
            while not (worker.task_root(key) / 'resources.txt').exists():
                assert time.monotonic() < deadline, 'task did not enter execution'
                time.sleep(.01)
            request = 'pending-' + mode
            state = worker.configure(1, request, mode, 2, 4, 128000000, 96000000, 0)
            assert state[2:6] == ['1', '2', 'draining', request], state
            assert worker.call(3, key).startswith('running ')
            saved = shlex.split((pending_root / 'resources.state').read_text())
            assert saved[2:6] == ['1', '2', 'draining', request], saved
            target = saved[8]
            worker.process.terminate()
            assert worker.process.wait(timeout=5) == 0, 'pending update blocked graceful shutdown'
            saved = shlex.split((pending_root / 'resources.state').read_text())
            assert saved[2:6] == ['1', '2', 'draining', request], saved
        finally:
            worker.stop()
        # Different environment budgets must not replace an accepted target.
        worker = Worker(executable, pending_root, '32000000', '1', '32000000', existing=True)
        try:
            worker.ready()
            state = worker.applied(2)
            assert worker.session != previous_session, 'restart reused incarnation'
            assert state[3:6] == ['2', 'applied', request], state
            assert state[7] == state[8] == target, state
            assert state[9] == '2', state
            # The original request now has a completed durable receipt.
            replay = worker.configure(1, request, mode, 2, 4, 128000000, 96000000, 0)
            assert replay[2:6] == ['2', '2', 'applied', request], replay
            try:
                rpc(worker.endpoint, 3, quote(previous_session) + '\n' + key)
                raise RuntimeError('restarted Worker accepted an old incarnation')
            except AssertionError as error:
                assert 'incarnation changed' in str(error), error
            key = worker.submit('afterpending', 'constant')
            worker.wait(key, 'succeeded')
            record = (worker.task_root(key) / 'resources.txt').read_text()
            assert record == ('resource_revision 2\nthreads 4\n'
                              'memory_bytes 128000000\n'
                              'max_temp_bytes 96000000\n'), record
        finally:
            worker.stop()
        worker = Worker(executable, root / 'low', '2000000', '1')
        try:
            worker.ready()
            key = worker.submit('oom', 'oom')
            status = worker.wait(key, 'failed')
            assert 'Out of Memory' in status, status
            assert not (worker.task_root(key) / 'output').exists(), 'OOM published output'
            assert not (worker.task_root(key) / 'output.tmp').exists(), 'OOM retained incomplete output'
            key = worker.submit('afteroom', 'constant')
            worker.wait(key, 'succeeded')
        finally:
            worker.stop()
    print(json.dumps({'result': 'PASS', 'invalid_budgets': 16, 'concurrent_slots': 2, 'admission': admission,
                      'worker_threads': 5, 'worker_memory_bytes': 128000001,
                      'cancel_recovery': True, 'oom_no_publication': True,
                      'draining_restart': ['shared']}))


if __name__ == '__main__':
    main()
