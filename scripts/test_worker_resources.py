#!/usr/bin/env python3
"""Exercise owned loopback Workers, using the unchanged CSP1 task protocol."""
import argparse
import json
import os
from pathlib import Path
import socket
import struct
import subprocess
import tempfile
import time


def quote(value):
    # std::quoted escapes only backslash and quote, preserving literal newlines.
    return '"' + value.replace('\\', '\\\\').replace('"', '\\"') + '"'


def receive(connection, size):
    data = b''
    while len(data) < size:
        part = connection.recv(size - len(data))
        if not part:
            raise RuntimeError('truncated RPC response')
        data += part
    return data


def rpc(endpoint, command, payload):
    data = payload.encode()
    host, port = endpoint.split(':')
    with socket.create_connection((host, int(port)), timeout=5) as connection:
        connection.sendall(b'CSP1' + bytes([command]) + struct.pack('>Q', len(data)) + data)
        header = receive(connection, 13)
        assert header[:4] == b'CSP1', header
        body = receive(connection, struct.unpack('>Q', header[5:])[0]).decode()
        assert header[4] == 0, body
        return body


class Worker:
    def __init__(self, executable, root, memory, threads, max_temp=None, existing=False):
        self.root = root
        self.root.mkdir(exist_ok=existing)
        if existing: (self.root / 'endpoint').unlink(missing_ok=True)
        self.log = (root / 'worker.log').open('a' if existing else 'w')
        env = {key: value for key, value in os.environ.items()
               if not key.startswith('CSPARK_WORKER_')}
        env.update(CSPARK_WORKER_MEMORY_BYTES=memory, CSPARK_WORKER_THREADS=threads)
        if max_temp is not None:
            env['CSPARK_WORKER_MAX_TEMP_BYTES'] = max_temp
        self.process = subprocess.Popen([str(executable), 'serve', '127.0.0.1', '0', str(root)],
                                        stdout=self.log, stderr=self.log, env=env)

    def ready(self):
        deadline = time.monotonic() + 15
        while time.monotonic() < deadline:
            endpoint_file = self.root / 'endpoint'
            if endpoint_file.exists():
                self.endpoint, self.session = endpoint_file.read_text().split()
                rpc(self.endpoint, 1, '')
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

    def submit(self, query, sql):
        spec = ('CSPARK_TASK 1\nquery ' + quote(query) + '\nstage 0\ntask 0\nattempt 0\n'
                'operation scan_project\nsql ' + quote(sql) + '\noutput_directory "/unused"\n'
                'partition_rule user_id_modulo_null_zero\npartition_count 1\noutput_partition 0\n'
                'input_schema 1\ncolumn 1 "value" 0 0 0 1\n'
                'output_schema 1\ncolumn 1 "value" 0 0 0 1\ninputs 1\nempty\n')
        remote = 'CSPARK_REMOTE 2\n' + quote(spec) + '\n1\nempty\n'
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


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('executable', type=Path)
    args = parser.parse_args()
    executable = args.executable.resolve()
    with tempfile.TemporaryDirectory(prefix='cspark-resources-') as directory:
        root = Path(directory)
        for index, (memory, threads) in enumerate([
                ('0', '4'), ('256MB', '4'), ('-1', '4'), ('+2', '4'), (' 2', '4'),
                ('18446744073709551616', '4'), ('256000000', '0'),
                ('256000000', '4294967295'), ('256000000', ''), ('256000000', '2x')]):
            worker = Worker(executable, root / ('invalid-' + str(index)), memory, threads)
            try:
                assert worker.process.wait(timeout=10) != 0, 'invalid budget accepted'
                assert 'CSPARK_WORKER_' in (worker.root / 'worker.log').read_text()
            finally:
                worker.stop()
        for index, maximum in enumerate(['', '-1', '+1', '1MB', ' 2', '9223372036854775808']):
            worker = Worker(executable, root / ('invalid-temp-' + str(index)), '64000000', '1', maximum)
            try:
                assert worker.process.wait(timeout=10) != 0, 'invalid spill budget accepted'
                assert 'CSPARK_WORKER_MAX_TEMP_BYTES' in (worker.root / 'worker.log').read_text()
            finally:
                worker.stop()
        worker = Worker(executable, root / 'valid', '128000001', '5', '67108864')
        try:
            worker.ready()
            # Occupy both slots concurrently, inspect their actual instance settings,
            # then cancel both and prove both slots can execute again.
            keys = [worker.submit('long' + str(i),
                    'SELECT CAST(SUM(SIN(i::DOUBLE)) AS BIGINT) AS value FROM range(1000000000000) t(i)')
                    for i in range(2)]
            deadline = time.monotonic() + 10
            expected = 'threads 5\nmemory_bytes 128000001\nmax_temp_bytes 67108864\n'
            while time.monotonic() < deadline:
                records = [worker.task_root(key) / 'resources.txt' for key in keys]
                if all(path.exists() and path.read_text() == expected for path in records):
                    if all(worker.call(3, key).startswith('running ') for key in keys):
                        break
                time.sleep(.01)
            else:
                raise RuntimeError('both configured slots did not run concurrently')
            worker.call(8, keys[0])
            worker.wait(keys[0], 'cancelled')
            assert worker.call(3, keys[1]).startswith('running '), 'cancel affected another connection'
            for key in keys[1:]:
                assert (worker.task_root(key) / 'resources.txt').read_text() == expected
                worker.call(8, key)
                worker.wait(key, 'cancelled')
            for i in range(2):
                key = worker.submit('after' + str(i), 'SELECT 42::BIGINT AS value')
                worker.wait(key, 'succeeded')
            key = worker.submit('shutdown', 'SELECT CAST(SUM(SIN(i::DOUBLE)) AS BIGINT) AS value FROM range(1000000000000) t(i)')
            deadline = time.monotonic() + 5
            while not worker.call(3, key).startswith('running '):
                assert time.monotonic() < deadline
                time.sleep(.01)
            worker.process.terminate()
            assert worker.process.wait(timeout=5) == 0, 'Worker did not gracefully cancel during shutdown'
        finally:
            worker.stop()
        worker = Worker(executable, root / 'low', '2000000', '1')
        try:
            worker.ready()
            key = worker.submit('oom', 'SELECT i::BIGINT AS value FROM range(1000000) t(i) GROUP BY i')
            status = worker.wait(key, 'failed')
            assert 'Out of Memory' in status, status
            assert not (worker.task_root(key) / 'output').exists(), 'OOM published output'
            assert not (worker.task_root(key) / 'output.tmp').exists(), 'OOM retained incomplete output'
            key = worker.submit('afteroom', 'SELECT 42::BIGINT AS value')
            worker.wait(key, 'succeeded')
        finally:
            worker.stop()
    print(json.dumps({'result': 'PASS', 'invalid_budgets': 16, 'concurrent_slots': 2,
                      'worker_threads': 5, 'worker_memory_bytes': 128000001,
                      'cancel_recovery': True, 'oom_no_publication': True}))


if __name__ == '__main__':
    main()
