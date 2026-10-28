"""Test-worker gate and ordinary resident-PG AQE crash/replay checks.

No production hooks: the gate forwards CSP1 to an owned real standalone Worker,
registered through the public cluster protocol. Only Exchange-backed submissions
are withheld. Recovery uses that fixed Worker, not managed membership recovery.
"""
import hashlib
import json
import re
import shlex
import signal
import socket
import socketserver
import struct
import subprocess
import threading
import time
from collections import Counter
from pathlib import Path

from catalog_fault_proxy import frame
from test_pg_custom_scan import packet
from test_worker_resources import quote, rpc


class ExchangeTaskGate:
    def __init__(self, upstream):
        host, port = upstream.split(':')
        self.upstream = (host, int(port))
        self.blocked = threading.Event()
        self.discard = threading.Event()
        self.armed = True
        self.identity = None
        self.requests = []
        self.errors = []
        self.lock = threading.Lock()
        self.clients = set()
        gate = self

        class Server(socketserver.ThreadingTCPServer):
            allow_reuse_address = True
            daemon_threads = True

        class Handler(socketserver.BaseRequestHandler):
            def handle(self):
                with gate.lock:
                    gate.clients.add(self.request)
                try:
                    self.request.settimeout(10)
                    with socket.create_connection(gate.upstream, timeout=10) as upstream_socket:
                        while True:
                            try:
                                packet = frame(self.request, eof_ok=True)
                            except socket.timeout:
                                return
                            if packet is None:
                                return
                            header, body = packet
                            if header[4] == 2 and b'\nfile exchange ' in body and gate.armed:
                                tokens = shlex.split(body.decode())
                                remote = tokens.index('CSPARK_REMOTE')
                                spec = shlex.split(tokens[remote + 2])
                                assert spec[0] == 'CSPARK_TASK' and spec[2] == 'query'
                                assert spec[4] == 'stage' and spec[6] == 'task' and spec[8] == 'attempt'
                                identity = (spec[3], int(spec[5]), int(spec[7]), int(spec[9]))
                                key = ('q' + identity[0].encode().hex() + '-stage-%d-task-%d-attempt-%d' % identity[1:])
                                status_payload = (quote(tokens[0]) + '\n' + key).encode()
                                with socket.create_connection(gate.upstream, timeout=10) as status_socket:
                                    status_socket.sendall(b'CSP1' + bytes([3]) + struct.pack('>Q', len(status_payload)) + status_payload)
                                    status_header, status_body = frame(status_socket)
                                assert status_header[4] == 2 and status_body == b'unknown task attempt'
                                with gate.lock:
                                    if gate.identity is None:
                                        gate.identity = identity
                                    gate.requests.append(body.decode())
                                gate.blocked.set()
                                if not gate.discard.wait(15):
                                    raise TimeoutError('test did not terminate the blocked coordinator')
                                return  # Never send the old uncertain submission upstream.
                            upstream_socket.sendall(header + body)
                            response_header, response_body = frame(upstream_socket)
                            try:
                                self.request.sendall(response_header + response_body)
                            except (BrokenPipeError, ConnectionResetError):
                                return  # Owned Coordinator can be SIGKILLed during a reply.
                except Exception as error:
                    if gate.discard.is_set() and isinstance(error, (EOFError, BrokenPipeError, ConnectionResetError)):
                        return
                    with gate.lock:
                        gate.errors.append(repr(error))
                finally:
                    with gate.lock:
                        gate.clients.discard(self.request)

        self.server = Server(('127.0.0.1', 0), Handler)
        self.endpoint = '127.0.0.1:' + str(self.server.server_address[1])
        self.thread = threading.Thread(target=self.server.serve_forever, daemon=True)

    def __enter__(self):
        self.thread.start()
        return self

    def release(self):
        self.armed = False
        self.discard.set()

    def __exit__(self, kind, value, traceback):
        self.release()
        self.server.shutdown()
        with self.lock:
            for client in self.clients:
                try:client.shutdown(socket.SHUT_RDWR)
                except OSError:pass
        self.server.server_close()
        self.thread.join(timeout=5)
        assert not self.thread.is_alive()
        if kind is None:
            assert not self.errors, self.errors


def check_aqe_crash(binary, root, endpoint, master_process, client, db, run):
    """Kill the real master after AQE publication, then replay its original job."""
    for line in run([binary, 'cluster-members', endpoint]).splitlines()[1:]:
        member = shlex.split(line)
        if member[4] != 'lost':
            run([binary, 'cluster-drain', endpoint, member[0]])
    directory = root / 'aqe-crash-worker'
    directory.mkdir()
    log = (directory / 'worker.log').open('w')
    worker = subprocess.Popen([str(binary), 'serve', '127.0.0.1', '0', str(directory)], stdout=log, stderr=log)
    try:
        deadline = time.monotonic() + 10
        while not (directory / 'endpoint').is_file():
            assert worker.poll() is None and time.monotonic() < deadline
            time.sleep(.01)
        actual, incarnation = (directory / 'endpoint').read_text().split()
        inventory = shlex.split(rpc(actual, 16, quote(incarnation)))
        assert inventory[0] == 'CSPARK_WORKER_INVENTORY'
        worker_id = inventory[2]
        with ExchangeTaskGate(actual) as gate:
            registration = rpc(endpoint, 6, 'CSPARK_CLUSTER 1 register ' +
                               ' '.join(map(quote, [worker_id, incarnation, gate.endpoint])))
            assert shlex.split(registration)[0]
            assert not client.query('SET cspark.partitions=3')[1]
            sql = 'SELECT amount,COUNT(*) AS n FROM business.orders WHERE user_id<23 GROUP BY amount'
            expected = [[None if v is None else str(v) for v in row]
                        for row in db.execute(sql.replace('business.orders', 'orders')).fetchall()]
            assert any(row[0] is None and row[1] == '4' for row in expected)
            client.socket.sendall(packet(b'Q', sql.encode() + b'\0'))
            assert gate.blocked.wait(10), 'ordinary query did not reach the Exchange consumer gate'
            query, consumer, task, attempt = gate.identity
            plans = [p for p in (root / 'master').glob('session-*/**/execution.plan')
                     if shlex.split(p.read_text())[3] == query]
            assert len(plans) == 1, plans
            job = plans[0].parent
            proof = job / 'result-coalescing.plan'
            binding = shlex.split(proof.read_text())
            assert binding[:2] == ['CSPARK_RESULT_COALESCING', '2']
            assert binding[2] == query and int(binding[4]) == consumer
            producer = int(binding[5])
            assert int(binding[6]) > 0 and int(binding[8]) > 0
            selected = [tuple(map(int, binding[9+2*i:11+2*i])) for i in range(int(binding[8]))]
            receipts = [job / 'tasks' / ('stage-%d-task-%d-attempt-%d.selected' % (producer, t, a))
                        for t, a in selected]
            before_receipts = {str(p.relative_to(job)): hashlib.sha256(p.read_bytes()).hexdigest() for p in receipts}
            proof_digest = hashlib.sha256(proof.read_bytes()).hexdigest()
            original_digest = hashlib.sha256(plans[0].read_bytes()).hexdigest()
            assert original_digest == binding[3] and not (job / 'terminal.intent').exists()
            def task_counts(wire):
                tokens = shlex.split(wire); counts = {}; stage = None
                for i, token in enumerate(tokens):
                    if token == 'stage': stage = int(tokens[i+1])
                    elif token == 'tasks': counts[stage] = int(tokens[i+1])
                return counts
            original_tasks = task_counts(plans[0].read_text())
            effective_tasks = task_counts(binding[-1])
            assert original_tasks[consumer] == 3 and effective_tasks[consumer] == 1
            assert original_tasks[producer] == effective_tasks[producer]

            # No consumer computation has reached the real Worker. The gate is
            # signaled only after Coordinator has persisted the AQE decision.
            master_process.kill()
            master_process.wait(timeout=5)
            assert master_process.returncode == -signal.SIGKILL
            gate.release()
            _, errors, _, _ = client.read_until(b'Z')
            assert errors and errors[0]['C'] == '08006', errors
            assert not (job / 'terminal.intent').exists()
            resumed = run([binary, 'resume-query', job, query, gate.endpoint])
            marker = Path(shlex.split(next(line[7:] for line in resumed.splitlines() if line.startswith('result=')))[0])
            assert marker == job / 'result-remote.txt'
            feedback = (job / 'optimizer-feedback.txt').read_text()
            assert 'availability missing-compilation-evidence' in feedback
            assert 'nodes 0' in feedback and query in feedback
            lines = marker.read_text().splitlines()
            assert lines[0] == 'CSPARK_REMOTE_RESULT 1'
            assert shlex.split(lines[1])[0] == query
            actual_rows = []
            for i, line in enumerate(lines[2:]):
                fields = shlex.split(line)
                owner, key, size, digest = fields[4], fields[6], int(fields[7]), fields[8]
                host, port = owner.split(':')
                with socket.create_connection((host, int(port)), timeout=10) as connection:
                    connection.sendall(b'CSP1' + bytes([4]) + struct.pack('>Q', len(key.encode())) + key.encode())
                    header, payload = frame(connection)
                assert header[4] == 0 and len(payload) == size and hashlib.sha256(payload).hexdigest() == digest
                result = root / ('aqe-crash-result-%d.parquet' % i)
                result.write_bytes(payload)
                actual_rows += [[None if v is None else str(v) for v in row]
                                for row in db.execute('SELECT * FROM read_parquet(?)', [str(result)]).fetchall()]
            assert Counter(map(tuple, actual_rows)) == Counter(map(tuple, expected))
            assert hashlib.sha256(proof.read_bytes()).hexdigest() == proof_digest
            assert hashlib.sha256(plans[0].read_bytes()).hexdigest() == original_digest
            for relative, digest in before_receipts.items():
                assert hashlib.sha256((job / relative).read_bytes()).hexdigest() == digest
            producer_attempts = sorted(p.name for p in (job / 'tasks').glob('stage-%d-*.selected' % producer))
            assert producer_attempts == sorted(p.name for p in receipts), producer_attempts
            consumer_attempts = [tuple(map(int, re.fullmatch(r'stage-\d+-task-(\d+)-attempt-(\d+)\.selected', p.name).groups()))
                                 for p in (job / 'tasks').glob('stage-%d-*.selected' % consumer)]
            assert len(consumer_attempts) == 1 and consumer_attempts[0][0] == task
            assert consumer_attempts[0][1] > attempt, consumer_attempts

            (root / 'main-path-aqe-crash.json').write_text(json.dumps({
                'sql': sql, 'query': query, 'job': str(job), 'consumer': consumer, 'producer': producer,
                'blocked_attempt': [task, attempt], 'selected_consumer': consumer_attempts,
                'original_tasks': original_tasks, 'effective_tasks': effective_tasks,
                'worker_confirmed_unsubmitted': True, 'selected_producer': selected,
                'original_sha256': original_digest, 'aqe_sha256': proof_digest,
                'producer_receipts_unchanged': before_receipts, 'result_rows': len(actual_rows),
                'master_signal': 'SIGKILL', 'fixed_worker': gate.endpoint,
                'managed_membership_recovery': False}, indent=2) + '\n')
    finally:
        if worker.poll() is None:
            worker.terminate()
        try:
            worker.wait(timeout=5)
        except subprocess.TimeoutExpired:
            worker.kill(); worker.wait(timeout=5)
        log.close()
