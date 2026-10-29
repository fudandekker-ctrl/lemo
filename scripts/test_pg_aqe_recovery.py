"""Test-only Exchange gate and resident-PG failure on master loss.

The real Worker confirms the blocked consumer has never been submitted. The
master is killed with work in flight; no query restart/replay is supported.
"""
import hashlib
import json
import shlex
import signal
import socket
import socketserver
import struct
import subprocess
import threading
import time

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


def check_aqe_master_loss(binary, root, endpoint, master_process, client, db, run):
    """Kill the real master at a live Exchange, then verify bounded failure."""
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
            original_digest = hashlib.sha256(plans[0].read_bytes()).hexdigest()
            assert not (job / 'result-coalescing.plan').exists()
            assert not (job / 'adaptive-revisions').exists()
            assert not (job / 'execution.context').exists() and not (job / 'tasks').exists()
            assert not (job / 'terminal.intent').exists()
            master_process.kill()
            master_process.wait(timeout=5)
            assert master_process.returncode == -signal.SIGKILL
            gate.release()
            rows, errors, _, _ = client.read_until(b'Z')
            assert not rows and errors and errors[0]['C'] == '08006', (rows, errors)
            assert not (job / 'result.parquet').exists() and not (job / 'result-remote.txt').exists()
            assert hashlib.sha256(plans[0].read_bytes()).hexdigest() == original_digest
            # Master death cannot promise automatic reclamation. Explicitly close
            # the owned Worker's query and check that its payloads are released.
            deadline = time.monotonic() + 10
            while rpc(actual, 9, quote(incarnation) + '\n' + quote(query)) != 'closed':
                assert time.monotonic() < deadline
                time.sleep(.01)
            assert not list((directory / ('session-' + incarnation) / 'tasks').glob('q' + query.encode().hex() + '-*'))
            (root / 'main-path-aqe-master-loss.json').write_text(json.dumps({
                'sql': sql, 'query': query, 'job': str(job), 'consumer': consumer,
                'blocked_attempt': [task, attempt], 'expected_rows_without_crash': len(expected),
                'worker_confirmed_unsubmitted': True, 'original_sha256': original_digest,
                'master_signal': 'SIGKILL', 'sqlstate': errors[0]['C'],
                'worker_explicitly_closed': True, 'query_restart_supported': False}, indent=2) + '\n')

    finally:
        if worker.poll() is None:
            worker.terminate()
        try:
            worker.wait(timeout=5)
        except subprocess.TimeoutExpired:
            worker.kill(); worker.wait(timeout=5)
        log.close()
