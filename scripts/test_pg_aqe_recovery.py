"""Owned Worker gate, advisory AQE observation, and unsupported master restart.

No production hooks. A completed companion query provides same-scope AQE phase
observations; active queries do not export those diagnostics before termination.
A second real query is killed with its coalesced Exchange task withheld and still
unknown to the Worker. No diagnostic file is read as execution authority.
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
from collections import Counter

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
                            if header[4] == 16 and response_header[4] == 0:
                                # This manually registered gate does not run
                                # WorkerRegistration's status notification loop.
                                # Advertise polling for its entire lifetime.
                                inventory = shlex.split(response_body.decode())
                                assert inventory[:2] == ['CSPARK_WORKER_INVENTORY', '4'], inventory
                                assert inventory[-1] == '1', inventory
                                response_body = response_body.rsplit(b' ', 1)[0] + b' 0'
                                response_header = response_header[:5] + struct.pack('>Q', len(response_body))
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
        # Keep interception armed through shutdown. A late old request must
        # never slip upstream merely because the killed master is gone.
        self.armed = True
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


def _task_counts(wire):
    tokens = shlex.split(wire); counts = {}; stage = None
    for i, token in enumerate(tokens):
        if token == 'stage': stage = int(tokens[i+1])
        elif token == 'tasks': counts[stage] = int(tokens[i+1])
    return counts


def _submission(body):
    tokens = shlex.split(body); remote = tokens.index('CSPARK_REMOTE')
    assert int(tokens[remote+1]) in (4, 5, 6, 7)
    spec = shlex.split(tokens[remote+2])
    assert spec[0] == 'CSPARK_TASK' and spec[2:3] == ['query']
    assert spec[4] == 'stage' and spec[6] == 'task' and spec[8] == 'attempt'
    identity = (spec[3], int(spec[5]), int(spec[7]), int(spec[9]))
    inputs = int(tokens[remote+3]); cursor = remote+4; files = []
    for _ in range(inputs):
        assert tokens[cursor:cursor+2] == ['file', 'exchange'], tokens[cursor:cursor+2]
        files.append({'owner': tokens[cursor+2], 'key': tokens[cursor+3], 'bytes': int(tokens[cursor+4])})
        cursor += 7
    assert int(spec[spec.index('inputs')+1]) == inputs
    port = spec.index('input_ports'); assert int(spec[port+1]) == 1 and spec[port+2] == 'port'
    assert int(spec[port+4]) == inputs and list(map(int, spec[port+5:port+5+inputs])) == list(range(inputs))
    return tokens[0], identity, files


def _unknown_consumer(actual, incarnation, identity):
    key = 'q' + identity[0].encode().hex() + '-stage-%d-task-%d-attempt-%d' % identity[1:]
    payload = (quote(incarnation) + '\n' + key).encode()
    host, port = actual.split(':')
    with socket.create_connection((host, int(port)), timeout=5) as connection:
        connection.sendall(b'CSP1' + bytes([3]) + struct.pack('>Q', len(payload)) + payload)
        header, body = frame(connection)
    assert header[4] == 2 and body == b'unknown task attempt', (identity, header[4], body)


def _assert_no_authority(job):
    for name in ('tasks', 'execution.context', 'terminal.intent', 'result-coalescing.plan', 'adaptive-revisions', 'stage-rounds', 'coordinator.lock'):
        assert not (job/name).exists(), name
    assert not [path for path in job.rglob('*') if path.suffix in ('.selected', '.remote', '.reservation')]


def check_aqe_crash(binary, root, endpoint, master_process, client, db, run):
    """Observe AQE normally, then SIGKILL a second query; restart must reject.

    Complete phase diagnostics belong to the companion query only. The killed
    query is observed through its real gated TaskSpec and original diagnostic
    plan; its in-memory AQE phase log is deliberately not claimed as exported.
    """
    for line in run([binary, 'cluster-members', endpoint]).splitlines()[1:]:
        member = shlex.split(line)
        if member[4] != 'lost':
            run([binary, 'cluster-drain', endpoint, member[0]])
    directory = root / 'aqe-crash-worker'; directory.mkdir()
    log = (directory / 'worker.log').open('w')
    worker = subprocess.Popen([str(binary), 'serve', '127.0.0.1', '0', str(directory)], stdout=log, stderr=log)
    try:
        deadline = time.monotonic() + 10
        while not (directory / 'endpoint').is_file():
            assert worker.poll() is None and time.monotonic() < deadline
            time.sleep(.01)
        actual, incarnation = (directory / 'endpoint').read_text().split()
        inventory = shlex.split(rpc(actual, 16, quote(incarnation)))
        assert inventory[0] == 'CSPARK_WORKER_INVENTORY'; worker_id = inventory[2]
        with ExchangeTaskGate(actual) as gate:
            gate.armed = False
            registration = shlex.split(rpc(endpoint, 6, 'CSPARK_CLUSTER 1 register ' +
                               ' '.join(map(quote, [worker_id, incarnation, gate.endpoint]))))[0]
            assert registration and not client.query('SET cspark.partitions=3')[1]
            sql = 'SELECT amount,COUNT(*) AS n FROM business.orders WHERE user_id<23 GROUP BY amount'
            expected = [[None if value is None else str(value) for value in row]
                        for row in db.execute(sql.replace('business.orders', 'orders')).fetchall()]
            assert any(row[0] is None and row[1] == '4' for row in expected)

            # Hold a completed companion's result Portal so its advisory files
            # can be copied before normal QueryService cleanup removes the job.
            before_plans = set((root/'master').glob('session-*/**/execution.plan'))
            parse = b'crash_diag_stmt\0' + sql.encode() + b'\0' + struct.pack('!H', 0)
            bind = b'crash_diag_portal\0crash_diag_stmt\0' + struct.pack('!HHH', 0, 0, 0)
            execute = lambda count: packet(b'E', b'crash_diag_portal\0' + struct.pack('!I', count))
            client.socket.sendall(packet(b'P', parse) + packet(b'B', bind) + execute(1) + packet(b'H'))
            first, errors, _, kind = client.read_until(b's')
            assert not errors and kind == b's' and len(first) == 1, (errors, kind)
            observed = set((root/'master').glob('session-*/**/execution.plan')) - before_plans
            assert len(observed) == 1, observed
            companion_plan = next(iter(observed)); companion_job = companion_plan.parent
            companion_query = shlex.split(companion_plan.read_text())[3]
            diagnostics = json.loads((companion_job/'aqe-diagnostics.json').read_text())
            assert diagnostics['advisory'] and diagnostics['version'] == 1 and diagnostics['omitted'] == 0
            events = diagnostics['events']
            activations = [i for i, event in enumerate(events) if event['phase'] == 'activation' and event['outcome'] == 'completed']
            assert len(activations) == 1, diagnostics
            activation = activations[0]; scope = events[activation]
            same_scope = lambda event: event['stage'] == scope['stage'] and event['revision'] == scope['revision']
            assert any(same_scope(event) and event['phase'] == 'candidate' and event['rule'] == 'coalesce' and event['outcome'] == 'selected' for event in events[:activation]), diagnostics
            inputs = [event for event in events[:activation] if same_scope(event) and event['phase'] == 'input-snapshot' and event['outcome'] == 'observed']
            assert len(inputs) == 1 and inputs[0]['source_stage'] is not None and inputs[0]['generation'] > 0 and inputs[0]['blocks'] == 3, diagnostics
            previous = -1
            for phase in ('proof-validation', 'output-install', 'stage-install', 'coordinator-install'):
                completed = [i for i, event in enumerate(events[:activation]) if same_scope(event) and event['phase'] == phase and event['outcome'] == 'completed']
                assert len(completed) == 1 and previous < completed[0], (phase, diagnostics)
                previous = completed[0]
            assert not any(event['phase'] in ('publication', 'writer-install') for event in events), diagnostics
            producer, consumer = inputs[0]['source_stage'], scope['stage']
            original_tasks = _task_counts(companion_plan.read_text()); assert original_tasks[consumer] == 3
            evidence = root/'aqe-crash-diagnostic-companion'; evidence.mkdir()
            for name in ('execution.plan', 'aqe-diagnostics.json', 'optimizer-feedback.txt'):
                assert (companion_job/name).is_file(), name
                (evidence/name).write_bytes((companion_job/name).read_bytes())
            companion_hashes = {path.name: hashlib.sha256(path.read_bytes()).hexdigest() for path in evidence.iterdir()}
            _assert_no_authority(companion_job)
            client.socket.sendall(execute(0) + packet(b'H'))
            rest, errors, _, kind = client.read_until(b's'); assert not errors and kind == b'C', (errors, kind)
            assert Counter(map(tuple, first+rest)) == Counter(map(tuple, expected))
            client.socket.sendall(packet(b'C', b'Scrash_diag_stmt\0') + packet(b'S')); client.read_until(b'Z')
            assert rpc(endpoint, 6, 'CSPARK_CLUSTER 1 heartbeat ' + ' '.join(map(quote, [worker_id, incarnation, registration]))) == 'accepted'

            gate.armed = True
            client.socket.sendall(packet(b'Q', sql.encode() + b'\0'))
            assert gate.blocked.wait(10), 'ordinary query did not reach the Exchange consumer gate'
            query, blocked_stage, task, attempt = gate.identity
            assert query != companion_query and blocked_stage == consumer and task == 0
            plans = [path for path in (root/'master').glob('session-*/**/execution.plan') if shlex.split(path.read_text())[3] == query]
            assert len(plans) == 1, plans
            job = plans[0].parent; assert _task_counts(plans[0].read_text()) == original_tasks
            _assert_no_authority(job)
            with gate.lock: submissions = list(gate.requests)
            assert submissions
            submitted = []
            for body in submissions:
                session, identity, files = _submission(body)
                assert session == incarnation and identity[0] == query and identity[1] == consumer and identity[2] == 0
                assert len(files) == inputs[0]['blocks'] == 3 and len({file['key'] for file in files}) == 3
                prefix = 'q' + query.encode().hex() + '-stage-' + str(producer) + '-'
                assert all(file['owner'] == gate.endpoint and file['key'].startswith(prefix) for file in files), files
                _unknown_consumer(actual, incarnation, identity)
                submitted.append({'identity': list(identity), 'exchange_blocks': files})
            original_digest = hashlib.sha256(plans[0].read_bytes()).hexdigest()
            crash_phase_exported_before_kill = (job/'aqe-diagnostics.json').exists()
            # No submission was forwarded. SIGKILL tests the current explicit
            # unsupported boundary, not replay from diagnostic observations.
            master_process.kill(); master_process.wait(timeout=5)
            assert master_process.returncode == -signal.SIGKILL
            gate.release()
            rows, errors, _, _ = client.read_until(b'Z'); assert not rows and errors and errors[0]['C'] == '08006', (rows, errors)
            rejected = subprocess.run([str(binary), 'resume-query', str(job), query, gate.endpoint], text=True, capture_output=True, timeout=10)
            (root/'aqe-crash-resume-rejected.log').write_text(rejected.stdout+rejected.stderr)
            assert rejected.returncode == 2 and 'cspark serve' in rejected.stderr, (rejected.returncode, rejected.stderr)
            assert not (job/'result.parquet').exists() and not (job/'result-remote.txt').exists()
            assert hashlib.sha256(plans[0].read_bytes()).hexdigest() == original_digest
            for name, digest in companion_hashes.items(): assert hashlib.sha256((evidence/name).read_bytes()).hexdigest() == digest
            for item in submitted: _unknown_consumer(actual, incarnation, tuple(item['identity']))
            _assert_no_authority(job)
            assert not gate.errors, gate.errors
            deadline = time.monotonic() + 10
            while rpc(actual, 9, quote(incarnation) + '\n' + quote(query)) != 'closed':
                assert time.monotonic() < deadline
                time.sleep(.01)
            assert not list((directory / ('session-' + incarnation) / 'tasks').glob('q' + query.encode().hex() + '-*'))
            (root/'main-path-aqe-crash.json').write_text(json.dumps({
                'sql': sql, 'query': query, 'companion_query': companion_query, 'job': str(job),
                'consumer': consumer, 'producer': producer, 'blocked_attempt': [task, attempt],
                'original_tasks': original_tasks, 'gated_single_consumer_blocks': submitted,
                'worker_confirmed_unsubmitted_before_and_after_kill': True,
                'companion_aqe_scope': {'stage': scope['stage'], 'revision': scope['revision']},
                'companion_advisory_hashes': companion_hashes, 'companion_result_rows': len(first+rest),
                'crash_original_sha256': original_digest,
                'crash_phase_exported_before_kill': crash_phase_exported_before_kill,
                'crash_same_query_phase_diagnostics_verified': False,
                'master_signal': 'SIGKILL', 'fixed_worker': gate.endpoint,
                'query_restart_supported': False, 'resume_exit_code': rejected.returncode,
                'result_published_after_kill': False, 'managed_membership_recovery': False}, indent=2) + '\n')
    finally:
        if worker.poll() is None: worker.terminate()
        try: worker.wait(timeout=5)
        except subprocess.TimeoutExpired: worker.kill(); worker.wait(timeout=5)
        log.close()
