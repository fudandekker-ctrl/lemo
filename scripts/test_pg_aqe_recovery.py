"""Owned Worker gate, advisory AQE observation, and unsupported master restart.

No production hooks. A completed companion query verifies selected Task-domain
reduction against its initial plan; internal execution phases are not traced.
A second real query is killed with its coalesced Exchange task withheld and still
unknown to the Worker. No diagnostic file is read as execution authority.
"""
import hashlib
import json
import shlex
import signal
import struct
import subprocess
import threading
import time
from collections import Counter

import grpc
from grpc_transport import ProxyServer, forward, channel, call as grpc_call, method_descriptor, message_class
from rpc_fixture import call, observe_queries
from plan_description import task_counts,producer_stages
from test_pg_custom_scan import packet
from test_worker_resources import quote, rpc


class ExchangeTaskGate:
    def __init__(self, upstream):
        self.blocked = threading.Event()
        self.discard = threading.Event()
        self.armed = True
        self.identity = None
        self.requests = []
        self.errors = []
        self.lock = threading.Lock()
        self.proxy = ProxyServer(upstream, self.handle)
        self.endpoint = self.proxy.endpoint

    def handle(self, request, context, connection):
        message=request.message
        task = message.task if request.method == 'SubmitTask' else message.binding if request.method == 'SubmitDefinitionTask' else None
        if task is not None and self.armed and (task.shuffle_reads or any(file.origin == 2 for file in task.files)):
            item=task.spec.identity
            identity=(item.query_id,item.stage_id,item.task_id,item.attempt_id)
            key='q'+identity[0].encode().hex()+'-stage-%d-task-%d-attempt-%d' % identity[1:]
            status=call(connection,3,quote(message.incarnation)+'\n'+key)
            assert status.status==2 and status.body==b'unknown task attempt'
            submission = _submission(message.incarnation, task)
            with self.lock:
                if self.identity is None:self.identity=identity
                self.requests.append(submission)
            self.blocked.set()
            if not self.discard.wait(15):self.errors.append('test did not terminate the blocked coordinator')
            context.abort(grpc.StatusCode.UNAVAILABLE,'withheld old submission')
        response=forward(connection,request,timeout=10)
        if request.method=='Inventory':response.task_status_protocol=0
        return response

    def __enter__(self):
        self.proxy.start()
        return self

    def release(self):
        self.armed = True
        self.discard.set()

    def __exit__(self, kind, value, traceback):
        self.release()
        self.proxy.close()
        if kind is None:
            assert not self.errors, self.errors


def _submission(incarnation, task):
    """Inspect the submitted binding without admitting it to the Worker.

    Shared reads are immutable metadata references, not inline physical files.
    Resolve through the same bounded public metadata RPC as the Worker; never
    forward the consumer or read an advisory plan as execution authority.
    """
    item = task.spec.identity
    identity = (item.query_id, item.stage_id, item.task_id, item.attempt_id)
    files_by_input = {}
    def file_record(file):
        assert file.origin == 2
        return {'owner': '%s:%d' % (file.owner.host, file.owner.port),
                'key': file.key, 'bytes': file.bytes}
    for index, file in enumerate(task.files):
        if file.origin == 2:
            files_by_input[index] = [file_record(file)]
    for read in task.shuffle_reads:
        assert read.input < len(task.spec.inputs) and read.input not in files_by_input
        assert read.map_begin < read.map_end and read.bucket_begin < read.bucket_end
        total = (read.map_end-read.map_begin)*(read.bucket_end-read.bucket_begin)
        offset = 0; blocks = []
        descriptor = method_descriptor('Cluster', 'ShuffleMetadata')
        with channel('%s:%d' % (read.tracker.host, read.tracker.port)) as connection:
            while offset < total:
                request = message_class(descriptor.input_type)(query=item.query_id, read=read, offset=offset, count=128)
                page = grpc_call(connection, 'Cluster', 'ShuffleMetadata', request)
                assert page.snapshot == read.snapshot and page.offset == offset and page.total == total
                assert page.blocks and len(page.blocks) <= min(128, total-offset)
                for block in page.blocks:
                    producer = block.identity.producer
                    assert producer.query_id == item.query_id and producer.stage_id == read.stage
                    assert block.identity.snapshot == read.snapshot and block.identity.port == read.port
                    assert read.bucket_begin <= block.identity.bucket < read.bucket_end
                    # This fixture has one selected producer Task per side.
                    assert read.map_begin == 0 and read.map_end == 1 and producer.task_id == 0
                    assert not block.empty, 'expected six nonempty coalesced blocks'
                    blocks.append(file_record(block.file))
                offset += len(page.blocks)
        files_by_input[read.input] = blocks
    assert len(task.spec.input_ports) == 2
    covered = []; files = []
    for port in task.spec.input_ports:
        indices = list(port.inputs)
        assert sum(len(files_by_input[index]) for index in indices) == 3
        covered.extend(indices)
        for index in indices:
            files.extend(files_by_input[index])
    assert sorted(covered) == list(range(len(task.spec.inputs)))
    assert sorted(files_by_input) == sorted(covered)
    return incarnation, identity, files


def _unknown_consumer(actual, incarnation, identity):
    key = 'q' + identity[0].encode().hex() + '-stage-%d-task-%d-attempt-%d' % identity[1:]
    payload = (quote(incarnation) + '\n' + key).encode()
    from grpc_transport import channel
    with channel(actual) as connection:
        response = call(connection, 3, payload)
    assert response.status == 2 and response.body == b'unknown task attempt', (identity, response)


def _assert_no_authority(job):
    for name in ('tasks', 'execution.context', 'terminal.intent', 'result-coalescing.plan', 'adaptive-revisions', 'stage-rounds', 'coordinator.lock'):
        assert not (job/name).exists(), name
    assert not [path for path in job.rglob('*') if path.suffix in ('.selected', '.remote', '.reservation')]


def check_aqe_crash(binary, root, endpoint, master_process, client, db, run):
    """Observe AQE normally, then SIGKILL a second query; restart must reject.

    The companion verifies selected Task-domain reduction. The killed query
    is observed through its real gated TaskSpec and original plan; no internal
    AQE phase trace is required.
    """
    for line in run([binary, 'cluster-members', endpoint]).splitlines()[1:]:
        member = shlex.split(line)
        if member[4] != 'lost':
            run([binary, 'cluster-drain', endpoint, member[0]])
    directory = root / 'aqe-crash-worker'; directory.mkdir()
    log = (directory / 'worker.log').open('w')
    worker = subprocess.Popen([str(binary.parent / 'worker_server_fixture'), 'serve', '127.0.0.1', '0', str(directory)], stdout=log, stderr=log)
    try:
        deadline = time.monotonic() + 10
        while not (directory / 'endpoint').is_file():
            assert worker.poll() is None and time.monotonic() < deadline
            time.sleep(.01)
        actual, incarnation = (directory / 'endpoint').read_text().split()
        inventory = shlex.split(rpc(actual, 16, quote(incarnation)))
        assert inventory[0] == 'LEMO_WORKER_INVENTORY'; worker_id = inventory[2]
        with ExchangeTaskGate(actual) as gate:
            gate.armed = False
            registration = shlex.split(rpc(endpoint, 6, 'LEMO_CLUSTER 1 register ' +
                               ' '.join(map(quote, [worker_id, incarnation, gate.endpoint]))))[0]
            assert registration and not client.query('SET lemo.query_partitions=3')[1]
            sql = 'SELECT amount,COUNT(*) AS n FROM business.orders WHERE user_id<23 GROUP BY amount'
            expected = [[None if value is None else str(value) for value in row]
                        for row in db.execute(sql.replace('business.orders', 'orders')).fetchall()]
            assert any(row[0] is None and row[1]=='4' for row in expected)
            aggregate_rows,issues,_,_=client.query(sql)
            assert not issues and Counter(map(tuple,aggregate_rows))==Counter(map(tuple,expected)),(aggregate_rows,issues)
            # Current native AQE proves terminal two-source INNER Join only.
            # Keep the original aggregate result and gate a supported coalesced Join.
            sql='SELECT a.amount,b.user_id FROM business.orders a JOIN business.orders b ON a.user_id=b.user_id WHERE a.user_id<23'
            expected=[[None if value is None else str(value) for value in row] for row in db.execute(sql.replace('business.orders','orders')).fetchall()]
            assert any(row[0] is None and row[1]=='0' for row in expected)

            # Hold a completed companion's result Portal so its advisory files
            # can be copied before normal QueryService cleanup removes the job.
            before_queries = set(observe_queries(endpoint))
            parse = b'crash_diag_stmt\0' + sql.encode() + b'\0' + struct.pack('!H', 0)
            bind = b'crash_diag_portal\0crash_diag_stmt\0' + struct.pack('!HHH', 0, 0, 0)
            execute = lambda count: packet(b'E', b'crash_diag_portal\0' + struct.pack('!I', count))
            client.socket.sendall(packet(b'P', parse) + packet(b'B', bind) + execute(1) + packet(b'H'))
            first, errors, _, kind = client.read_until(b's')
            assert not errors and kind == b's' and len(first) == 1, (errors, kind)
            observations = observe_queries(endpoint)
            observed = set(observations) - before_queries
            assert len(observed) == 1, observed
            companion_query = next(iter(observed)); companion_plan = observations[companion_query].execution_plan
            jobs = [p for p in (root/'master').rglob(companion_query) if p.is_dir()]
            assert len(jobs) == 1, jobs
            companion_job = jobs[0]
            assert not (companion_job/'execution.plan').exists() and not (companion_job/'plan.txt').exists()
            original_tasks = task_counts(companion_plan)
            effective={};stage=None
            for line in (companion_job/'stage-statistics.txt').read_text().splitlines():
                if line.startswith('stage '):stage=int(line.split()[1]);effective[stage]=0
                elif line.startswith('selected '):effective[stage]+=1
            reduced=[stage for stage,count in effective.items() if count<original_tasks[stage]]
            assert len(reduced)==1,(original_tasks,effective)
            consumer=reduced[0];assert original_tasks[consumer]==3
            producers=producer_stages(companion_plan,consumer)
            assert len(producers)==2 and all(effective[p]==original_tasks[p] for p in producers),(producers,effective)
            evidence = root/'aqe-crash-diagnostic-companion'; evidence.mkdir()
            (evidence/'observed-plan.txt').write_text(companion_plan)
            for name in ('stage-statistics.txt',):
                assert (companion_job/name).is_file(), name
                (evidence/name).write_bytes((companion_job/name).read_bytes())
            companion_hashes = {path.name: hashlib.sha256(path.read_bytes()).hexdigest() for path in evidence.iterdir()}
            _assert_no_authority(companion_job)
            client.socket.sendall(execute(0) + packet(b'H'))
            rest, errors, _, kind = client.read_until(b's'); assert not errors and kind == b'C', (errors, kind)
            assert Counter(map(tuple, first+rest)) == Counter(map(tuple, expected))
            client.socket.sendall(packet(b'C', b'Scrash_diag_stmt\0') + packet(b'S')); client.read_until(b'Z')
            assert rpc(endpoint, 6, 'LEMO_CLUSTER 1 heartbeat ' + ' '.join(map(quote, [worker_id, incarnation, registration]))) == 'accepted'

            before_crash_queries = set(observe_queries(endpoint))
            gate.armed = True
            client.socket.sendall(packet(b'Q', sql.encode() + b'\0'))
            assert gate.blocked.wait(10), 'ordinary query did not reach the Exchange consumer gate'
            query, blocked_stage, task, attempt = gate.identity
            assert query != companion_query and blocked_stage == consumer and task == 0
            observations = observe_queries(endpoint)
            crash_requests = set(observations)-before_crash_queries
            assert len(crash_requests) == 1, crash_requests
            crash_request = next(iter(crash_requests))
            live = observations[crash_request]
            assert task_counts(live.execution_plan) == original_tasks
            jobs = [p for p in (root/'master').rglob(crash_request) if p.is_dir()]
            assert len(jobs) == 1, jobs
            job = jobs[0]
            assert not (job/'execution.plan').exists() and not (job/'plan.txt').exists()
            _assert_no_authority(job)
            with gate.lock: submissions = list(gate.requests)
            assert submissions
            submitted = []
            for body in submissions:
                session, identity, files = body
                assert session == incarnation and identity[0] == query and identity[1] == consumer and identity[2] == 0
                assert len(files)==6 and len({file['key'] for file in files})==6
                for producer in producers:
                    prefix='q'+query.encode().hex()+'-stage-'+str(producer)+'-'
                    assert sum(file['key'].startswith(prefix) for file in files)==3,files
                assert all(file['owner']==gate.endpoint for file in files),files
                _unknown_consumer(actual, incarnation, identity)
                submitted.append({'identity': list(identity), 'exchange_blocks': files})
            crash_plan = evidence/'observed-crash-plan.txt'
            crash_plan.write_text(live.execution_plan)
            original_digest = hashlib.sha256(crash_plan.read_bytes()).hexdigest()
            # No submission was forwarded. SIGKILL tests the current explicit
            # unsupported boundary, not replay from diagnostic observations.
            master_process.kill(); master_process.wait(timeout=5)
            assert master_process.returncode == -signal.SIGKILL
            gate.release()
            rows, errors, _, _ = client.read_until(b'Z'); assert not rows and errors and errors[0]['C'] == '08006', (rows, errors)
            rejected = subprocess.run([str(binary), 'resume-query', str(job), query, gate.endpoint], text=True, capture_output=True, timeout=10)
            (root/'aqe-crash-resume-rejected.log').write_text(rejected.stdout+rejected.stderr)
            assert rejected.returncode == 2 and 'master' in rejected.stderr, (rejected.returncode, rejected.stderr)
            assert not (job/'result.parquet').exists() and not (job/'result-remote.txt').exists()
            assert hashlib.sha256(crash_plan.read_bytes()).hexdigest() == original_digest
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
                'sql': sql, 'query': query, 'request_id': crash_request, 'companion_query': companion_query, 'job': str(job),
                'consumer': consumer, 'producers': sorted(producers), 'blocked_attempt': [task, attempt],
                'original_tasks': original_tasks, 'gated_single_consumer_blocks': submitted,
                'worker_confirmed_unsubmitted_before_and_after_kill': True,
                'companion_aqe_stage': consumer,
                'companion_advisory_hashes': companion_hashes, 'companion_result_rows': len(first+rest),
                'crash_original_sha256': original_digest,
                'crash_same_query_phase_diagnostics_verified': False,
                'master_signal': 'SIGKILL', 'fixed_worker': gate.endpoint,
                'query_restart_supported': False, 'resume_exit_code': rejected.returncode,
                'result_published_after_kill': False, 'managed_membership_recovery': False}, indent=2) + '\n')
    finally:
        if worker.poll() is None: worker.terminate()
        try: worker.wait(timeout=5)
        except subprocess.TimeoutExpired: worker.kill(); worker.wait(timeout=5)
        log.close()
