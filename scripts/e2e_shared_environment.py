"""Run-local E2E fixtures; never attach to an external service.

The pytest side owns the child process group.  The workflow child retains all normal
fixture setup/cleanup and accepts only the reviewed, non-mutating case IDs.
"""
import json
import os
from pathlib import Path
import signal
import socket
import subprocess
import sys
import tempfile
import time
import traceback

from iceberg_shared_cases import (SHARED_CREATE_REJECTIONS, SHARED_ADD_COLUMN_ADMISSION,
                                  SHARED_ICEBERG_CASES, SHARED_CONDITIONAL_CREATE)


class FixtureTimings:
    def __init__(self, root):
        self.path = Path(root) / 'timing.json'
        self.started = self.last = time.monotonic()
        self.phase = 'data_preparation'
        self.records = []

    def switch(self, phase):
        now = time.monotonic()
        self.records.append({'phase': self.phase, 'seconds': now - self.last})
        self.phase, self.last = phase, now
        self.save('running')

    def save(self, status):
        temporary = self.path.with_suffix('.json.tmp')
        try:
            temporary.write_text(json.dumps({'version': 1, 'status': status,
                'total_seconds': time.monotonic() - self.started, 'phases': self.records,
                'scope': 'fixture creation through cleanup; excludes Python startup/imports'}, indent=2) + '\n')
            temporary.replace(self.path)
        except OSError as error:
            print('Fixture timing unavailable: ' + str(error), file=sys.stderr, flush=True)

    def finish(self, status):
        self.switch('finished')
        self.save(status)


def catalog_fixture_snapshot(database_path, warehouse):
    """Logical durable Catalog rows and warehouse bytes, without SQLite file noise."""
    import hashlib
    import sqlite3
    with sqlite3.connect(Path(database_path).resolve().as_uri() + '?mode=ro', uri=True) as database:
        database.execute('BEGIN')
        names=[row[0] for row in database.execute("SELECT name FROM sqlite_master WHERE type='table' AND name NOT LIKE 'sqlite_%' ORDER BY name")]
        rows=[]
        for name in names:
            quoted='"'+name.replace('"','""')+'"'
            rows.append((name, sorted(database.execute('SELECT * FROM '+quoted).fetchall(), key=repr)))
    root=Path(warehouse)
    files=[(str(path.relative_to(root)),hashlib.sha256(path.read_bytes()).hexdigest())
           for path in sorted(root.rglob('*')) if path.is_file()]
    return rows, files


def shared_command(command):
    """Return a full environment identity and case, or leave the legacy path intact."""
    enabled = os.environ.get('LEMO_E2E_SHARED_ENVIRONMENTS', '1')
    if enabled not in ('0', '1'):
        raise ValueError('LEMO_E2E_SHARED_ENVIRONMENTS must be 0 or 1')
    args = list(map(str, command))
    if enabled == '0' or len(args) < 2:
        return None
    script = Path(args[1]).resolve()
    if script == Path(__file__).with_name('test_console_resident.py').resolve():
        from resident_shared_cases import SHARED_CONSOLE_CASES
        if (len(args) != 12 or args[-2] != '--case' or args[-1] not in SHARED_CONSOLE_CASES
                or tuple(args[2:-2:2]) != ('--binary','--metadata','--pg-deps','--pg-module')):
            return None
        return tuple(args[:-2]), args[-1]
    if script == Path(__file__).with_name('test_pg_internal.py').resolve():
        from resident_shared_cases import SHARED_INTERNAL_CASES
        if len(args) not in (7,8) or args[-2] != '--case' or args[-1] not in SHARED_INTERNAL_CASES:
            return None
        if args[5:-2] not in ([], ['--native-planning']):
            return None
        if args[-1] == 'native_read_result_types' and '--native-planning' not in args:
            return None
        return tuple(args[:-2]), args[-1]
    if script == Path(__file__).with_name('test_pg_resident_catalog.py').resolve():
        from resident_shared_cases import SHARED_CATALOG_CASES, SHARED_CATALOG_SEEDS
        if len(args) != 8 or args[6] != '--case' or args[7] not in SHARED_CATALOG_CASES:
            return None
        return tuple([*args[:-2], '--shared-seed', SHARED_CATALOG_SEEDS[args[-1]]]), args[-1]
    if script == Path(__file__).with_name('test_pg_resident.py').resolve():
        from resident_shared_cases import can_share_native_case, SHARED_SESSION_GUCS, SHARED_CHAIN_CASES
        if len(args) == 7 and args[5] == '--subcase' and args[6] in SHARED_SESSION_GUCS:
            return tuple([*args[:5], '--shared-session-gucs']), args[6]
        if (len(args) != 9 or args[5] != '--case' or args[7] != '--subcase'
                or not can_share_native_case(args[6], args[8])):
            return None
        if args[6] == 'resident-lifecycle' and args[-1] in SHARED_CHAIN_CASES:
            return tuple([*args[:-2], '--shared-chain-oracle']), args[-1]
        return tuple(args[:-2]), args[-1]
    if len(args) < 8 or script != Path(__file__).with_name('test_pg_iceberg.py').resolve():
        return None
    from iceberg_shared_cases import SHARED_ICEBERG_READ_GROUPS
    if args[-2] == '--case' and args[-1] in SHARED_ICEBERG_READ_GROUPS:
        base, case = args[:-2], args[-1]
        group = SHARED_ICEBERG_READ_GROUPS[case]
        flags = base[6:]
        if group == 'cow':
            if flags:
                return None
        elif group.startswith('ddl:'):
            if (flags.count('--sql-ddl-only') != 1
                    or any(flag not in ('--sql-ddl-only', '--hdfs', '--real-hdfs', '--webhdfs-read') for flag in flags)
                    or len(set(flags)) != len(flags)):
                return None
        elif group.startswith('basic:'):
            if (any(flag not in ('--hdfs', '--real-hdfs', '--webhdfs-read') for flag in flags)
                    or len(set(flags)) != len(flags)
                    or '--webhdfs-read' in flags and not any(flag in flags for flag in ('--hdfs', '--real-hdfs'))):
                return None
        else:
            # Consume the extension path as a value; all other tokens are fixed flags.
            if flags.count('--master-scan') != 1:
                return None
            i = flags.index('--master-scan')
            if i + 1 >= len(flags) or not flags[i + 1] or flags[i + 1].startswith('--'):
                return None
            switches = flags[:i] + flags[i + 2:]
            permitted = {'--hdfs', '--real-hdfs', '--webhdfs-read'}
            if group.startswith('keys:'):
                permitted.add('--partition-key-operations')
                if switches.count('--partition-key-operations') != 1:
                    return None
            if any(flag not in permitted for flag in switches) or len(set(switches)) != len(switches):
                return None
        return tuple([*base, '--shared-family', group]), case
    if args[-2] != '--case' or args[-1] not in SHARED_ICEBERG_CASES:
        return None
    base, case = args[:-2], args[-1]
    flags = base[6:]
    if '--sql-ddl-only' not in flags or any(flag not in ('--sql-ddl-only', '--hdfs', '--real-hdfs', '--webhdfs-read') for flag in flags):
        return None
    family = 'add-column' if case in SHARED_ADD_COLUMN_ADMISSION else 'create'
    return tuple([*base, '--shared-family', family]), case


class SharedEnvironment:
    def __init__(self, command):
        self.command = list(command)
        self.process = None
        self.peer = self.stream = self.log = None
        self.closed = False
        self.cleanup_confirmed = False
        self.case_seconds = float(os.environ.get('LEMO_E2E_CASE_TIMEOUT', '0'))
        self.wait_seconds = self.case_seconds or None
        directory = Path(os.environ.get('LEMO_PYTEST_REPORT_DIR', Path(__file__).resolve().parents[1] / 'runs'))
        directory.mkdir(parents=True, exist_ok=True)
        self.directory = Path(tempfile.mkdtemp(prefix='e2e-shared-', dir=directory))
        self.history = []
        self.started = time.monotonic()
        self.shutdown_seconds = None
        parent, child = socket.socketpair()
        self.peer = parent
        parent.settimeout(self.wait_seconds)
        self.stream = parent.makefile('rb')
        self.log = (self.directory / 'worker.log').open('w')
        try:
            env = dict(os.environ, LEMO_E2E_SHARED_FD=str(child.fileno()))
            mode = {'test_pg_resident.py': '--shared-native-cases',
                    'test_pg_resident_catalog.py': '--shared-read-cases',
                    'test_pg_internal.py': '--shared-read-cases',
                    'test_console_resident.py': '--shared-read-cases'}.get(Path(command[1]).name, '--shared-ddl-admission')
            if Path(command[1]).name == 'test_pg_iceberg.py' and '--shared-family' in command:
                family = command[list(command).index('--shared-family') + 1]
                if family not in ('create', 'add-column'):
                    mode = '--shared-read-cases'
            self.process = subprocess.Popen([*command, mode],
                stdout=self.log, stderr=self.log, env=env, pass_fds=(child.fileno(),), start_new_session=True)
            child.close()
            print('Starting shared E2E fixture; log=' + str(self.directory / 'worker.log'), flush=True)
            ready = self.receive()
            if ready.get('status') == 'preparing':
                self.root = ready['root']
                ready = self.receive()
            if ready.get('status') != 'ready':
                raise RuntimeError('Shared fixture did not become ready: ' + repr(ready))
            self.root = ready['root']
            self.startup_seconds = time.monotonic() - self.started
            self.save('ready')
        except BaseException:
            child.close()
            self.abort()
            raise

    def receive(self):
        line = self.stream.readline(1024 * 1024)
        if not line or not line.endswith(b'\n'):
            raise RuntimeError('Shared fixture exited or returned an incomplete response; see ' + str(self.directory))
        return json.loads(line)

    def send(self, request):
        self.peer.sendall((json.dumps(request) + '\n').encode())

    def save(self, status):
        (self.directory / 'environment.json').write_text(json.dumps({
            'version': 1, 'status': status, 'command': self.command, 'root': getattr(self, 'root', None),
            'startup_seconds': getattr(self, 'startup_seconds', None),
            'shutdown_seconds': self.shutdown_seconds, 'cases': self.history,
            'cleanup_confirmed': self.cleanup_confirmed,
            'elapsed_seconds': time.monotonic() - self.started,
        }, indent=2) + '\n')

    def run(self, case):
        try:
            if self.closed or self.process.poll() is not None:
                raise RuntimeError('Shared fixture is no longer alive')
            self.send({'case': case})
            response = self.receive()
            self.history.append(response)
            self.save(response.get('status', 'invalid'))
            if response.get('case') != case or response.get('status') != 'passed':
                raise AssertionError('Shared case failed: ' + repr(response) + '; logs=' + str(self.directory))
            print('Shared E2E case: ' + json.dumps(response), flush=True)
            return response
        except BaseException:
            self.abort()
            raise

    def release_handles(self):
        if self.stream:
            self.stream.close()
        if self.peer:
            self.peer.close()
        if self.log:
            self.log.close()

    def abort(self):
        if self.closed:
            return
        self.closed = True
        try:
            if self.process:
                try:
                    os.killpg(self.process.pid, signal.SIGINT)
                except ProcessLookupError:
                    pass
                try:
                    self.process.wait(timeout=5)
                except subprocess.TimeoutExpired:
                    pass
                finally:
                    try:
                        os.killpg(self.process.pid, signal.SIGKILL)
                    except ProcessLookupError:
                        pass
                    self.process.wait(timeout=5)
            receipt = Path(self.root) / 'environment-cleanup.json' if hasattr(self, 'root') else None
            if receipt and receipt.is_file():
                self.cleanup_confirmed = json.loads(receipt.read_text()).get('cleanup_confirmed') is True
            self.save('discarded' if self.cleanup_confirmed else 'cleanup-unconfirmed')
        finally:
            self.release_handles()

    def close(self):
        if self.closed:
            if not self.cleanup_confirmed:
                raise RuntimeError('Shared fixture cleanup is unconfirmed: ' + str(self.directory))
            return
        started = time.monotonic()
        try:
            self.send({'shutdown': True})
            self.process.wait(timeout=max(90, self.wait_seconds or 180))
            if self.process.returncode:
                raise RuntimeError('Shared fixture cleanup failed; see ' + str(self.directory))
            self.shutdown_seconds = time.monotonic() - started
            self.closed = True
            self.cleanup_confirmed = True
            self.save('closed')
            self.release_handles()
        except BaseException:
            self.abort()
            raise


class SharedEnvironmentPool:
    def __init__(self):
        self.environments = {}
        self.broken = False

    def run_if_supported(self, command, properties=None):
        if self.broken:
            raise RuntimeError('Shared fixture owner requires cleanup before another case can start')
        selected = shared_command(command)
        if selected is None:
            self.close()
            return False
        identity, case = selected
        if self.environments and identity not in self.environments:
            self.close()
        environment = self.environments.get(identity)
        if environment is not None and environment.closed and not environment.cleanup_confirmed:
            self.broken = True
            raise RuntimeError('Discarded shared fixture has not confirmed cleanup')
        if environment is None or environment.closed:
            try:
                environment = SharedEnvironment(identity)
            except BaseException:
                self.broken = True
                raise
            self.environments[identity] = environment
        if properties:
            properties('environment', str(environment.directory / 'environment.json'))
            properties('fixture', environment.root)
        response = environment.run(case)
        return {'environment': str(environment.directory / 'environment.json'),
                'fixture': environment.root, 'seconds_by_phase': response['seconds_by_phase']}

    def finish_case(self, next_command):
        selected = shared_command(next_command) if next_command is not None else None
        if selected is None or selected[0] not in self.environments:
            self.close()

    def close(self):
        errors = []
        for environment in self.environments.values():
            try:
                environment.close()
            except BaseException as error:
                errors.append(error)
        if errors:
            self.broken = True
            raise RuntimeError('Shared fixture teardown failed') from errors[0]
        self.environments.clear()


def retire_case_services(*, children, logs, workers, marks, queries, policies, release, drain):
    """Retire case-owned policy services without touching the shared base.

    On failure ownership lists stay available to the workflow's full teardown;
    the caller must discard that environment, never continue to another case.
    """
    child_mark, log_mark, worker_mark = marks
    for address, identity in queries:
        release(address, identity)
    queries.clear()
    drain()
    for process in reversed(children[child_mark:]):
        if process.poll() is None:
            process.terminate()
        try:
            process.wait(timeout=5)
        except subprocess.TimeoutExpired:
            process.kill()
            process.wait(timeout=5)
    for log in logs[log_mark:]:
        log.close()
    del children[child_mark:]
    del logs[log_mark:]
    del workers[worker_mark:]
    policies.clear()
    drain()


def serve_shared_cases(root, execute, allowed_cases=SHARED_CREATE_REJECTIONS):
    """Private child control channel, separate from fixture stdout/stderr."""
    fd = int(os.environ.pop('LEMO_E2E_SHARED_FD'))
    with socket.socket(fileno=fd) as peer, peer.makefile('rb') as stream:
        def reply(value):
            peer.sendall((json.dumps(value) + '\n').encode())
        reply({'status': 'ready', 'root': str(root)})
        while True:
            line = stream.readline(1024 * 1024)
            if not line:
                raise RuntimeError('Shared fixture owner disconnected without shutdown')
            request = json.loads(line)
            if request == {'shutdown': True}:
                return
            case = request.get('case')
            try:
                if set(request) != {'case'} or not (allowed_cases(case) if callable(allowed_cases) else case in allowed_cases):
                    raise ValueError('Case is not approved for shared execution')
                phases = execute(case)
            except BaseException:
                reply({'case': case, 'status': 'failed', 'detail': traceback.format_exc()})
                raise
            reply({'case': case, 'status': 'passed', 'seconds_by_phase': phases})


def rejection_session(root, store, new_client, drain_reads, check_health, *,
                      execute_case=None, allowed_cases=SHARED_CREATE_REJECTIONS, create_schema=True):
    """Share only rejection cases whose PG and metadata state remain unchanged."""
    import sqlite3
    from metadata_create_sql_cases import check_create_rejections, check_conditional_create_rejection

    def checked_query(client, sql):
        rows, errors, _, _ = client.query(sql)
        assert not errors, (sql, errors)
        return rows

    def catalog_rows(sql, args=()):
        with sqlite3.connect(Path(store) / 'catalog.db') as database:
            return database.execute(sql, args).fetchall()

    def snapshot(client):
        return (
            checked_query(client, "SELECT n.nspname,c.relname,c.relkind,a.attnum,a.attname,a.atttypid,"
                          "a.atttypmod,a.attnotnull,a.attisdropped FROM pg_class c JOIN pg_namespace n "
                          "ON n.oid=c.relnamespace LEFT JOIN pg_attribute a ON a.attrelid=c.oid "
                          "WHERE n.nspname IN ('created','business') ORDER BY n.nspname,c.relname,a.attnum"),
            catalog_rows('SELECT * FROM ice_tables ORDER BY catalog,ns,name'),
            catalog_rows('SELECT * FROM ice_operations ORDER BY catalog,operation'),
        )

    initial = new_client()
    try:
        if create_schema:
            checked_query(initial, 'CREATE SCHEMA created')
        drain_reads()
        baseline = snapshot(initial)
    finally:
        initial.close()

    def execute(case):
        phases = {}
        phase, started = 'case_preparation', time.monotonic()
        peer = None
        passed = False
        def mark(next_phase):
            nonlocal phase, started
            now = time.monotonic()
            phases[phase] = phases.get(phase, 0.0) + now - started
            phase, started = next_phase, now
        try:
            check_health()
            drain_reads()
            peer = new_client()
            assert snapshot(peer) == baseline, 'Shared fixture is not at its clean baseline'
            query = lambda sql: checked_query(peer, sql)
            def failed(sql, code):
                _, errors, _, _ = peer.query(sql)
                assert errors and errors[0]['C'] == code, (sql, errors)
            table = lambda name: catalog_rows(
                "SELECT table_id,metadata FROM ice_tables WHERE ns='sql_created' AND name=?", (name,))
            mark('case_execution')
            if execute_case is not None:
                execute_case(case, query, peer)
            elif case in SHARED_CONDITIONAL_CREATE:
                check_conditional_create_rejection(case, query, peer, table)
            else:
                check_create_rejections(case, query, peer, failed, table, catalog_rows)
            mark('case_cleanup')
            peer.close()
            peer = None
            drain_reads()
            check_health()
            verifier = new_client()
            try:
                assert snapshot(verifier) == baseline, 'Rejected DDL changed persistent fixture state'
            finally:
                verifier.close()
            passed = True
            return phases
        finally:
            if peer:
                peer.close()
            mark('finished')
            directory = Path(root) / 'shared-cases'
            directory.mkdir(exist_ok=True)
            (directory / (case + '.json')).write_text(json.dumps({
                'case': case, 'status': 'passed' if passed else 'failed', 'seconds_by_phase': phases,
            }, indent=2) + '\n')

    serve_shared_cases(root, execute, allowed_cases)


def announce_fixture_root(root):
    # Announce ownership before starting any daemon (PG can leave its parent group).
    fd = int(os.environ['LEMO_E2E_SHARED_FD'])
    with socket.fromfd(fd, socket.AF_UNIX, socket.SOCK_STREAM) as peer:
        peer.sendall((json.dumps({'status': 'preparing', 'root': str(root)}) + '\n').encode())
