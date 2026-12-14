"""Test-only resident host for non-mutating HDFS DDL admission cases."""
import json
import os
from pathlib import Path
import signal
import socket
import subprocess
import tempfile
import traceback
import time

from iceberg_ddl_admission_cases import ADD_SHARED_CASES, CREATE_SHARED_CASES, DROP_SHARED_CASES, LOCAL_CREATE_SHARED_CASES, shared_case_group

CASE_IDS = frozenset((*ADD_SHARED_CASES, *CREATE_SHARED_CASES, *DROP_SHARED_CASES))


def shared_admission_command(command):
    enabled = os.environ.get('LEMO_E2E_SHARED_ENVIRONMENTS', '1')
    if enabled not in ('0', '1'):
        raise ValueError('LEMO_E2E_SHARED_ENVIRONMENTS must be 0 or 1')
    if enabled == '0':
        return False
    if len(command) < 9 or Path(command[1]).name != 'test_pg_iceberg.py' or command[-2] != '--case':
        return False
    if '--hdfs' in command and '--sql-ddl-only' in command:
        return command[-1] in CASE_IDS
    return (list(command[6:-2]) == ['--sql-ddl-only']
            and command[-1] in LOCAL_CREATE_SHARED_CASES)


def serve_admission(fd, check):
    with socket.socket(fileno=fd) as peer, peer.makefile('rwb', buffering=0) as stream:
        stream.write(b'{"ready": true}\n')
        for line in stream:
            case = json.loads(line)
            if case is None:
                return
            try:
                assert case in CASE_IDS, case
                check(case)
            except Exception:
                stream.write((json.dumps({'error': traceback.format_exc()}) + '\n').encode())
                raise
            stream.write(b'{"passed": true}\n')


class AdmissionPool:
    def __init__(self):
        self.host = None
        self.key = None

    def run(self, command, timeout):
        deadline = time.monotonic() + timeout if timeout else None
        key = (tuple(command[:-1]), shared_case_group(command[-1]))
        try:
            if self.host is None or key != self.key:
                self.close()
                self.key = key
                self.host = AdmissionHost(command, timeout)
            remaining = max(0.001, deadline - time.monotonic()) if deadline else None
            self.host.check(command[-1], remaining)
        except BaseException:
            self.close(failed=True)
            raise

    def close(self, failed=False):
        host, self.host = self.host, None
        if host is not None:
            host.close(failed)


class AdmissionHost:
    def __init__(self, command, timeout):
        self.peer, child = socket.socketpair()
        self.peer.settimeout(timeout)
        self.stream = self.peer.makefile('rwb', buffering=0)
        directory = Path(os.environ.get('LEMO_PYTEST_REPORT_DIR', Path(__file__).resolve().parents[1] / 'runs'))
        directory.mkdir(parents=True, exist_ok=True)
        self.log = tempfile.NamedTemporaryFile(prefix='ddl-admission-', suffix='.log', dir=directory, delete=False)
        self.process = None
        print('Shared DDL admission host log: ' + self.log.name, flush=True)
        try:
            self.process = subprocess.Popen(command, stdin=subprocess.DEVNULL, stdout=self.log,
                                            stderr=subprocess.STDOUT, start_new_session=True,
                                            pass_fds=(child.fileno(),),
                                            env=dict(os.environ, LEMO_DDL_ADMISSION_FD=str(child.fileno())))
            child.close()
            assert self.receive().get('ready'), 'shared admission host did not become ready'
        except BaseException:
            child.close()
            self.close(failed=True)
            raise

    def receive(self):
        line = self.stream.readline()
        if not line:
            raise AssertionError('Shared admission host exited; see ' + self.log.name)
        reply = json.loads(line)
        if 'error' in reply:
            raise AssertionError(reply['error'] + '\nHost log: ' + self.log.name)
        return reply

    def check(self, case, timeout):
        self.peer.settimeout(timeout)
        self.stream.write((json.dumps(case) + '\n').encode())
        assert self.receive().get('passed'), case

    def close(self, failed=False):
        try:
            if self.process is not None:
                if not failed and self.process.poll() is None:
                    self.stream.write(b'null\n')
                    try:
                        code = self.process.wait(timeout=20)
                    except subprocess.TimeoutExpired:
                        raise AssertionError('Shared admission cleanup timed out: ' + self.log.name)
                    assert code == 0, 'Shared admission cleanup failed: ' + self.log.name
        finally:
            if self.process is not None and self.process.poll() is None:
                self.process.send_signal(signal.SIGINT)
                try:
                    self.process.wait(timeout=5)
                except subprocess.TimeoutExpired:
                    self.process.kill()
                    self.process.wait(timeout=10)
            # The host may exit before its interrupted cleanup stops every child.
            if self.process is not None:
                try:
                    os.killpg(self.process.pid, signal.SIGKILL)
                except ProcessLookupError:
                    pass
            self.stream.close()
            self.peer.close()
            self.log.close()
