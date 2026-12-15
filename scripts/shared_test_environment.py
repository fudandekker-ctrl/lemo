"""Run-local shared fixture process lifecycle.

Shared by IT and E2E adapters; each instance owns its own child process group,
control channel, directory and report. Adapters retain admission, scenario
isolation and framework reporting. The inherited FD/JSON protocol is unchanged.
"""
import json
import os
from pathlib import Path
import signal
import socket
import subprocess
import tempfile
import time


class SharedEnvironment:
    def __init__(self, command, *, mode, directory, case_seconds, env=None,
                 directory_prefix='test-shared-'):
        self.command = list(command)
        self.process = None
        self.peer = self.stream = self.log = None
        self.closed = False
        self.cleanup_confirmed = False
        self.case_seconds = float(case_seconds)
        self.wait_seconds = self.case_seconds or None
        directory = Path(directory)
        directory.mkdir(parents=True, exist_ok=True)
        self.directory = Path(tempfile.mkdtemp(prefix=directory_prefix, dir=directory))
        self.history = []
        self.started = time.monotonic()
        self.shutdown_seconds = None
        parent, child = socket.socketpair()
        self.peer = parent
        parent.settimeout(self.wait_seconds)
        self.stream = parent.makefile('rb')
        self.log = (self.directory / 'worker.log').open('w')
        try:
            env = dict(os.environ if env is None else env, LEMO_E2E_SHARED_FD=str(child.fileno()))
            self.process = subprocess.Popen([*command, mode],
                stdout=self.log, stderr=self.log, env=env, pass_fds=(child.fileno(),), start_new_session=True)
            child.close()
            print('Starting shared test fixture; log=' + str(self.directory / 'worker.log'), flush=True)
            startup_deadline = self.started + self.case_seconds if self.case_seconds else None
            ready = self.receive(startup_deadline)
            if ready.get('status') == 'preparing':
                self.root = ready['root']
                ready = self.receive(startup_deadline)
            if ready.get('status') != 'ready':
                raise RuntimeError('Shared fixture did not become ready: ' + repr(ready))
            self.root = ready['root']
            self.startup_seconds = time.monotonic() - self.started
            self.save('ready')
        except BaseException:
            child.close()
            self.abort()
            raise

    def receive(self, deadline=None):
        self.peer.settimeout(max(.001, deadline - time.monotonic()) if deadline else self.wait_seconds)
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
                self.abort(wait_for_exit=response.get('case')==case and response.get('status')=='failed')
                raise AssertionError('Shared case failed: ' + repr(response) + '; logs=' + str(self.directory))
            print('Shared test case: ' + json.dumps(response), flush=True)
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

    def abort(self, *, wait_for_exit=False):
        if self.closed:
            return
        self.closed = True
        receipt = Path(self.root) / 'environment-cleanup.json' if hasattr(self, 'root') else None

        def cleanup_receipt_confirmed():
            if receipt is None:
                return False
            try:
                record = json.loads(receipt.read_text())
                return isinstance(record, dict) and record.get('cleanup_confirmed') is True
            except (OSError, ValueError):
                # Missing or partially written evidence never prevents disposal.
                return False

        def needs_disposal():
            self.cleanup_confirmed = cleanup_receipt_confirmed()
            return self.process.poll() is None or not self.cleanup_confirmed

        try:
            if self.process:
                try:
                    # A failed response precedes the worker's finally cleanup.
                    # Keep forced process-group disposal in the outer finally:
                    # a deadline may interrupt this cooperative exit wait too.
                    if wait_for_exit:
                        try:
                            self.process.wait(timeout=5)
                        except subprocess.TimeoutExpired:
                            pass
                    try:
                        if needs_disposal():
                            os.killpg(self.process.pid, signal.SIGINT)
                    except ProcessLookupError:
                        pass
                    except PermissionError:
                        if needs_disposal():
                            raise
                    try:
                        self.process.wait(timeout=5)
                    except subprocess.TimeoutExpired:
                        pass
                finally:
                    try:
                        if needs_disposal():
                            os.killpg(self.process.pid, signal.SIGKILL)
                    except ProcessLookupError:
                        pass
                    except PermissionError:
                        if needs_disposal():
                            raise
                    self.process.wait(timeout=5)
            self.cleanup_confirmed = cleanup_receipt_confirmed()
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
