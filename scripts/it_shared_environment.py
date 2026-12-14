"""AQE IT admission and CTest bridge to the common shared fixture host.

CTest/GoogleTest retain their names, timeouts and assertions. The runner executes
this batch separately, so its live workers never overlap another CTest batch.
"""
import json
import os
import re
from pathlib import Path
import socket
import tempfile
import threading

from shared_test_environment import SharedEnvironment

def admitted_groups():
    path = Path(__file__).resolve().parents[1] / 'tests/support/it_shared_cases.def'
    groups = {}
    names = set()
    pattern = re.compile(r'LEMO_IT_SHARED_CASE\((\w+), (\w+), "(--[\w-]+)", (\w+), "([\w-]*)"\)')
    for line in path.read_text().splitlines():
        if not line.strip() or line.startswith('//'):
            continue
        match = pattern.fullmatch(line)
        if not match:
            raise ValueError('Invalid shared IT admission row: ' + line)
        family, binary, mode, name, selector = match.groups()
        group = groups.setdefault(family, {'binary': binary, 'mode': mode, 'cases': {}})
        if name in names or group['binary'] != binary or group['mode'] != mode:
            raise ValueError('Conflicting shared IT admission row: ' + name)
        names.add(name)
        group['cases'][name] = selector
    return tuple(groups.values())


GROUPS = admitted_groups()
# Compatibility for the original AQE lifecycle contract fixtures.
CASES = GROUPS[0]['cases']


def shared_selection(registration, names, env, jobs):
    enabled = env.get('LEMO_IT_SHARED_ENVIRONMENTS', '1')
    if enabled not in ('0', '1'):
        raise ValueError('LEMO_IT_SHARED_ENVIRONMENTS must be 0 or 1')
    if enabled == '0':
        return []
    for group in GROUPS:
        selected = []
        for test in registration:
            name = test['name']
            if name not in names or name not in group['cases']:
                continue
            command = test['command']
            props = {item['name']: item['value'] for item in test['properties']}
            if (len(command) != (6 if group['cases'][name] else 5) or Path(command[0]).name != 'lemo_it_scenario_test'
                    or command[1:4] != [name, '-1', '--']
                    or Path(command[4]).name != group['binary']
                    or command[5:] != ([group['cases'][name]] if group['cases'][name] else []) or 'it' not in props.get('LABELS', [])):
                raise ValueError('Shared IT registration changed: ' + name)
            selected.append(test)
        if len(selected) < 2:
            continue
        costs = [next((int(prop['value']) for prop in test['properties']
                       if prop['name'] == 'PROCESSORS'), 1) for test in selected]
        # Share only when each entry already consumes the whole original budget.
        # Otherwise preserve both intra-family and other-test concurrency.
        if any(cost != jobs for cost in costs):
            continue
        if len({test['command'][4] for test in selected}) != 1:
            raise ValueError('Shared IT entries use different executables')
        return selected
    return []


class SharedITBatch:
    def __init__(self, tests, directory, env):
        self.tests = {test['name']: test for test in tests}
        group = next((group for group in GROUPS if self.tests and set(self.tests) <= set(group['cases'])), None)
        if group is None:
            raise ValueError('Shared IT batch crosses fixture families')
        self.mode = group['mode']
        self.directory = Path(directory)
        self.env = env
        self.host = None
        self.errors = []
        self.stopping = threading.Event()

    def __enter__(self):
        self.socket_root = tempfile.TemporaryDirectory(prefix='lemo-it-')
        self.address = str(Path(self.socket_root.name) / 'control.sock')
        self.listener = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        try:
            self.listener.bind(self.address)
            self.listener.listen(1)
            self.listener.settimeout(.1)
            timeout = max(float(prop['value']) for test in self.tests.values()
                          for prop in test['properties'] if prop['name'] == 'TIMEOUT')
            binary = next(iter(self.tests.values()))['command'][4]
            self.host = SharedEnvironment([binary], mode=self.mode,
                directory=self.directory, case_seconds=timeout, env=self.env)
            self.thread = threading.Thread(target=self.serve, name='shared-it-control')
            self.thread.start()
            return self
        except BaseException:
            self.listener.close()
            self.socket_root.cleanup()
            raise

    def serve(self):
        broken = False
        while not self.stopping.is_set():
            try:
                peer, _ = self.listener.accept()
            except socket.timeout:
                continue
            with peer:
                peer.settimeout(self.host.case_seconds)
                try:
                    with peer.makefile('rb') as stream:
                        line = stream.readline(4096)
                    request = json.loads(line)
                    case = request.get('case')
                    if broken or set(request) != {'case'} or case not in self.tests:
                        raise ValueError('Shared IT owner is broken or case is not admitted')
                    self.host.run(case)
                    peer.sendall(b'{"status": "passed"}\n')
                except BaseException as error:
                    broken = True
                    self.errors.append(str(error))
                    try:
                        peer.sendall(b'{"status": "failed"}\n')
                    except OSError:
                        pass

    def __exit__(self, kind, value, traceback):
        self.stopping.set()
        if kind is not None:
            self.host.abort()
        self.thread.join(timeout=self.host.case_seconds + 10)
        try:
            if self.thread.is_alive():
                raise RuntimeError('Shared IT control did not stop')
            if kind is None:
                self.host.close()
        finally:
            self.listener.close()
            self.socket_root.cleanup()
