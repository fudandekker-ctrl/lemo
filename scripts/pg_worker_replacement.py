"""Replace an owned Worker after a real Task has entered running state."""
import json
import math
import os
from pathlib import Path
import signal
import time

from test_pg_custom_scan import packet


def check_worker_replacement(*, binary, root, endpoint, start, run, children,
                             client, db, worker_process, diagnostics,
                             empty_registry, gate_root, expected_mean=None):
    assert gate_root is not None, 'worker_replacement requires its registered test Worker fixture'
    phases = {}
    last = time.monotonic()

    def phase(name):
        nonlocal last
        now = time.monotonic()
        phases[name] = now - last
        last = now

    def wait_for(path):
        deadline = time.monotonic() + 3
        while not path.exists():
            assert worker_process.poll() is None, 'original Worker exited before the fault'
            assert not (gate_root / 'replacement-arm-error').exists(), (gate_root / 'replacement-arm-error').read_text()
            assert time.monotonic() < deadline, ('Worker gate deadline', str(path), diagnostics())
            time.sleep(.01)

    (gate_root / 'arm-replacement').write_text('arm\n')
    wait_for(gate_root / 'replacement-armed')
    phase('arm_idle_worker')
    backend = client.key[0]
    client.socket.sendall(packet(b'Q', b'SELECT COUNT(*) AS n,AVG(amount) AS mean FROM business.orders\0'))
    wait_for(gate_root / 'replacement-running.json')
    attempt = json.loads((gate_root / 'replacement-running.json').read_text())
    assert attempt['state'] == 'running' and attempt['query_id'], attempt
    deadline = time.monotonic() + 3
    while True:
        pid, status = os.waitpid(worker_process.pid, os.WNOHANG | os.WUNTRACED)
        if pid:
            assert os.WIFSTOPPED(status) and os.WSTOPSIG(status) == signal.SIGSTOP, status
            break
        assert time.monotonic() < deadline, 'Task gate did not stop the original Worker'
        time.sleep(.01)
    phase('query_to_running_task')
    worker_process.kill()
    worker_process.wait(timeout=3)
    phase('kill_original_worker')
    replacement_endpoint = start([binary, 'worker', endpoint, '127.0.0.1:0',
                                  root / 'worker-replacement'], 'worker-replacement')
    replacement = children[-1]
    phase('start_replacement_worker')
    rows, errors, _, _ = client.read_until(b'Z')
    phase('recover_and_return_result')
    if expected_mean is None:
        expected_mean = db.execute('SELECT AVG(amount) FROM orders').fetchone()[0]
    assert not errors and len(rows) == 1 and rows[0][0] == '1000', (rows, errors)
    assert math.isclose(float(rows[0][1]), expected_mean, rel_tol=1e-12), rows
    assert client.key[0] == backend
    stats = json.loads(run([binary, 'worker-stats', replacement_endpoint]))
    assert stats['executions'] > 0, stats
    empty_registry()
    phase('oracle_worker_and_cleanup_checks')
    evidence = {'status': 'passed', 'killed_attempt': attempt, 'backend_pid': backend,
                'replacement': stats, 'seconds_by_phase': phases,
                'scope': 'gate arming through query completion and registry cleanup; '
                         'excludes initial service/data preparation and final fixture teardown'}
    directory = Path(os.environ.get('LEMO_PYTEST_REPORT_DIR', root))
    path = directory / (root.name + '-worker-replacement.json')
    path.write_text(json.dumps(evidence, indent=2) + '\n')
    print('WORKER_REPLACEMENT ' + json.dumps(evidence), flush=True)
    print('worker_replacement_evidence=' + str(path), flush=True)
    return replacement
