"""Preserve existing end-to-end workflows as indivisible pytest cases."""
from collections import deque
import os
import signal
import subprocess

import pytest


class CaseTimedOut(Exception):
    pass


def handle_case_signal(signum, _frame):
    if signum == signal.SIGALRM:
        raise CaseTimedOut
    raise KeyboardInterrupt


def stop_workflow(process):
    # Give the workflow's fixture cleanup a chance to stop owned services.
    process.send_signal(signal.SIGINT)
    try:
        output, _ = process.communicate(timeout=5)
        if output:
            print(output, end='', flush=True)
    except subprocess.TimeoutExpired:
        pass
    finally:
        try:
            os.killpg(process.pid, signal.SIGKILL)
        except ProcessLookupError:
            pass


@pytest.fixture(scope="session")
def iceberg_admission_pool():
    from iceberg_ddl_admission_fixture import AdmissionPool
    pool = AdmissionPool()
    try:
        yield pool
    finally:
        pool.close()


def test_workflow(e2e_command, iceberg_admission_pool):
    from iceberg_ddl_admission_fixture import shared_admission_command
    if shared_admission_command(e2e_command):
        timeout = float(os.environ.get("LEMO_E2E_CASE_TIMEOUT", "0"))
        iceberg_admission_pool.run(e2e_command, timeout or None)
        return
    iceberg_admission_pool.close()
    tail = deque(maxlen=20)
    timeout = float(os.environ.get('LEMO_E2E_CASE_TIMEOUT', '0'))
    if not timeout:
        run_workflow(e2e_command, tail)
        return

    old_alarm = signal.signal(signal.SIGALRM, handle_case_signal)
    old_term = signal.signal(signal.SIGTERM, handle_case_signal)
    try:
        run_workflow(e2e_command, tail, timeout)
    finally:
        signal.setitimer(signal.ITIMER_REAL, 0)
        signal.signal(signal.SIGTERM, old_term)
        signal.signal(signal.SIGALRM, old_alarm)


def run_workflow(command, tail, timeout=0):
    with subprocess.Popen(command, stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                          text=True, errors='replace', start_new_session=bool(timeout)) as process:
        if timeout:
            signal.setitimer(signal.ITIMER_REAL, timeout)
        try:
            for line in process.stdout:
                print(line, end='', flush=True)
                tail.append(line.rstrip()[:2000])
            exit_code = process.wait()
        except CaseTimedOut:
            stop_workflow(process)
            pytest.fail(f'Workflow exceeded its {timeout:g}s timeout. Last output:\n' +
                        '\n'.join(tail), pytrace=False)
        except KeyboardInterrupt:
            if timeout:
                stop_workflow(process)
            raise
        finally:
            if timeout:
                signal.setitimer(signal.ITIMER_REAL, 0)
    if exit_code:
        detail = '\n'.join(tail)
        pytest.fail(f'Workflow exited with status {exit_code}. Last output:\n{detail}', pytrace=False)
