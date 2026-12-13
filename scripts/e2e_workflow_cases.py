"""Preserve existing end-to-end workflows as indivisible pytest cases."""
from collections import deque
import os
import json
from pathlib import Path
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


@pytest.fixture(scope='session')
def shared_e2e_pool():
    from e2e_shared_environment import SharedEnvironmentPool
    pool = SharedEnvironmentPool()
    try:
        yield pool
    finally:
        pool.close()


def test_workflow(e2e_command, shared_e2e_pool, record_property, request):
    tail = deque(maxlen=20)
    timeout = float(os.environ.get('LEMO_E2E_CASE_TIMEOUT', '0'))
    items = request.session.items
    index = items.index(request.node)
    next_item = items[index + 1] if index + 1 < len(items) else None
    next_command = getattr(next_item, 'callspec', None)
    next_command = next_command.params.get('e2e_command') if next_command else None
    def run_case():
        shared = shared_e2e_pool.run_if_supported(e2e_command, properties=record_property)
        if shared:
            # Close at the last collected use while this case's single deadline
            # is still active. Session teardown remains an emergency fallback.
            shared_e2e_pool.finish_case(next_command)
            for key, value in shared.items():
                record_property(key, value if isinstance(value, str) else json.dumps(value))
        else:
            run_workflow(e2e_command, tail, timeout, arm_timer=False, properties=record_property)
    if not timeout:
        run_case()
        return
    old_alarm = signal.signal(signal.SIGALRM, handle_case_signal)
    old_term = signal.signal(signal.SIGTERM, handle_case_signal)
    try:
        signal.setitimer(signal.ITIMER_REAL, timeout)
        run_case()
    finally:
        signal.setitimer(signal.ITIMER_REAL, 0)
        signal.signal(signal.SIGTERM, old_term)
        signal.signal(signal.SIGALRM, old_alarm)


def run_workflow(command, tail, timeout=0, *, arm_timer=True, properties=None):
    with subprocess.Popen(command, stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                          text=True, errors='replace', start_new_session=bool(timeout)) as process:
        if timeout and arm_timer:
            signal.setitimer(signal.ITIMER_REAL, timeout)
        try:
            for line in process.stdout:
                print(line, end='', flush=True)
                tail.append(line.rstrip()[:2000])
                if (properties and len(command) > 1 and
                        Path(command[1]).resolve() in {Path(__file__).with_name(name).resolve()
                            for name in ('test_pg_iceberg.py', 'test_pg_resident.py', 'test_pg_resident_catalog.py',
                                         'test_pg_internal.py', 'test_console_resident.py')}
                        and line.startswith('artifacts=')):
                    properties('fixture', line.strip().split('=', 1)[1])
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
