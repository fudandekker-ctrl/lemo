"""Lifecycle and CTest bridge contracts without a product cluster."""
import json
import os
from pathlib import Path
import socket
import sys
import tempfile
import unittest
from types import SimpleNamespace
from unittest.mock import patch
import re

import run_tests as runner

from it_shared_environment import CASES, SharedITBatch, shared_selection
from shared_test_environment import SharedEnvironment


WORKER = '''#!INTERPRETER
import json, os, socket, sys, time
from pathlib import Path
root = Path(os.environ['FIXTURE_ROOT']); root.mkdir(exist_ok=True)
peer = socket.socket(fileno=int(os.environ.pop('LEMO_E2E_SHARED_FD')))
stream = peer.makefile('rb')
def reply(value): peer.sendall((json.dumps(value)+'\\n').encode())
if os.environ.get('DELAY_READY'):
    time.sleep(.2)
    reply({'status':'preparing', 'root':str(root)})
    time.sleep(.2)
reply({'status':'ready', 'root':str(root)})
for line in stream:
    request=json.loads(line)
    if request == {'shutdown':True}:
        (root/'environment-cleanup.json').write_text('{"cleanup_confirmed":true}')
        break
    case=request['case']
    with (root/'requests').open('a') as log: log.write(case+'\\n')
    if os.environ.get('FAIL_CASE') == case:
        reply({'case':case,'status':'failed'})
        if os.environ.get('FAIL_CLEANUP'):
            time.sleep(.2)
            (root/'environment-cleanup.json').write_text('{"cleanup_confirmed":true}')
        break
    reply({'case':case,'status':'passed','seconds_by_phase':{'case_execution':0.01}})
'''


class SharedFixtureContracts(unittest.TestCase):
    def setUp(self):
        self.temporary = tempfile.TemporaryDirectory()
        self.addCleanup(self.temporary.cleanup)
        self.root = Path(self.temporary.name)
        self.worker = self.root / 'native_aqe_rdd_execution_test'
        self.worker.write_text(WORKER.replace('INTERPRETER', sys.executable))
        self.worker.chmod(0o700)
        self.env = {**os.environ, 'FIXTURE_ROOT': str(self.root / 'fixture')}

    def registration(self):
        return [dict(name=name, command=['lemo_it_scenario_test', name, '-1', '--', str(self.worker), mode],
            properties=[{'name':'LABELS','value':['it','resource_2','googletest']},
                        {'name':'PROCESSORS','value':2}, {'name':'TIMEOUT','value':3}])
            for name, mode in CASES.items()]

    def host(self, **env):
        return SharedEnvironment([str(self.worker)], mode='--shared-source-cases',
            directory=self.root/'reports', case_seconds=3, env={**self.env, **env})

    def test_one_process_serves_two_cases_and_reports_shutdown(self):
        host = self.host()
        try:
            pid = host.process.pid
            for name in CASES:
                host.run(name)
                self.assertEqual(host.process.pid, pid)
        finally:
            host.close()
        report = json.loads((host.directory/'environment.json').read_text())
        self.assertTrue(report['cleanup_confirmed'])
        self.assertEqual(report['status'], 'closed')
        self.assertEqual([case['case'] for case in report['cases']], list(CASES))
        self.assertIsNotNone(report['startup_seconds'])
        self.assertIsNotNone(report['shutdown_seconds'])

    def test_it_and_e2e_share_lifecycle_code_but_own_separate_instances(self):
        from e2e_shared_environment import SharedEnvironment as E2EEnvironment
        it = self.host()
        self.addCleanup(it.abort)
        with patch.dict(os.environ, {**self.env, 'FIXTURE_ROOT': str(self.root/'e2e-fixture'),
                'LEMO_PYTEST_REPORT_DIR': str(self.root/'e2e-reports'), 'LEMO_E2E_CASE_TIMEOUT': '3'}):
            e2e = E2EEnvironment([sys.executable, str(self.worker)])
        self.addCleanup(e2e.abort)
        self.assertIsInstance(e2e, SharedEnvironment)
        self.assertNotEqual(it.process.pid, e2e.process.pid)
        self.assertNotEqual(it.root, e2e.root)
        self.assertNotEqual(it.directory, e2e.directory)
        it.run('it-case')
        e2e.run('e2e-first')
        it.close()
        self.assertIsNone(e2e.process.poll())
        e2e.run('e2e-second')
        e2e.close()
        self.assertEqual((Path(it.root)/'requests').read_text().splitlines(), ['it-case'])
        self.assertEqual((Path(e2e.root)/'requests').read_text().splitlines(), ['e2e-first', 'e2e-second'])
        for host in (it, e2e):
            record = json.loads((host.directory/'environment.json').read_text())
            self.assertEqual(record['status'], 'closed')
            self.assertTrue(record['cleanup_confirmed'])

    def test_preparing_message_does_not_restart_startup_deadline(self):
        with self.assertRaises(socket.timeout):
            SharedEnvironment([str(self.worker)], mode='--shared-source-cases',
                directory=self.root/'reports', case_seconds=.3,
                env={**self.env, 'DELAY_READY':'1'})
        report, = (self.root/'reports').glob('*/environment.json')
        self.assertEqual(json.loads(report.read_text())['status'], 'cleanup-unconfirmed')
        self.assertFalse((self.root/'fixture/requests').exists())

    def test_failure_discards_process_and_does_not_run_later_case(self):
        first, second = CASES
        host = self.host(FAIL_CASE=first)
        with self.assertRaises(AssertionError):
            host.run(first)
        self.assertIsNotNone(host.process.poll())
        with self.assertRaises(RuntimeError):
            host.run(second)
        self.assertEqual((self.root/'fixture/requests').read_text().splitlines(), [first])
        self.assertNotEqual(json.loads((host.directory/'environment.json').read_text())['status'], 'closed')

    def test_failed_response_allows_owned_cleanup_before_discard(self):
        host = self.host(FAIL_CASE='broken', FAIL_CLEANUP='1')
        with self.assertRaises(AssertionError):
            host.run('broken')
        self.assertIsNotNone(host.process.poll())
        report = json.loads((host.directory/'environment.json').read_text())
        self.assertTrue(report['cleanup_confirmed'])
        self.assertEqual(report['status'], 'discarded')
        self.assertEqual([case['status'] for case in report['cases']], ['failed'])

    def test_interrupted_failed_response_wait_still_disposes_process(self):
        host = self.host(FAIL_CASE='broken', FAIL_CLEANUP='1')
        wait = host.process.wait
        interrupted = False
        def interrupt_once(*args, **kwargs):
            nonlocal interrupted
            if not interrupted:
                interrupted = True
                raise RuntimeError('exit wait interrupted')
            return wait(*args, **kwargs)
        with patch.object(host.process, 'wait', side_effect=interrupt_once), \
                self.assertRaisesRegex(RuntimeError, 'exit wait interrupted'):
            host.run('broken')
        self.assertIsNotNone(host.process.poll())
        self.assertTrue(host.closed)
        self.assertFalse(host.cleanup_confirmed)

    def test_single_selection_and_disabled_mode_keep_original_path(self):
        tests = self.registration()
        self.assertEqual(shared_selection(tests, [tests[0]['name']], {}, 2), [])
        self.assertEqual(shared_selection(tests, list(CASES), {'LEMO_IT_SHARED_ENVIRONMENTS':'0'}, 2), [])
        self.assertEqual(shared_selection(tests, list(CASES), {}, 2), tests)
        self.assertEqual(shared_selection(tests, list(CASES), {}, 4), [])
        with self.assertRaises(ValueError):
            shared_selection(tests, list(CASES), {'LEMO_IT_SHARED_ENVIRONMENTS':'yes'}, 2)

    def test_admission_rejects_changed_command_or_executable(self):
        tests = self.registration()
        tests[1]['command'][-1] = '--lifecycle'
        with self.assertRaises(ValueError):
            shared_selection(tests, list(CASES), {}, 2)
        tests = self.registration()
        tests[1]['command'][4] = '/another/native_aqe_rdd_execution_test'
        with self.assertRaises(ValueError):
            shared_selection(tests, list(CASES), {}, 2)

    def request(self, address, name):
        with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as peer:
            peer.settimeout(5)
            peer.connect(address)
            peer.sendall((json.dumps({'case':name})+'\n').encode())
            with peer.makefile('rb') as stream:
                return json.loads(stream.readline())

    def test_ctest_bridge_preserves_names_and_reuses_host(self):
        batch = SharedITBatch(self.registration(), self.root/'reports', self.env)
        with batch:
            for name in CASES:
                self.assertEqual(self.request(batch.address, name), {'status':'passed'})
            self.assertEqual([record['case'] for record in batch.host.history], list(CASES))
        self.assertFalse(batch.thread.is_alive())
        self.assertIsNotNone(batch.host.process.poll())

    def test_unknown_case_poisoning_prevents_later_execution(self):
        batch = SharedITBatch(self.registration(), self.root/'reports', self.env)
        with batch:
            self.assertEqual(self.request(batch.address, 'not-admitted'), {'status':'failed'})
            self.assertEqual(self.request(batch.address, next(iter(CASES))), {'status':'failed'})
        self.assertFalse((self.root/'fixture/requests').exists())

    def test_runner_preserves_ctest_resources_results_and_distinct_xml(self):
        tests = self.registration()
        tests.append(dict(name='other_it', command=['other_binary'], properties=[]))
        runtime = runner.Runner(runner.ROOT, runner.parser().parse_args(['--suite', 'it', '--jobs', '2']))
        runtime.output = self.root/'output'; runtime.output.mkdir()
        runtime.build = self.root/'build'
        runtime.report.update(features=[], main_registration=tests,
            layers={test['name']:'it' for test in tests})
        selection = {'main':[*CASES, 'other_it'], 'metadata':[], 'auxiliary':[]}
        commands = []
        def command(argv, **kwargs):
            env = kwargs['env']; commands.append((argv, dict(env)))
            chosen = [name for name in selection['main'] if re.match(argv[-1], name)]
            xml = Path(argv[argv.index('--output-junit')+1])
            xml.write_text('<testsuite>'+''.join('<testcase name="'+name+'" time="0"/>' for name in chosen)+'</testsuite>')
            for name in chosen:
                if name in CASES:
                    self.assertEqual(self.request(env['LEMO_IT_SHARED_SOCKET'], name), {'status':'passed'})
                    directory = runtime.output/'googletest'; directory.mkdir(exist_ok=True)
                    (directory/(name+'.xml')).write_text('<testsuites><testsuite name="Integration"><testcase classname="Integration" name="'+name+'" time="0"/></testsuite></testsuites>')
            return SimpleNamespace(returncode=0)
        with patch.object(runtime, 'command', side_effect=command):
            runtime._execute_stage(SimpleNamespace(metadata=self.root/'metadata'), selection, self.env, 'it')
        self.assertEqual(len(commands), 2)
        self.assertIn('LEMO_IT_SHARED_SOCKET', commands[0][1])
        self.assertNotIn('LEMO_IT_SHARED_SOCKET', commands[1][1])
        self.assertEqual([cmd[cmd.index('-j')+1] for cmd, _ in commands], [2, 2])
        results = runtime.report['results']
        self.assertEqual([result['name'] for result in results], [*CASES, 'other_it'])
        self.assertTrue(all(result['status']=='passed' for result in results))
        self.assertNotEqual(results[0]['junit'], results[-1]['junit'])
        self.assertIn('environment', results[0]['case_results'][0]['properties'])
        self.assertEqual(results[0]['environment'], results[1]['environment'])
        self.assertEqual(len(json.loads(Path(results[0]['environment']).read_text())['cases']), 2)


if __name__ == '__main__':
    unittest.main()
