"""Three-stage contracts; isolated fixtures never connect to SSH or Docker."""
import contextlib
import io
import hashlib
import json
import os
from pathlib import Path
import select
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import Mock, patch

import nightly_stages as stages
from nightly_report import read, write
from run_tests import parser


class StageContracts(unittest.TestCase):
    def test_native_execute_only_reaches_remote_workflow(self):
        from run_tests import main
        with patch('nightly_native_tests.workflow', return_value=0) as workflow:
            self.assertEqual(main(['--nightly', '--nightly-check-tests',
                'native_optimizer_read', '--execute-only']), 0)
        self.assertTrue(workflow.call_args.args[1].execute_only)
        with contextlib.redirect_stderr(io.StringIO()):
            self.assertEqual(main(['--nightly', '--execute-only']), 2)

    def test_optimization_is_explicit_and_reset_when_omitted(self):
        from run_tests import optimization_arguments
        chosen = parser().parse_args(['--build-type', 'Release', '--optimization', 'O2'])
        self.assertIn('-DCMAKE_CXX_FLAGS_RELEASE=-O2 -DNDEBUG', optimization_arguments(chosen))
        default = parser().parse_args(['--build-type', 'Release'])
        self.assertIn('-UCMAKE_CXX_FLAGS_RELEASE', optimization_arguments(default))

    def test_package_does_not_install_or_inspect_dataset(self):
        args = parser().parse_args(['--nightly', '--prepare-only', '--build-type', 'Debug'])
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp).resolve()
            deployment, lease = Mock(), Mock()
            deployment.base = '/remote/package'
            deployment.cleanup.return_value = True
            lease.acquire.return_value = {'host': 'fixture', '_allocation': {}}
            with patch.object(stages, 'options', return_value={'host': 'fixture'}), \
                 patch.object(stages, 'Deployment', return_value=deployment), \
                 patch.object(stages, 'ResourceLease', return_value=lease), \
                 patch.object(stages, 'snapshot_build_source', return_value='source'), \
                 patch('nightly_remote.preflight', side_effect=AssertionError('environment belongs to stage 2')):
                result = stages.build_package(root, args)
            deployment.install.assert_not_called()
            deployment.execute.assert_not_called()
            self.assertEqual(deployment.prepare.call_args.args[1]['build_type'], 'Debug')
            self.assertEqual(read(result / 'state.json')['phase'], 'package')
            lease.close.assert_called_once_with()

    def test_failed_build_cleanup_checks_owner_and_idle_work(self):
        for failure in (None, 'active_owner', 'busy', 'wrong_checkout'):
            with self.subTest(failure=failure), tempfile.TemporaryDirectory() as temp:
                root=Path(temp).resolve();directory=root/'runs/nightly/fixture';directory.mkdir(parents=True)
                allocation={'run_id':'fixture','build_key':hashlib.sha256(str(root).encode()).hexdigest(),
                    'host':'fixture','remote_parent':'/remote','pid':42,'process_identity':'boot:old'}
                if failure=='wrong_checkout':allocation['build_key']='foreign'
                write(directory/'resource-allocation.json',allocation)
                write(directory/'nightly-config.json',{'phase':'package'})
                write(directory/'state.json',{'status':'original failure'})
                write(directory/'owned.json',['lemo-nightly-fixture-build'])
                args=parser().parse_args(['--nightly','--nightly-deployment',str(directory),'--cleanup-deployment'])
                deployment=Mock();deployment.cleanup.return_value=True
                deployment.remote.run.return_value='active' if failure=='active_owner' else 'inactive'
                deployment.docker.side_effect=['lemo-nightly-fixture-build',
                    'PID PPID COMMAND\n1 0 '+('cmake --build x' if failure=='busy' else 'sleep infinity')]
                with patch.object(stages,'Deployment',return_value=deployment), \
                     patch.object(stages,'site_config',return_value={'host':'fixture','remote_parent':'/remote'}), \
                     patch.object(stages,'read_container',return_value={'State':{'Running':True}}):
                    if failure:
                        with self.assertRaises((RuntimeError,ValueError)):stages.test_deployment(root,args)
                        deployment.cleanup.assert_not_called()
                    else:
                        self.assertEqual(stages.test_deployment(root,args),directory)
                        deployment.cleanup.assert_called_once_with()
                        self.assertEqual(read(directory/'build-cleanup.json')['status'],'complete')
                        self.assertEqual(read(directory/'state.json')['status'],'original failure')
                deployment.prepare.assert_not_called();deployment.install.assert_not_called();deployment.execute.assert_not_called()

    def installed(self, root):
        directory = root / 'runs/nightly/fixture'
        directory.mkdir(parents=True)
        write(directory / 'deployment.json', {'status': 'installed', 'root': str(root),
              'run_id': 'fixture', 'site': {}, 'prepared_base': '/remote/package',
              'request': {'exclusive': False}, 'runtime': {'workload': ['owned'], 'mounts': []},
              'owned': ['lemo-nightly-fixture-control']})
        write(directory / 'nightly-config.json', {'mode': 'lemo-single-round'})
        return directory

    def test_execution_consumes_installation_and_cleans_even_on_failure(self):
        for failed in (False, True):
            with self.subTest(failed=failed), tempfile.TemporaryDirectory() as temp:
                root = Path(temp).resolve()
                directory = self.installed(root)
                args = parser().parse_args(['--tpcds-lemo-once', '--nightly-deployment', str(directory)])
                deployment, lease = Mock(), Mock()
                deployment.cleanup.return_value = True
                if failed:
                    deployment.execute.side_effect = RuntimeError('query failed')
                with patch.object(stages, 'Deployment', return_value=deployment), \
                     patch.object(stages, 'ResourceLease', return_value=lease), \
                     patch.object(stages, 'read_container', return_value={'State': {'Running': True}}):
                    if failed:
                        with self.assertRaisesRegex(RuntimeError, 'query failed'):
                            stages.test_deployment(root, args)
                    else:
                        stages.test_deployment(root, args)
                deployment.prepare.assert_not_called()
                deployment.install.assert_not_called()
                deployment.cleanup.assert_called_once()
                self.assertTrue(lease.request['resume'])
                self.assertEqual(read(directory / 'deployment.json')['status'], 'failed' if failed else 'complete')
                with self.assertRaisesRegex(ValueError, 'already been consumed'):
                    stages.test_deployment(root, args)

    def test_no_deployment_cannot_start_tests(self):
        with self.assertRaisesRegex(ValueError, 'install_deploy.py first'):
            stages.test_deployment(Path('/fixture'), parser().parse_args(['--nightly']))

    def test_cleanup_does_not_execute_sql(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp).resolve()
            directory = self.installed(root)
            args = parser().parse_args(['--nightly', '--nightly-deployment', str(directory), '--cleanup-deployment'])
            deployment = Mock()
            deployment.cleanup.return_value = True
            with patch.object(stages, 'Deployment', return_value=deployment), \
                 patch.object(stages, 'ResourceLease'), \
                 patch.object(stages, 'read_container', return_value={'State': {'Running': False}}):
                stages.test_deployment(root, args)
            deployment.execute.assert_not_called()
            self.assertEqual(read(directory / 'deployment.json')['status'], 'released')

    def test_failed_cleanup_hands_off_reservation_for_retry(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp).resolve()
            directory = self.installed(root)
            args = parser().parse_args(['--nightly', '--nightly-deployment', str(directory), '--cleanup-deployment'])
            deployment, lease = Mock(), Mock()
            deployment.cleanup.side_effect = [False, True]
            with patch.object(stages, 'Deployment', return_value=deployment), \
                 patch.object(stages, 'ResourceLease', return_value=lease), \
                 patch.object(stages, 'read_container', side_effect=AssertionError('cleanup handles absent containers')):
                with self.assertRaisesRegex(RuntimeError, 'could not be cleaned'):
                    stages.test_deployment(root, args)
                self.assertEqual(read(directory / 'deployment.json')['status'], 'cleanup-failed')
                lease.close.assert_called_once_with(handoff=True)
                stages.test_deployment(root, args)
            self.assertEqual(read(directory / 'deployment.json')['status'], 'released')
            deployment.execute.assert_not_called()

    def test_cleanup_accepts_confirmed_absence_but_not_inspection_failure(self):
        from nightly_remote import Deployment
        with tempfile.TemporaryDirectory() as temp:
            deployment = object.__new__(Deployment)
            deployment.directory, deployment.run_id = Path(temp), 'fixture'
            deployment.owned = ['lemo-nightly-fixture-control']
            deployment.docker = Mock(side_effect=[RuntimeError('inspect failed'), ''])
            self.assertTrue(deployment.cleanup())
            deployment.docker = Mock(side_effect=[RuntimeError('inspect failed'), RuntimeError('inventory failed')])
            self.assertFalse(deployment.cleanup())

    def test_no_separate_precheck_or_implicit_test_installation(self):
        from run_tests import Runner, EnvironmentError
        root = Path(__file__).resolve().parents[1]
        with contextlib.redirect_stdout(io.StringIO()), patch.object(stages, 'install_deploy') as install:
            with self.assertRaisesRegex(EnvironmentError, 'No separate nightly precheck'):
                Runner(root, parser().parse_args(['--nightly', '--check-only'])).run()
            install.assert_not_called()

    def test_deployment_lock_rejects_concurrent_consumers(self):
        with tempfile.TemporaryDirectory() as temp:
            with stages.deployment_lock(Path(temp)):
                with self.assertRaisesRegex(ValueError, 'another command'):
                    with stages.deployment_lock(Path(temp)):
                        pass

    def test_package_checks_actual_release_and_driver_bytes(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp).resolve()
            write(root / 'release-manifest.json', {'files': {'bin/lemo': 'a' * 64}})
            write(root / 'prepared-artifacts.json', {'spark_jar_sha256': 'b' * 64})
            write(root / 'source-manifest.json', {'scripts/nightly/lemo_client.py': 'c' * 64,
                  'modules/frontend/postgres/runtime/pg_frontend.py': 'd' * 64})
            remote = Mock()
            stages.verify_package(remote, root, '/package')
            self.assertIn('a' * 64 + '  /package/release/bin/lemo\n', remote.run.call_args.kwargs['input'])
            self.assertIn('b' * 64 + '  /package/full-runner.jar\n', remote.run.call_args.kwargs['input'])
            self.assertIn('c' * 64 + '  /package/source/scripts/nightly/lemo_client.py\n', remote.run.call_args.kwargs['input'])
            self.assertIn('d' * 64 + '  /package/source/modules/frontend/postgres/runtime/pg_frontend.py\n', remote.run.call_args.kwargs['input'])
            remote.run.side_effect = RuntimeError('checksum failed')
            with self.assertRaisesRegex(RuntimeError, 'checksum failed'):
                stages.verify_package(remote, root, '/package')


class HandoffProcesses(unittest.TestCase):
    def test_live_reservation_handoff_resume_and_no_double_claim(self):
        helper = '''
import json,os,sys
from pathlib import Path
import nightly_resources as n
state=Path(sys.argv[2])
n.containers=lambda run_id=None: json.loads(state.read_text()).get(run_id,[])
n.identity=lambda pid: 'live' if pid==os.getpid() else None
n.observe=lambda req: ([0,1],1000,1000,1000,[])
n.serve(json.loads(sys.argv[1]))
'''
        with tempfile.TemporaryDirectory() as temp:
            state = Path(temp) / 'containers.json'
            state.write_text('{}')
            request = dict(run_id='fixture', remote_parent=temp, host='fixture', exclusive=False,
                           cpu_count=2, memory=10, disk=10, host_reserve=1,
                           port_names=['master'], wait_seconds=5, build_key=None)
            children = []
            def start(req):
                child = subprocess.Popen([sys.executable, '-u', '-c', helper, json.dumps(req), str(state)],
                    stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                    env=dict(os.environ, PYTHONPATH=str(Path(__file__).parent)))
                children.append(child)
                return child
            def event(child):
                self.assertTrue(select.select([child.stdout], [], [], 5)[0], 'helper did not respond')
                return json.loads(child.stdout.readline())
            try:
                first = start(request)
                allocation = event(first)['allocated']
                state.write_text(json.dumps({'fixture': ['lemo-nightly-fixture-control']}))
                first.stdin.write(b'handoff\n'); first.stdin.close()
                self.assertEqual(first.wait(timeout=5), 0, first.stderr.read())
                records = read(Path(temp) / 'lemo-nightly-resources/leases.json')
                self.assertTrue(records[0]['handed_off'])
                other = start(dict(request, run_id='other'))
                self.assertIn('waiting', event(other))
                other.stdin.close(); other.wait(timeout=5)
                mismatch = start(dict(request, resume=True, memory=11))
                self.assertNotEqual(mismatch.wait(timeout=5), 0)
                self.assertIn(b'resource request differs', mismatch.stderr.read())
                resumed = start(dict(request, resume=True))
                self.assertEqual(event(resumed)['allocated']['cpus'], allocation['cpus'])
                records = read(Path(temp) / 'lemo-nightly-resources/leases.json')
                self.assertFalse(records[0]['handed_off'])
                state.write_text('{}')
                resumed.stdin.close()
                self.assertEqual(resumed.wait(timeout=5), 0, resumed.stderr.read())
                self.assertEqual(read(Path(temp) / 'lemo-nightly-resources/leases.json'), [])
            finally:
                for child in children:
                    if child.poll() is None:
                        child.kill(); child.wait(timeout=5)
                    for stream in (child.stdin, child.stdout, child.stderr):
                        if stream and not stream.closed:
                            stream.close()
