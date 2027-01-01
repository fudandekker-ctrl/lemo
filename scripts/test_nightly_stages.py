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
    def test_query_timeout_is_bound_to_the_full_nightly_series(self):
        from nightly_remote import ROOT, site_config, make_config
        site = site_config(ROOT / 'scripts/nightly/site.json')
        facts = {'hardware': 'Model name: fixture\nCPU(s): 20', 'time': 'test',
                 'memory': 'MemTotal: 128', 'os_release': 'fixture',
                 'hdfs_rpc_endpoint': '192.0.2.2:48400', 'hdfs_web_endpoint': 'http://192.0.2.2:48401'}
        with tempfile.TemporaryDirectory() as temp:
            path = Path(temp) / 'site.json'
            for timeout in (0, -1, 3541, True, '1800'):
                write(path, dict(site, nightly_query_timeout_seconds=timeout))
                with self.assertRaisesRegex(ValueError, 'nightly_query_timeout_seconds'):
                    site_config(path)
            for timeout in (300, 1800, 3540):
                write(path, dict(site, nightly_query_timeout_seconds=timeout))
                config = make_config(ROOT, site_config(path), ROOT / 'runs/fixture', 'test', 'source', facts)
                self.assertEqual(config['nightly']['frontend'], 'duckdb')
                self.assertIn('-duckdb-frontend', config['nightly']['series'])
                self.assertIn('DuckDB Frontend CLI', ' '.join(config['nightly']['procedure']))
                self.assertEqual(config['query_timeout_seconds'], timeout)
                self.assertIn(f'{timeout}s query/task budget', ' '.join(config['nightly']['procedure']))
                self.assertEqual('-timeout-' in config['nightly']['series'], timeout != 300)

    def test_package_stages_only_verified_pytest_wheels(self):
        from nightly_remote import stage_pytest_wheels
        from test_environment import pytest_install_arguments
        with tempfile.TemporaryDirectory() as temp, patch('subprocess.run') as download:
            root = Path(temp)
            requirements = root / 'scripts/e2e-pytest-requirements.txt'
            requirements.parent.mkdir()
            checksum = hashlib.sha256(b'locked').hexdigest()
            requirements.write_text('pytest==8.4.2 --hash=sha256:' + checksum + '\n')
            remote = Mock()
            self.assertEqual(stage_pytest_wheels(root, root, remote, '/run', {}), {})
            download.assert_not_called()
            with patch.dict(os.environ, {'LEMO_PYTEST_WHEEL_DIR': ''}):
                self.assertEqual(pytest_install_arguments(requirements),
                                 ['--require-hashes', '--only-binary=:all:', '-r', requirements])
            name = 'pytest-8.4.2-py3-none-any.whl'
            def fetch(command, check):
                self.assertTrue(check)
                self.assertIn('--require-hashes', command)
                (command[command.index('--dest') + 1] / name).write_bytes(b'locked')
            download.side_effect = fetch
            env = stage_pytest_wheels(root, root, remote, '/run', {'stage_pytest_wheels': True})
            remote.upload.assert_called_once_with(root / 'pytest-wheels' / name, '/run/pytest-wheels/' + name)
            remote.run.assert_called_with(['sha256sum', '-c', '-'],
                                          input=checksum + '  /run/pytest-wheels/' + name + '\n')
            self.assertEqual(read(root / 'pytest-wheels.json'), {name: checksum})
            with patch.dict(os.environ, env):
                self.assertEqual(pytest_install_arguments(requirements), [
                    '--require-hashes', '--only-binary=:all:', '--no-index', '--find-links',
                    '/work/pytest-wheels', '-r', requirements])

    def test_package_rejects_wrong_pytest_wheel_before_upload_and_after_transfer(self):
        from nightly_remote import stage_pytest_wheels
        for corrupted in ('local', 'remote'):
            with self.subTest(corrupted=corrupted), tempfile.TemporaryDirectory() as temp, patch('subprocess.run') as download:
                root = Path(temp)
                (root / 'scripts').mkdir()
                checksum = hashlib.sha256(b'locked').hexdigest()
                (root / 'scripts/e2e-pytest-requirements.txt').write_text('pytest==8.4.2 --hash=sha256:' + checksum + '\n')
                wheel = root / 'pytest-wheels/pytest-8.4.2-py3-none-any.whl'
                download.side_effect = lambda *a, **kw: wheel.write_bytes(b'bad' if corrupted == 'local' else b'locked')
                remote = Mock()
                remote.run.side_effect = ['', RuntimeError('remote SHA-256 failure')]
                with self.assertRaisesRegex(ValueError if corrupted == 'local' else RuntimeError, 'SHA-256'):
                    stage_pytest_wheels(root, root, remote, '/run', {'stage_pytest_wheels': True})
                self.assertEqual(remote.upload.call_count, int(corrupted == 'remote'))
                self.assertFalse((root / 'pytest-wheels.json').exists())

    def test_sequential_mode_is_fixed_only_at_full_install(self):
        from run_tests import main
        for options in (['--tpcds-lemo-once', '--deploy-only'], ['--tpcds-trace', '2', '--deploy-only'],
                        ['--nightly', '--prepare-only'], ['--nightly', '--nightly-deployment', 'fixture']):
            with contextlib.redirect_stderr(io.StringIO()) as errors:
                self.assertEqual(main([*options, '--nightly-sequential-engines']), 2)
                self.assertIn('--nightly-sequential-engines', errors.getvalue())
        from nightly_remote import ROOT, site_config
        facts = {'hardware':'Model name: fixture\nCPU(s): 20', 'time':'test', 'memory':'MemTotal: 128',
                 'os_release':'fixture', 'hdfs_rpc_endpoint':'host:1', 'hdfs_web_endpoint':'http://host:2'}
        with tempfile.TemporaryDirectory() as temp:
            package = Path(temp)
            write(package/'nightly-config.json', dict(source_sha256='source', build_type='Release'))
            write(package/'build-workspace.json', dict(image='image'))
            for options in (['--nightly'], ['--nightly', '--nightly-sequential-engines'],
                            ['--tpcds-lemo-once', '--spark-baseline', 'fixture']):
                args = parser().parse_args(['--deploy-only', *options])
                site = dict(site_config(), _allocation={})
                config = stages.workload_config(ROOT, site, ROOT/'runs/fixture', 'fixture', package, args, facts)
                self.assertEqual(config['nightly']['frontend'], 'duckdb')
                self.assertEqual('sequential' in config['nightly']['series'], args.nightly_sequential_engines)
                self.assertEqual(config['rounds'], [0] if args.tpcds_lemo_once else [0,1,2,3])

    def test_sequential_turns_never_overlap_and_keep_warmup(self):
        deployment = object.__new__(stages.Deployment)
        deployment.base, deployment.remote = '/work', Mock()
        deployment.site = {}
        spark = ['spark-control', 'spark-worker']
        lemo = ['control', 'worker']
        deployment.runtime = dict(pending_spark=dict(containers=spark, submit=['submit']))
        deployment.wait, deployment.docker = Mock(), Mock(return_value='exited false')
        result = deployment.run_rounds(dict(rounds=[0,1,2,3], sequential_engines=True), lemo, 45)
        self.assertEqual(result, spark)
        markers = [c.args[0][-1] for c in deployment.remote.run.call_args_list]
        self.assertEqual(markers, [f'/work/turn-{e}-{r}' for e in ['lemo','spark'] for r in range(4)])
        self.assertEqual([c.args[0] for c in deployment.docker.call_args_list],
                         ['stop', 'stop', 'inspect', 'inspect', 'start', 'start', 'exec'])
        self.assertEqual([c.args[2] for c in deployment.wait.call_args_list], [lemo]*5 + [spark]*5)
        deployment.remote.reset_mock()
        deployment.run_rounds(dict(rounds=[0,1,2,3]), lemo + spark, 45)
        self.assertEqual([c.args[0][-1].split('-')[1] for c in deployment.remote.run.call_args_list],
                         ['lemo','spark','spark','lemo','lemo','spark','spark','lemo'])

    def test_sequential_shutdown_error_blocks_spark(self):
        deployment = object.__new__(stages.Deployment)
        deployment.wait, deployment.docker, deployment.guarded_command = Mock(), Mock(), Mock()
        for state in ('running false','exited true'):
            deployment.docker.return_value = state
            with self.assertRaisesRegex(RuntimeError, 'shutdown not confirmed'):
                deployment.switch_to_spark(['control'], dict(containers=['spark'], submit=['submit']))
            deployment.guarded_command.assert_not_called()

    def test_deferred_spark_requires_owned_created_containers(self):
        deployment = Mock(owned=['control','spark1','spark2'])
        runtime = dict(workload=['control'], pending_spark=dict(containers=['spark1','spark2']))
        config = dict(sequential_engines=True)
        states = {'control':dict(Running=True), 'spark1':dict(Running=False, Status='created'),
                  'spark2':dict(Running=False, Status='created')}
        with patch.object(stages, 'read_container', side_effect=lambda d,n: dict(State=states[n])):
            stages.verify_services(deployment, config, runtime)
            states['spark2']['Running'] = True
            with self.assertRaisesRegex(RuntimeError, 'remain stopped'):
                stages.verify_services(deployment, config, runtime)
            with self.assertRaisesRegex(ValueError, 'lifecycle'):
                stages.verify_services(deployment, {}, runtime)

    def test_join_reorder_is_only_selected_at_full_nightly_installation(self):
        from run_tests import main
        for args in ([], ['--nightly', '--prepare-only'], ['--nightly', '--nightly-deployment', 'fixture'],
                     ['--tpcds-lemo-once', '--deploy-only'], ['--tpcds-trace', '2', '--deploy-only']):
            with self.subTest(args=args), contextlib.redirect_stderr(io.StringIO()) as errors:
                self.assertEqual(main([*args, '--nightly-cbo-join-reorder', 'on']), 2)
                self.assertIn('--nightly-cbo-join-reorder', errors.getvalue())

    def test_join_reorder_records_distinct_nightly_series_and_preserves_default(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            package = root / 'package'
            package.mkdir()
            write(package / 'nightly-config.json', {'source_sha256': 'fixed', 'build_type': 'Release'})
            write(package / 'build-workspace.json', {'image': 'build'})
            site = {'images': {'build': 'build'}, '_allocation': {}, 'resources': {'worker_cpus': ['1','2']}}
            for mode in (None, 'off', 'on'):
                extra = ['--nightly-cbo-join-reorder', mode] if mode else []
                args = parser().parse_args(['--nightly', '--deploy-only', *extra])
                base = {'nightly': {'resources': {}, 'environment': {}, 'series': 'fixture', 'procedure': []}}
                with self.subTest(mode=mode), patch.object(stages, 'make_config', return_value=base):
                    config = stages.workload_config(root, site, root, 'fixture', package, args, {})
                    if mode:
                        self.assertEqual(config['cbo_join_reorder'], mode)
                        self.assertEqual(config['nightly']['series'], 'fixture-cbo-join-reorder-' + mode)
                        self.assertIn('cost-based join reorder ' + mode, config['nightly']['procedure'][-1])
                    else:
                        self.assertNotIn('cbo_join_reorder', config)
                        self.assertEqual(config['nightly']['series'], 'fixture')
                        self.assertEqual(config['nightly']['procedure'], [])

    def test_trace_rounds_are_positive_and_trace_only(self):
        from run_tests import main
        for selection in (['--trace-rounds','3'], ['--tpcds-trace','2','--trace-rounds','0']):
            with contextlib.redirect_stderr(io.StringIO()):
                self.assertEqual(main(selection), 2)

    def test_diagnostic_hdfs_window_is_bound_to_worker_installation(self):
        from run_tests import main
        with contextlib.redirect_stderr(io.StringIO()) as errors:
            self.assertEqual(main(['--tpcds-trace', '64', '--trace-hdfs-scan-ranges', '2']), 2)
            self.assertIn('HDFS range experiments', errors.getvalue())
        for diagnostic, trace, limit in ((False, True, None), (True, False, None), (True, True, None), (True, True, 2)):
            with self.subTest(diagnostic=diagnostic, trace=trace, limit=limit), tempfile.TemporaryDirectory() as tmp:
                root = Path(tmp)
                write(root/'run.json', {'manifest': {'tables': []}})
                write(root/'nightly-config.json', {'source_sha256':'fixed', 'build_type':'Release',
                                                   'duckdb_parquet_diagnostics': diagnostic})
                write(root/'build-workspace.json', {'image':'build'})
                site = {'host':'fixture', 'images':{'lemo':'image'}, 'hdfs_dataset':{'prefix':'hdfs://fixture/'},
                        '_allocation':{}, 'ports':{'worker0':1,'master':2,'metadata':3},
                        'resources':{'worker_cpus':['1'], 'worker_memory':'1g', 'control_cpus':'0',
                                     'control_memory':'1g', 'slots':1, 'threads':1, 'worker_execution_bytes':1024}}
                options = ['--tpcds-trace','64'] if trace else ['--nightly']
                if limit is not None:
                    options += ['--duckdb-parquet-diagnostics','--trace-hdfs-scan-ranges',str(limit)]
                args = parser().parse_args(options)
                with patch.object(stages, 'make_config', return_value={'nightly': {
                        'resources':{}, 'environment':{}, 'series':'fixture'}}):
                    config = stages.workload_config(root, site, root, 'fixture', root, args, {})
                deployment = object.__new__(stages.Deployment)
                deployment.site, deployment.directory, deployment.base = site, root, '/work'
                deployment.remote, deployment.launch = Mock(), Mock()
                deployment.run_id = 'fixture'
                deployment.owned = ['catalog-init']
                deployment.launch.return_value = 'catalog-init'
                deployment.docker = Mock(return_value='0')
                deployment.cleanup = Mock(return_value=True)
                deployment.start_compute(config, [], {}, site['hdfs_dataset'])
                def environment(instance, role):
                    if instance == 'control':
                        instance += '/' + role
                    return read(root/'instances'/instance/'conf'/(role+'.conf'))['environment']
                worker = environment('worker0', 'worker')
                for key, expected in [('LEMO_QUERY_TRACE_ENABLED', '1'), ('LEMO_WORKER_TRACE_HDFS_SCAN_RANGES', str(limit or 1))]:
                    self.assertEqual(worker.get(key), expected if trace and diagnostic else None)
                    self.assertNotIn(key, environment('control','master'))
                    self.assertNotIn(key, environment('control','metadata'))

    def test_hdfs_scan_window_cannot_change_at_execution(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp).resolve()
            directory = self.installed(root)
            write(directory / 'nightly-config.json', {'mode':'lemo-trace', 'queries':[64], 'rounds':[0],
                                                       'hdfs_scan_ranges':1, 'duckdb_parquet_diagnostics':True})
            args = parser().parse_args(['--tpcds-trace', '64', '--nightly-deployment', str(directory),
                                        '--trace-hdfs-scan-ranges', '4', '--duckdb-parquet-diagnostics'])
            with patch.object(stages, 'Deployment') as deployment, self.assertRaisesRegex(ValueError, 'HDFS scan ranges'):
                stages.test_deployment(root, args)
            deployment.return_value.execute.assert_not_called()
            deployment.return_value.cleanup.assert_not_called()

    def test_hdfs_trace_retains_installed_defaults_and_rejects_backend_change(self):
        from run_tests import main
        with contextlib.redirect_stderr(io.StringIO()) as errors:
            self.assertEqual(main(['--tpcds-trace', '64', '--trace-native-hdfs-results']), 2)
            self.assertIn('HDFS result experiments', errors.getvalue())
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp).resolve()
            directory = self.installed(root)
            write(directory / 'nightly-config.json', {'mode':'lemo-trace', 'queries':[64], 'rounds':[0],
                'hdfs_scan_ranges':1, 'duckdb_parquet_diagnostics':True})
            options = ['--tpcds-trace', '64', '--nightly-deployment', str(directory), '--trace-hdfs-scan-ranges',
                       '1', '--duckdb-parquet-diagnostics', '--trace-native-hdfs-results']
            with patch.object(stages, 'Deployment') as deployment, patch.object(stages, 'ResourceLease'), \
                 patch.object(stages, 'read_container', return_value={'State': {'Running': True}}), \
                 patch('nightly.resource_sampling.ResourceSampling'), patch('tpcds_trace.render_trace'):
                with self.assertRaisesRegex(ValueError, 'HDFS result backend'):
                    stages.test_deployment(root, parser().parse_args(options))
                deployment.return_value.execute.assert_not_called()
                deployment.return_value.cleanup.return_value = True
                stages.test_deployment(root, parser().parse_args(options[:-1]))
                deployment.return_value.execute.assert_called_once()

    def test_hdfs_result_trace_is_private_and_waits_for_worker_cleanup(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            write(root/'nightly-config.json', {'source_sha256':'fixture','build_type':'Release',
                                               'duckdb_parquet_diagnostics':True})
            write(root/'run.json', {})
            write(root/'build-workspace.json', {'image':'build'})
            site = {'host':'fixture', 'images':{'lemo':'image'}, 'dataset':'/dataset', '_allocation':{},
                    'ports':{'metadata':1}, 'resources':{'worker_cpus':['1','2']}}
            args = parser().parse_args(['--tpcds-trace','64','--duckdb-parquet-diagnostics',
                                        '--trace-native-hdfs-results'])
            with patch.object(stages, 'make_config', side_effect=lambda *a, **kw: {'nightly': {
                    'resources':{}, 'environment':{'hdfs_web_endpoint':'http://fixture:9870',
                    'hdfs_rpc_endpoint':'192.0.2.2:8020'}, 'series':'fixture'}}):
                with self.assertRaisesRegex(ValueError, 'native HDFS dataset'):
                    stages.workload_config(root, site, root, 'fixture', root, args, {})
                site['hdfs_dataset'] = {'prefix':'hdfs://authority/benchmarks/'}
                config = stages.workload_config(root, site, root, 'fixture', root, args, {})
            deployment = object.__new__(stages.Deployment)
            deployment.site, deployment.directory, deployment.base = site, root, '/work'
            deployment.run_id = 'fixture'
            deployment.remote, deployment.docker, deployment.wait = Mock(), Mock(), Mock()
            deployment.start_compute = Mock(return_value=['control'])
            deployment.install(config)
            env = deployment.start_compute.call_args.args[2]
            self.assertEqual(env['LEMO_STORAGE_RESULT_ROOT_URI'], 'hdfs://authority/lemo/nightly/fixture/results')
            self.assertNotIn('LEMO_STORAGE_RESULT_MODE', env)
            self.assertEqual(env['LEMO_STORAGE_HDFS_RESULT_WRITE_BACKEND'], 'native')
            self.assertEqual(env['LEMO_STORAGE_HDFS_READ_BACKEND'], 'libhdfspp')
            self.assertEqual(env['LEMO_QUERY_RESULT_ARCHIVE_RETENTION_MS'], '5000')
            deployment.remote.run.side_effect = ['pending.pb', '']
            with patch('nightly_remote.time.sleep') as sleep:
                deployment.wait_result_cleanup()
                sleep.assert_called_once()
            self.assertEqual(read(root/'result-cleanup.json')['checked_directories'], 1)
            deployment.remote.run.side_effect = ['pending.pb']
            with patch('nightly_remote.time.monotonic', side_effect=[0, 61]), self.assertRaisesRegex(
                    RuntimeError, 'did not drain'):
                deployment.wait_result_cleanup()
            self.assertEqual(read(root/'result-cleanup.json')['status'], 'pending')

    def test_native_result_cleanup_preserves_workload_failure_and_checks_client_exit(self):
        for marker, expected in (('/work/lemo-client-exited', 'drained'), ('', 'unknown')):
            with self.subTest(status=expected), tempfile.TemporaryDirectory() as tmp:
                root = Path(tmp)
                deployment = object.__new__(stages.Deployment)
                deployment.runtime = {'workload':['owned'], 'mounts':[]}
                deployment.directory, deployment.base, deployment.run_id = root, '/work', 'fixture'
                deployment.site = {'hdfs_dataset':{'prefix':'hdfs://authority/data/'},
                                   'resources':{'worker_cpus':['1']}}
                deployment.remote, deployment.wait = Mock(), Mock(side_effect=RuntimeError('client failed'))
                deployment.remote.run.side_effect = ['', marker, '']
                config = {'mode':'lemo-trace', 'rounds':[0], 'native_hdfs_results':True}
                with patch('nightly_remote.time.monotonic', side_effect=[0, 61]), self.assertRaisesRegex(
                        RuntimeError, 'client failed'):
                    deployment.execute(config)
                evidence = read(root/'result-cleanup.json')
                self.assertEqual(evidence['status'], expected)
                self.assertEqual(evidence['root_uri'], 'hdfs://authority/lemo/nightly/fixture/results')
                self.assertIn('lemo-client-exited', deployment.remote.run.call_args_list[1].args[0])
                if not marker:
                    self.assertIn('recovery', evidence)
                    self.assertNotIn('pending_records', evidence)
                    self.assertEqual(deployment.remote.run.call_count, 2)

    def test_base_cbo_requires_trace_installation(self):
        from run_tests import main
        for selection in (['--nightly', '--deploy-only'], ['--tpcds-lemo-once', '--deploy-only'],
                          ['--tpcds-trace', '2', '--nightly-deployment', 'fixture']):
            with self.subTest(selection=selection), contextlib.redirect_stderr(io.StringIO()) as errors:
                self.assertEqual(main([*selection, '--trace-cbo', 'off']), 2)
                self.assertIn('--trace-cbo', errors.getvalue())

    def test_trace_rounds_fix_one_installed_session(self):
        with tempfile.TemporaryDirectory() as temp:
            root=Path(temp);package=root/'package';package.mkdir()
            write(package/'nightly-config.json', {'source_sha256':'fixed', 'build_type':'Release'})
            write(package/'build-workspace.json', {'image':'build'})
            site={'images':{'build':'build'}, '_allocation':{}, 'resources':{'worker_cpus':['1','2']}}
            args=parser().parse_args(['--tpcds-trace','2','--trace-rounds','3','--trace-skip-oracle'])
            base={'nightly':{'resources':{}, 'environment':{}, 'series':'fixture'}}
            with patch.object(stages,'make_config',return_value=base):
                config=stages.workload_config(root,site,root,'fixture',package,args,{})
            self.assertEqual(config['rounds'],[0,1,2])
            self.assertEqual(config['engines'],['lemo'])
            self.assertTrue(config['trace_skip_oracle'])
            self.assertNotIn('trace_cbo', config)
            for mode in ('on', 'off'):
                args = parser().parse_args(['--deploy-only', '--tpcds-trace', '2', '--trace-cbo', mode])
                with patch.object(stages, 'make_config', return_value={'nightly': {
                        'resources': {}, 'environment': {}, 'series': 'fixture'}}):
                    config = stages.workload_config(root, site, root, 'fixture', package, args, {})
                self.assertEqual(config['trace_cbo'], mode)
                self.assertEqual(config['nightly']['series'], 'fixture-trace-cbo-' + mode)
                self.assertNotIn('cbo_join_reorder', config)

    def test_trace_execution_advances_rounds_without_installing_again(self):
        from nightly_remote import Deployment
        with tempfile.TemporaryDirectory() as temp:
            deployment=Deployment.__new__(Deployment)
            deployment.runtime={'workload':['control','worker'], 'mounts':[]}
            deployment.site={'resources':{}, 'images':{}}
            deployment.base='/remote/fixture';deployment.directory=Path(temp)
            deployment.remote=Mock();deployment.remote.run.return_value=b'archive'
            deployment.docker=Mock();deployment.wait=Mock()
            config={'mode':'lemo-trace','rounds':[0,1,2],'trace_skip_oracle':True}
            with patch('nightly_remote.extract_evidence'), patch('nightly_compare.assemble_lemo_once'):
                deployment.execute(config)
            self.assertEqual([x.args[0] for x in deployment.wait.call_args_list],
                             ['lemo-round0.done','lemo-round1.done','lemo-round2.done'])
            self.assertEqual(deployment.docker.call_args_list,
                             [unittest.mock.call('stop','--time','30','control'),
                              unittest.mock.call('stop','--time','30','worker')])

    def test_trace_round_results_are_preserved_independently(self):
        from nightly_compare import assemble_lemo_once
        from tpcds_trace import render_trace
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp);(root/'results').mkdir()
            for round_id in range(3):
                write(root/('results/q2-r%d-timing.json' % round_id),
                      {'status':'succeeded', 'seconds':round_id+1, 'query_id':'query-%d' % round_id})
                write(root/('results/q2-r%d-explain.json' % round_id),
                      {'status':'failed', 'errors':['diagnostic-%d' % round_id]})
            config = {'mode':'lemo-trace', 'trace_skip_oracle':True, 'queries':[2], 'trace_cbo':'off',
                      'rounds':[0,1,2], 'main_commit':'fixture', 'source_sha256':'fixture'}
            report = assemble_lemo_once(root, config)
            self.assertEqual(report['rounds'], [0,1,2])
            self.assertEqual(report['succeeded'], 3)
            self.assertEqual([x['lemo']['seconds'] for x in report['queries']], [1,2,3])
            trace = render_trace(root)
            self.assertEqual(trace['trace_cbo'], 'off')
            self.assertIn('Master base CBO off', (root/'nightly.html').read_text())
            self.assertEqual([x['round'] for x in trace['queries']], [0,1,2])
            self.assertEqual([x['explain_diagnostic_failure']['errors'] for x in trace['queries']],
                             [['diagnostic-0'],['diagnostic-1'],['diagnostic-2']])
            self.assertIn('Q2 R2', (root/'nightly.html').read_text())

    def test_snapshot_uses_pinned_git_if_host_has_no_git(self):
        from nightly_remote import snapshot_build_source
        for remote_head in ('a'*40, 'b'*40, ''):
            with self.subTest(remote_head=remote_head), tempfile.TemporaryDirectory() as temp:
                root=Path(temp);remote=Mock();remote.run.side_effect=['{}', '', remote_head]
                site={'remote_parent':'/remote', 'images':{'build':'sha256:fixed'}}
                with patch('nightly_remote.subprocess.check_output', return_value='a'*40), \
                     patch('nightly_remote.snapshot', return_value='source') as snapshot:
                    snapshot_build_source(root,root,remote,site)
                command=remote.run.call_args.args[0]
                self.assertIn('--read-only',command);self.assertIn('none',command)
                self.assertIn('sha256:fixed',command)
                self.assertEqual(snapshot.call_args.kwargs['include_bundle'], remote_head!='a'*40)

    def test_upload_timeout_uses_site_budget_and_propagates_failure(self):
        from nightly_remote import Remote
        with tempfile.TemporaryDirectory() as temp:
            source = Path(temp) / 'source.bundle';source.write_bytes(b'fixture')
            remote = Remote.__new__(Remote)
            remote.prefix = [];remote.options = [];remote.target = 'fixture'
            remote.environment = {};remote.site = {}
            with patch('subprocess.run') as run:
                remote.upload(source, '/fixture/source.bundle')
                self.assertEqual(run.call_args.kwargs['timeout'], 300)
                remote.site['upload_timeout_seconds'] = 1200
                remote.upload(source, '/fixture/source.bundle')
                self.assertEqual(run.call_args.kwargs['timeout'], 1200)
                self.assertTrue(run.call_args.kwargs['check'])
                run.side_effect = subprocess.TimeoutExpired('ssh', 1200)
                with self.assertRaises(subprocess.TimeoutExpired):
                    remote.upload(source, '/fixture/source.bundle')

    def test_upload_receiver_finishes_on_exact_size_and_rejects_short_input(self):
        from nightly_remote import Remote
        import shlex
        with tempfile.TemporaryDirectory() as temp:
            source = Path(temp) / 'fixture'
            source.write_bytes(b'payload')
            target = Path(temp) / "target with 'quotes'"
            remote = Remote.__new__(Remote)
            remote.prefix, remote.options, remote.target, remote.environment, remote.site = [], [], 'fixture', {}, {}
            with patch('subprocess.run') as call:
                remote.upload(source, target)
            receive = shlex.split(call.call_args.args[0][-1])
            self.assertNotEqual(subprocess.run(receive, input=b'short').returncode, 0)
            with subprocess.Popen(receive, stdin=subprocess.PIPE) as receiver:
                receiver.stdin.write(b'payload')
                receiver.stdin.flush()
                self.assertEqual(receiver.wait(timeout=5), 0)
            self.assertEqual(target.read_bytes(), b'payload')

    def test_upload_blocks_match_or_stop_on_changed_destination(self):
        from nightly_remote import Remote
        import shlex
        with tempfile.TemporaryDirectory() as temp:
            source = Path(temp) / 'source'
            source.write_bytes(b'x' * (16 * 1024 * 1024) + b'tail')
            target = Path(temp) / 'target'
            remote = Remote.__new__(Remote)
            remote.prefix, remote.options, remote.target, remote.environment, remote.site = [], [], 'fixture', {}, {}
            execute = subprocess.run
            for corrupt in (False, True):
                commands = []
                def receive(command, **kwargs):
                    if commands and corrupt:
                        target.write_bytes(b'changed')
                    commands.append(command[-1])
                    return execute(shlex.split(command[-1]), **kwargs)
                with patch('subprocess.run', new=receive):
                    if corrupt:
                        with self.assertRaisesRegex(RuntimeError, 'upload failed at 16777216'):
                            remote.upload(source, target)
                        self.assertEqual(target.read_bytes(), b'changed')
                    else:
                        remote.upload(source, target)
                        self.assertEqual(target.read_bytes(), source.read_bytes())
                self.assertEqual(len(commands), 2)

    def test_upload_timeout_site_rejects_invalid_budgets(self):
        from nightly_remote import site_config, ROOT
        site = json.loads((ROOT / 'scripts/nightly/site.json').read_text())
        with tempfile.TemporaryDirectory() as temp:
            path = Path(temp) / 'site.json'
            for value in (0, -1, True, '1200'):
                site['upload_timeout_seconds'] = value;path.write_text(json.dumps(site))
                with self.assertRaisesRegex(ValueError, 'upload_timeout_seconds'):
                    site_config(path)
            site['upload_timeout_seconds'] = 1200;path.write_text(json.dumps(site))
            self.assertEqual(site_config(path)['upload_timeout_seconds'], 1200)
            for value in (-1, False, '0', None):
                site['lemo_ready_timeout_seconds'] = value
                path.write_text(json.dumps(site))
                with self.assertRaisesRegex(ValueError, 'lemo_ready_timeout_seconds'):
                    site_config(path)
            site['lemo_ready_timeout_seconds'] = 0
            path.write_text(json.dumps(site))
            self.assertEqual(site_config(path)['lemo_ready_timeout_seconds'], 0)

    def test_cpu_profile_passes_the_installed_round_budget(self):
        import shlex
        from nightly.cpu_profile import CPUProfile
        for rounds, seconds in (([0],900),([0,1,2],2700)):
            with self.subTest(rounds=rounds), tempfile.TemporaryDirectory() as temp:
                deployment=Mock();deployment.directory=Path(temp)
                deployment.owned=['lemo-nightly-fixture-control'];deployment.run_id='fixture'
                deployment.remote.prefix=[];deployment.remote.options=[]
                deployment.remote.target='fixture';deployment.remote.environment={}
                deployment.base='/remote/fixture'
                process=Mock();process.stdout.readline.return_value=b'READY\n';process.wait.return_value=0
                with patch('subprocess.Popen',return_value=process) as launch, \
                     patch('select.select',return_value=([process.stdout],[],[])):
                    with CPUProfile(deployment,{'cpu_profile':True,'rounds':rounds}):pass
                self.assertEqual(shlex.split(launch.call_args.args[0][-1])[-1],str(seconds))

    def test_cpu_profile_requires_one_trace_query(self):
        from run_tests import main
        for selection in ([], ['--nightly'], ['--tpcds-trace', '2', '3']):
            with self.subTest(selection=selection), contextlib.redirect_stderr(io.StringIO()):
                self.assertEqual(main(['--trace-cpu-profile', *selection]), 2)

    def test_cpu_profile_collector_checks_ownership_and_stops_only_profiler(self):
        from nightly.cpu_profile import COLLECTOR
        import signal
        for owner in ('fixture', 'foreign'):
            with self.subTest(owner=owner), tempfile.TemporaryDirectory() as temp:
                base = Path(temp);(base / 'results').mkdir()
                info = {'Id': 'container-id', 'Config': {'Labels': {'lemo.nightly': owner}},
                        'State': {'Running': True, 'Pid': 42}}
                record = Mock();record.poll.side_effect = [None] + [0]*8;record.returncode = 0
                decoder = Mock();decoder.poll.return_value = 0;decoder.returncode = 0
                with patch.object(sys, 'argv', ['collector', temp, 'control', 'fixture', '2700']), \
                     patch('subprocess.check_output', side_effect=[json.dumps([info]).encode(), b'perf fixture']), \
                     patch('subprocess.Popen', side_effect=[record, decoder]) as launch, \
                     patch('time.sleep'), \
                     patch('select.select', return_value=([sys.stdin], [], [])) as ready, \
                     contextlib.redirect_stdout(io.StringIO()):
                    if owner == 'foreign':
                        with self.assertRaisesRegex(RuntimeError, 'not this deployment'):
                            exec(COLLECTOR, {})
                        launch.assert_not_called()
                    else:
                        exec(COLLECTOR, {})
                        command = launch.call_args_list[0].args[0]
                        self.assertEqual(command[command.index('-p')+1], '42')
                        ready.assert_called_once_with([sys.stdin],[],[],2700)
                        record.send_signal.assert_called_once_with(signal.SIGINT)
                        record.kill.assert_not_called()
                        self.assertEqual(read(base / 'results/cpu-profile/profile.json')['status'], 'complete')

    def test_cpu_profile_timeout_kills_and_reaps_controller(self):
        from nightly.cpu_profile import CPUProfile
        for active_error in (None, RuntimeError):
            with self.subTest(active_error=active_error), tempfile.TemporaryDirectory() as temp:
                deployment = Mock();deployment.directory = Path(temp)
                profile = CPUProfile(deployment, {'cpu_profile': True})
                profile.process = Mock()
                profile.process.wait.side_effect = [subprocess.TimeoutExpired('ssh',45),
                    subprocess.TimeoutExpired('ssh',5), 0]
                if active_error:
                    self.assertFalse(profile.__exit__(active_error, None, None))
                else:
                    with self.assertRaisesRegex(RuntimeError, 'did not finish'):
                        profile.__exit__(None, None, None)
                profile.process.terminate.assert_called_once()
                profile.process.kill.assert_called_once()
                self.assertEqual(read(Path(temp)/'cpu-profile-controller.json')['status'], 'failed')

    def test_cpu_profile_decoder_deadline_reaps_owned_child(self):
        from nightly.cpu_profile import COLLECTOR
        import itertools
        with tempfile.TemporaryDirectory() as temp:
            base = Path(temp);(base / 'results').mkdir()
            info = {'Id': 'container-id', 'Config': {'Labels': {'lemo.nightly': 'fixture'}},
                    'State': {'Running': True, 'Pid': 42}}
            record = Mock();record.poll.side_effect = [None]+[0]*8;record.returncode = 0
            decoder = Mock();decoder.poll.return_value = None
            with patch.object(sys, 'argv', ['collector', temp, 'control', 'fixture']), \
                 patch('subprocess.check_output', side_effect=[json.dumps([info]).encode(), b'perf fixture']), \
                 patch('subprocess.Popen', side_effect=[record, decoder]), \
                 patch('time.sleep'), patch('time.time', side_effect=itertools.count(0, 10)), \
                 patch('select.select', return_value=([sys.stdin], [], [])), \
                 contextlib.redirect_stdout(io.StringIO()):
                with self.assertRaisesRegex(RuntimeError, 'child deadline'):
                    exec(COLLECTOR, {})
            decoder.terminate.assert_called_once()
            decoder.kill.assert_called_once()
            decoder.wait.assert_called_once()
            self.assertEqual(read(base/'results/cpu-profile/profile.json')['status'], 'failed')

    def test_disabled_cpu_profile_does_not_contact_remote(self):
        from nightly.cpu_profile import CPUProfile
        deployment = Mock()
        with CPUProfile(deployment, {}):
            pass
        self.assertEqual(deployment.mock_calls, [])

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

    def test_initial_materials_fail_closed_and_verify_before_publication(self):
        import tarfile
        with tempfile.TemporaryDirectory() as temp, patch.dict(os.environ, {'LEMO_DOWNLOADS_DIR': ''}):
            root = Path(temp).resolve()
            materials = root / 'downloads'
            (materials / 'python').mkdir(parents=True)
            (materials / 'README.md').write_text('fixture')
            (materials / 'python/requirements-cp312.txt').write_text('')
            (materials / 'input.tar').write_bytes(b'pinned')
            sha = hashlib.sha256(b'pinned').hexdigest()
            write(materials / 'manifest.json', {'format': 1, 'files': [
                {'name': 'input', 'path': 'downloads/input.tar', 'sha256': sha, 'size': 6}]})
            target = '/remote/lemo-downloads'
            site = {'remote_parent': '/remote', 'downloads_dir': target}
            remote = Mock()
            remote.run.side_effect = RuntimeError('materials already exist')
            with self.assertRaisesRegex(RuntimeError, 'already exist'):
                stages.initialize_downloads(root, site, remote, root)
            remote.upload.assert_not_called()
            staging = target + '.1234567890'
            def run(command, **kwargs):
                if command[0] == 'mktemp':
                    return staging
                if command[0] == 'sha256sum':
                    self.assertIn(sha + '  ' + staging + '/downloads/input.tar\n', kwargs['input'])
            def upload(archive, destination):
                self.assertEqual(destination, staging + '/materials.tar')
                with tarfile.open(archive) as bundle:
                    self.assertEqual(bundle.extractfile('input.tar').read(), b'pinned')
            remote.run.side_effect = run
            remote.upload.side_effect = upload
            stages.initialize_downloads(root, site, remote, root)
            commands = [call.args[0] for call in remote.run.call_args_list]
            self.assertEqual([cmd[0] for cmd in commands[-4:]], ['sha256sum', 'mv', 'test', 'rm'])
            self.assertEqual(commands[-3], ['mv', '-nT', '--', staging + '/downloads', target])
            self.assertEqual(read(root / 'downloads-initialized.json')['bytes'], 6)
            (materials / 'input.tar').write_bytes(b'bad')
            with self.assertRaisesRegex(OSError, 'checksum'):
                stages.initialize_downloads(root, site, remote, root)
            remote.upload.assert_called_once()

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

    def test_package_update_requires_explicit_package_and_existing_trace(self):
        from run_tests import main
        for extra in ([], ['--nightly', '--deploy-only'], ['--nightly', '--nightly-prepared', 'pkg'],
                      ['--nightly', '--deploy-only', '--nightly-prepared', 'pkg', '--worker-count', '1']):
            with self.subTest(extra=extra), contextlib.redirect_stderr(io.StringIO()) as errors:
                self.assertEqual(main(['--update-deployment', 'fixture', *extra]), 2)
                self.assertIn('--update-deployment', errors.getvalue())
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp).resolve()
            directory = self.installed(root)
            args = parser().parse_args(['--nightly', '--deploy-only', '--nightly-prepared', 'pkg',
                                        '--update-deployment', str(directory)])
            with self.assertRaisesRegex(ValueError, 'reusable trace'):
                stages.install_deploy(root, args)

    def test_package_update_reuses_tables_and_rolls_back_snapshot_change(self):
        from nightly import trace_update
        for changed in (False, True):
            with self.subTest(changed=changed), tempfile.TemporaryDirectory() as temp:
                root = Path(temp).resolve()
                directory = self.installed(root)
                old = ['lemo-nightly-fixture-control']
                previous = root / 'old'
                write(directory / 'package-update.json', {'package': 'prior'})
                saved = read(directory / 'deployment.json')
                saved.update(package=str(previous), runtime={'workload': old})
                write(directory / 'deployment.json', saved)
                config = {'mode': 'lemo-trace', 'reusable_trace': True, 'source_sha256': 'old'}
                write(directory / 'nightly-config.json', config)
                write(directory / 'run.json', {'manifest': {'tables': [{'name': 'items'}]}})
                args = parser().parse_args(['--nightly', '--deploy-only', '--nightly-prepared', 'new',
                                            '--update-deployment', str(directory)])
                deployment = Mock(directory=directory, run_id='fixture', base='/fixture', owned=[])
                def launch(instances, env, prefix):
                    deployment.owned.append('lemo-nightly-fixture-' + prefix + 'control')
                    return deployment.owned.copy()
                deployment.launch_compute.side_effect = launch
                info = {'State': {'Running': True}, 'Mounts': [
                    {'Destination': '/work' + suffix, 'Source': '/remote/package' + suffix if suffix else '/fixture'}
                    for suffix in ('', '/release', '/source')]}
                inputs = ([('control',)], {}, [], dict(config, source_sha256='new'), {'new': 'hash'}, {'old': 'hash'})
                before = {'items': 'unchanged'}
                after = {'items': 'other'} if changed else before
                with patch.object(stages, 'prepared_input', return_value=(root / 'new', {'remote': '/new'})), \
                     patch.object(stages, 'Deployment', return_value=deployment), \
                     patch.object(stages, 'ResourceLease') as lease, patch.object(stages, 'verify_package'), \
                     patch.object(stages, 'read_container', return_value=info), \
                     patch.object(trace_update, 'check_inputs', return_value=inputs), \
                     patch.object(trace_update, 'service', side_effect=[before, None, after, None, before]):
                    if changed:
                        with self.assertRaisesRegex(RuntimeError, 'snapshot changed'):
                            stages.install_deploy(root, args)
                        self.assertEqual(read(directory / 'deployment.json'), saved)
                        self.assertEqual(read(directory / 'nightly-config.json'), config)
                        self.assertEqual(read(directory / 'source-manifest.json'), {'old': 'hash'})
                        self.assertEqual(read(directory / 'package-update.json'), {'package': 'prior'})
                        deployment.cleanup.assert_called_once_with()
                    else:
                        self.assertEqual(stages.install_deploy(root, args), directory)
                        result = read(directory / 'deployment.json')
                        self.assertEqual(result['runtime']['workload'], deployment.owned)
                        self.assertEqual(result['prepared_base'], '/new')
                        self.assertEqual(read(directory / 'source-manifest.json'), {'new': 'hash'})
                        self.assertEqual(read(directory / 'package-update.json')['after'], before)
                        deployment.cleanup.assert_called_once_with(old)
                    deployment.install.assert_not_called()
                    lease.return_value.close.assert_called_once_with(handoff=True)
                    self.assertTrue(lease.return_value.request['resume'])

    def test_trace_restart_preserves_pg_rpc_timeout_and_storage_backend(self):
        from nightly.trace_update import service
        from nightly_remote import Deployment
        with tempfile.TemporaryDirectory() as temp:
            directory = Path(temp)
            path = directory / 'instances/control/master/conf/master.conf'
            path.parent.mkdir(parents=True)
            write(path, {'environment': {'LEMO_FRONTEND_PG_RPC_TIMEOUT_MS': '360000',
                                         'LEMO_STORAGE_HDFS_TABLE_WRITE_BACKEND': 'native'}})
            with patch('nightly_remote.Remote'):
                deployment = Deployment({'remote_parent': '/fixture'}, directory, 'fixture')
                deployment.remote.run.return_value = '{}'
                for control in ('updated-control', 'rollback-control'):
                    service(deployment, control, 'restart')
                    args = deployment.remote.run.call_args.args[0]
                    self.assertEqual(args[3:-4], ['-e', 'LEMO_FRONTEND_PG_RPC_TIMEOUT_MS=360000',
                                                 '-e', 'LEMO_STORAGE_HDFS_TABLE_WRITE_BACKEND=native'])
                    self.assertEqual(args[-4:], [control, 'python3', '-', 'restart'])

    def test_package_update_refreshes_module_receipt_before_rebuild(self):
        from nightly.trace_services import refresh_module
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            module = root / 'tmp/modules/lemo_pg.so'
            (root / 'conf').mkdir()
            (root / 'lib').mkdir()
            source = root / 'lib/lemo_pg.so'
            source.write_bytes(b'new')
            write(root / 'conf/frontend.json', {'portal_abi': 2, 'module': str(module), 'source': str(source)})
            refresh_module(root, root)
            self.assertFalse(module.exists())
            self.assertEqual(read(root / 'conf/frontend.json')['module_sha256'], hashlib.sha256(b'new').hexdigest())

    def test_pipeline_passes_exact_stage_outputs_and_can_skip_build(self):
        root = Path('/fixture')
        for prepared in (None, Path('/existing')):
            args = parser().parse_args(['--deploy-only', '--nightly-pipeline', '--tpcds-trace', '64'])
            args.nightly_prepared = prepared
            with patch.object(stages, 'build_package', return_value=Path('/built')) as build, \
                 patch.object(stages, 'install_deploy', return_value=Path('/installed')) as install, \
                 patch.object(stages, 'test_deployment') as execute:
                stages.run_pipeline(root, args)
                self.assertEqual(build.call_count, int(prepared is None))
                self.assertEqual(install.call_args.args[1].nightly_prepared, prepared or Path('/built'))
                submitted = execute.call_args.args[1]
                self.assertEqual(submitted.nightly_deployment, Path('/installed'))
                self.assertEqual(submitted.tpcds_trace, [64])
                self.assertFalse(submitted.submit_only)

    def test_pipeline_rejects_ignored_options_before_installation(self):
        from run_tests import main
        for flags in (['--build-type', 'Debug'], ['--optimization', 'O0'], ['--spark-baseline', 'unused']):
            with self.subTest(flags=flags), patch.object(stages, 'install_deploy') as install, \
                 contextlib.redirect_stderr(io.StringIO()), patch.dict(os.environ, LEMO_TPCDS_REMOTE_CONFIG=''):
                self.assertEqual(main(['--nightly', '--deploy-only', '--nightly-pipeline',
                                       '--nightly-prepared', '/fixture', *flags]), 2)
                install.assert_not_called()

    def test_pipeline_releases_unconsumed_installation_on_submission_error(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp).resolve()
            directory = self.installed(root)
            args = parser().parse_args(['--nightly', '--deploy-only', '--nightly-pipeline',
                                        '--nightly-prepared', '/fixture'])
            with patch.object(stages, 'install_deploy', return_value=directory), \
                 patch.object(stages, 'Deployment') as create, patch.object(stages, 'ResourceLease'):
                create.return_value.cleanup.return_value = True
                with self.assertRaisesRegex(ValueError, 'test mode differs'):
                    stages.run_pipeline(root, args)
                create.return_value.cleanup.assert_called_once()
                create.return_value.execute.assert_not_called()
                self.assertEqual(read(directory / 'deployment.json')['status'], 'released')

    def test_script_entrypoints_select_only_the_requested_stages(self):
        import runpy
        for script, flags, stage in (
            ('run_nightly', ['--tpcds-trace', '64'], 'run_pipeline'),
            ('submit_tests', ['--tpcds-trace', '64', '--nightly-deployment', '/fixture'], 'test_deployment'),
            ('cleanup_deployment', ['--nightly-deployment', '/fixture'], 'test_deployment'),
        ):
            path = Path(__file__).with_name(script + '.py')
            with self.subTest(script=script), patch.object(sys, 'argv', [str(path), *flags]), \
                 patch.object(stages, stage) as call, patch.dict(os.environ, LEMO_TPCDS_REMOTE_CONFIG=''), \
                 self.assertRaises(SystemExit) as result:
                runpy.run_path(str(path), run_name='__main__')
            self.assertEqual(result.exception.code, 0)
            call.assert_called_once()
            args = call.call_args.args[1]
            self.assertEqual(args.cleanup_deployment, script == 'cleanup_deployment')
            self.assertEqual(args.submit_only, script == 'submit_tests')
            self.assertEqual(args.tpcds_trace, None if script == 'cleanup_deployment' else [64])

    def test_retained_hdfs_failure_checks_submission_exit_and_original_worker_journals(self):
        with tempfile.TemporaryDirectory() as tmp:
            deployment = object.__new__(stages.Deployment)
            deployment.directory = Path(tmp) / 'submission'
            deployment.directory.mkdir()
            deployment.base, deployment.run_id = '/work', 'fixture'
            deployment.site = {'hdfs_dataset': {'prefix': 'hdfs://authority/data/'},
                               'resources': {'worker_cpus': ['1']}}
            deployment.runtime = {'workload': ['control'], 'mounts': []}
            deployment.docker = Mock(side_effect=RuntimeError('submission failed'))
            deployment.remote = Mock()
            deployment.remote.run.return_value = ''
            def run(command, **kwargs):
                if command[0] == 'find' and 'lemo-client-exited' in command:
                    self.assertEqual(command[1], '/work/submissions/submission/results')
                    return 'lemo-client-exited'
                return ''
            deployment.remote.run.side_effect = run
            with self.assertRaisesRegex(RuntimeError, 'submission failed'):
                deployment.submit_trace({'mode': 'lemo-trace', 'rounds': [0], 'native_hdfs_results': True})
            self.assertEqual(deployment.base, '/work')
            self.assertEqual(deployment.remote.run.call_args.args[0][1],
                             '/work/instances/control/metadata/data/result-journals')
            self.assertEqual(read(deployment.directory / 'result-cleanup.json')['status'], 'drained')

    def test_trace_submission_runs_client_and_releases_only_oracle(self):
        from nightly_remote import Deployment
        with tempfile.TemporaryDirectory() as temp:
            deployment = Deployment.__new__(Deployment)
            deployment.directory = Path(temp) / 'submission'
            deployment.directory.mkdir()
            deployment.base = '/remote/session'
            deployment.runtime = {'workload': ['control', 'worker'], 'mounts': [[deployment.base, '/work', False]]}
            deployment.site = {'resources': {'spark_worker_cpus': '1-2'}, 'images': {'lemo': 'runtime'},
                               'oracle_python': '/oracle'}
            deployment.remote = Mock()
            deployment.remote.run.side_effect = lambda cmd, **kw: b'archive' if cmd[0] == 'tar' else '123.00'
            deployment.docker = Mock(return_value='trace')
            deployment.wait = Mock()
            deployment.cleanup = Mock(return_value=True)
            deployment.owned = ['control', 'worker']
            def launch(*args):
                self.assertIn(('/remote/session/submissions/submission', '/work', False), args[5])
                deployment.owned.append('oracle')
                return 'oracle'
            deployment.launch = launch
            with patch('nightly_remote.extract_evidence'), patch('nightly_compare.assemble_lemo_once'):
                deployment.submit_trace({'mode': 'lemo-trace', 'rounds': [0]})
            self.assertEqual(deployment.base, '/remote/session')
            self.assertEqual(deployment.owned, ['control', 'worker'])
            self.assertEqual([call.args[0] for call in deployment.docker.call_args_list], ['exec', 'logs', 'logs'])
            deployment.cleanup.assert_called_once_with(['oracle'])
            self.assertEqual(deployment.wait.call_args.args[0], 'oracle.done')

    def test_submit_and_release_are_independent(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp).resolve()
            directory = self.installed(root)
            submit = parser().parse_args(['--tpcds-lemo-once', '--submit-only', '--nightly-deployment', str(directory)])
            cleanup = parser().parse_args(['--nightly', '--cleanup-deployment', '--nightly-deployment', str(directory)])
            with patch.object(stages, 'Deployment') as create, patch.object(stages, 'ResourceLease') as lease, \
                 patch.object(stages, 'read_container', return_value={'State': {'Running': True}}):
                deployment = create.return_value
                deployment.cleanup.return_value = True
                stages.test_deployment(root, submit)
                deployment.cleanup.assert_not_called()
                lease.return_value.close.assert_called_once_with(handoff=True)
                with self.assertRaisesRegex(ValueError, 'already been consumed'):
                    stages.test_deployment(root, submit)
                stages.test_deployment(root, cleanup)
                deployment.execute.assert_called_once()
                deployment.cleanup.assert_called_once()
                self.assertEqual(read(directory / 'deployment.json')['status'], 'released')

    def test_repeated_trace_submissions_keep_services_and_separate_evidence(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp).resolve()
            directory = self.installed(root)
            write(directory / 'nightly-config.json', {'mode': 'lemo-trace', 'queries': [64], 'reusable_trace': True})
            for name in ('source-manifest.json', 'resource-allocation.json', 'run.json'):
                write(directory / name, {})
            with patch.object(stages, 'Deployment') as create, patch.object(stages, 'ResourceLease') as lease, \
                 patch.object(stages, 'read_container', return_value={'State': {'Running': True}}), \
                 patch('nightly.resource_sampling.ResourceSampling'), patch('tpcds_trace.render_trace'):
                deployment = create.return_value
                outputs = []
                for q in (64, 39, 64):
                    args = parser().parse_args(['--submit-only', '--tpcds-trace', str(q), '--nightly-deployment', str(directory)])
                    outputs.append(stages.test_deployment(root, args))
                    self.assertEqual(read(directory / 'deployment.json')['status'], 'installed')
                self.assertEqual(len(set(outputs)), 3)
                self.assertEqual([read(d / 'run.json')['queries'] for d in outputs], [[64], [39], [64]])
                self.assertEqual(deployment.submit_trace.call_count, 3)
                deployment.install.assert_not_called()
                deployment.cleanup.assert_not_called()
                self.assertEqual(lease.return_value.close.call_count, 3)
                deployment.submit_trace.side_effect = RuntimeError('client failed')
                deployment.cleanup.return_value = True
                with self.assertRaisesRegex(RuntimeError, 'client failed'):
                    stages.test_deployment(root, args)
                deployment.cleanup.assert_called_once()
                self.assertEqual(read(directory / 'deployment.json')['status'], 'failed')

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

    def test_installed_mode_controls_cleanup_log_retention(self):
        from nightly_remote import Deployment
        for mode in ('lemo-trace', 'lemo-single-round', None):
            for failed in (False, True):
                with self.subTest(mode=mode, failed=failed), tempfile.TemporaryDirectory() as temp:
                    root = Path(temp).resolve()
                    directory = self.installed(root)
                    write(directory / 'nightly-config.json', {'mode': mode, 'queries': [2]})
                    selection = ['--tpcds-trace', '2'] if mode == 'lemo-trace' else [
                        '--tpcds-lemo-once' if mode else '--nightly']
                    args = parser().parse_args([*selection, '--nightly-deployment', str(directory)])
                    deployment = Mock(spec=Deployment)
                    deployment.directory, deployment.run_id = directory, 'fixture'
                    deployment.remote = Mock()
                    deployment.docker.side_effect = [
                        json.dumps([{'Config': {'Labels': {'lemo.nightly': 'fixture'}}}]),
                        'retained log', '']
                    deployment.cleanup.side_effect = lambda: Deployment.cleanup(deployment)
                    if failed:
                        deployment.execute.side_effect = RuntimeError('query failed')
                    with patch.object(stages, 'Deployment', return_value=deployment), \
                         patch.object(stages, 'ResourceLease', return_value=Mock()), \
                         patch.object(stages, 'read_container', return_value={'State': {'Running': True}}), \
                         patch('nightly.resource_sampling.ResourceSampling'), \
                         patch('tpcds_trace.render_trace'):
                        if failed:
                            with self.assertRaisesRegex(RuntimeError, 'query failed'):
                                stages.test_deployment(root, args)
                        else:
                            stages.test_deployment(root, args)
                    log_args = ('logs', 'lemo-nightly-fixture-control') if mode == 'lemo-trace' else (
                        'logs', '--tail', '1000', 'lemo-nightly-fixture-control')
                    deployment.docker.assert_any_call(*log_args)
                    self.assertEqual((directory / 'lemo-nightly-fixture-control.log').read_text(), 'retained log')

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

    def test_install_rejects_unverified_jar_before_hdfs_verifier(self):
        args = parser().parse_args(['--nightly', '--deploy-only'])
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            site = {'host': 'fixture', '_allocation': {}}
            state = {'host': 'fixture', 'remote': '/package'}
            lease = Mock()
            lease.acquire.return_value = site
            with patch.object(stages, 'options', return_value=site), \
                 patch.object(stages, 'prepared_input', return_value=(root, state)), \
                 patch.object(stages, 'Deployment') as deployment, \
                 patch.object(stages, 'ResourceLease', return_value=lease), \
                 patch.object(stages, 'verify_package', side_effect=RuntimeError('bad jar')), \
                 patch('nightly_remote.preflight') as preflight:
                with self.assertRaisesRegex(RuntimeError, 'bad jar'):
                    stages.install_deploy(root, args)
            preflight.assert_not_called()
            deployment.return_value.cleanup.assert_called_once_with()
            lease.close.assert_called_once_with()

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
