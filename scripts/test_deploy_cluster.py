"""Deployment boundary fixtures: no SSH, Docker, services or dependency downloads."""
from contextlib import redirect_stdout
import copy
import io
import json
import os
from pathlib import Path
import platform
import subprocess
import sys
import tarfile
import shutil
import tempfile
import unittest
from types import SimpleNamespace
from unittest.mock import patch

import deploy_cluster as deploy
import run_tests as runner
from start_role import launch_spec

ROOT = Path(__file__).resolve().parents[1]


class DeploymentContracts(unittest.TestCase):
    def test_pack_checks_component_identity_and_bytes(self):
        import native_package
        from cache_test_fixtures import install_component
        for name in ('pg', 'duckdb'):
            with self.subTest(component=name), tempfile.TemporaryDirectory() as tmp:
                directory = Path(tmp)
                install_component(directory, name)
                binary = directory / 'library.so'
                binary.write_bytes(b'original')
                expected = {'format': 1, 'component': name, 'layout': 1,
                            'inputs': {'toolchain': 'fixture'}}
                native_package.seal(directory, expected)
                with patch('component_package.identity', return_value=expected) as identity:
                    self.assertTrue(deploy.verify_native_dependency(ROOT, directory, name, 'Release'))
                    identity.assert_called_once_with(ROOT, name, 'Release')
                with patch('component_package.identity', return_value=dict(expected, layout=2)):
                    self.assertFalse(deploy.verify_native_dependency(ROOT, directory, name, 'Release'))
                binary.chmod(0o644)
                binary.write_bytes(b'changed')
                binary.chmod(0o444)
                with patch('component_package.identity', return_value=expected):
                    self.assertFalse(deploy.verify_native_dependency(ROOT, directory, name, 'Release'))

    def test_pack_preserves_legacy_dependency_validation(self):
        for name in ('pg', 'duckdb'):
            with self.subTest(component=name), tempfile.TemporaryDirectory() as tmp:
                directory = Path(tmp)
                with patch('test_environment.verify_' + name, return_value=False) as verify:
                    self.assertFalse(deploy.verify_native_dependency(ROOT, directory, name, 'Release'))
                    verify.assert_called_once_with(ROOT, directory)

    def duckdb_config(self):
        return deploy.load_config(ROOT / 'examples/deployment/cluster.json')

    def config(self):
        # Previous version-2 deployments must keep the original PG/Web layout.
        config = self.duckdb_config()
        del config['duckdb_frontend']
        return dict(config, pg_port=55589, console_port=18765)

    def test_duckdb_pool_plan_and_rejection_before_remote_access(self):
        config = self.duckdb_config()
        pool = config['duckdb_frontend']
        replica = pool['replicas'][0]
        self.assertIsNone(config['pg_port'])
        self.assertIsNone(config['console_port'])
        with tempfile.TemporaryDirectory() as tmp, patch.object(deploy, 'ssh') as ssh:
            path = Path(tmp) / 'cluster.json'
            path.write_text(json.dumps(config))
            stdout = io.StringIO()
            with redirect_stdout(stdout), patch.object(sys, 'argv', ['deploy_cluster.py', 'plan', '--config', str(path)]):
                deploy.main()
            self.assertEqual(json.loads(stdout.getvalue())['duckdb_frontend_endpoints'],
                             ['192.0.2.10:19094', '192.0.2.11:19094'])
            for change in ({'replicas': []}, {'replicas': [replica, replica]}, {'replicas': [replica] * 17},
                           {'replicas': [dict(replica, host='unconfigured')]},
                           {'replicas': [dict(replica, cpus='')]},
                           {'replicas': [dict(replica, container_memory_bytes=True)]},
                           {'port': config['master_port']}, {'port': 65536}, {'managed_schema': 'private'}):
                path.write_text(json.dumps(dict(config, duckdb_frontend=dict(pool, **change))))
                with self.subTest(change=change), self.assertRaises(ValueError):
                    deploy.load_config(path)
            for invalid in (dict(self.config(), pg_port=None, console_port=None),
                            dict(config, catalog_endpoint='192.0.2.11:19094')):
                path.write_text(json.dumps(invalid))
                with self.assertRaises(ValueError):
                    deploy.load_config(path)
            for pg in (None, 55432):
                path.write_text(json.dumps(dict(config, pg_port=pg, console_port=18765)))
                loaded = deploy.load_config(path)
                settings = deploy.role_configuration(loaded, loaded['nodes'][0], 'console', 'meta:1')
                args, _ = launch_spec('console', settings)
                self.assertNotIn('--console-frontend-directory', args)
                self.assertEqual(args[args.index('--console-duckdb-endpoints') + 1],
                                 '192.0.2.10:19094,192.0.2.11:19094')
                self.assertIn(pool['managed_schema'] + '=' + config['managed_namespaces'][pool['managed_schema']], args)
            ssh.assert_not_called()

    def test_duckdb_replica_placement_budget_and_configuration_drift(self):
        config = self.duckdb_config()
        config['catalog_endpoint'] = 'catalog:19092'
        for node in config['nodes']:
            with self.subTest(host=node['host']), tempfile.TemporaryDirectory() as tmp:
                config['root'] = tmp
                root = Path(tmp)
                (root / 'deployment.json').write_text(json.dumps(config))
                release = root / 'releases/a'
                launcher = 'modules/application/runtime/start_role.py'
                (release / launcher).parent.mkdir(parents=True)
                (release / launcher).write_text('fixture')
                (release / 'manifest.json').write_text(json.dumps({
                    'machine': platform.machine(), 'files': {launcher: deploy.digest(release / launcher)}}))
                with patch.object(deploy.os, 'chown'), patch.object(deploy, 'wait_master'), \
                     patch.object(deploy, 'wait_frontend') as ready, \
                     patch.object(deploy.subprocess, 'run', return_value=subprocess.CompletedProcess([], 1)), \
                     patch.object(deploy, 'command') as run:
                    deploy.node_action(config, node, 'initialize', 'a')
                    run.assert_not_called()
                    deploy.node_action(config, node, 'check-start', 'a')
                    deploy.node_action(config, node, 'start', 'a')
                    commands = [call.args[0] for call in run.call_args_list]
                    expected = ['master', 'worker'] if node['host'] == config['control'] else ['worker']
                    target = root / 'state/instances/duckdb-frontend'
                    self.assertFalse((root / 'state/instances/frontend').exists())
                    if node == config['nodes'][2]:
                        ready.assert_not_called()
                        self.assertFalse(target.exists())
                        self.assertEqual([cmd[-1] for cmd in commands], expected)
                        continue
                    self.assertEqual([cmd[-1] for cmd in commands], expected + ['duckdb-frontend'])
                    ready.assert_called_once_with(config, node, release)
                    budget = next(r for r in config['duckdb_frontend']['replicas'] if r['host'] == node['host'])
                    cmd = commands[-1]
                    self.assertIn(f'type=bind,src={target},dst=/state/instances/duckdb-frontend', cmd)
                    self.assertEqual(cmd[cmd.index('--cpuset-cpus') + 1], budget['cpus'])
                    self.assertEqual(cmd[cmd.index('--memory') + 1], str(budget['container_memory_bytes']))
                    path = target / 'conf/duckdb-frontend.conf'
                    settings = json.loads(path.read_text())
                    args, env = launch_spec('duckdb-frontend', settings, Path('/release'))
                    self.assertEqual(env, {})
                    self.assertIn(node['host'] + ':19094', args)
                    self.assertIn('192.0.2.10:33190', args)
                    self.assertEqual(args[-2:], ['--frontend-duckdb-managed-schema', 'business'])
                    run.reset_mock()
                    path.write_text(json.dumps(dict(settings, frontend_duckdb_role='wrong')))
                    with self.assertRaisesRegex(ValueError, 'differs from deployment'):
                        deploy.node_action(config, node, 'check-start', 'a')
                    run.assert_not_called()

    def test_duckdb_web_configuration_is_pinned_to_the_deployed_pool(self):
        config = dict(self.duckdb_config(), console_port=18765)
        node = config['nodes'][0]
        metadata = deploy.catalog_endpoint(config, True)
        with tempfile.TemporaryDirectory() as tmp, patch.object(deploy.os, 'chown'):
            state = Path(tmp) / 'state'
            deploy.initialize_instances(config, node, Path('/release'), state, ['console'], metadata, 'a', {'files': {}})
            deploy.check_instances(state, ['console'], 'a', config, node)
            path = state / 'instances/console/conf/console.conf'
            settings = json.loads(path.read_text())
            self.assertNotIn('console_frontend_directory', settings)
            settings['console_duckdb_endpoints'] = 'another:1234'
            path.write_text(json.dumps(settings))
            with self.assertRaisesRegex(ValueError, 'console configuration differs'):
                deploy.check_instances(state, ['console'], 'a', config, node)

    def test_frontend_wait_requires_own_live_container_and_exact_banner(self):
        config = self.duckdb_config()
        node, release = config['nodes'][1], Path('/release')
        running = {'State': {'Running': True}}
        with patch.object(deploy, 'owned_container', return_value=running) as owned, \
             patch.object(deploy.time, 'sleep'), patch.object(deploy, 'output') as logs:
            logs.side_effect = ['duckdb-frontend=192.0.2.11:190940', 'duckdb-frontend=192.0.2.11:19094']
            deploy.wait_frontend(config, node, release)
            self.assertEqual(logs.call_count, 2)
            self.assertEqual(logs.call_args.args[0][-1], 'lemo-example-sf10-v1-duckdb-frontend')
            owned.assert_called_with(config, 'duckdb-frontend', release)
            owned.return_value = {'State': {'Running': False}}
            with self.assertRaisesRegex(ValueError, 'exited before listening'):
                deploy.wait_frontend(config, node, release)
            owned.return_value = running
            logs.side_effect = ['']
            with patch.object(deploy.time, 'monotonic', side_effect=[0, 31]), \
                 self.assertRaisesRegex(ValueError, 'did not listen'):
                deploy.wait_frontend(config, node, release)

    def test_duckdb_deployment_exports_client_pool_without_pg(self):
        config = self.duckdb_config()
        stdout = io.StringIO()
        with tempfile.NamedTemporaryFile() as bundle, redirect_stdout(stdout), \
             patch.object(deploy, 'load_config', return_value=config), \
             patch.object(deploy, 'stage'), patch.object(deploy, 'remote'), \
             patch.object(sys, 'argv', ['deploy_cluster.py', 'deploy', '--config', 'unused', '--bundle', bundle.name]):
            deploy.main()
        self.assertEqual(stdout.getvalue().splitlines(), [
            'Completed: deploy', 'export LEMO_FRONTEND_DUCKDB_ENDPOINTS=192.0.2.10:19094,192.0.2.11:19094'])

    def test_duckdb_only_binds_namespace_and_verifies_every_replica(self):
        config = self.duckdb_config()
        config['catalog_endpoint'] = 'catalog:19092'
        control = config['nodes'][0]
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            config['root'] = tmp
            (root / 'deployment.json').write_text(json.dumps(config))
            release = root / 'releases/a'
            release.mkdir(parents=True)
            (release / 'manifest.json').write_text(json.dumps({'machine': platform.machine(), 'files': {}}))
            queries = []
            def respond(argv, **kwargs):
                if 'metadata-namespace' in argv:
                    return ''
                if 'metadata-catalog' in argv:
                    return 'local internal'
                if 'cluster-members' in argv:
                    return 'members\n' + 'a b c addr alive\n' * 3
                self.assertEqual(argv[-3:], ['frontend', '-e', 'SELECT 40 + 2 AS answer'])
                queries.extend(a for a in argv if a.startswith('LEMO_FRONTEND_DUCKDB_ENDPOINTS='))
                return '42' if len(queries) == 1 else 'wrong'

            with patch.object(deploy, 'owned_container', return_value={'State': {'Running': True}}), \
                 patch.object(deploy, 'pg_sql') as pg, patch.object(deploy, 'command') as launch, \
                 patch.object(deploy, 'output', side_effect=respond) as output:
                deploy.node_action(config, control, 'bind', 'a')
                self.assertIn('create', output.call_args.args[0])
                with self.assertRaisesRegex(ValueError, '192.0.2.11:19094'):
                    deploy.node_action(config, control, 'verify', 'a')
                self.assertEqual(queries, ['LEMO_FRONTEND_DUCKDB_ENDPOINTS=192.0.2.10:19094',
                                           'LEMO_FRONTEND_DUCKDB_ENDPOINTS=192.0.2.11:19094'])
                pg.assert_not_called()
                launch.assert_not_called()

    def test_console_status_replaces_interrupted_publication_and_cleans_failed_write(self):
        with tempfile.TemporaryDirectory() as directory, patch.object(deploy.os, 'chown'):
            config = dict(self.config(), root=directory)
            runtime = Path(directory)/'state/instances/console/tmp'
            runtime.mkdir(parents=True)
            pending = runtime/'.console-deployment.json.pending'
            pending.write_text('partial')
            snapshot = runtime/'console-deployment.json'
            manifest = {'files': {}}
            deploy.write_console_status(config, 'release', manifest, 'startup', 'control')
            self.assertFalse(pending.exists())
            self.assertEqual(json.loads(snapshot.read_text())['phase'], 'startup')
            with patch.object(deploy.json, 'dump', side_effect=OSError('full')), self.assertRaises(OSError):
                deploy.write_console_status(config, 'release', manifest, 'failed', 'control')
            self.assertFalse(pending.exists())
            self.assertEqual(json.loads(snapshot.read_text())['phase'], 'startup')

    def test_frontend_init_consumes_one_password_from_stdin_without_master_file(self):
        import hashlib
        import pg_frontend
        config = self.config()
        with tempfile.TemporaryDirectory() as tmp:
            state = Path(tmp)
            with patch.object(deploy, 'command') as command:
                deploy.initialize_frontend(config, config['nodes'][0], '/release', state)
            argv = command.call_args.args[0]
            secret = command.call_args.kwargs['input']
            self.assertIn('-i', argv)
            self.assertEqual(argv[argv.index('--frontend-pg-password-file')+1], '/dev/stdin')
            self.assertNotIn(secret.decode().strip(), ' '.join(map(str, argv)))
            self.assertEqual(list(state.iterdir()), [])
            root = state/'pg'
            patch_file = ROOT/'patches/postgresql/0001-portal-engine.patch'
            (state/'portal-build.json').write_text(json.dumps({
                'portal_abi': 2, 'patch_sha256': hashlib.sha256(patch_file.read_bytes()).hexdigest()}))
            (state/'lemo_pg.so').write_bytes(b'fixture')
            args = argv[argv.index('python3')+1:]
            args = [str(arg).replace('/state/instances/frontend', str(root)).replace('/release/pg', tmp)
                    .replace('/release/lib/lemo_pg.so', str(state/'lemo_pg.so')) for arg in args]
            with patch.object(sys, 'argv', args), patch.object(sys, 'stdin', io.StringIO(secret.decode())), \
                 patch.object(pg_frontend, 'command', return_value='PostgreSQL 17.4'), \
                 patch.object(pg_frontend, 'require_unprivileged_user'):
                pg_frontend.main()
            saved = root/'conf/pg-password'
            self.assertTrue(saved.read_bytes() == secret)
            self.assertEqual(saved.stat().st_mode & 0o777, 0o600)
            self.assertFalse((state/'instances/master').exists())

    def test_default_master_consumes_only_metastore_namespace_locations(self):
        config = self.config()
        settings = deploy.role_configuration(config, config['nodes'][0], 'master', 'metadata:19092')
        args, _ = launch_spec('master', settings, Path('/release'))
        self.assertNotIn('master_shared_tables',settings)
        self.assertEqual(settings['master_managed_namespaces'], {'business': 'local.default'})
        self.assertIn('business=local.default', args)
        self.assertIn('metadata:19092', args)
        self.assertNotIn('--master-shared-table', args)
        for role in ('master', 'worker', 'metadata'):
            role_settings = deploy.role_configuration(config, config['nodes'][0], role, 'metadata:19092')
            _, env = launch_spec(role, role_settings, Path('/release'))
            for key, value in config['storage_environment'].items():
                self.assertEqual(env[key], value)
        settings['master_metadata_endpoint'] = None
        with self.assertRaisesRegex(ValueError, 'metastore endpoint'):
            launch_spec('master', settings, Path('/release'))

    def test_result_root_only_reaches_query_roles(self):
        config = self.config()
        storage = config['storage_environment']
        storage.update(LEMO_STORAGE_RESULT_ROOT_URI='hdfs://warehouse/exports',
                       LEMO_STORAGE_HDFS_RESULT_WRITE_BACKEND='native')
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / 'config.json'
            path.write_text(json.dumps(config))
            loaded = deploy.load_config(path)
            for role in ('master', 'worker', 'metadata'):
                settings = deploy.role_configuration(loaded, loaded['nodes'][0], role, 'metadata:19092')
                _, env = launch_spec(role, settings, Path('/release'))
                for key in ('LEMO_STORAGE_RESULT_ROOT_URI', 'LEMO_STORAGE_HDFS_RESULT_WRITE_BACKEND'):
                    self.assertEqual(env.get(key), None if role == 'metadata' else storage[key])
            for uri in ('hdfs://other/exports', 'hdfs://warehouse/lemo/results', 'hdfs://warehouse/lemo'):
                storage['LEMO_STORAGE_RESULT_ROOT_URI'] = uri
                path.write_text(json.dumps(config))
                with self.subTest(uri=uri), self.assertRaisesRegex(ValueError, 'result root'):
                    deploy.load_config(path)

    def test_bind_discovers_existing_tables_from_metastore_and_quotes_names(self):
        config = self.config()
        config['catalog_endpoint'] = 'metadata:19092'
        config['console_port'] = None
        table = "odd'table"
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp); config['root'] = tmp
            (root / 'deployment.json').write_text(json.dumps(config))
            release = root / 'releases/fixture'; release.mkdir(parents=True)
            (release / 'manifest.json').write_text(json.dumps({'files': {}, 'machine': platform.machine()}))
            def sql(_, query):
                if query.startswith('SELECT to_regclass('): return 'f'
                if query.startswith('SELECT pg_catalog.lemo_source_ddl('): return 'BOUND TABLE DDL'
                return ''
            def describe(argv):
                if 'metadata-namespace' in argv:
                    return '"local" "default" 0'
                return ' '.join(map(json.dumps, ('local', 'default', table)))
            with patch.object(deploy, 'owned_container'), patch.object(deploy, 'command'), \
                 patch.object(deploy, 'output', side_effect=describe) as metadata, \
                 patch.object(deploy, 'pg_sql', side_effect=sql) as queries:
                deploy.node_action(config, config['nodes'][0], 'bind', 'fixture')
            self.assertIn('metadata-tables', metadata.call_args.args[0])
            self.assertEqual(metadata.call_args.args[0][-3:], ['metadata:19092', 'local', 'default'])
            calls = [call.args[1] for call in queries.call_args_list]
            self.assertIn("SELECT to_regclass('\"business\".\"odd''table\"') IS NOT NULL", calls)
            self.assertIn("SELECT pg_catalog.lemo_source_ddl('business','odd''table','managed:business:odd''table')", calls)
            self.assertEqual(calls[-1], 'BOUND TABLE DDL')

    def test_namespace_initialization_preserves_existing_properties_and_retries_operation_identity(self):
        config = self.config()
        calls = []
        def create(*args):
            calls.append(args)
            return ''
        deploy.initialize_namespaces(config, 'metadata:1', create)
        first_operation = calls[-1][-1]
        self.assertEqual(calls[-1][2:5], ('create', 'local', 'default'))
        calls.clear()
        deploy.initialize_namespaces(config, 'metadata:1', create)
        self.assertEqual(calls[-1][-1], first_operation)
        calls.clear()
        def existing(*args):
            calls.append(args)
            return '"local" "default" 1 "owner" "kept"'
        deploy.initialize_namespaces(config, 'metadata:1', existing)
        self.assertEqual(len(calls), 1)
        self.assertEqual(calls[0][2], 'list')

    def test_invalid_target_and_data_paths_rejected_before_ssh(self):
        base = self.config()
        for mutate in (lambda c: c.update(root='/'),
                       lambda c: c['nodes'][0].update(host='-oProxyCommand=bad'),
                       lambda c: c['nodes'][0].update(image='mutable:latest'),
                       lambda c: c.update(pg_port=c['master_port']),
                       lambda c: c.update(tables={'orders': [{'path': '/data/../x', 'sha256': '0' * 64}]})):
            config = copy.deepcopy(base); mutate(config)
            with tempfile.TemporaryDirectory() as tmp:
                path = Path(tmp) / 'config.json'; path.write_text(json.dumps(config))
                with self.assertRaises(ValueError):
                    deploy.load_config(path)

    def test_dynamic_dependency_closure_includes_libpq_and_ssl(self):
        found = deploy.libraries('libpq.so.5 => /pg/lib/libpq.so.5 (0x1)\n'
                                 'libssl.so.3 => /lib/libssl.so.3 (0x2)\n'
                                 'libc.so.6 => /lib/libc.so.6 (0x3)\n')
        self.assertEqual(set(found), {'libpq.so.5', 'libssl.so.3'})
        with self.assertRaisesRegex(ValueError, 'unresolved'):
            deploy.libraries('libpq.so.5 => not found')

    def test_unsafe_archive_and_corruption_are_rejected(self):
        for name, kind in [('../outside', tarfile.REGTYPE), ('link', tarfile.SYMTYPE)]:
            with tempfile.TemporaryDirectory() as tmp:
                root = Path(tmp); bundle = root / 'x.tar.gz'; target = root / 'target'; target.mkdir()
                with tarfile.open(bundle, 'w:gz') as archive:
                    item = tarfile.TarInfo(name); item.type = kind; item.size = 1 if kind == tarfile.REGTYPE else 0
                    item.linkname = '/outside'
                    archive.addfile(item, io.BytesIO(b'x') if item.size else None)
                with self.assertRaises(ValueError):
                    deploy.extract(bundle, target)
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp); (root / 'lemo').write_bytes(b'changed')
            manifest = {'files': {'lemo': '0' * 64}}
            (root / 'manifest.json').write_text(json.dumps(manifest))
            with self.assertRaisesRegex(ValueError, 'digest differs'):
                deploy.verify_files(root, manifest)

    def test_start_preserves_existing_state_without_launching(self):
        config = self.config()
        config['catalog_endpoint'] = '192.0.2.20:19092'
        with tempfile.TemporaryDirectory() as tmp:
            config['root'] = tmp
            root = Path(tmp); (root / 'deployment.json').write_text(json.dumps(config))
            release = root / 'releases/a'; release.mkdir(parents=True)
            (release / 'manifest.json').write_text(json.dumps({'files': {}, 'machine': platform.machine()}))
            (root / 'state').mkdir(); (root / 'state/evidence').write_text('keep')
            with patch.object(deploy.subprocess, 'run', return_value=subprocess.CompletedProcess([], 1)), patch.object(deploy, 'command') as command:
                with self.assertRaisesRegex(ValueError, 'instance configuration is missing'):
                    deploy.node_action(config, config['nodes'][0], 'start', 'a')
                command.assert_not_called()
            self.assertEqual((root / 'state/evidence').read_text(), 'keep')

    def test_container_from_another_deployment_is_never_used(self):
        with patch.object(deploy, 'output', return_value=json.dumps([{'Config': {'Labels': {}}, 'Mounts': []}])):
            with self.assertRaisesRegex(ValueError, 'ownership'):
                deploy.owned_container(self.config(), 'control', Path('/srv/release'))

    def test_start_launches_catalog_and_routes_master_and_console_to_it(self):
        for enabled in (True, False):
            with self.subTest(enabled=enabled), tempfile.TemporaryDirectory() as tmp:
                root = Path(tmp)
                config = self.config()
                config['root'] = tmp
                if enabled:
                    config.pop('console_port', None)
                else:
                    config['console_port'] = None
                (root / 'deployment.json').write_text(json.dumps(config))
                release = root / 'releases/a'
                release.mkdir(parents=True)
                metadata = release / deploy.METADATA_BINARY
                metadata.parent.mkdir()
                metadata.write_text('metadata fixture')
                launcher = release / 'modules/application/runtime/start_role.py'
                launcher.parent.mkdir(parents=True, exist_ok=True)
                launcher.write_text('launcher fixture')
                (release / 'manifest.json').write_text(json.dumps({
                    'files': {deploy.METADATA_BINARY: deploy.digest(metadata),
                              'modules/application/runtime/start_role.py': deploy.digest(launcher)},
                    'machine': platform.machine(), 'source_commit': 'test-commit'}))
                events = []
                def execute(argv, input=None):
                    events.append(argv)
                    if '--initialize-catalog' in argv or 'init' in argv:
                        mount = next(arg for arg in argv if str(arg).endswith(',dst=/state'))
                        staging = Path(mount.split('src=')[1].split(',')[0])
                        if '--initialize-catalog' in argv:
                            data = staging / 'instances/metadata/data'
                            data.mkdir()
                            (data / 'catalog.db').write_bytes(b'fixture')
                            (data / 'warehouse.txt').write_text('hdfs://fixture/root')
                        else:
                            conf = staging / 'instances/frontend/conf'
                            conf.mkdir(parents=True)
                            (conf / 'frontend.json').write_text('{"version":1}')
                            (conf / 'pg-password').write_bytes(input)
                            (conf / 'pg-password').chmod(0o600)
                with patch.object(deploy.os, 'chown'), patch.object(deploy.os, 'fchown'), \
                     patch.object(deploy.subprocess, 'run', return_value=subprocess.CompletedProcess([], 1)), \
                     patch.object(deploy, 'command', side_effect=execute), \
                     patch.object(deploy, 'wait_master', side_effect=lambda _: events.append('master-ready')), \
                     patch.object(deploy, 'list_catalogs', side_effect=lambda *args, **kwargs: events.append('catalog-ready')), \
                     patch.object(deploy, 'console_ready', side_effect=lambda port, name, release: events.append(port)):
                    deploy.node_action(config, config['nodes'][0], 'initialize', 'a')
                    catalog_init, init = events
                    self.assertIn('--initialize-catalog', catalog_init)
                    deploy.node_action(config, config['nodes'][0], 'initialize', 'a')
                    self.assertEqual(len(events), 2, 'retry must preserve the initialized Catalog and PG password')
                    self.assertIn('init', init)
                    self.assertEqual(init[init.index('--frontend-pg-listen-address')+1], config['control'])
                    self.assertEqual(init[-4:], ['--frontend-pg-allowed-host-network', 'samehost', '--frontend-pg-allowed-host-network', 'samenet'])
                    events.clear()
                    instances = root / 'state/instances'
                    for required in ('worker/conf/worker.conf', 'frontend/conf/pg-password',
                                     'frontend/conf/frontend.json', 'metadata/data/catalog.db'):
                        path = instances / required
                        path.rename(root / 'missing')
                        with self.assertRaisesRegex(ValueError, 'missing or unsafe instance file'):
                            deploy.node_action(config, config['nodes'][0], 'start', 'a')
                        self.assertFalse(events)
                        (root / 'missing').rename(path)
                    deploy.node_action(config, config['nodes'][0], 'start', 'a')
                endpoint = f'{config["control"]}:{deploy.catalog_port(config)}'

                def read(role):
                    return json.loads((root / f'state/instances/{role}/conf/{role}.conf').read_text())

                if enabled:
                    console, port, *events = events
                    self.assertEqual(console[-2:], ['/release/modules/application/runtime/start_role.py', 'console'])
                    self.assertEqual(read('console')['console_metadata_endpoint'], endpoint)
                    self.assertEqual(port, 18765)
                    status = json.loads((root / 'state/instances/console/tmp/console-deployment.json').read_text())
                    self.assertEqual((status['phase'], status['commit'], len(status['workers'])), ('start', 'test-commit', 3))
                else:
                    self.assertFalse((root / 'state/instances/console/tmp/console-deployment.json').exists())
                catalog, ready, master, master_ready, pg, worker = events
                self.assertEqual(master_ready, 'master-ready')
                for role in (catalog,master,worker):
                    self.assertIn('max-size=20m',role)
                    self.assertIn('max-file=2',role)
                self.assertEqual(catalog[-2:], ['/release/modules/application/runtime/start_role.py', 'metadata'])
                self.assertEqual(ready, 'catalog-ready')
                self.assertEqual(read('metadata')['metadata_listen_endpoint'], endpoint)
                self.assertEqual(master[-2:], ['/release/modules/application/runtime/start_role.py', 'master'])
                self.assertEqual(read('master')['master_metadata_endpoint'], endpoint)
                self.assertEqual(pg[-2:], ['start', '/state/instances/frontend'])
                self.assertEqual(worker[-2:], ['/release/modules/application/runtime/start_role.py', 'worker'])
                for role in ('worker','master','metadata'):
                    self.assertEqual(read(role)[role+'_state_directory'], '/state/instances/'+role)
                self.assertEqual(init[init.index('--frontend-pg-socket-directory')+1], '/state/instances/frontend/tmp/socket')
                if enabled:
                    self.assertEqual(read('console')['console_workspace_directory'], '/state/instances/console/tmp')
                self.assertEqual(read('worker')['worker_slots'], config['nodes'][0]['slots'])

    def test_failed_node_initialization_does_not_publish_partial_state(self):
        config = self.config()
        with tempfile.TemporaryDirectory() as tmp, patch.object(deploy.os, 'chown'), \
             patch.object(deploy, 'command', side_effect=RuntimeError('initialization interrupted')):
            state = Path(tmp) / 'state'
            with self.assertRaisesRegex(RuntimeError, 'initialization interrupted'):
                deploy.initialize_instances(config, config['nodes'][0], Path('/release'), state,
                                            ['catalog', 'control', 'worker'], 'catalog:1', 'a', {})
            self.assertFalse(state.exists())
            self.assertEqual(list(Path(tmp).iterdir()), [])

    def test_wait_for_master_retries_readiness_before_pg_restore(self):
        with patch.object(deploy, 'output', side_effect=[subprocess.CalledProcessError(1, 'probe'), 'ready']) as probe, \
             patch.object(deploy.time, 'sleep'):
            deploy.wait_master(self.config())
            self.assertEqual(probe.call_count, 2)
            self.assertIn('cluster-members', probe.call_args.args[0])

    def test_remote_driver_has_no_checkout_import_dependency(self):
        config=self.config(); node=config['nodes'][0]
        with patch.object(deploy, 'ssh') as ssh:
            deploy.remote(config,node,'initialize','fixture')
        source=ssh.call_args.args[1][2]
        payload=("namespace={'__name__':'isolated_remote'}; exec("+repr(source)+", namespace); "
                 "result=namespace['role_configuration']("+repr(config)+","+repr(node)+",'worker',None); "
                 "assert result['worker_engine_threads']=="+repr(node['threads']))
        with tempfile.TemporaryDirectory() as directory:
            run=subprocess.run([sys.executable,'-I','-c',payload],cwd=directory,
                               text=True,capture_output=True,timeout=15)
            self.assertEqual(run.returncode,0,run.stderr)
            release=Path(directory);(release/'scripts').mkdir()
            (release/'modules/application/runtime').mkdir(parents=True)
            shutil.copy2(ROOT/'modules/application/runtime/parameter_names.json',release/'modules/application/runtime/parameter_names.json')
            driver=release/'deploy_cluster.py';shutil.copy2(ROOT/'modules/application/deployment/deploy_cluster.py',driver)
            payload=("import runpy; ns=runpy.run_path("+repr(str(driver))+"); "
                     "assert ns['role_configuration']({'control': 'master', 'master_port': 1, 'worker_port': 2},{'host': 'worker', 'slots': 1, 'threads': 2, 'memory_bytes': 3},'worker',None)['worker_engine_threads']==2")
            run=subprocess.run([sys.executable,'-I','-c',payload],cwd=directory,
                               text=True,capture_output=True,timeout=15)
            self.assertEqual(run.returncode,0,run.stderr)

    def test_parameter_field_aliases_conflicts_and_console_units(self):
        from parameter_names import normalize_fields, NAMES
        config=self.config()
        worker=deploy.role_configuration(config, config['nodes'][0], 'worker', None)
        legacy=normalize_fields('worker', worker)
        self.assertEqual(launch_spec('worker', legacy), launch_spec('worker', worker))
        with self.assertRaisesRegex(ValueError, 'retired'):
            launch_spec('worker', {**worker, 'slots': 3})
        with self.assertRaisesRegex(ValueError, 'duplicate'):
            launch_spec('worker', {**worker, 'environment': {'LEMO_WORKER_ENGINE_THREADS': '3'}})
        console=deploy.role_configuration(config, config['nodes'][0], 'console', None)
        self.assertEqual(console['console_result_retention_ms'],3600000)
        argv,_=launch_spec('console',console)
        self.assertEqual(float(argv[argv.index('--console-result-retention-ms')+1]),3600000)
        self.assertEqual(float(argv[argv.index('--console-cleanup-interval-ms')+1]),300000)
        with self.assertRaisesRegex(ValueError, 'retired'):
            launch_spec('console', {**console, 'result_retention_seconds':3600})

    def test_workers_launch_from_independent_role_settings(self):
        config = self.config()
        node_a, node_b = config['nodes'][:2]
        node_b.update(slots=4, threads=6, memory_bytes=4 * 1024**3)
        worker_a, worker_b = [deploy.role_configuration(config, node, 'worker', None) for node in (node_a, node_b)]
        worker_b['options'] = {'--worker-heartbeat-interval-ms': 5000}
        args_a, env_a = launch_spec('worker', worker_a, Path('/release'))
        args_b, env_b = launch_spec('worker', worker_b, Path('/release'))
        self.assertIn(worker_a['worker_listen_endpoint'], args_a)
        self.assertIn(worker_b['worker_listen_endpoint'], args_b)
        self.assertEqual(args_b[-2:], ['--worker-heartbeat-interval-ms', '5000'])
        self.assertEqual(env_a['LEMO_WORKER_SLOTS'], '8')
        self.assertEqual(env_b, {'LEMO_WORKER_SLOTS': '4', 'LEMO_WORKER_ENGINE_THREADS': '6',
                                 'LEMO_WORKER_ENGINE_MEMORY_BYTES': str(4 * 1024**3),
                                 'LEMO_STORAGE_HDFS_RESULT_WRITE_BACKEND': 'webhdfs', **config['storage_environment']})
        with self.assertRaisesRegex(ValueError, 'duplicate'):
            launch_spec('worker', {**worker_b, 'options': {'--worker-advertise-host': 'other'}})

    def test_launcher_reads_explicit_instance_directory_without_changing_cwd(self):
        import start_role
        config = self.config()
        settings = deploy.role_configuration(config, config['nodes'][0], 'worker', None)
        with tempfile.TemporaryDirectory() as tmp:
            instance = Path(tmp)
            (instance/'conf').mkdir()
            (instance/'conf/worker.conf').write_text(json.dumps(settings))
            cwd = Path.cwd()
            with patch.object(sys, 'argv', ['start_role.py', 'worker', '--instance-dir', tmp]), \
                 patch.object(start_role.os, 'execve') as execve:
                start_role.main()
            self.assertEqual(Path.cwd(), cwd)
            self.assertEqual(json.loads((instance/'tmp/worker.startup.json').read_text()),
                             {key: value for key, value in settings.items() if key in start_role.ROLE_FIELDS['worker']})
            for key, value in config['storage_environment'].items():
                self.assertEqual(execve.call_args.args[2][key], value)
            _, argv, environment = execve.call_args.args
            self.assertEqual(argv[1], 'worker')
            self.assertEqual(environment['LEMO_WORKER_SLOTS'], str(settings['worker_slots']))

    def test_deploy_reports_verify_failure_without_stopping_console(self):
        config = self.config()
        calls = []
        def remote(config, node, action, release, progress=None):
            calls.append((action, node['host'], progress))
            if action == 'verify':
                raise ValueError('smoke failed')
        with tempfile.NamedTemporaryFile() as bundle, \
             patch.object(deploy, 'load_config', return_value=config), \
             patch.object(deploy, 'stage'), patch.object(deploy, 'remote', side_effect=remote), \
             patch.object(sys, 'argv', ['deploy_cluster.py', 'deploy', '--config', 'unused', '--bundle', bundle.name]):
            with self.assertRaisesRegex(ValueError, 'smoke failed'):
                deploy.main()
        control = config['control']
        self.assertEqual(calls[-2:], [
            ('verify', control, None),
            ('progress', control, {'phase': 'verify', 'host': control, 'failed': True}),
        ])

    def test_successful_deploy_ends_with_console_access_for_configured_port(self):
        for port in (18766, None):
            with self.subTest(port=port):
                config = self.config()
                config['console_port'] = port
                stdout = io.StringIO()
                with tempfile.NamedTemporaryFile() as bundle, redirect_stdout(stdout), \
                     patch.object(deploy, 'load_config', return_value=config), \
                     patch.object(deploy, 'stage'), patch.object(deploy, 'remote'), \
                     patch.object(sys, 'argv', ['deploy_cluster.py', 'deploy', '--config', 'unused', '--bundle', bundle.name]):
                    deploy.main()
                lines = stdout.getvalue().splitlines()
                if port is None:
                    self.assertEqual(lines, ['Completed: deploy', 'PostgreSQL: 192.0.2.10:55589 (database postgres, user bench)'])
                else:
                    control = next(node for node in config['nodes'] if node['host'] == config['control'])
                    self.assertEqual(lines, [
                        'Completed: deploy',
                        'PostgreSQL: 192.0.2.10:55589 (database postgres, user bench)',
                        f'Web console: http://127.0.0.1:{port}/',
                        f'SSH tunnel: ssh -N -L 127.0.0.1:{port}:127.0.0.1:{port} '
                        f'{control["ssh_user"]}@{control["host"]}',
                    ])

    def test_status_preserves_existing_deployments_without_console_artifacts(self):
        config = self.config()
        config.pop('console_port', None)
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            config['root'] = tmp
            (root / 'deployment.json').write_text(json.dumps(config))
            release = root / 'releases/old'
            release.mkdir(parents=True)
            (release / 'manifest.json').write_text(json.dumps({'files': {}, 'machine': platform.machine()}))
            control = config['nodes'][0]
            with patch.object(deploy, 'owned_container') as owned, patch.object(deploy, 'command'):
                deploy.node_action(config, control, 'progress', 'old', {'phase': 'verify', 'host': control['host']})
                owned.assert_not_called()
                deploy.node_action(config, control, 'status', 'old')
                self.assertEqual([call.args[1] for call in owned.call_args_list], ['control', 'worker'])

    def test_verify_listens_on_control_address_and_checks_tcp_path(self):
        config = self.config()
        config['catalog_endpoint'] = '192.0.2.20:19092'
        config['nodes'] = config['nodes'][:1]
        config['console_port'] = None
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            config['root'] = tmp
            (root / 'deployment.json').write_text(json.dumps(config))
            release = root / 'releases/fixture'
            release.mkdir(parents=True)
            (release / 'manifest.json').write_text(json.dumps({'files': {}, 'machine': platform.machine()}))
            def output(argv, **kwargs):
                if 'metadata-catalog' in argv:
                    return 'local internal'
                if 'cluster-members' in argv:
                    return 'LEMO_MEMBERS 1 1\na b c addr alive 2 2 1024 0 0'
                return {'SHOW listen_addresses': config['control'], 'SELECT 1': '1',
                        'SELECT count(*) FROM range(3)': '3'}.get(argv[-1], '')
            with patch.object(deploy, 'owned_container'), patch.object(deploy, 'command') as commands, \
                 patch.object(deploy, 'output', side_effect=output) as queries:
                deploy.node_action(config, config['nodes'][0], 'verify', 'fixture')
            commands.assert_not_called()
            self.assertFalse(any('CREATE' in call.args[0][-1] for call in queries.call_args_list))
            tcp = [call.args[0] for call in queries.call_args_list if config['control'] in call.args[0]]
            self.assertEqual([argv[-1] for argv in tcp], ['SELECT 1'])
            self.assertTrue(all('python3' in argv for argv in tcp))
            distributed = next(call.args[0] for call in queries.call_args_list if 'spark-sql' in call.args[0])
            self.assertIn('LEMO_SPARK_SQL_MASTER=192.0.2.10:33190', distributed)
            self.assertIn('LEMO_SPARK_SQL_ROLE=bench', distributed)

    def test_missing_libpq_fails_target_runtime_check(self):
        config = self.config()
        config['catalog_endpoint'] = '192.0.2.20:19092'
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp); config['root'] = tmp
            (root / 'deployment.json').write_text(json.dumps(config))
            release = root / 'releases/a'; (release / 'pg/install/bin').mkdir(parents=True)
            (release / 'bin').mkdir(); (release / 'lib').mkdir()
            (release / 'bin/lemo').write_bytes(bytes([127, 69, 76, 70]))
            (release / 'lib/lemo_pg.so').write_bytes(bytes([127, 69, 76, 70]))
            files = {str(p.relative_to(release)): deploy.digest(p) for p in release.rglob('*') if p.is_file()}
            (release / 'manifest.json').write_text(json.dumps({'files': files, 'machine': platform.machine()}))
            def execute_runtime(argv):
                code = argv[argv.index('-c') + 1].replace('/release', str(release))
                with patch.object(sys, 'argv', ['-c', str(os.getuid()), 'fixture', platform.machine(), '[]']), \
                     patch('pwd.getpwuid') as user, \
                     patch.object(subprocess, 'run', return_value=subprocess.CompletedProcess([], 0, 'libpq.so.5 => not found', '')):
                    user.return_value.pw_name = 'fixture'
                    exec(compile(code, '<runtime-check>', 'exec'), {})
            with patch.object(deploy, 'command', side_effect=execute_runtime):
                with self.assertRaisesRegex(AssertionError, 'libpq.so.5'):
                    deploy.node_action(config, config['nodes'][0], 'runtime', 'a')

    def test_deploy_checks_all_runtimes_before_any_start(self):
        config = self.config(); seen = []
        def remote(config, node, action, release):
            seen.append((action, node['host']))
            if action == 'runtime' and node['host'] == config['nodes'][1]['host']:
                raise ValueError('missing library')
        with tempfile.NamedTemporaryFile() as bundle, \
             patch.object(deploy, 'load_config', return_value=config), \
             patch.object(deploy, 'stage'), patch.object(deploy, 'remote', side_effect=remote), \
             patch.object(sys, 'argv', ['deploy_cluster.py', 'deploy', '--config', 'unused', '--bundle', bundle.name]):
            with self.assertRaisesRegex(ValueError, 'missing library'):
                deploy.main()
        self.assertFalse(any(action == 'start' for action, _ in seen))

    def test_deploy_checks_all_instances_before_any_start(self):
        config = self.config(); seen = []
        def remote(config, node, action, release):
            seen.append((action, node['host']))
            if action == 'check-start' and node['host'] == config['nodes'][1]['host']:
                raise ValueError('missing worker configuration')
        with tempfile.NamedTemporaryFile() as bundle, \
             patch.object(deploy, 'load_config', return_value=config), \
             patch.object(deploy, 'stage'), patch.object(deploy, 'remote', side_effect=remote), \
             patch.object(sys, 'argv', ['deploy_cluster.py', 'deploy', '--config', 'unused', '--bundle', bundle.name]):
            with self.assertRaisesRegex(ValueError, 'missing worker configuration'):
                deploy.main()
        self.assertFalse(any(action == 'start' for action, _ in seen))

    def test_prepare_uses_native_runner_with_required_check_framework(self):
        with patch.object(deploy.platform, 'system', return_value='Linux'), patch.object(deploy, 'command') as invoke:
            deploy.prepare(SimpleNamespace(source=ROOT, build=Path('build'), pg_deps=ROOT / '.deps/pg',
                                           duckdb_root=ROOT / '.deps/duckdb', build_jobs=2))
        self.assertEqual(invoke.call_count, 2)
        commands, _ = runner.source_tests(ROOT)
        for call in invoke.call_args_list:
            args = runner.parser().parse_args(call.args[0][2:])
            self.assertEqual(args.prepare_target, ['lemo', 'lemo_pg'])
            self.assertEqual(args.tests, ['module_boundaries', 'metadata_runtime'])
            self.assertEqual(runner.features_for({'main': ['module_boundaries'], 'metadata': ['metadata_runtime'], 'auxiliary': []},
                                                 commands, args.prepare_target), {'native', 'cppgc', 'metadata', 'pytest'})
        self.assertIn('deployment', runner.AUXILIARY)

    def test_prepare_target_records_module_digest(self):
        # A real isolated CMake fixture exercises build/registration/receipt plumbing.
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp); (root / 'cmake').mkdir(); (root / 'scripts').mkdir()
            (root / 'tests').mkdir()
            (root / 'tests/ok.c').write_text('int main(void) { return 0; }\n')
            (root / 'CMakeLists.txt').write_text('cmake_minimum_required(VERSION 3.21)\nproject(fixture C)\nenable_testing()\nadd_executable(lemo tests/ok.c)\nadd_library(lemo_pg MODULE tests/ok.c)\nset_target_properties(lemo_pg PROPERTIES PREFIX "" SUFFIX ".so")\nadd_test(NAME worker_resources COMMAND $<TARGET_FILE:lemo>)\nset_tests_properties(worker_resources PROPERTIES LABELS "it;worker;googletest")\n')
            args = runner.parser().parse_args(['--tests', 'worker_resources', '--prepare-target', 'lemo_pg', '--prepare-only', '--jobs', '1', '--build-jobs', '1'])
            instance = runner.Runner(root, args)
            instance.report['layers'] = {'worker_resources': 'it'}
            instance.output = root / 'runs/report'; instance.output.mkdir(parents=True)
            class Environment:
                metadata = root / '.deps/metadata'
                def cmake_arguments(self, features): return []
                def identity(self, features): return {}
            commands = {'worker_resources': '$<TARGET_FILE:lemo>'}
            instance.prepare_build(Environment(), {'native'}, commands, {'main': ['worker_resources'], 'metadata': []}, prepare=True)
            receipt = json.loads((root / 'build/test-runner/test-runner.json').read_text())
            self.assertIn(str((root / 'build/test-runner/lemo_pg.so').resolve()), receipt['artifacts_sha256'])

    def test_config_policy_boundaries_and_valid_control_do_not_access_remote(self):
        baseline = self.config()
        changes = [
            {'name': 'Uppercase'}, {'root': '/srv'}, {'pg_user': 'bad user'}, {'uid': 0},
            {'master_port': 0}, {'master_port': 65536}, {'console_port': baseline['pg_port']},
            {'control': 'not-a-node'}, {'control_cpus': '-unsafe'}, {'control_memory_bytes': 0},
            {'tables': {}}, {'managed_namespaces': {}}, {'managed_namespaces': {'business': 'bad'}},
            {'managed_namespaces': {'business': 'local.default', 'peer': 'local.default'}},
            {'storage_environment': {}}, {'storage_environment': {'LEMO_METADATA_WAREHOUSE_URI': '/local'}},
            {'storage_environment': {'LEMO_HDFS_READ_BACKEND': 'webhdfs'}},
            {'version': 1}, {'pg_client_networks': ['host.example']}, {'catalog_endpoint': 'metadata:0'}]
        with tempfile.TemporaryDirectory() as directory, patch.object(deploy, 'command') as command, patch.object(deploy, 'output') as output:
            path = Path(directory) / 'config.json'
            path.write_text(json.dumps(baseline))
            self.assertEqual(deploy.load_config(path), baseline)
            self.assertEqual(deploy.identity(baseline), deploy.identity(dict(reversed(list(baseline.items())))))
            for change in changes:
                with self.subTest(change=change):
                    path.write_text(json.dumps({**baseline, **change}))
                    with self.assertRaises((ValueError, KeyError)): deploy.load_config(path)
            for field, value in [('host', '-option'), ('slots', 65), ('threads', True),
                                 ('image', 'latest'), ('memory_bytes', 0)]:
                invalid = copy.deepcopy(baseline); invalid['nodes'][0][field] = value
                path.write_text(json.dumps(invalid))
                with self.subTest(field=field), self.assertRaises(ValueError): deploy.load_config(path)
            command.assert_not_called(); output.assert_not_called()



if __name__ == '__main__':
    unittest.main()
