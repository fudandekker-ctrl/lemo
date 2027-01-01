"""Application adapters with narrow process/RPC/HTTP collaborators; no services."""
import copy
import ctypes
import importlib.util
import io
import json
import os
from pathlib import Path
import sys
import tempfile
import threading
import unittest
from contextlib import contextmanager
from email.message import Message
from types import SimpleNamespace as Record
from unittest.mock import Mock, patch

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / 'modules/application/console'))
import resident
import server
from parameter_names import NAMES, normalize_arguments, normalize_fields
from start_role import launch_spec
import start_role


class RemoteProcessStorage(unittest.TestCase):
    def setUp(self):
        self.settings = dict(LEMO_TEST_CATALOG='catalog:7050', LEMO_METADATA_WAREHOUSE_URI='hdfs://ns/tables',
                             LEMO_STORAGE_HDFS_WEB_ENDPOINT='http://namenode:9870', LEMO_STORAGE_HDFS_USER='test')

    def test_process_environment_forwards_only_fixture_storage(self):
        from remote_fixture_storage import storage_environment, docker_environment
        env = dict(self.settings, AWS_SECRET_ACCESS_KEY='excluded', LEMO_STORAGE_UNRELATED='excluded')
        settings = storage_environment(env)
        self.assertEqual(settings['LEMO_STORAGE_RESULT_ROOT_URI'], 'hdfs://ns/tables-query-results')
        self.assertEqual(settings['LEMO_STORAGE_HDFS_AUTHORITY'], 'ns')
        self.assertEqual(settings['LEMO_STORAGE_HDFS_RESULT_WRITE_BACKEND'], 'webhdfs')
        self.assertFalse(set(settings) & {'AWS_SECRET_ACCESS_KEY', 'LEMO_STORAGE_UNRELATED'})
        args = docker_environment(env)
        self.assertEqual(args[::2], ['-e'] * len(settings))
        self.assertEqual(dict(arg.split('=', 1) for arg in args[1::2]), settings)

    def test_reject_invalid_process_storage_before_remote_launch(self):
        from remote_fixture_storage import storage_environment
        for key, value in [('LEMO_TEST_CATALOG', ''), ('LEMO_METADATA_WAREHOUSE_URI', '/tmp'),
                           ('LEMO_STORAGE_RESULT_MODE', 'local'), ('LEMO_STORAGE_HDFS_AUTHORITY', 'foreign'),
                           ('LEMO_STORAGE_HDFS_WEB_ENDPOINT', 'http://user:secret@host:9870'),
                           ('LEMO_STORAGE_RESULT_ROOT_URI', 'hdfs://ns/tables/results'),
                           ('LEMO_STORAGE_RESULT_ROOT_URI', 'hdfs://ns/results/../tables')]:
            with self.subTest(key=key), self.assertRaises(ValueError):
                storage_environment(dict(self.settings, **{key: value}))


class ApplicationParameters(unittest.TestCase):
    def test_canonical_options_and_retired_names(self):
        self.assertEqual(normalize_arguments('console', ['--console-port=123', '--unknown=x']),
                         ['--console-port=123', '--unknown=x'])
        with self.assertRaisesRegex(ValueError, 'duplicate'):
            normalize_arguments('console', ['--console-port=123', '--console-port=456'])
        for role, names in NAMES['cli'].items():
            for old, new in names.items():
                with self.subTest(role=role, old=old):
                    if old == new:
                        token = new + '=value'
                        self.assertEqual(normalize_arguments(role, [token]), [token])
                        with self.assertRaisesRegex(ValueError, 'duplicate'):
                            normalize_arguments(role, [token, token])
                    else:
                        with self.assertRaisesRegex(ValueError, 'use ' + new):
                            normalize_arguments(role, [old + '=value'])
        self.assertEqual(normalize_arguments('frontend', ['--frontend-pg-allowed-host-network=a', '--frontend-pg-allowed-host-network=b']),
                         ['--frontend-pg-allowed-host-network=a', '--frontend-pg-allowed-host-network=b'])

    def test_canonical_fields_are_nonmutating_and_retired_names_rejected(self):
        canonical = {'console_result_retention_ms': 1250, 'console_cleanup_interval_ms': 250}
        original = copy.deepcopy(canonical)
        self.assertEqual(normalize_fields('console', canonical), canonical)
        self.assertEqual(canonical, original)
        for role, names in NAMES['fields'].items():
            for old, new in names.items():
                with self.subTest(role=role, old=old), self.assertRaisesRegex(ValueError, 'use ' + new):
                    normalize_fields(role, {old: 1, new: 1})

    def test_launch_spec_master_preserves_literal_paths_roles_and_environment(self):
        config = {'master_listen_endpoint': '127.0.0.1:1', 'master_advertise_host': 'master', 'master_state_directory': '/state dir',
                  'master_frontend_roles': ['reader', 'writer'], 'master_metadata_endpoint': 'meta:2',
                  'master_managed_namespaces': {'business':'local.default'},
                  'options': {'--query-aqe-enabled': True, '--query-cbo-enabled': True,
                              '--query-cbo-join-reorder-enabled': False}, 'environment': {'LEMO_TEST_SETTING': False}}
        original = copy.deepcopy(config)
        args, env = launch_spec('master', config, Path('/release dir'))
        self.assertEqual(args[:4], ['/release dir/bin/lemo', 'master', '127.0.0.1:1', '/state dir'])
        self.assertEqual(args[4:12], ['--master-advertise-host', 'master', '--master-frontend-role', 'reader',
                         '--master-frontend-role', 'writer', '--master-metadata-endpoint', 'meta:2'])
        self.assertEqual(args[-8:], ['--master-managed-namespace', 'business=local.default', '--query-aqe-enabled', 'true',
                                    '--query-cbo-enabled', 'true', '--query-cbo-join-reorder-enabled', 'false'])
        self.assertEqual(env, {'LEMO_TEST_SETTING': 'false'})
        self.assertEqual(config, original)
        for field in ('shared_tables','master_shared_tables'):
            with self.subTest(field=field), self.assertRaisesRegex(ValueError,'registration is retired'):
                launch_spec('master',{**config,field:{}})

    def test_launch_spec_metadata_console_and_unknown_fields(self):
        args, env = launch_spec('metadata', {'metadata_listen_endpoint': 'meta:2', 'metadata_state_directory': '/state'}, Path('/release'))
        self.assertEqual(args, ['/release/bin/lemo-metadata', 'meta:2', '/state'])
        self.assertEqual(env, {'LD_LIBRARY_PATH': '/release/metadata/lib'})
        with self.assertRaisesRegex(ValueError, 'metadata storage'):
            launch_spec('metadata', {'metadata_listen_endpoint': 'meta:2', 'metadata_state_directory': '/state',
                                    'environment': {'LEMO_WORKER_SLOTS': '2'}})
        for value in (None, [], 'not an object'):
            with self.subTest(value=value), self.assertRaises(ValueError):
                normalize_fields('master', value)

    def test_console_rebuilds_status_only_after_workspace_loss(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            runtime = root / 'tmp'
            status = runtime / 'console-deployment.json'
            settings = dict(console_master_endpoint='master:1', console_metadata_endpoint='meta:2',
                            console_frontend_directory='/frontend', console_port=18765,
                            console_workspace_directory=str(runtime), console_deployment_info_file=str(status),
                            console_result_retention_ms=3600000, console_cleanup_interval_ms=300000)
            conf = root / 'conf'
            conf.mkdir()
            (conf / 'console.conf').write_text(json.dumps(settings))
            seed = {'name':'cluster', 'release':'a', 'workers':['worker:3'], 'configuration':{}}
            (conf / 'deployment.json').write_text(json.dumps(seed))
            with patch.object(sys, 'argv', ['start_role.py', 'console', '--instance-dir', directory]), \
                 patch.object(start_role.os, 'execve') as execute:
                start_role.main()
                self.assertEqual(json.loads(status.read_text())['phase'], 'restarted')
                status.write_text(json.dumps(dict(seed, phase='verify')))
                start_role.main()
                self.assertEqual(json.loads(status.read_text())['phase'], 'verify')
                runtime.rename(root / 'retired')
                start_role.main()
                recovered = json.loads(status.read_text())
                self.assertEqual((recovered['phase'], recovered['workers']), ('restarted', seed['workers']))
                self.assertEqual(execute.call_count, 3)
                self.assertTrue((runtime / 'console.startup.json').is_file())

    def test_failed_exec_publishes_only_owned_startup_fields_and_cleans_temporary(self):
        config = {'worker_master_endpoint': 'master:1', 'worker_listen_endpoint': 'worker:2', 'worker_advertise_host': 'worker',
                  'worker_state_directory': '/state', 'worker_slots': 2, 'worker_engine_threads': 4, 'worker_engine_memory_bytes': 1024,
                  'environment': {'LEMO_TEST_SECRET': 'not-in-snapshot'}}
        with tempfile.TemporaryDirectory() as directory:
            instance = Path(directory); (instance / 'conf').mkdir()
            (instance / 'conf/worker.conf').write_text(json.dumps(config))
            runtime = instance / 'tmp'
            runtime.mkdir()
            pending = runtime / '.worker.startup.json.pending'
            pending.write_text('interrupted')
            neighbor = runtime / '.master.startup.json.pending'
            neighbor.write_text('foreign')
            original = dict(os.environ)
            with patch.object(sys, 'argv', ['start_role.py', 'worker', '--instance-dir', directory]), \
                 patch.object(start_role.os, 'execve', side_effect=OSError('exec refused')) as execute:
                with self.assertRaises(SystemExit) as failure: start_role.main()
            self.assertEqual(failure.exception.code, 1)
            snapshot = json.loads((instance / 'tmp/worker.startup.json').read_text())
            self.assertEqual(snapshot, {key: config[key] for key in start_role.ROLE_FIELDS['worker']})
            self.assertNotIn('not-in-snapshot', (instance / 'tmp/worker.startup.json').read_text())
            self.assertFalse(pending.exists())
            self.assertEqual(neighbor.read_text(), 'foreign')
            self.assertEqual(execute.call_args.args[2]['LEMO_TEST_SECRET'], 'not-in-snapshot')
            self.assertTrue(dict(os.environ) == original, 'launcher mutated caller environment')
            (instance / 'conf/worker.conf').write_text('{bad')
            with patch.object(sys, 'argv', ['start_role.py', 'worker', '--instance-dir', directory]), \
                 patch.object(start_role.os, 'execve') as execute:
                with self.assertRaises(SystemExit): start_role.main()
            execute.assert_not_called()
            self.assertEqual(json.loads((instance / 'tmp/worker.startup.json').read_text()), snapshot)



class StandaloneLifecycle(unittest.TestCase):
    def test_default_frontend_requires_no_pg_and_rejects_unsafe_configuration(self):
        import standalone
        with tempfile.TemporaryDirectory() as directory:
            base = Path(directory).resolve()
            root = base / ('instance-' + 'x' * 100)
            launch = (base / 'lemo', base / 'deps', base / 'lemo-metadata')
            with patch.object(standalone.subprocess, 'run') as run:
                for port in ('0', '19090', '19091', '19092', '65536'):
                    with self.subTest(port=port), self.assertRaisesRegex(ValueError, 'distinct fixed ports'):
                        standalone.main(*launch, ['init', str(root), '--duckdb-port', port])
                run.assert_not_called()
                standalone.main(*launch, ['init', str(root)])
                run.assert_called_once()
                self.assertEqual(run.call_args.args[0][:2], [launch[2], 'init'])
            role = 'duckdb-frontend'
            self.assertEqual(standalone.instance_roles(root), [role])
            self.assertFalse((root / 'pg').exists())
            settings = start_role.read_config(root / role, role)
            args, env = launch_spec(role, settings, Path('/release'))
            self.assertEqual(args, ['/release/bin/lemo', 'frontend', 'serve', '127.0.0.1:19094',
                str(root / role / 'tmp'), '--frontend-duckdb-master-endpoint', '127.0.0.1:19090',
                '--frontend-duckdb-role', settings['frontend_duckdb_role'],
                '--frontend-duckdb-managed-schema', 'business'])
            self.assertEqual(env, {})
            for overrides in ({'query_partitions': True}, {'query_partitions': 0},
                              {'frontend_duckdb_sources': ['unexpected']}, {'environment': {}},
                              {'frontend_duckdb_managed_schema': 'other:namespace'}):
                with self.subTest(overrides=overrides), self.assertRaises(ValueError):
                    launch_spec(role, dict(settings, **overrides))
            path = root / role / 'conf' / (role + '.conf')
            for key, value in [('listen_endpoint', '0.0.0.0:19094'), ('listen_endpoint', '127.0.0.1:19090'),
                               ('master_endpoint', 'elsewhere:123'), ('managed_schema', 'private'),
                               ('role', 'unauthorized'), ('state_directory', '/different')]:
                path.write_text(json.dumps({**settings, 'frontend_duckdb_' + key: value}))
                with self.subTest(key=key), patch.object(standalone.subprocess, 'Popen') as process:
                    with self.assertRaises(ValueError):
                        standalone.Instance(root, launch[0]).run()
                    process.assert_not_called()
            path.unlink()
            with self.assertRaisesRegex(ValueError, 'missing or unsafe role configuration'):
                standalone.Instance(root, launch[0]).run()

    def test_failed_pg_init_never_publishes_catalog_and_retry_is_isolated(self):
        import standalone
        # Leave space for the socket suffix even on macOS with a long TMPDIR.
        with tempfile.TemporaryDirectory(dir='/tmp') as directory:
            base = Path(directory).resolve()
            root = base / 'instance'
            launch = (base / 'lemo', base / 'deps', base / 'lemo-metadata')
            args = ['init', str(root), '--with-pg']
            def simulate(cmd, **options):
                if cmd[0] == launch[2]:
                    self.assertEqual(cmd[1], 'init')
                    (cmd[2] / 'data').mkdir()
                    return
                pg = cmd[3]
                self.assertTrue((pg.parent / 'catalog/data').is_dir())
                self.assertNotIn(options['input'].strip(), map(str, cmd))
                (pg / 'conf').mkdir(parents=True)
                (pg / 'conf/frontend.json').write_text(json.dumps({
                    'socket': str(pg / 'tmp/socket'), 'module': str(pg / 'tmp/modules/lemo_pg.so')}))
            with patch.object(standalone.subprocess, 'run', side_effect=[None, RuntimeError('PG init failed')]):
                with self.assertRaisesRegex(RuntimeError, 'PG init failed'):
                    standalone.main(*launch, args)
            self.assertEqual(list(base.iterdir()), [])
            with patch.object(standalone.subprocess, 'run', side_effect=simulate) as run:
                with self.assertRaisesRegex(ValueError, 'distinct fixed ports'):
                    standalone.main(*launch, [*args, '--worker-port', '19090'])
                run.assert_not_called()
                standalone.main(*launch, args)
                with self.assertRaisesRegex(ValueError, 'already exists'):
                    standalone.main(*launch, args)
                self.assertEqual(run.call_count, 2)
            self.assertEqual({d.name for d in root.iterdir()},
                             {'conf', 'duckdb-frontend', 'pg', 'worker', 'master', 'catalog'})
            pg = json.loads((root / 'pg/conf/frontend.json').read_text())
            self.assertEqual(pg['socket'], str(root / 'pg/tmp/socket'))
            worker = start_role.read_config(root / 'worker', 'worker')
            self.assertEqual(worker['worker_slots'], 1)
            self.assertEqual(worker['worker_state_directory'], str(root / 'worker'))
            self.assertEqual(worker['worker_master_endpoint'], '127.0.0.1:19090')


class CommonControlLifecycle(unittest.TestCase):
    def test_signal_and_child_failure_drain_both_roles_in_order(self):
        for failure in (None, 'metadata', 'master'):
            with self.subTest(failure=failure), tempfile.TemporaryDirectory() as directory:
                root=Path(directory)
                for role in ('metadata', 'master'):
                    (root/role/'conf').mkdir(parents=True)
                (root/'metadata/conf/metadata.conf').write_text(json.dumps({
                    'metadata_listen_endpoint':'meta:2','metadata_state_directory':'/meta'}))
                (root/'master/conf/master.conf').write_text(json.dumps({
                    'master_listen_endpoint':'master:3','master_advertise_host':'master',
                    'master_state_directory':'/master','master_frontend_roles':['reader'],
                    'master_metadata_endpoint':'meta:2'}))
                events=[];handlers={};children={}
                def launch(argv):
                    role=argv[2]
                    self.assertEqual(Path(argv[-1]), root/role)
                    child=Mock()
                    child.poll.return_value=0 if role==failure else None
                    child.terminate.side_effect=lambda:events.append(role)
                    children[role]=child
                    return child
                def signal_handler(signum,handler):
                    old=handlers.get(signum);handlers[signum]=handler;return old
                def sleep(seconds):
                    handlers[start_role.signal.SIGTERM](start_role.signal.SIGTERM,None)
                with patch.object(start_role.subprocess,'Popen',side_effect=launch), \
                     patch.object(start_role.subprocess,'run',return_value=Record(returncode=0)) as probe, \
                     patch.object(start_role.signal,'signal',side_effect=signal_handler), \
                     patch.object(start_role.time,'sleep',side_effect=sleep):
                    if failure:
                        with self.assertRaisesRegex(RuntimeError,'exited'):
                            start_role.supervise_common(root,Path('/release'))
                    else:
                        start_role.supervise_common(root,Path('/release'))
                self.assertEqual(list(children),['metadata'] if failure=='metadata' else ['metadata','master'])
                self.assertEqual(events,[] if failure=='metadata' else
                                 ['metadata'] if failure=='master' else ['master','metadata'])
                if failure!='metadata':
                    self.assertEqual(probe.call_args.args[0],
                        ['/release/bin/lemo','metadata-catalog','meta:2','list'])
                for role in events:
                    children[role].wait.assert_called_once_with(timeout=30)



class ApplicationGrpc(unittest.TestCase):
    def subject(self):
        spec = importlib.util.spec_from_file_location('application_grpc_subject', ROOT / 'modules/application/runtime/grpc_transport.py')
        module = importlib.util.module_from_spec(spec)
        with patch.dict(sys.modules, {'grpc': Record(insecure_channel=Mock())}):
            spec.loader.exec_module(module)
        return module

    def test_module_directory_alias_conflict_and_equal_aliases(self):
        subject = self.subject()
        with patch.dict(os.environ, {}, clear=True):
            self.assertEqual(subject.environment_module_directory(Path('/default')), '/default')
            os.environ['LEMO_RPC_PYTHON_MODULE_DIRECTORY'] = '/generated'
            self.assertEqual(subject.environment_module_directory('/default'), '/generated')
            os.environ['LEMO_GRPC_PYTHON'] = '/generated'
            with self.assertRaisesRegex(ValueError, 'use LEMO_RPC_PYTHON_MODULE_DIRECTORY'):
                subject.environment_module_directory('/default')

    def test_typed_call_preserves_method_serializers_timeout_and_no_retry_options(self):
        subject = self.subject()
        request = object()
        serializer, decoder = Mock(), Mock()
        message_type = Mock(return_value=request, SerializeToString=serializer, FromString=decoder)
        descriptor = Record(full_name='lemo.wire.Transport.Health', name='Health', input_type='input', output_type='output')
        connection = Mock(); connection.unary_unary.return_value.return_value = 'response'
        with patch.object(subject, 'method_descriptor', return_value=descriptor), patch.object(subject, 'message_class', return_value=message_type):
            self.assertEqual(subject.call(connection, 'Transport', 'Health', timeout=17), 'response')
        connection.unary_unary.assert_called_once_with('/lemo.wire.Transport/Health', request_serializer=serializer, response_deserializer=decoder)
        connection.unary_unary.return_value.assert_called_once_with(request, timeout=17, wait_for_ready=True)
        self.assertIn(('grpc.enable_retries', 0), subject.OPTIONS)
        subject.channel('peer:1')
        subject.grpc.insecure_channel.assert_called_once_with('peer:1', options=subject.OPTIONS)
        with self.assertRaises(AttributeError):
            subject.__getattr__('not_a_proxy')


class WebDuckDBContracts(unittest.TestCase):
    class Unavailable(Exception):
        def code(self):
            return 'unavailable'

        def details(self):
            return 'lost response'

    class Busy(Unavailable):
        def code(self):
            return 'busy'

    @contextmanager
    def client(self, action, peers=('a', 'b', 'c')):
        from contextlib import nullcontext
        codes = Mock(UNAVAILABLE='unavailable', RESOURCE_EXHAUSTED='busy')
        grpc = Record(RpcError=self.Unavailable, StatusCode=codes)
        transport = Record(channel=nullcontext, call=action)
        modules = {'grpc': grpc, 'grpc_transport': transport, 'duckdb_frontend_pb2': Record(DuckDBSql=Record)}
        with patch.dict(sys.modules, modules), server.duckdb_client.Replicas(peers, 'pool') as client:
            client.index = 0
            yield client

    @contextmanager
    def waiting_client(self, responses, peers=('a',)):
        waits = Mock(side_effect=responses)

        def rpc(peer, service, method, request=None, timeout=None):
            if method == 'Ready':
                return Record(pool='pool', supports_web_queries=True)
            self.assertEqual(method, 'WaitQuery')
            self.assertEqual(vars(request), dict(request_id='q1', wait_ms=500))
            return waits(peer)

        with self.client(rpc, peers) as client, \
                patch.object(server.duckdb_client, 'messages', return_value=Record(WaitQueryRequest=Record)), \
                patch.object(server.duckdb_client.time, 'sleep') as delay:
            yield client, waits, delay

    def test_busy_wait_recovers_with_same_id_and_resets_after_admission(self):
        responses = [self.Busy()] * 7 + [Record(id='q1', state='running'),
                                         self.Busy(), Record(id='q1', state='succeeded')]
        with self.waiting_client(responses) as (client, waits, delay):
            client.wait('q1', lambda: None)
            self.assertEqual(waits.call_count, 10)
            self.assertEqual([c.args[0] for c in delay.call_args_list],
                             [.002, .004, .008, .016, .020, .020, .020, .002])

    def test_busy_wait_skips_unavailable_replica_without_replaying_to_it(self):
        with self.waiting_client([self.Busy(), self.Unavailable(), Record(id='q1', state='succeeded')],
                                 ('a', 'b')) as (client, waits, delay):
            client.wait('q1', lambda: None)
            self.assertEqual([c.args[0] for c in waits.call_args_list], ['a', 'b', 'a'])
            delay.assert_called_once()

    def test_busy_wait_stops_on_cancellation_or_exhaustion(self):
        with self.waiting_client([self.Busy()] * 9) as (client, waits, delay):
            with self.assertRaises(self.Busy):
                client.wait('q1', lambda: None)
            self.assertEqual((waits.call_count, delay.call_count), (8, 7))
        with self.waiting_client([self.Busy()]) as (client, waits, delay):
            def check():
                if delay.called:
                    raise InterruptedError('cancelled')
            with self.assertRaises(InterruptedError):
                client.wait('q1', check)
            waits.assert_called_once()

    def test_busy_wait_does_not_restart_deadline_after_backoff(self):
        now = [0.]
        with self.waiting_client([self.Busy()]) as (client, waits, delay), \
                patch.object(server.duckdb_client.time, 'monotonic', side_effect=lambda: now[0]):
            delay.side_effect = lambda _: now.__setitem__(0, 12.)
            with self.assertRaises(TimeoutError):
                client.wait('q1', lambda: None)
            waits.assert_called_once()

    def test_cancel_during_failover_probe_prevents_next_wait(self):
        stopped = threading.Event()
        calls = []

        def rpc(peer, service, method, request=None, timeout=None):
            calls.append((peer, method))
            if method == 'Ready':
                if peer == 'b':
                    stopped.set()
                return Record(pool='pool', supports_web_queries=True)
            raise self.Busy()

        def check():
            if stopped.is_set():
                raise InterruptedError('cancelled')

        with self.client(rpc, ('a', 'b')) as client, \
                patch.object(server.duckdb_client, 'messages', return_value=Record(WaitQueryRequest=Record)):
            with self.assertRaises(InterruptedError):
                client.wait('q1', check)
        self.assertEqual(calls, [('a', 'Ready'), ('a', 'WaitQuery'), ('b', 'Ready')])

    def test_cancel_during_retried_wait_prevents_preview(self):
        with self.waiting_client([self.Busy(), Record(id='q1', state='succeeded')]) as (client, waits, _):
            def check():
                if waits.call_count == 2:
                    raise InterruptedError('cancelled')
            with self.assertRaises(InterruptedError):
                client.wait('q1', check)
            self.assertEqual(waits.call_count, 2)

    def test_busy_probe_and_cleanup_wait_do_not_enter_poll_retry(self):
        ready = Mock(side_effect=self.Busy())
        with self.client(ready, ('a',)) as client, self.assertRaises(self.Busy):
            client.resume('WaitQuery', Record(request_id='q1'), wait_check=lambda: None)
        ready.assert_called_once()
        with self.waiting_client([self.Busy()]) as (client, waits, delay):
            with self.assertRaises(self.Busy):
                client.resume('WaitQuery', Record(request_id='q1', wait_ms=500), timeout=2)
            waits.assert_called_once()
            delay.assert_not_called()

    def test_unknown_submission_never_replays_sql(self):
        calls = []
        def rpc(peer, service, method, request=None, timeout=None):
            calls.append((peer, method))
            if method == 'Ready':
                return Record(pool='pool', supports_web_queries=True)
            raise self.Unavailable()

        with self.client(rpc) as client, self.assertRaisesRegex(RuntimeError, '提交状态未知'):
            client.execute('SELECT 42', threading.Event(), query_partitions=2, explain=False)
        self.assertEqual(calls, [('a', 'Ready'), ('a', 'Execute')])

    def test_explain_uses_only_the_plan_field_and_skips_legacy_servers(self):
        def rpc(peer, service, method, request=None, timeout=None):
            if method == 'Ready':
                return Record(pool='pool', supports_web_queries=peer != 'a')
            self.assertEqual((peer, method), ('b', 'Execute'))
            self.assertEqual(vars(request), dict(explain_sql='SELECT 1', query_partitions=4096))
            return 'plan'

        with self.client(rpc) as client:
            self.assertEqual(client.execute('SELECT 1', threading.Event(), query_partitions=4096, explain=True), 'plan')

    def test_resume_reuses_batch_and_skips_mismatched_pool(self):
        request = Record(request_id='query', cursor_id='cursor', sequence=12)
        received = []
        def rpc(peer, service, method, message=None, timeout=None):
            if method == 'Ready':
                return Record(pool='wrong' if peer == 'b' else 'pool', supports_web_queries=True)
            received.append((peer, method, message.request_id, message.cursor_id, message.sequence))
            if peer == 'a':
                raise self.Unavailable()
            return 'ok'

        with self.client(rpc) as client:
            self.assertEqual(client.resume('FetchBatch', request, timeout=65), 'ok')
        self.assertEqual(received, [(peer, 'FetchBatch', 'query', 'cursor', 12) for peer in ('a', 'c')])

    def test_console_rejects_ambiguous_frontends_and_bad_endpoints(self):
        with self.assertRaisesRegex(ValueError, 'duplicate'):
            normalize_arguments('console', ['--console-duckdb-endpoints=a:1', '--console-duckdb-endpoints=b:2'])
        for value in ('', 'a:0', 'a:65536', 'a:1,', 'http://a:1', ','.join(f'a:{n}' for n in range(1, 18))):
            with self.subTest(value=value), self.assertRaises(ValueError):
                server.duckdb_client.endpoints(value)
        with self.assertRaisesRegex(ValueError, 'only DuckDB'):
            launch_spec('console', dict(console_duckdb_endpoints='a:1', console_frontend_directory='/pg'))


class ApplicationResident(unittest.TestCase):
    def test_observation_bounds_optional_monitor_and_large_ids_stay_exact(self):
        row = Record(id='query-1', state='succeeded', phase='done', created_ms=1000,
                     started_ms=1100, finished_ms=1200, detail='', execution_plan='summary', events='',
                     stage_statistics='', HasField=lambda field: False)
        value = Record(queries=[row], observed_at_ms=1500, HasField=lambda field: field == 'compaction',
                       compaction=Record(mode='independent', enabled=True, selector_pid=9007199254740993,
                         queued=0, running=1, reserved_slots=1, slot_limit=2, pending_tables=3,
                         HasField=lambda field: True))
        with patch.object(resident, 'rpc', return_value=value) as rpc:
            records, monitor = resident.observations('master:1', include_monitor=True)
            self.assertEqual(records[0]['created_at'], 1)
            self.assertEqual(records[0]['observed_at'], 1.5)
            self.assertEqual(monitor['pid'], 9007199254740993)
            rpc.assert_called_once_with('master:1', 'Cluster', 'Observe')
            value.queries = [row] * 32
            self.assertEqual(len(resident.observations('master:1')), 32)
            value.queries = [row] * 33
            with self.assertRaisesRegex(ValueError, 'count exceeded'): resident.observations('master:1')

    def test_membership_bounds_and_stale_state_are_not_owned_process_claims(self):
        row = Record(worker_id='w', incarnation='i', registration='r', endpoint=Record(host='worker', port=2),
                     state='draining', slots=8, threads=16, memory_bytes=1024, reserved=2, occupied=1)
        value = Record(members=[row])
        with patch.object(resident, 'rpc', return_value=value):
            node = resident.members('master:1')[0]
            self.assertEqual(node['endpoint'], 'worker:2'); self.assertTrue(node['online'])
            self.assertFalse(node['owned']); self.assertIsNone(node['pid']); self.assertIsNone(node['rss_bytes'])
            row.state = 'lost'; self.assertFalse(resident.members('master:1')[0]['online'])
            value.members = [row] * 65537
            with self.assertRaisesRegex(ValueError, 'count exceeded'): resident.members('master:1')

    def test_catalog_schema_keeps_decimal_and_unsigned_metadata_and_bounds(self):
        fields = [Record(id=42, name='price', type=Record(kind=1, precision=38, scale=9), nullable=True),
                  Record(id=99, name='counter', type=Record(kind=18, precision=0, scale=0), nullable=False)]
        self.assertEqual(resident.Catalog.schema(fields), [
            {'field_id': 42, 'name': 'price', 'type': 'decimal', 'precision': 38, 'scale': 9, 'nullable': True},
            {'field_id': 99, 'name': 'counter', 'type': 'uint64', 'precision': 0, 'scale': 0, 'nullable': False}])
        for invalid in ([], fields * 501):
            with self.assertRaisesRegex(ValueError, 'schema size'): resident.Catalog.schema(invalid)
        catalog = resident.Catalog('metadata:1')
        with patch.object(catalog, 'call') as call:
            with self.assertRaisesRegex(ValueError, 'catalog.namespace.table'): catalog.describe('missing.parts')
            with self.assertRaisesRegex(ValueError, 'catalog.namespace.table'): catalog.layout('too.many.name.parts', 'uri')
            call.assert_not_called()


class ApplicationPgAdapter(unittest.TestCase):
    def library(self):
        lib = Mock()
        lib.PQconnectdbParams.return_value = 11
        lib.PQstatus.return_value = 0
        lib.PQbackendPID.return_value = 123
        lib.PQsendQueryParams.return_value = lib.PQsetSingleRowMode.return_value = 1
        return lib

    def connect(self, lib):
        return resident.PgConnection(lib, {'socket': '/tmp/pg', 'port': 123, 'user': 'reader'})

    def test_connection_parameters_and_failure_close_once(self):
        lib = self.library(); connection = self.connect(lib)
        keys, values, expand = lib.PQconnectdbParams.call_args.args
        self.assertEqual(dict(zip(list(keys)[:-1], list(values)[:-1])),
                         {b'host': b'/tmp/pg', b'port': b'123', b'user': b'reader', b'dbname': b'postgres',
                          b'connect_timeout': b'3', b'application_name': b'lemo-web', b'client_encoding': b'UTF8'})
        self.assertEqual(expand, 0); self.assertEqual(connection.pid, 123)
        connection.close(); connection.close(); lib.PQfinish.assert_called_once_with(11)
        lib = self.library(); lib.PQstatus.return_value = 1; lib.PQerrorMessage.return_value = b'offline'
        with self.assertRaises(resident.PgError) as failure:
            self.connect(lib)
        self.assertEqual(failure.exception.sqlstate, '08006'); lib.PQfinish.assert_called_once_with(11)
        lib = self.library(); lib.PQconnectdbParams.return_value = None
        with self.assertRaises(resident.PgError): self.connect(lib)
        lib.PQfinish.assert_not_called()

    def test_stream_preserves_null_empty_utf8_parameters_and_clears_each_result(self):
        lib = self.library(); connection = self.connect(lib)
        lib.PQgetResult.side_effect = [21, 22, None]
        lib.PQresultStatus.side_effect = [9, 2]
        lib.PQnfields.return_value = 3
        lib.PQntuples.side_effect = [1, 0]
        lib.PQfname.side_effect = lambda result, col: [b'a', b'b', b'c'][col]
        lib.PQftype.side_effect = lambda result, col: [20, 25, 999][col]
        lib.PQgetisnull.side_effect = lambda result, row, col: col == 0
        lib.PQgetvalue.side_effect = lambda result, row, col: [b'ignored', b'', '你好'.encode()][col]
        batches = list(connection.execute('select $1', ['value']))
        self.assertEqual(batches[0][1], [[None, '', '你好']]); self.assertEqual(batches[1][1], [])
        self.assertEqual(batches[0][0], [{'name': 'a', 'type': 'BIGINT'}, {'name': 'b', 'type': 'TEXT'}, {'name': 'c', 'type': 'PG type 999'}])
        call = lib.PQsendQueryParams.call_args.args
        self.assertEqual(call[:3], (11, b'select $1', 1)); self.assertEqual(list(call[4]), [b'value'])
        self.assertEqual([c.args[0] for c in lib.PQclear.call_args_list], [21, 22]); connection.close()

    def test_query_error_drains_all_results_then_preserves_sqlstate(self):
        lib = self.library(); connection = self.connect(lib)
        lib.PQgetResult.side_effect = [21, 22, None]; lib.PQresultStatus.side_effect = [7, 1]
        lib.PQresultErrorField.side_effect = lambda result, code: b'division by zero' if code == ord('M') else b'22012'
        lib.PQnfields.return_value = lib.PQntuples.return_value = 0
        with self.assertRaises(resident.PgError) as failure: list(connection.execute('bad'))
        self.assertEqual(failure.exception.sqlstate, '22012'); self.assertEqual(str(failure.exception), 'division by zero')
        self.assertEqual([c.args[0] for c in lib.PQclear.call_args_list], [21, 22]); connection.close()

    def test_generator_close_releases_current_result_and_send_failure_is_typed(self):
        lib = self.library(); connection = self.connect(lib)
        lib.PQgetResult.side_effect = [21, None]; lib.PQresultStatus.return_value = 2
        lib.PQnfields.return_value = lib.PQntuples.return_value = 0
        stream = connection.execute('select'); next(stream); stream.close(); lib.PQclear.assert_called_once_with(21)
        lib.PQsendQueryParams.return_value = 0; lib.PQerrorMessage.return_value = b'lost'
        with self.assertRaises(resident.PgError) as failure: next(connection.execute('select'))
        self.assertEqual(failure.exception.sqlstate, '08006'); connection.close()


class ApplicationHttp(unittest.TestCase):
    def handler(self, path='/api/queries', body=b'{}', host='localhost:18765', origin=None):
        h = server.Handler.__new__(server.Handler)
        h.server = Record(server_address=('127.0.0.1', 18765), app=Mock())
        h.path = path; h.rfile = io.BytesIO(body); h.wfile = io.BytesIO(); h.headers = Message()
        h.headers['Host'] = host; h.headers['Content-Length'] = str(len(body)); h.headers['Content-Type'] = 'application/json'
        if origin is not None: h.headers['Origin'] = origin
        h._send = Mock(); return h

    def test_host_and_origin_refuse_before_application_or_body_access(self):
        for host, origin in [('foreign:18765', None), ('localhost:18765', 'https://localhost:18765'),
                             ('localhost:18765', 'http://foreign:18765'), ('localhost', None)]:
            with self.subTest(host=host, origin=origin):
                h = self.handler(host=host, origin=origin); h.do_POST()
                self.assertEqual(h._send.call_args.args[0], 403); h.server.app.submit.assert_not_called()
                self.assertEqual(h.rfile.tell(), 0)
        h = self.handler('/api/state', host='foreign:18765'); h.do_GET()
        self.assertEqual(h._send.call_args.args[0], 403); h.server.app.state.assert_not_called()

    def test_json_bounds_type_routes_and_application_errors(self):
        for body in [b'', b'{', b'[]', b'null', b'x' * 131073]:
            with self.subTest(body=body[:10]):
                h = self.handler(body=body); h.do_POST()
                self.assertEqual(h._send.call_args.args[0], 400); h.server.app.submit.assert_not_called()
        h = self.handler(body=b'{}' + b' ' * 131070, origin='http://localhost:18765')
        h.server.app.submit.return_value = {'id': 'accepted'}; h.do_POST()
        h.server.app.submit.assert_called_once_with({}); h._send.assert_called_once_with(202, {'id': 'accepted'})
        h = self.handler('/api/catalog/resolve', body=b'{"table":"cat.ns.t"}')
        h.server.app.resolve_table.return_value = {'source': 'cat.ns.t'}; h.do_POST()
        h._send.assert_called_once_with(200, {'source': 'cat.ns.t'})
        for error, code in [(ValueError('bad'), 400), (RuntimeError('internal'), 500)]:
            h = self.handler(); h.server.app.submit.side_effect = error; h.do_POST()
            self.assertEqual(h._send.call_args.args, (code, {'error': str(error)}))
        h = self.handler('/not-a-command'); h.do_POST(); self.assertEqual(h._send.call_args.args[0], 404)

    def test_get_identity_validation_and_missing_query_mapping(self):
        for path in ['/api/queries/../secret', '/api/queries/' + 'A' * 32, '/api/executions/' + 'a' * 81]:
            h = self.handler(path); h.do_GET(); self.assertEqual(h._send.call_args.args[0], 404)
            h.server.app.detail.assert_not_called(); h.server.app.execution_detail.assert_not_called()
        h = self.handler('/api/queries/' + 'a' * 32); h.server.app.detail.side_effect = KeyError('missing')
        h.do_GET(); self.assertEqual(h._send.call_args.args[0], 404)

    def test_csv_stream_releases_reader_on_broken_connection(self):
        h = self.handler('/api/queries/' + 'a' * 32 + '/result'); released = []
        @contextmanager
        def result(identity):
            self.assertEqual(identity, 'a' * 32)
            try: yield b'col\n', iter([b'payload\n'])
            finally: released.append(True)
        h.server.app.result_stream.side_effect = result
        h.connection = Mock()
        h.send_response = Mock(); h.send_header = Mock(); h.end_headers = Mock()
        h.wfile = Mock(); h.wfile.write.side_effect = BrokenPipeError()
        h.do_GET(); self.assertEqual(released, [True]); h._send.assert_not_called()
        h.wfile.write.assert_called_once()
        self.assertTrue(h.close_connection)

    def test_cluster_console_reads_moved_frontend_and_role_snapshot(self):
        with tempfile.TemporaryDirectory() as directory, patch.object(server, 'PgLibrary'):
            root = Path(directory)
            (root/'frontend/conf').mkdir(parents=True)
            (root/'frontend/conf/frontend.json').write_text(json.dumps(dict(
                version=1, portal_abi=2, master='m:1', cluster=True, managed_socket=True,
                socket='/old/socket', install='pg')))
            (root/'master/tmp').mkdir(parents=True)
            (root/'master/tmp/master.startup.json').write_text(json.dumps(dict(master_listen_endpoint='m:1')))
            app = server.Console.__new__(server.Console)
            app.opts = Record(frontend_dir=root/'frontend', deployment_info=root/'console/tmp/console-deployment.json')
            app.master = None
            app._load_frontend()
            self.assertEqual(app.config['socket'], str(root/'frontend/tmp/socket'))
            snapshot = app._local_startup_config('master')
            self.assertEqual(snapshot['config_file'], str(root/'master/conf/master.conf'))
            self.assertIn('m:1', snapshot.values())

    def test_query_partitions_default_and_endpoints(self):
        with tempfile.TemporaryDirectory() as directory, patch.object(server.threading, 'Thread'):
            app = server.Console.__new__(server.Console)
            app.root = Path(directory); app.lock = threading.RLock(); app.closed = threading.Event()
            app.pg = Mock(); app.jobs = {}; app.query_threads = []
            for options, expected in [({}, 2), ({'query_partitions': 1}, 1), ({'query_partitions': 4096}, 4096)]:
                job = app.submit({'sql': 'select 1', **options})
                self.assertEqual(job['query_partitions'], expected)
                self.assertNotIn('partitions', job)

    def test_submit_refusal_preserves_job_registry_and_workspace(self):
        with tempfile.TemporaryDirectory() as directory:
            app = server.Console.__new__(server.Console)
            app.root = Path(directory); app.lock = threading.RLock(); app.closed = threading.Event()
            app.pg = Mock(); app.jobs = {}; app.query_threads = []
            for request in [{'sql': ''}, {'sql': 'a' * 65537}, {'sql': 'a\0b'},
                            {'sql': 'select', 'partitions': 4}, {'sql': 'select', 'query_partitions': True},
                            {'sql': 'select', 'query_partitions': 0}, {'sql': 'select', 'query_partitions': 4097},
                            {'sql': 'select', 'query_partitions': '2'}, {'sql': 'select', 'query_partitions': 1.5},
                            {'sql': 'select', 'mode': 'other'}]:
                with self.subTest(request=str(request)[:60]), self.assertRaises(ValueError): app.submit(request)
                self.assertEqual(app.jobs, {}); self.assertEqual(list(app.root.iterdir()), [])
            app.jobs = {str(i): {'status': 'queued'} for i in range(8)}
            with self.assertRaisesRegex(ValueError, '8'): app.submit({'sql': 'select'})
            self.assertEqual(len(app.jobs), 8); self.assertEqual(list(app.root.iterdir()), [])
            app.jobs.clear(); app.closed.set()
            with self.assertRaisesRegex(ValueError, 'Web'): app.submit({'sql': 'select'})
            self.assertEqual(list(app.root.iterdir()), [])

    def test_response_headers_and_utf8_length_are_exact(self):
        h = self.handler(); h.send_response = Mock(); h.send_header = Mock(); h.end_headers = Mock()
        server.Handler._send(h, 200, {'text': '你好'})
        headers = dict(c.args for c in h.send_header.call_args_list)
        self.assertEqual(int(headers['Content-Length']), len(h.wfile.getvalue()))
        self.assertEqual(json.loads(h.wfile.getvalue()), {'text': '你好'})
        self.assertEqual(headers['Cache-Control'], 'no-store'); self.assertEqual(headers['X-Content-Type-Options'], 'nosniff')
        self.assertIn("frame-ancestors 'none'", headers['Content-Security-Policy'])


if __name__ == '__main__': unittest.main()
