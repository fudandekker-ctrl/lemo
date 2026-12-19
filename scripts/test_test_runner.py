"""Runner contracts, including real isolated CMake/CTest fixtures; no engine needed."""
import contextlib
import gzip
import hashlib
import io
import json
import re
from pathlib import Path
import shutil
import subprocess
import sys
import tarfile
import tempfile
import unittest
from unittest.mock import patch
from types import SimpleNamespace

from bootstrap_provenance import verify_receipt, write_receipt
import run_tests as runner
import test_environment as environment
import bootstrap_grpc as grpc_bootstrap
import check_module_boundaries as boundaries
from bootstrap_iceberg import extract_source


class SharedDdlAdmissionContracts(unittest.TestCase):
    def test_shared_host_reuses_process_and_propagates_failure(self):
        from iceberg_ddl_admission_fixture import AdmissionPool
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            host = root / 'host.py'
            host.write_text(r"""import os, sys
from pathlib import Path
sys.path.insert(0, sys.argv[1])
from iceberg_ddl_admission_fixture import serve_admission
Path(sys.argv[2]).open('a').write(str(os.getpid()) + '\n')
def check(case):
    if case.endswith('default'):
        raise AssertionError('injected rejection failure')
serve_admission(int(os.environ['LEMO_DDL_ADMISSION_FD']), check)
""")
            starts = root / 'starts'
            command = [sys.executable, str(host), str(Path(__file__).parent), str(starts), '--case']
            pool = AdmissionPool()
            with patch.dict(runner.os.environ, {'LEMO_PYTEST_REPORT_DIR': str(root)}):
                try:
                    pool.run([*command, 'add_column_reject_duplicate_lowercase'], 10)
                    pool.run([*command, 'add_column_reject_duplicate_uppercase'], 10)
                    self.assertEqual(len(starts.read_text().splitlines()), 1)
                    with self.assertRaisesRegex(AssertionError, 'injected rejection failure'):
                        pool.run([*command, 'add_column_reject_default'], 10)
                    self.assertIsNone(pool.host)
                    pool.run([*command, 'add_column_reject_duplicate_quoted'], 10)
                    self.assertEqual(len(starts.read_text().splitlines()), 2)
                    pool.run([*command, 'create_reject_mixed_case_column'], 10)
                    self.assertEqual(len(starts.read_text().splitlines()), 3)
                finally:
                    pool.close()

    def test_shared_host_exit_stops_surviving_children(self):
        import os
        import time
        from iceberg_ddl_admission_fixture import AdmissionPool
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            pidfile = root / 'child-pid'
            program = ("import os,subprocess,sys; from pathlib import Path; "
                       "p=subprocess.Popen([sys.executable,'-c','import time; time.sleep(30)']); "
                       "Path(sys.argv[1]).write_text(str(p.pid)); os._exit(1)")
            pool = AdmissionPool()
            with patch.dict(runner.os.environ, {'LEMO_PYTEST_REPORT_DIR': str(root)}):
                with self.assertRaisesRegex(AssertionError, 'host exited'):
                    pool.run([sys.executable, '-c', program, str(pidfile), '--case',
                              'add_column_reject_default'], 10)
            child = int(pidfile.read_text())
            try:
                deadline = time.monotonic() + 5
                while True:
                    try:
                        os.kill(child, 0)
                    except ProcessLookupError:
                        break
                    self.assertLess(time.monotonic(), deadline, 'host left its child alive')
                    time.sleep(0.02)
            finally:
                try:
                    os.kill(child, 9)
                except ProcessLookupError:
                    pass

    def test_shared_host_timeout_discards_environment(self):
        from iceberg_ddl_admission_fixture import AdmissionPool
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            pool = AdmissionPool()
            with patch.dict(runner.os.environ, {'LEMO_PYTEST_REPORT_DIR': str(root)}):
                with self.assertRaises(TimeoutError):
                    pool.run([sys.executable, '-c', 'import time; time.sleep(30)', '--case',
                              'add_column_reject_default'], 0.1)
            self.assertIsNone(pool.host)


class Contracts(unittest.TestCase):
    def test_complete_material_check_prepares_only_in_environment_phase(self):
        from unittest.mock import Mock
        import os
        for mode, expected in (('--environment-only', True), ('--execute-only', False)):
            with self.subTest(mode=mode), tempfile.TemporaryDirectory() as tmp:
                args = runner.parser().parse_args(['--tests', 'repository_downloads', mode])
                instance = runner.Runner(Path(tmp), args)
                selection = {'main': [], 'metadata': [], 'auxiliary': ['repository_downloads']}
                env = Mock()
                env.identity.return_value = {}
                for name in ('component_package_info', 'package_info', 'metadata_package_info',
                             'duckdb_package_info', 'cppgc_package_info'):
                    delattr(env, name)
                policies = []
                def verify(root):
                    policies.append(os.environ.get('LEMO_PREPARE_LFS_MATERIALS'))
                    return {'files': 1, 'bytes': 3}
                with patch.object(instance, 'selection', return_value=({}, selection)), \
                     patch.object(runner, 'features_for', return_value=set()), \
                     patch.object(runner, 'Environment', return_value=env), \
                     patch.object(instance, 'execute', return_value=True), \
                     patch('repository_downloads.verify', side_effect=verify) as check:
                    self.assertEqual(instance.run(), 0)
                self.assertEqual(check.called, expected)
                self.assertEqual(policies, ['1'] if expected else [])

    def test_nightly_build_parallelism_defaults_are_independent_of_local_defaults(self):
        with patch.dict(runner.os.environ, {'LEMO_TPCDS_REMOTE_CONFIG': ''}):
            for argv, expected in [(['--nightly', '--list'], 16),
                                   (['--nightly', '--build-jobs', '7'], 7),
                                   (['--nightly', '--build-jobs=9'], 9),
                                   (['--tpcds-lemo-once', '--list'], 16),
                                   (['--tpcds-trace', '1', '--list'], 16)]:
                with self.subTest(argv=argv), patch('nightly_remote.site_config', return_value={'build_jobs': 16}):
                    args = runner.parser().parse_args(argv)
                    runtime = runner.Runner(runner.ROOT, args)
                    self.assertEqual(runtime.args.build_jobs, expected)
                    self.assertEqual(runtime.report['build_jobs'], expected)
            args = runner.parser().parse_args(['--tests', 'documentation'])
            local = args.build_jobs
            with patch('nightly_remote.site_config', side_effect=AssertionError('local builds do not read nightly site')):
                self.assertEqual(runner.Runner(runner.ROOT, args).args.build_jobs, local)

    def test_core_coverage_requires_raw_profiles(self):
        args = runner.parser().parse_args(['--core-coverage', '--build-dir', 'build/core-coverage'])
        runtime = runner.Runner(runner.ROOT, args)
        with tempfile.TemporaryDirectory() as temporary:
            runtime.output = Path(temporary)
            with self.assertRaisesRegex(environment.EnvironmentError, 'no raw profiles'):
                runtime.collect_core_coverage()

    def test_core_coverage_exports_selected_binary_and_source_evidence(self):
        args = runner.parser().parse_args(['--core-coverage', '--build-dir', 'build/core-coverage'])
        runtime = runner.Runner(runner.ROOT, args)
        with tempfile.TemporaryDirectory() as temporary:
            runtime.output = Path(temporary)
            profiles = runtime.output / 'coverage' / 'profiles'
            profiles.mkdir(parents=True)
            (profiles / 'test.profraw').write_bytes(b'profile')
            binary = runtime.output / 'native-test'
            binary.write_bytes(b'binary')
            runtime.report['main_registration'] = [{'command': [str(binary)]}]
            commands = []
            def command(argv, **kwargs):
                commands.append(list(map(str, argv)))
                return SimpleNamespace(stdout=json.dumps({'data': [{'files': [
                    {'filename': 'task_runtime.cpp', 'summary': {'lines': {'count': 2, 'covered': 1}}}]}]}))
            with patch.object(runtime, 'command', side_effect=command), patch.object(runner.shutil, 'which', side_effect=lambda name: '/llvm/' + name):
                runtime.collect_core_coverage()
            self.assertEqual(commands[0][1:3], ['merge', '-sparse'])
            self.assertEqual(commands[1][1:3], ['export', str(binary)])
            self.assertEqual(len(runtime.report['core_coverage']['sources_sha256']), 4)
            self.assertEqual(runtime.report['core_coverage']['files']['task_runtime.cpp']['lines']['covered'], 1)
            self.assertTrue(Path(runtime.report['core_coverage']['export']).is_file())

    def test_pg_coverage_exports_pg_manifest_and_unlinked_sources(self):
        args = runner.parser().parse_args(['--pg-coverage', '--build-dir', 'build/pg-coverage'])
        runtime = runner.Runner(runner.ROOT, args)
        with tempfile.TemporaryDirectory() as temporary:
            runtime.output = Path(temporary)
            profiles = runtime.output / 'coverage' / 'profiles'
            profiles.mkdir(parents=True)
            (profiles / 'test.profraw').write_bytes(b'profile')
            binary = runtime.output / 'native-test'
            binary.write_bytes(b'binary')
            runtime.report['main_registration'] = [{'command': [str(binary)]}]
            commands = []
            def command(argv, **kwargs):
                commands.append(list(map(str, argv)))
                return SimpleNamespace(stdout=json.dumps({'data': [{'files': [
                    {'filename': str(runner.ROOT / 'modules/frontend/postgres/src/pg_gateway.cpp'), 'summary': {'lines': {'count': 2, 'covered': 1}}},
                    {'filename': str(runner.ROOT / 'modules/frontend/postgres/src/pg_session.hpp'), 'summary': {'lines': {'count': 4, 'covered': 3}}}]}]}))
            with patch.object(runtime, 'command', side_effect=command), patch.object(runner.shutil, 'which', side_effect=lambda name: '/llvm/' + name):
                runtime.collect_core_coverage()
            self.assertEqual(commands[0][1:3], ['merge', '-sparse'])
            self.assertEqual(commands[1][1:3], ['export', str(binary)])
            self.assertEqual(len(runtime.report['pg_coverage']['sources_sha256']), 9)
            self.assertEqual(runtime.report['pg_coverage']['files'][str(runner.ROOT / 'modules/frontend/postgres/src/pg_gateway.cpp')]['lines']['covered'], 1)
            self.assertEqual(runtime.report['pg_coverage']['files'][str(runner.ROOT / 'modules/frontend/postgres/src/pg_session.hpp')]['lines']['covered'], 3)
            self.assertEqual(len(runtime.report['pg_coverage']['unlinked_sources']), 7)
            self.assertTrue(all('/frontend/postgres/' in source for source in runtime.report['pg_coverage']['sources_sha256']))
            self.assertIn(str(runner.ROOT / 'modules/frontend/postgres/src/pg_session.hpp'), runtime.report['pg_coverage']['sources_sha256'])
            self.assertTrue(Path(runtime.report['pg_coverage']['export']).is_file())

    def setUp(self):
        from unittest.mock import patch
        isolation = patch.dict('os.environ', {'LEMO_DOWNLOADS_DIR': ''})
        isolation.start()
        self.addCleanup(isolation.stop)

    def test_pg_resident_root_fails_before_environment_preparation(self):
        for mode in ('--execute-only', '--check-only', ''):
            args = runner.parser().parse_args(['--tests', 'pg_resident'] + ([mode] if mode else []))
            run = runner.Runner(Path(__file__).resolve().parents[1], args)
            with patch('pg_frontend.os.geteuid', return_value=0), patch.object(runner, 'Environment') as prepare:
                with self.assertRaisesRegex(environment.EnvironmentError, 'non-root OS user'):
                    run.run()
                prepare.assert_not_called()

    def test_pg_resident_build_and_preview_allow_root(self):
        args = runner.parser().parse_args(['--tests', 'pg_resident', '--list'])
        with patch('pg_frontend.os.geteuid', return_value=0), contextlib.redirect_stdout(io.StringIO()):
            self.assertEqual(runner.Runner(Path(__file__).resolve().parents[1], args).run(), 0)
        for mode in ('--environment-only', '--build-only', '--prepare-only', '--execute-only'):
            args = runner.parser().parse_args(['--tests', 'pg_resident', mode])
            uid = 1000 if mode == '--execute-only' else 0
            with patch('pg_frontend.os.geteuid', return_value=uid), \
                    patch.object(runner, 'Environment', side_effect=RuntimeError('reached environment')):
                with self.assertRaisesRegex(RuntimeError, 'reached environment'):
                    runner.Runner(Path(__file__).resolve().parents[1], args).run()

    def test_frontend_init_rejects_root_before_commands_and_writes(self):
        import pg_frontend
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary) / 'frontend'
            argv = ['pg_frontend.py', 'init', str(root), '--frontend-pg-master-endpoint', 'localhost:1', '--frontend-pg-password-file', '/absent']
            with patch.object(sys, 'argv', argv), patch.object(pg_frontend.os, 'geteuid', return_value=0), \
                    patch.object(pg_frontend, 'command') as command:
                with self.assertRaisesRegex(ValueError, 'non-root OS user'):
                    pg_frontend.main()
                command.assert_not_called()
            self.assertFalse(root.exists())

    def test_frontend_init_directory_preflight(self):
        import pg_frontend
        with tempfile.TemporaryDirectory() as temporary:
            parent = Path(temporary)
            root, socket = parent / 'frontend', parent / 'socket'
            with patch.object(pg_frontend.os, 'geteuid', return_value=1000), \
                    patch.object(pg_frontend.os, 'access', return_value=True):
                pg_frontend.preflight_init(root, socket)
                self.assertFalse(root.exists())
                socket.mkdir()
                with patch.object(pg_frontend.os, 'geteuid', return_value=socket.stat().st_uid + 1000):
                    with self.assertRaisesRegex(ValueError, 'owned by the current OS user'):
                        pg_frontend.preflight_init(root, socket)
            socket.rmdir()
            with patch.object(pg_frontend.os, 'geteuid', return_value=1000), \
                    patch.object(pg_frontend.os, 'access', return_value=False):
                with self.assertRaisesRegex(ValueError, 'parent directory must exist and be writable'):
                    pg_frontend.preflight_init(root, socket)

    def test_remote_observation_deadline_opt_out_is_explicit_and_scoped(self):
        with tempfile.TemporaryDirectory() as tmp:
            config = Path(tmp) / 'remote.json'
            env = {'LEMO_TPCDS_REMOTE_CONFIG': str(config)}
            for value, expected in [(0, None), (1800, 1800)]:
                config.write_text(json.dumps({'observation_timeout_seconds': value}))
                self.assertEqual(runner.auxiliary_timeout('tpcds_remote', env, 900), expected)
                self.assertEqual(runner.auxiliary_timeout('worker_node', env, 900), 900)
            config.write_text('{}')
            self.assertEqual(runner.auxiliary_timeout('tpcds_remote', env, 900), 900)
            for value in [-1, True, '0', None]:
                config.write_text(json.dumps({'observation_timeout_seconds': value}))
                with self.assertRaises(ValueError):
                    runner.auxiliary_timeout('tpcds_remote', env, 900)

    def test_hdfs_toolchain_range_download_checks_ranges_and_assembles(self):
        import bootstrap_hdfs_extension as writer
        payload=b'a'*(2*1024*1024)+b'final'
        def response(request, **kwargs):
            interval=request.get_header('Range').split('=')[1]
            start,end=map(int,interval.split('-'))
            result=io.BytesIO(payload[start:end+1])
            result.status=206
            result.headers={'Content-Range':f'bytes {start}-{end}/{len(payload)}'}
            return result
        with tempfile.TemporaryDirectory() as temporary:
            target=Path(temporary)/'archive.download'
            with patch.object(writer.urllib.request,'urlopen',side_effect=response):
                self.assertTrue(writer.range_download('https://example.test/archive',target))
            self.assertEqual(target.read_bytes(),payload)
            shutil.rmtree(target.with_name(target.name+'.parts'))
            def invalid(request, **kwargs):
                result=response(request,**kwargs)
                if request.get_header('Range')!='bytes=0-0':result.headers['Content-Range']='invalid'
                return result
            target.unlink()
            with patch.object(writer.urllib.request,'urlopen',side_effect=invalid):
                with self.assertRaisesRegex(RuntimeError,'range response differs'):
                    writer.range_download('https://example.test/archive',target)
            self.assertFalse(target.exists())

    def test_hdfs_archive_short_body_retries_and_never_publishes_bad_bytes(self):
        import bootstrap_hdfs_extension as writer
        payload = b'a' * 81597
        expected = hashlib.sha256(payload).hexdigest()
        url = 'https://static.crates.io/crates/example/example-1.0.crate'
        with tempfile.TemporaryDirectory() as temporary:
            target = Path(temporary) / 'example-1.0.crate'
            with patch.object(writer.urllib.request, 'urlopen',
                              side_effect=[io.BytesIO(payload[:65535]), io.BytesIO(payload)]) as fetch, \
                    patch.object(writer.time, 'sleep'), \
                    patch.object(writer, 'copy_archive', return_value=False):
                writer.download(url, target, expected)
            self.assertEqual(fetch.call_count, 2)
            self.assertEqual(target.read_bytes(), payload)
            target.unlink()
            with patch.object(writer.urllib.request, 'urlopen',
                              side_effect=lambda *args, **kwargs: io.BytesIO(payload[:65535])) as fetch, \
                    patch.object(writer.time, 'sleep'), \
                    patch.object(writer, 'copy_archive', return_value=False):
                with self.assertRaisesRegex(OSError, 'checksum mismatch'):
                    writer.download(url, target, expected)
            self.assertEqual(fetch.call_count, 4)
            self.assertFalse(target.exists())
            self.assertEqual(target.with_suffix('.download').read_bytes(), payload[:65535])

    def test_native_hdfs_create_patch_and_private_source_protection(self):
        import bootstrap_hdfs_extension as writer
        original=('Err(HdfsError::IOError(ref e)) if attempt == 0 => {\n'
                  'Err(_) if attempts >= self.proxy_connections.len() - 1 => return result,\n')
        revision='8f0f6588e54b97a37ff3a2d87a6027bb8f0aec72'
        with tempfile.TemporaryDirectory() as temporary:
            root=Path(temporary)
            path=root/'cargo-home/git/checkouts/native/8f0f658/rust/src/hdfs/proxy.rs'
            path.parent.mkdir(parents=True);path.write_text(original)
            with patch.object(writer.subprocess,'check_output',side_effect=[revision,original]):
                writer.prevent_create_replay(root)
            updated=path.read_text()
            self.assertIn('attempt == 0 && method_name != "create"',updated)
            self.assertIn('method_name == "create" || attempts >=',updated)
            with patch.object(writer.subprocess,'check_output',side_effect=[revision,original]):
                writer.prevent_create_replay(root)
            self.assertEqual(path.read_text(),updated)
            path.write_text(updated+'// unknown modification\n')
            with patch.object(writer.subprocess,'check_output',side_effect=[revision,original]):
                with self.assertRaisesRegex(RuntimeError,'unrecognized modifications'):
                    writer.prevent_create_replay(root)
            self.assertTrue(path.read_text().endswith('// unknown modification\n'))
        with tempfile.TemporaryDirectory() as temporary, tempfile.TemporaryDirectory() as foreign:
            root=Path(temporary);outside=Path(foreign)/'rust/src/hdfs/proxy.rs'
            outside.parent.mkdir(parents=True);outside.write_text(original)
            link=root/'cargo-home/git/checkouts/native/8f0f658'
            link.parent.mkdir(parents=True);link.symlink_to(foreign,target_is_directory=True)
            with self.assertRaisesRegex(RuntimeError,'escapes private Cargo cache'):
                writer.prevent_create_replay(root)
            self.assertEqual(outside.read_text(),original)

    def test_native_hdfs_requires_actual_patched_package_rebuild(self):
        import bootstrap_hdfs_extension as writer
        bridge={'reason':'compiler-artifact','target':{'name':'hdfs_bridge'},'fresh':False}
        native={'reason':'compiler-artifact','target':{'name':'hdfs_native'},'fresh':True}
        with self.assertRaisesRegex(RuntimeError,'was not rebuilt'):
            writer.require_native_rebuild(json.dumps(bridge)+'\n'+json.dumps(native))
        native['fresh']=False
        writer.require_native_rebuild(json.dumps(native))

    def test_multiple_archive_caches_preserve_sources_and_existing_downloads(self):
        from types import SimpleNamespace
        with tempfile.TemporaryDirectory() as tmp:
            env = environment.Environment.__new__(environment.Environment)
            env.root=Path(tmp);env.deps=env.root/'.deps';env.duckdb=env.deps/'duckdb'
            (env.root/'scripts').mkdir()
            (env.root/'scripts/grpc-sources.json').write_text('[]')
            env.pg=env.deps/'pg';env.extensions=env.deps/'extensions'
            env.args=SimpleNamespace(duckdb_root=None,pg_deps=None,extensions_dir=None)
            first=env.root/'first';second=env.root/'second'
            for cache in [first,second]:(cache/'duckdb').mkdir(parents=True)
            (first/'duckdb/a.tar.gz').write_bytes(b'first')
            (second/'duckdb/b.tar.gz').write_bytes(b'second')
            (second/'duckdb/a.tar.gz').write_bytes(b'different')
            (second/'duckdb/libduckdb.so').write_bytes(b'not an archive')
            env.cache_archives([first,second])
            self.assertEqual((env.duckdb/'a.tar.gz').read_bytes(),b'first')
            self.assertEqual((env.duckdb/'b.tar.gz').read_bytes(),b'second')
            self.assertFalse((env.duckdb/'libduckdb.so').exists())
            self.assertEqual((second/'duckdb/a.tar.gz').read_bytes(),b'different')


    def test_boost_download_import_checks_git_blob_and_keeps_source_read_only(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            scripts = root / 'scripts'
            scripts.mkdir()
            shutil.copyfile(runner.ROOT / 'scripts/bootstrap_boost.py', scripts / 'bootstrap_boost.py')
            (scripts / 'grpc-sources.json').write_text('[]')
            data = b'fixed downloaded object'
            entry = {'path': 'include/boost/config.hpp', 'size': len(data),
                     'git_blob': hashlib.sha1(b'blob ' + str(len(data)).encode() + b'\0' + data).hexdigest()}
            (scripts / 'boost-headers.json').write_text(json.dumps({'version': '1.84.0', 'modules': [
                {'repository': 'boostorg/config', 'commit': 'fixed', 'files': [entry]}]}))
            cache = root / 'cache'
            source = cache / 'boost-downloads/config-fixed/include/boost/config.hpp'
            source.parent.mkdir(parents=True)
            source.write_bytes(data)
            env = environment.Environment.__new__(environment.Environment)
            env.root = root
            env.deps = root / '.deps'
            env.duckdb, env.pg, env.extensions = [env.deps / name for name in ('duckdb', 'pg', 'extensions')]
            env.args = SimpleNamespace(duckdb_root=None, pg_deps=None, extensions_dir=None)
            env.cache_archives(cache)
            imported = env.deps / 'boost-downloads/config-fixed/include/boost/config.hpp'
            self.assertEqual(imported.read_bytes(), data)
            self.assertEqual(source.read_bytes(), data)
            source.write_bytes(b'corrupt')
            with self.assertRaisesRegex(RuntimeError, 'checksum mismatch'):
                env.cache_archives(cache)
            self.assertEqual(imported.read_bytes(), data)
    def test_downloads_override_reaches_runner_and_restores_environment(self):
        import os
        with patch.dict(os.environ, {'LEMO_DOWNLOADS_DIR': '/previous'}):
            def selected(args):
                self.assertEqual(os.environ['LEMO_DOWNLOADS_DIR'], '/materials')
                return 0
            with patch.object(runner, '_main', side_effect=selected):
                self.assertEqual(runner.main(['--downloads-dir', '/materials', '--list']), 0)
            self.assertEqual(os.environ['LEMO_DOWNLOADS_DIR'], '/previous')
            with patch.object(runner, '_main', side_effect=lambda args: self.assertEqual(
                    os.environ['LEMO_DOWNLOADS_DIR'], '/previous')):
                runner.main(['--nightly', '--downloads-dir', '/remote/materials', '--list'])

    def test_prepare_entry_forwards_both_archive_caches(self):
        import prepare_dev
        calls = []
        def capture(command, **kwargs):
            calls.append(command)
            return SimpleNamespace(returncode=0)
        with patch.object(prepare_dev, 'default_jobs', return_value=(1,1)), \
                patch.object(prepare_dev.subprocess, 'run', side_effect=capture), contextlib.redirect_stdout(io.StringIO()):
            self.assertEqual(prepare_dev.main(['--phase','environment','--cache-from','/cache/first',
                                              '--cache-from','/cache/second', '--downloads-dir','/materials', '--hdfs-writer-git-bundle','/cache/native.bundle']), 0)
        self.assertEqual(len(calls), 2)
        for command in calls:
            self.assertEqual(command[command.index('--downloads-dir')+1], '/materials')
            self.assertIn('--hdfs-writer-git-bundle', command)
            self.assertEqual(command[command.index('--hdfs-writer-git-bundle')+1], '/cache/native.bundle')
            self.assertEqual([command[i+1] for i,v in enumerate(command) if v=='--cache-from'],
                             ['/cache/first','/cache/second'])
        self.assertEqual(runner.parser().parse_args(['--cache-from','/cache/first','--cache-from','/cache/second']).cache_from,
                         [Path('/cache/first'),Path('/cache/second')])

    def test_prepare_entry_keep_going_is_opt_in_and_preserves_failure(self):
        import prepare_dev
        for enabled in (False, True):
            calls = []
            def capture(command, **kwargs):
                calls.append(command)
                return SimpleNamespace(returncode=0 if '--list' in command else 17)
            arguments = ['--build-jobs', '3', '--prepare-timeout', '123']
            if enabled:
                arguments.append('--build-keep-going')
            with self.subTest(enabled=enabled), \
                    patch.object(prepare_dev, 'default_jobs', return_value=(1, 1)), \
                    patch.object(prepare_dev.subprocess, 'run', side_effect=capture), \
                    contextlib.redirect_stdout(io.StringIO()):
                self.assertEqual(prepare_dev.main(arguments), 17)
            self.assertEqual(len(calls), 2)
            for command in calls:
                self.assertEqual('--build-keep-going' in command, enabled)
                self.assertEqual(command[command.index('--build-jobs') + 1], '3')
                self.assertEqual(command[command.index('--prepare-timeout') + 1], '123')
            self.assertIn('--list', calls[0])
            self.assertIn('--prepare-only', calls[1])

    def test_nightly_prepare_preserves_read_only_pg_installation(self):
        import nightly_remote
        class Captured(Exception):
            pass
        with tempfile.TemporaryDirectory() as tmp:
            deployment = object.__new__(nightly_remote.Deployment)
            deployment.site = nightly_remote.site_config()
            deployment.base = '/fixture/run'
            deployment.directory = Path(tmp)
            (deployment.directory / 'source-transfer.json').write_text(json.dumps({'delta': False, 'bundle': True}))
            deployment.remote = SimpleNamespace(run=lambda *a, **k: '', upload=lambda *a, **k: None)
            deployment.launch = lambda *a, **k: 'fixture-build'
            deployment.docker = lambda *args, **kwargs: ''
            commands = []
            def capture(build, command, phase):
                commands.append(command)
                raise Captured()
            deployment.build_step = capture
            with self.assertRaises(Captured):
                deployment.prepare(runner.ROOT, {'source_sha256': 'fixture', 'build_keep_going': True}, 2, {})
            self.assertIn('--with-hdfspp', commands[0])
            self.assertIn('--build-keep-going', commands[0])
            self.assertNotIn('--duckdb-root', commands[0])
            self.assertEqual(commands[0][commands[0].index('--dependency-cache') + 1], '/native-cache')
            deployment.site.pop('hdfs_dataset', None)  # Exercise explicit source selection below.
            for source, expected in [
                ({'prefix': 'hdfs://cluster/data/'}, True),
                ({'prefix': 'hdfs://cluster/data/', 'environment': {'LEMO_STORAGE_HDFS_READ_BACKEND': ''}}, True),
                ({'prefix': 'hdfs://cluster/data/', 'environment': {'LEMO_STORAGE_HDFS_READ_BACKEND': 'webhdfs'}}, False),
                ({'prefix': 's3://bucket/data/', 'environment': {'LEMO_STORAGE_RESULT_ROOT_URI': 'hdfs://cluster/results'}}, True),
                ({'prefix': 's3://bucket/data/'}, False),
                ({'prefix': 'hdfs://cluster/data/', 'environment': {'LEMO_STORAGE_HDFS_READ_BACKEND': 'libhdfspp'}}, True),
            ]:
                with self.subTest(source=source):
                    deployment.site['object_source'] = source
                    with self.assertRaises(Captured):
                        deployment.prepare(runner.ROOT, {'source_sha256': 'fixture'}, 2, {})
                    self.assertEqual('--with-hdfspp' in commands[-1], expected)
            command = commands[0]
            self.assertEqual(command[command.index('--compiler-cache') + 1], 'ccache')
            self.assertNotIn('--pg-deps', command)
            self.assertEqual(command[command.index('--pg-source-archive') + 1], '/pg-source.tar.bz2')
            self.assertEqual(command[command.index('--dependency-reuse') + 1], 'auto')
            self.assertEqual([command[i+1] for i, value in enumerate(command) if value=='--cache-from'], ['/duckdb-cache','/grpc-cache','/deps'])

    def test_duckdb_sdk_verifies_json_header_and_cancellation_receipt(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            def bundle(path, entries):
                with tarfile.open(path, 'w:gz') as archive:
                    for name, data in entries.items():
                        member = tarfile.TarInfo(name); member.size = len(data)
                        archive.addfile(member, io.BytesIO(data))
            release = root / 'duckdb-shared-libs-test.tar.gz'
            bundle(release, {'duckdb.h': b'api', 'libduckdb': b'library'})
            source = root / 'vtest-source.tar.gz'
            json_header = 'duckdb-test/third_party/yyjson/include/yyjson.hpp'
            core_header = 'source/extension/core_functions/include/core_functions/scalar/generic_functions.hpp'
            bundle(source, {'duckdb-test/src/include/api.hpp': b'cpp', json_header: b'parser',
                            'duckdb-test/' + core_header.removeprefix('source/'): b'fixed core declarations'})
            for name, data in {'duckdb.h': b'api', 'libduckdb': b'library',
                               'source/src/include/api.hpp': b'cpp', core_header: b'fixed core declarations',
                               'source/extension/core_functions/include/core_functions/aggregate/distributive_functions.hpp': b'fixed aggregate declarations',
                               'source/extension/json/include/json_common.hpp': b'fixed JSON common declarations',
                               'source/extension/json/include/json_functions.hpp': b'fixed JSON function declarations',
                               'source/third_party/yyjson/include/yyjson.hpp': b'fixed JSON parser declarations',
                               'source/third_party/yyjson/include/yyjson_memory.hpp': b'fixed JSON allocator declarations',
                               'source/src/include/duckdb/third_party/yyjson.hpp': b'parser'}.items():
                target = root / name; target.parent.mkdir(parents=True, exist_ok=True); target.write_bytes(data)
            pin = SimpleNamespace(VERSION='test', SOURCE_SHA256=environment.digest(source),
                YYJSON_HEADER=json_header, native_target=lambda: 'test',
                ARTIFACTS={'test': (environment.digest(release), 0, 'libduckdb')})
            header = root / 'source/src/include/duckdb/third_party/yyjson.hpp'
            import bootstrap_duckdb_cancel as adapter
            with patch.object(environment, 'load_module', return_value=pin), \
                    patch.object(adapter, 'toolchain_identity', return_value={'compiler': 'fixed'}):
                # Official headers/library alone are no longer a valid production SDK.
                self.assertFalse(environment.verify_duckdb(root, root))
                for name in adapter.SOURCES:
                    path = root / name
                    if name.startswith('patches/'):
                        path = path / 'fixture.patch'
                    path.parent.mkdir(parents=True, exist_ok=True)
                    path.write_text('fixed recipe')
                (root / 'v2.0.0-source.tar.gz').write_bytes(source.read_bytes())
                (root / 'httpfs-source.tar.gz').write_bytes(b'fixed httpfs archive')
                (root / 'cancel-build.json').write_text(json.dumps({
                    'httpfs_commit': adapter.HTTPFS_COMMIT, 'httpfs_static': True, 'icu_static': True,
                    'machine': adapter.platform.machine(), 'toolchain': {'compiler': 'fixed'}}))
                write_receipt(root, root, adapter.SOURCES, adapter.outputs('libduckdb'))
                self.assertTrue(environment.verify_duckdb(root, root))
                header.unlink()
                self.assertFalse(environment.verify_duckdb(root, root))
                header.write_bytes(b'tampered')
                self.assertFalse(environment.verify_duckdb(root, root))
                header.write_bytes(b'parser')
                self.assertTrue(environment.verify_duckdb(root, root))

    def test_console_ui_node_is_a_selected_versioned_test_tool(self):
        with patch.object(runner.shutil,'which',return_value=None):
            with self.assertRaisesRegex(runner.EnvironmentError,r'18\+'):
                runner.console_ui_tool()
        for version,accepted in [('v16.20.2',False),('unknown',False),('v18.0.0',True),('v22.22.2',True)]:
            with self.subTest(version=version),patch.object(runner.shutil,'which',return_value='/mock/node'), \
                    patch.object(runner.subprocess,'run',return_value=subprocess.CompletedProcess([],0,version+'\n','')):
                if accepted:self.assertEqual(runner.console_ui_tool()['version'],version)
                else:
                    with self.assertRaisesRegex(runner.EnvironmentError,r'18\+'):
                        runner.console_ui_tool()
        with patch.object(runner.shutil,'which',return_value='/mock/node'), \
                patch.object(runner.subprocess,'run',side_effect=subprocess.TimeoutExpired('node',5)):
            with self.assertRaisesRegex(runner.EnvironmentError,'Cannot verify'):
                runner.console_ui_tool()

    def test_console_ui_list_does_not_require_the_test_tool(self):
        root=Path(__file__).resolve().parents[1]
        args=runner.parser().parse_args(['--tests','console_ui','--list'])
        with patch.object(runner.shutil,'which',return_value=None),contextlib.redirect_stdout(io.StringIO()):
            self.assertEqual(runner.Runner(root,args).run(),0)

    def test_selected_trace_rejects_invalid_modes_before_remote_work(self):
        for args in (['--tpcds-trace', '0'], ['--tpcds-trace', '72', '72'],
                     ['--tpcds-trace', '100'], ['--tpcds-trace', '72', '--nightly'],
                     ['--tpcds-trace', '72', '--prepare-only'],
                     ['--tpcds-trace', '72', '--spark-baseline', '/unused'],
                     ['--nightly', '--trace-shuffle-memory-bytes', '1024'],
                     ['--tpcds-trace', '72', '--trace-shuffle-memory-bytes', '-1'],
                     ['--tpcds-trace', '72', '--trace-shuffle-disk-bytes', str(2**63)]):
            with self.subTest(args=args), patch('nightly_remote.workflow') as remote:
                self.assertEqual(runner.main(args), 2)
                remote.assert_not_called()
        with patch('nightly_remote.workflow') as remote:
            self.assertEqual(runner.main(['--tpcds-trace', '72', '67', '64', '--list']), 0)
            remote.assert_not_called()

    def test_independent_environment_build_and_execution_phases(self):
        from unittest.mock import Mock
        for mode, prepare_environment, build, execute in (
                ('--environment-only', True, None, False),
                ('--build-only', False, True, False),
                ('--execute-only', False, False, True)):
            with self.subTest(mode=mode), tempfile.TemporaryDirectory() as tmp:
                root = Path(tmp)
                args = runner.parser().parse_args(['--tests', 'module_boundaries', mode])
                instance = runner.Runner(root, args)
                instance.report['layers'] = {'module_boundaries': 'check'}
                env = Mock(grpc_prefix='/verified/grpc')
                env.identity.return_value = {}
                del env.component_package_info
                del env.package_info
                del env.metadata_package_info
                del env.duckdb_package_info
                env.cppgc_package_info = {'status': 'hit', 'path': '/verified/cppgc'}
                selection = {'main': ['module_boundaries'], 'metadata': [], 'auxiliary': []}
                with patch.object(instance, 'selection', return_value=({}, selection)), \
                     patch.object(runner, 'features_for', return_value={'native'}), \
                     patch.object(runner, 'require_tools', return_value={}), \
                     patch.object(runner, 'Environment', return_value=env), \
                     patch.object(instance, 'prepare_build') as prepare, \
                     patch.object(instance, 'execute', return_value=True) as run, \
                     patch.object(runner, 'source_fingerprint', return_value='fixture'), \
                     patch('native_preflight.inspect', return_value={'status': 'ready', 'components': [], 'errors': []}):
                    self.assertEqual(instance.run(), 0)
                env.ensure.assert_called_once_with({'native'}, prepare=prepare_environment)
                self.assertEqual(instance.report['cppgc_package'], env.cppgc_package_info)
                if build is None:
                    prepare.assert_not_called()
                else:
                    self.assertEqual(prepare.call_args.kwargs['prepare'], build)
                self.assertEqual(run.called, execute)

    def test_metadata_input_checks_are_read_only_and_reject_tampering(self):
        import bootstrap_iceberg as iceberg
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            for name in iceberg.DEPENDENCY_SOURCES:
                path = root / name
                path.parent.mkdir(parents=True, exist_ok=True)
                path.write_text('fixture')
            deps = root / '.deps'
            receipt = deps / 'metadata-inputs'
            receipt.mkdir(parents=True)
            wheel = {'filename': 'fixture-wheel.whl', 'url': 'fixture', 'sha256': 'fixture'}
            outputs = ['../' + name for name in [*iceberg.DEPENDENCY_OUTPUTS, wheel['filename']]]
            (deps / wheel['filename']).write_text('wheel fixture')
            for name in iceberg.DEPENDENCY_OUTPUTS:
                (deps / name).write_text('pinned fixture')
            write_receipt(root, receipt, iceberg.DEPENDENCY_SOURCES, outputs)
            before = {str(p): p.stat().st_mtime_ns for p in root.rglob('*')}
            with patch.object(iceberg, 'ROOT', root), \
                 patch.object(iceberg, 'pinned_wheel', return_value=wheel), \
                 patch.object(iceberg.urllib.request, 'urlopen', side_effect=AssertionError('network forbidden')), \
                 patch.object(iceberg.subprocess, 'run', side_effect=AssertionError('configuration forbidden')):
                iceberg.main(['--check-only'])
                self.assertEqual(before, {str(p): p.stat().st_mtime_ns for p in root.rglob('*')})
                (deps / 'avro-source.tar.gz').write_text('modified')
                with self.assertRaisesRegex(RuntimeError, 'modified'):
                    iceberg.main(['--check-only'])
                with self.assertRaisesRegex(RuntimeError, 'modified'):
                    iceberg.main(['--no-prepare', '--configure-only'])
                with self.assertRaisesRegex(RuntimeError, 'modified'):
                    iceberg.main(['--dependencies-only'])

    def test_metadata_compiler_identity_preserves_cxx_driver_symlink(self):
        from types import SimpleNamespace
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            driver = root / 'clang'
            driver.write_bytes(b'compiler fixture')
            driver.chmod(0o755)
            cxx = root / 'clang++'
            cxx.symlink_to(driver)
            env = environment.Environment.__new__(environment.Environment)
            env.args = SimpleNamespace(metadata_compiler=str(cxx), build_type='Debug', compiler_cache='off')
            env.hudi = root / 'hudi'
            identity = env.metadata_configuration()
            self.assertEqual(identity['compiler'], str(cxx))
            self.assertEqual(identity['compiler_sha256'], environment.digest(driver))

    def test_metadata_configuration_replays_cache_reset_and_preserves_launcher(self):
        import bootstrap_iceberg as iceberg
        from unittest.mock import Mock
        with tempfile.TemporaryDirectory() as tmp:
            build = Path(tmp)
            calls = []
            def configure(command, **kwargs):
                calls.append(command)
                values = [value[2:] for value in command if value.startswith('-D')]
                if len(calls) == 1:
                    values = [value for value in values if value.startswith('CMAKE_CXX_COMPILER=')]
                (build / 'CMakeCache.txt').write_text('\n'.join(
                    value.split('=', 1)[0] + ':STRING=' + value.split('=', 1)[1] for value in values))
                return Mock(returncode=0)
            with patch.object(iceberg.subprocess, 'run', side_effect=configure):
                iceberg.configure_metadata(build, '/compiler/clang++', 'Debug', build / 'hudi', '/bin/ccache', build / 'verified-deps')
            self.assertEqual(len(calls), 2)
            self.assertEqual(calls[0], calls[1])
            self.assertIn('-DCMAKE_CXX_COMPILER_LAUNCHER=/bin/ccache', calls[-1])
            self.assertIn('-DLEMO_METADATA_PREFIX=' + str(build / 'verified-deps'), calls[-1])
            self.assertIn('-DLEMO_HUDI_BRIDGE=' + str((build / 'hudi').resolve()), calls[-1])
            with patch.object(iceberg.subprocess, 'run', return_value=Mock(returncode=0)):
                with self.assertRaisesRegex(RuntimeError, 'discarded'):
                    iceberg.configure_metadata(build, '/different/clang++', 'Release', None, '')

    def test_metadata_environment_never_configures_or_builds_project(self):
        from types import SimpleNamespace
        from unittest.mock import Mock
        with tempfile.TemporaryDirectory() as tmp:
            env = environment.Environment.__new__(environment.Environment)
            env.root = Path(tmp)
            env.deps = env.root / '.deps'
            env.base = env.deps / 'test-runner'
            env.args = SimpleNamespace(cache_from=None)
            env.cache_archives = Mock()
            env.bootstrap = Mock()
            env.command = Mock()
            with patch('metadata_package.acquire', return_value=env.root / 'verified-kit') as acquire:
                env.ensure({'metadata'}, prepare=True)
                acquire.assert_called_once_with(env, True)
                env.bootstrap.assert_not_called()
                env.command.assert_not_called()
                env.ensure({'metadata'}, prepare=False)
                self.assertEqual(acquire.call_args.args, (env, False))

    def test_development_entry_composes_independent_phases(self):
        import prepare_dev
        from unittest.mock import Mock
        with patch.object(prepare_dev, 'default_jobs', return_value=(1, 1)), \
             patch.object(prepare_dev.subprocess, 'run', return_value=Mock(returncode=0)) as run:
            self.assertEqual(prepare_dev.main(['--jobs', '1']), 0)
        commands = [call.args[0] for call in run.call_args_list]
        self.assertTrue(all('--with-cppgc' in command for command in commands))
        self.assertEqual([command[-1] for command in commands],
                         ['--list', '--prepare-only'])
        self.assertEqual(len({command[command.index('--report-dir') + 1] for command in commands}), 2)

    @unittest.skipUnless(shutil.which('cmake') and shutil.which('ninja'), 'CMake/Ninja required')
    def test_fast_link_retains_program_behavior_and_applies_only_to_apple_debug(self):
        import os
        import platform
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            (root / 'main.cpp').write_text('int a(){return 17;} int b(){return 17;} int main(){return a()+b()==34?0:1;}')
            (root / 'CMakeLists.txt').write_text(
                'cmake_minimum_required(VERSION 3.20)\nproject(link_fixture LANGUAGES CXX)\n'
                'include("' + str(runner.ROOT / 'cmake/DevelopmentLinking.cmake') + '")\n'
                'add_executable(probe main.cpp)\n'
                'file(GENERATE OUTPUT "${CMAKE_BINARY_DIR}/options-$<CONFIG>.txt" '
                'CONTENT "$<JOIN:$<TARGET_PROPERTY:probe,LINK_OPTIONS>,;>")\n')
            for config in ('Debug', 'Release'):
                build = root / config
                result = subprocess.run(['cmake', '-S', str(root), '-B', str(build), '-G', 'Ninja',
                                         '-DCMAKE_BUILD_TYPE=' + config], text=True, capture_output=True,
                                        env=dict(os.environ, LEMO_FAST_DEBUG_LINK='ON'))
                self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
                options = (build / ('options-' + config + '.txt')).read_text()
                self.assertEqual('-no_deduplicate' in options, platform.system() == 'Darwin' and config == 'Debug')
                result = subprocess.run(['cmake', '--build', str(build), '-j', '1'], text=True, capture_output=True)
                self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
                self.assertEqual(subprocess.run([str(build / 'probe')]).returncode, 0)

    def test_configuration_cache_requires_exact_cache_and_recipe_bytes(self):
        import project_build
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            (root / 'CMakeLists.txt').write_text('project(fixture NONE)')
            build = root / 'build'
            build.mkdir()
            cache = build / 'CMakeCache.txt'
            cache.write_text('CMAKE_BUILD_TYPE:STRING=Debug')
            (build / 'build.ninja').write_text('fixture')
            command = ['cmake', '-S', root, '-B', build]
            requested = project_build.signature(root, command)
            self.assertFalse(project_build.matches(build, requested))
            project_build.save(build, requested)
            self.assertTrue(project_build.matches(build, requested))
            cache.write_text('CMAKE_BUILD_TYPE:STRING=Release')
            self.assertFalse(project_build.matches(build, requested))
            cache.write_text('CMAKE_BUILD_TYPE:STRING=Debug')
            (root / 'CMakeLists.txt').write_text('project(changed NONE)')
            self.assertFalse(project_build.matches(build, project_build.signature(root, command)))

    def test_metadata_only_selection_needs_no_native_execution_dependencies(self):
        selection = {'main': [], 'metadata': ['metadata_runtime'], 'auxiliary': []}
        self.assertEqual(runner.features_for(selection, {}), {'metadata'})

    def test_private_dependencies_preserve_linking_without_exporting_compile_requirements(self):
        cmake = (runner.ROOT / 'CMakeLists.txt').read_text()
        guards = '\n'.join(re.search(
            r'function\(' + name + r' target\).*?endfunction\(\)', cmake, re.S).group(0)
            for name in ('lemo_forbid_dependencies', 'lemo_forbid_public_dependencies'))
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp).resolve()
            (root / 'implementation').mkdir()
            (root / 'api').mkdir()
            (root / 'implementation/implementation.hpp').write_text('int implementation_answer();\n')
            (root / 'implementation/implementation.cpp').write_text('int implementation_answer() { return 42; }\n')
            (root / 'api/facade.hpp').write_text('int answer();\n')
            (root / 'facade.cpp').write_text(
                '#include "facade.hpp"\n#include "implementation.hpp"\n'
                '#ifndef IMPLEMENTATION_FLAG\n#error missing private usage requirements\n#endif\n'
                'int answer() { return implementation_answer(); }\n')
            (root / 'consumer.cpp').write_text(
                '#include "facade.hpp"\n'
                '#ifdef IMPLEMENTATION_FLAG\n#error leaked private compile definition\n#endif\n'
                '#if __has_include("implementation.hpp")\n#error leaked private include directory\n#endif\n'
                'int main() { return answer() == 42 ? 0 : 1; }\n')
            source = ('cmake_minimum_required(VERSION 3.20)\nproject(interface_fixture LANGUAGES CXX)\n'
                      'set(CMAKE_CXX_STANDARD 17)\n' + guards + '\n'
                      'add_library(implementation STATIC implementation/implementation.cpp)\n'
                      'target_include_directories(implementation INTERFACE implementation)\n'
                      'target_compile_definitions(implementation INTERFACE IMPLEMENTATION_FLAG)\n'
                      'add_library(facade STATIC facade.cpp)\n'
                      'target_include_directories(facade PUBLIC api)\n'
                      'target_link_libraries(facade PRIVATE implementation)\n'
                      'add_executable(consumer consumer.cpp)\ntarget_link_libraries(consumer PRIVATE facade)\n'
                      'lemo_forbid_public_dependencies(facade implementation)\n')
            cmake_file = root / 'CMakeLists.txt'
            cmake_file.write_text(source)
            configured = subprocess.run(['cmake', '-S', str(root), '-B', str(root / 'build')], capture_output=True, text=True)
            self.assertEqual(configured.returncode, 0, configured.stdout + configured.stderr)
            built = subprocess.run(['cmake', '--build', str(root / 'build'), '--parallel', '1'], capture_output=True, text=True)
            self.assertEqual(built.returncode, 0, built.stdout + built.stderr)
            self.assertEqual(subprocess.run([str(root / 'build/consumer')]).returncode, 0)
            cases = [
                (source + 'lemo_forbid_dependencies(facade implementation)\n', 'must not depend on implementation'),
                (source.replace('PRIVATE implementation', 'PUBLIC implementation'), 'must not publicly expose implementation'),
                (source.replace('target_link_libraries(facade PRIVATE implementation)',
                                'add_library(bridge INTERFACE)\ntarget_link_libraries(bridge INTERFACE implementation)\n'
                                'target_link_libraries(facade PUBLIC bridge)'), 'must not publicly expose implementation'),
            ]
            for index, (changed, error) in enumerate(cases):
                with self.subTest(case=index):
                    cmake_file.write_text(changed)
                    denied = subprocess.run(['cmake', '-S', str(root), '-B', str(root / ('denied-' + str(index)))],
                                            capture_output=True, text=True)
                    self.assertNotEqual(denied.returncode, 0)
                    self.assertIn(error, denied.stdout + denied.stderr)

    def test_module_declarations_detect_missing_and_duplicate_ownership(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp).resolve()
            for name in ('cmake', 'modules'):
                shutil.copytree(runner.ROOT / name, root / name)
            shutil.copy2(runner.ROOT / 'CMakeLists.txt', root / 'CMakeLists.txt')
            runner.cmake_test_sources.copy_sources(runner.ROOT, root)
            for cmake in (runner.ROOT / 'modules').rglob('CMakeLists.txt'):
                target = root / cmake.relative_to(runner.ROOT)
                target.parent.mkdir(parents=True, exist_ok=True)
                shutil.copy2(cmake, target)

            def errors():
                output = io.StringIO()
                with patch.object(boundaries, 'ROOT', root), contextlib.redirect_stderr(output), contextlib.redirect_stdout(io.StringIO()):
                    boundaries.main()
                return set(output.getvalue().splitlines())

            # Isolate ownership regressions even when unrelated include checks
            # already fail in the production snapshot. Do not waive those checks.
            baseline = errors()
            self.assertFalse(any('CMake toolchain owner(s)' in item for item in baseline))
            declaration = root / 'modules/foundation/common.cmake'
            original = declaration.read_text()
            declaration.write_text(original.replace('modules/foundation/common/src/query_trace.cpp', ''))
            self.assertEqual(errors() - baseline, {
                'modules/foundation/common/src/query_trace.cpp: expected 2 CMake toolchain owner(s), found 1'})
            declaration.write_text(original + '\n# duplicate modules/foundation/common/src/query_trace.cpp\n')
            self.assertEqual(errors() - baseline, {
                'modules/foundation/common/src/query_trace.cpp: expected 2 CMake toolchain owner(s), found 3'})
            declaration.write_text(original)
            self.assertEqual(errors(), baseline)

    def test_module_boundaries_check_inc_and_both_project_include_styles(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp).resolve()
            # Preserve the real ownership graph and inject violations into an
            # isolated copy, never into another checkout or production source.
            for name in ('cmake', 'modules'):
                shutil.copytree(runner.ROOT / name, root / name)
            shutil.copy2(runner.ROOT / 'CMakeLists.txt', root / 'CMakeLists.txt')
            runner.cmake_test_sources.copy_sources(runner.ROOT, root)
            for cmake in (runner.ROOT / 'modules').rglob('CMakeLists.txt'):
                target = root / cmake.relative_to(runner.ROOT)
                target.parent.mkdir(parents=True, exist_ok=True)
                shutil.copy2(cmake, target)
            for suffix, include in [('.inc', '"lemo/worker/server.hpp"'),
                                    ('.hpp', '<lemo/worker/server.hpp>'),
                                    ('.inc', '<lemo/worker/server.hpp>')]:
                source = root / ('modules/foundation/common/src/forbidden' + suffix)
                source.write_text('#include ' + include + '\n')
                errors = io.StringIO()
                with patch.object(boundaries, 'ROOT', root), contextlib.redirect_stderr(errors):
                    self.assertEqual(boundaries.main(), 1)
                self.assertIn('common must not include lemo/worker/server.hpp', errors.getvalue())
                source.unlink()
            source = root / 'modules/foundation/common/src/allowed.inc'
            source.write_text('#include <vector>\n#include <lemo/common/schema.hpp>\n')
            with patch.object(boundaries, 'ROOT', root), contextlib.redirect_stdout(io.StringIO()):
                self.assertEqual(boundaries.main(), 0)
            # Catalyst may inspect only the std-only native cancellation exception.
            probe = root / 'modules/query/catalyst/src/cancelled_identity.inc'
            probe.write_text('#include "lemo/common/cancelled.hpp"\n')
            with patch.object(boundaries, 'ROOT', root), contextlib.redirect_stdout(io.StringIO()):
                self.assertEqual(boundaries.main(), 0)
            probe.write_text('#include "lemo/common/cancellation.hpp"\n')
            errors = io.StringIO()
            with patch.object(boundaries, 'ROOT', root), contextlib.redirect_stderr(errors):
                self.assertEqual(boundaries.main(), 1)
            self.assertIn('catalyst must not include lemo/common/cancellation.hpp', errors.getvalue())
            probe.unlink()
            leaf = root / 'modules/foundation/common/include/lemo/common/cancelled.hpp'
            original_leaf = leaf.read_text()
            leaf.write_text(original_leaf + '#include "lemo/common/cancellation.hpp"\n')
            errors = io.StringIO()
            with patch.object(boundaries, 'ROOT', root), contextlib.redirect_stderr(errors):
                self.assertEqual(boundaries.main(), 1)
            self.assertIn('Cancelled exception identity must be standard-library-only', errors.getvalue())
            leaf.write_text(original_leaf)
            # Query wire keeps its public namespace but must remain independent
            # of Task wire after moving into a separate physical module.
            query_result = root / 'modules/query/api/protocol/include/lemo/protocol/result_batch.hpp'
            original_result = query_result.read_text()
            query_result.write_text(original_result + '\n#include "lemo/protocol/task.hpp"\n')
            errors = io.StringIO()
            with patch.object(boundaries, 'ROOT', root), contextlib.redirect_stderr(errors):
                self.assertEqual(boundaries.main(), 1)
            self.assertIn('query_protocol must not include lemo/protocol/task.hpp', errors.getvalue())
            query_result.write_text(original_result)
            duplicate = root / 'modules/cluster/protocol/include/lemo/protocol/result_batch.hpp'
            duplicate.write_text('#pragma once\n')
            errors = io.StringIO()
            with patch.object(boundaries, 'ROOT', root), contextlib.redirect_stderr(errors):
                self.assertEqual(boundaries.main(), 1)
            self.assertIn('duplicate public include spelling: lemo/protocol/result_batch.hpp', errors.getvalue())
            duplicate.unlink()
            # Compilation contract closure must reject runtime state even when
            # introduced via a private relative helper, then recover on restore.
            contract = root / 'modules/query/compilation/include/lemo/compilation/adaptive_plan.hpp'
            original_contract = contract.read_text()
            contract.write_text(original_contract + '\n#include "owner_leak.inc"\n')
            indirect = contract.with_name('owner_leak.inc')
            indirect.write_text('#include "lemo/master/adaptive_plan_state.hpp"\n')
            errors = io.StringIO()
            with patch.object(boundaries, 'ROOT', root), contextlib.redirect_stderr(errors):
                self.assertEqual(boundaries.main(), 1)
            self.assertIn('query compilation/adaptive code reaches runtime/adapter header', errors.getvalue())
            contract.write_text(original_contract)
            indirect.unlink()
            # Adaptive facts must reject both indirect runtime imports and
            # candidate APIs; a moved header cannot silently restore either edge.
            facts = root / 'modules/query/adaptive/contracts/include/lemo/adaptive/materialization.hpp'
            original_facts = facts.read_text()
            facts.write_text(original_facts + '\n#include "adaptive_leak.inc"\n')
            indirect = facts.with_name('adaptive_leak.inc')
            indirect.write_text('#include "lemo/master/materialization.hpp"\n')
            errors = io.StringIO()
            with patch.object(boundaries, 'ROOT', root), contextlib.redirect_stderr(errors):
                self.assertEqual(boundaries.main(), 1)
            self.assertIn('query compilation/adaptive code reaches runtime/adapter header', errors.getvalue())
            indirect.write_text('#include "lemo/adaptive/native_planning.hpp"\n')
            errors = io.StringIO()
            with patch.object(boundaries, 'ROOT', root), contextlib.redirect_stderr(errors):
                self.assertEqual(boundaries.main(), 1)
            self.assertIn('adaptive facts/statistics reach candidate/compiler API', errors.getvalue())
            facts.write_text(original_facts)
            indirect.unlink()
            # Shared handoff headers must not import actual runtime classes,
            # including through a relative helper instead of a public spelling.
            handoff = root / 'modules/query/api/execution/include/lemo/query/compiled_query.hpp'
            original_handoff = handoff.read_text()
            handoff.write_text(original_handoff + '\n#include "runtime_leak.inc"\n')
            indirect = handoff.with_name('runtime_leak.inc')
            indirect.write_text('#include "lemo/master/coordinator.hpp"\n')
            errors = io.StringIO()
            with patch.object(boundaries, 'ROOT', root), contextlib.redirect_stderr(errors):
                self.assertEqual(boundaries.main(), 1)
            self.assertIn('query compilation/adaptive code reaches runtime/adapter header', errors.getvalue())
            handoff.write_text(original_handoff)
            indirect.unlink()
            # The ordinary/shared observer closure cannot absorb the source
            # registry even through a private relative include.
            observer = root / 'modules/query/integration/src/aqe_observer/internal.hpp'
            original_observer = observer.read_text()
            observer.write_text(original_observer + '\n#include "source_leak.inc"\n')
            indirect = observer.with_name('source_leak.inc')
            indirect.write_text('#include "lemo/cli/native_source_aqe_observer.hpp"\n')
            errors = io.StringIO()
            with patch.object(boundaries, 'ROOT', root), contextlib.redirect_stderr(errors):
                self.assertEqual(boundaries.main(), 1)
            self.assertIn('ordinary/shared AQE observer reaches source controller', errors.getvalue())
            observer.write_text(original_observer)
            indirect.unlink()
            # Compile-local RDD facts cannot regain controller headers through
            # a relative .inc, nor escape into a public integration header.
            records = root / 'modules/query/integration/src/rdd_graph/input_analysis.hpp'
            original_records = records.read_text()
            records.write_text(original_records + '\n#include "controller_leak.inc"\n')
            indirect = records.with_name('controller_leak.inc')
            indirect.write_text('#include "lemo/cli/native_read_planning.hpp"\n')
            errors = io.StringIO()
            with patch.object(boundaries, 'ROOT', root), contextlib.redirect_stderr(errors):
                self.assertEqual(boundaries.main(), 1)
            self.assertIn('RDD graph compile helper reaches controller/runtime', errors.getvalue())
            records.write_text(original_records)
            indirect.unlink()
            probe = root / 'modules/query/integration/include/lemo/cli/rdd_records_leak.inc'
            probe.write_text('#include "../../../src/rdd_graph/input_analysis.hpp"\n')
            errors = io.StringIO()
            with patch.object(boundaries, 'ROOT', root), contextlib.redirect_stderr(errors):
                self.assertEqual(boundaries.main(), 1)
            self.assertIn('RDD graph private header escapes its owner', errors.getvalue())
            probe.unlink()
            # A private include hop cannot reconnect the narrowed input facts
            # to computation/attachment records.
            records.write_text(original_records + '\n#include "record_leak.inc"\n')
            indirect = records.with_name('record_leak.inc')
            indirect.write_text('#include "computation_records.hpp"\n')
            errors = io.StringIO()
            with patch.object(boundaries, 'ROOT', root), contextlib.redirect_stderr(errors):
                self.assertEqual(boundaries.main(), 1)
            self.assertIn('RDD graph narrow collaborator reaches unrelated record', errors.getvalue())
            records.write_text(original_records)
            indirect.unlink()
            # The product creation facade cannot import advanced read setup,
            # directly or through a private include hop in a product source.
            creation = root / 'modules/query/integration/include/lemo/cli/native_read_application.hpp'
            original_creation = creation.read_text()
            creation.write_text(original_creation + '\n#include "read_host_leak.inc"\n')
            indirect = creation.with_name('read_host_leak.inc')
            indirect.write_text('#include "lemo/cli/native_read_planning.hpp"\n')
            errors = io.StringIO()
            with patch.object(boundaries, 'ROOT', root), contextlib.redirect_stderr(errors):
                self.assertEqual(boundaries.main(), 1)
            self.assertIn('product read environment creation header must remain memory-only', errors.getvalue())
            creation.write_text(original_creation)
            indirect.unlink()
            product = root / 'modules/application/src/cluster.cpp'
            original_product = product.read_text()
            product.write_text(original_product + '\n#include "configured_read_leak.inc"\n')
            indirect = product.with_name('configured_read_leak.inc')
            indirect.write_text('#include "lemo/cli/native_read_planning.hpp"\n')
            errors = io.StringIO()
            with patch.object(boundaries, 'ROOT', root), contextlib.redirect_stderr(errors):
                self.assertEqual(boundaries.main(), 1)
            self.assertIn('product reaches configured read environment', errors.getvalue())
            product.write_text(original_product)
            indirect.unlink()
            # File contract and local IO cannot absorb the native adapter even
            # through a relative include, and the binding needs no engine body.
            file_io = root / 'modules/storage/files/include/lemo/storage/file_io.hpp'
            original_file_io = file_io.read_text()
            file_io.write_text(original_file_io + '\n#include "engine_leak.inc"\n')
            indirect = file_io.with_name('engine_leak.inc')
            indirect.write_text('#include "lemo/storage/file_io_engine.hpp"\n')
            errors = io.StringIO()
            with patch.object(boundaries, 'ROOT', root), contextlib.redirect_stderr(errors):
                self.assertEqual(boundaries.main(), 1)
            self.assertIn('plain FileIO reaches native scan capability', errors.getvalue())
            file_io.write_text(original_file_io)
            indirect.unlink()
            binding = root / 'modules/storage/files/src/file_io_binding.cpp'
            original_binding = binding.read_text()
            binding.write_text(original_binding + '\n#include "executor_leak.inc"\n')
            indirect = binding.with_name('executor_leak.inc')
            indirect.write_text('#include "lemo/executor/executor.hpp"\n')
            errors = io.StringIO()
            with patch.object(boundaries, 'ROOT', root), contextlib.redirect_stderr(errors):
                self.assertEqual(boundaries.main(), 1)
            self.assertIn('FileIO capability binding imports engine implementation', errors.getvalue())
            binding.write_text(original_binding)
            indirect.unlink()
            # Pure legacy codecs and write contracts must not regain a client,
            # even through a private relative include. Product must only compose.
            codec = root / 'modules/catalog/model/include/lemo/catalog/catalog_model.hpp'
            original_codec = codec.read_text()
            codec.write_text(original_codec + '\n#include "client_leak.inc"\n')
            indirect = codec.with_name('client_leak.inc')
            indirect.write_text('#include "lemo/catalog/catalog_client.hpp"\n')
            errors = io.StringIO()
            with patch.object(boundaries, 'ROOT', root), contextlib.redirect_stderr(errors):
                self.assertEqual(boundaries.main(), 1)
            self.assertIn('narrow catalog/write contract reaches implementation', errors.getvalue())
            codec.write_text(original_codec)
            indirect.unlink()
            product = root / 'modules/application/src/cluster.cpp'
            original_product = product.read_text()
            product.write_text(original_product + '\nvoid misplaced() { plan_table_output(); }\n')
            errors = io.StringIO()
            with patch.object(boundaries, 'ROOT', root), contextlib.redirect_stderr(errors):
                self.assertEqual(boundaries.main(), 1)
            self.assertIn('application write/DDL flow belongs to query integration', errors.getvalue())
            product.write_text(original_product)
            # Public results and the read application may not re-export the
            # internal proof/entry, including via a value header's indirect edge.
            result = root / 'modules/query/integration/include/lemo/cli/native_read_result.hpp'
            original_result = result.read_text()
            result.write_text(original_result + '\n#include <lemo/cli/detail/native_rdd_lowering.hpp>\n')
            errors = io.StringIO()
            with patch.object(boundaries, 'ROOT', root), contextlib.redirect_stderr(errors):
                self.assertEqual(boundaries.main(), 1)
            self.assertIn('public native_read_result.hpp reaches internal planning/lowering header', errors.getvalue())
            self.assertIn('public native_read_planning.hpp reaches internal planning/lowering header', errors.getvalue())
            result.write_text(original_result)
            result.write_text(original_result + '\n#include "lowering_leak.inc"\n')
            indirect = result.with_name('lowering_leak.inc')
            indirect.write_text('#include "detail/native_rdd_lowering.hpp"\n')
            errors = io.StringIO()
            with patch.object(boundaries, 'ROOT', root), contextlib.redirect_stderr(errors):
                self.assertEqual(boundaries.main(), 1)
            self.assertIn('public native_read_result.hpp reaches internal planning/lowering header', errors.getvalue())
            self.assertIn('public native_read_planning.hpp reaches internal planning/lowering header', errors.getvalue())
            result.write_text(original_result)
            indirect.unlink()
            schema = root / 'modules/query/catalyst/include/lemo/catalyst/plans/plan_schema.hpp'
            original_schema = schema.read_text()
            schema.write_text(original_schema + '\n#include "lemo/catalyst/plans/query_plan.hpp"\n')
            errors = io.StringIO()
            with patch.object(boundaries, 'ROOT', root), contextlib.redirect_stderr(errors):
                self.assertEqual(boundaries.main(), 1)
            self.assertIn('public native_read_result.hpp reaches internal planning/lowering header', errors.getvalue())
            schema.write_text(original_schema)
            probe = root / 'modules/application/src/lowering_leak.inc'
            probe.write_text('#include "lemo/cli/detail/native_rdd_lowering.hpp"\n')
            errors = io.StringIO()
            with patch.object(boundaries, 'ROOT', root), contextlib.redirect_stderr(errors):
                self.assertEqual(boundaries.main(), 1)
            self.assertIn('internal lowering contract belongs to query integration', errors.getvalue())
            probe.unlink()
            # Engine-free frontend closure must follow private relative .inc
            # edges too, not only public lemo/... header names.
            query = root / 'modules/query/plan/include/lemo/plan/native_query.hpp'
            query.write_text(query.read_text() + '\n#include "closure.inc"\n')
            query.with_name('closure.inc').write_text('#include <duckdb.hpp>\n')
            errors = io.StringIO()
            with patch.object(boundaries, 'ROOT', root), contextlib.redirect_stderr(errors):
                self.assertEqual(boundaries.main(), 1)
            self.assertIn('frontend query contract reaches DuckDB types', errors.getvalue())

    def test_module_dependency_guard_follows_interface_and_link_only_edges(self):
        source = (runner.ROOT / 'CMakeLists.txt').read_text()
        start = source.index('function(lemo_forbid_dependencies target)')
        end = source.index('endfunction()', start) + len('endfunction()')
        guard = source[start:end]
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            for link_only in (False, True):
                dependency = '$<LINK_ONLY:forbidden_module>' if link_only else 'forbidden_module'
                for denied in (False, True):
                    fixture = root / ('%s-%s' % (link_only, denied))
                    fixture.mkdir()
                    (fixture / 'CMakeLists.txt').write_text(
                        'cmake_minimum_required(VERSION 3.20)\nproject(module_guard NONE)\n'
                        + guard + '\nadd_library(consumer INTERFACE)\n'
                        'add_library(header_bridge INTERFACE)\nadd_library(forbidden_module INTERFACE)\n'
                        'target_link_libraries(consumer INTERFACE header_bridge)\n'
                        'target_link_libraries(header_bridge INTERFACE "' + dependency + '")\n'
                        'lemo_forbid_dependencies(consumer ' + ('forbidden_module' if denied else 'unrelated_module') + ')\n')
                    result = subprocess.run(['cmake', '-S', str(fixture), '-B', str(fixture / 'build')],
                                            capture_output=True, text=True)
                    if denied:
                        self.assertNotEqual(result.returncode, 0)
                        self.assertIn('consumer must not depend on forbidden_module', result.stderr)
                    else:
                        self.assertEqual(result.returncode, 0, result.stderr)

    def test_root_configuration_requires_managed_entry(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            guard = (runner.ROOT / 'CMakeLists.txt').read_text().split('project(lemo', 1)[0]
            (root / 'CMakeLists.txt').write_text(guard + 'project(guard_fixture NONE)\n')
            command = ['cmake', '-S', str(root), '-B', str(root / 'build')]
            denied = subprocess.run(command, capture_output=True, text=True)
            self.assertNotEqual(denied.returncode, 0)
            self.assertIn('prepare_dev.py', denied.stderr)
            allowed = subprocess.run(command + ['-DLEMO_MANAGED_BUILD=ON'], capture_output=True, text=True)
            self.assertEqual(allowed.returncode, 0, allowed.stderr)

    def test_grpc_tree_pin_ignores_packaging_but_rejects_source_changes(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            def archive(name, stamp, content=b'api', mode=0o644, link='api.h'):
                path = root / name
                with tarfile.open(path, 'w:gz') as bundle:
                    member = tarfile.TarInfo('api.h'); member.size = len(content)
                    member.mtime = stamp; member.uid = stamp; member.mode = mode
                    bundle.addfile(member, io.BytesIO(content))
                    member = tarfile.TarInfo('alias'); member.type = tarfile.SYMTYPE
                    member.linkname = link; member.mtime = stamp
                    bundle.addfile(member)
                return path
            original = archive('original.tar.gz', 1)
            repacked = archive('repacked.tar.gz', 2)
            pin = {'sha256': grpc_bootstrap.sha256(original),
                   'tree_sha256': grpc_bootstrap.archive_tree_sha256(original)}
            self.assertNotEqual(grpc_bootstrap.sha256(original), grpc_bootstrap.sha256(repacked))
            self.assertTrue(grpc_bootstrap.archive_verified(original, pin))
            self.assertTrue(grpc_bootstrap.archive_verified(repacked, pin))
            for changed in [archive('content.tar.gz', 2, content=b'bad'),
                            archive('mode.tar.gz', 2, mode=0o755),
                            archive('link.tar.gz', 2, link='outside')]:
                self.assertFalse(grpc_bootstrap.archive_verified(changed, pin))
            self.assertFalse(grpc_bootstrap.archive_verified(repacked, {'sha256': pin['sha256']}))
            truncated = root / 'truncated.tar.gz'; truncated.write_bytes(b'bad')
            self.assertFalse(grpc_bootstrap.archive_verified(truncated, pin))

    def test_grpc_archive_links_remain_inside_source(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            for link, safe in [('include', True), ('../../outside', False)]:
                archive = root / ('safe.tar' if safe else 'unsafe.tar')
                with tarfile.open(archive, 'w') as bundle:
                    member = tarfile.TarInfo('source/include/api.h'); member.size = 3
                    bundle.addfile(member, io.BytesIO(b'api'))
                    member = tarfile.TarInfo('source/alias'); member.type = tarfile.SYMTYPE; member.linkname = link
                    bundle.addfile(member)
                destination = root / ('safe' if safe else 'unsafe')
                if safe:
                    source = grpc_bootstrap.extract(archive, destination)
                    self.assertEqual((source / 'alias/api.h').read_bytes(), b'api')
                else:
                    with self.assertRaisesRegex(RuntimeError, 'Unsafe'):
                        grpc_bootstrap.extract(archive, destination)

    def test_gitiles_archive_content_pin_ignores_only_packaging_metadata(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            def archive(name, *, mtime=1, uid=0, data=b'original', mode=0o755,
                        link='api.h', path='source/api.h', duplicate=False, file_type=tarfile.REGTYPE):
                output = root / name
                with tarfile.open(output, 'w:gz') as bundle:
                    member = tarfile.TarInfo(path); member.size = len(data)
                    member.mtime = mtime; member.uid = uid; member.mode = mode
                    member.type = file_type
                    bundle.addfile(member, io.BytesIO(data))
                    if duplicate:
                        bundle.addfile(member, io.BytesIO(data))
                    member = tarfile.TarInfo('source/alias'); member.type = tarfile.SYMTYPE
                    member.linkname = link; member.mtime = mtime; member.uid = uid
                    bundle.addfile(member)
                return output
            original = archive('original.tar.gz')
            pin = {'sha256': grpc_bootstrap.sha256(original), 'tree_sha256': grpc_bootstrap.archive_tree_sha256(original)}
            repacked = archive('repacked.tar.gz', mtime=123456, uid=1001)
            self.assertNotEqual(grpc_bootstrap.sha256(original), grpc_bootstrap.sha256(repacked))
            self.assertTrue(grpc_bootstrap.archive_verified(repacked, pin))
            # Raw archive pins remain byte-exact for every other dependency.
            self.assertFalse(grpc_bootstrap.archive_verified(repacked, {'sha256': grpc_bootstrap.sha256(original)}))
            for i, change in enumerate([{'data': b'tampered'}, {'mode': 0o644},
                                        {'link': 'elsewhere'}, {'path': 'source/other.h'},
                                        {'file_type': tarfile.SYMTYPE}, {'duplicate': True}, {'path': '../escape'}]):
                with self.subTest(change=change):
                    self.assertFalse(grpc_bootstrap.archive_verified(archive(str(i)+'.tar.gz', **change), pin))
            invalid = root / 'invalid'; invalid.write_bytes(b'not an archive')
            self.assertFalse(grpc_bootstrap.archive_verified(invalid, pin))

    def test_gitiles_pin_is_enforced_for_cache_and_download_before_publication(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp); valid = root / 'valid.tar.gz'
            with tarfile.open(valid, 'w:gz') as bundle:
                member = tarfile.TarInfo('source/api.h'); member.size = 3
                bundle.addfile(member, io.BytesIO(b'api'))
            lock = root / 'lock.json'
            lock.write_text(json.dumps([{'name': 'grpc', 'repository': 'example/grpc',
                'commit': grpc_bootstrap.COMMIT, 'archive': 'grpc.tar.gz',
                'sha256': grpc_bootstrap.sha256(valid), 'tree_sha256': grpc_bootstrap.archive_tree_sha256(valid)}]))
            cache = root / 'grpc-downloads'; cache.mkdir()
            cached = cache / 'grpc.tar.gz'; shutil.copyfile(valid, cached)
            destination = root / 'test-runner/grpc'
            with patch.object(grpc_bootstrap, 'LOCK', lock), patch.object(sys, 'argv',
                    ['bootstrap_grpc.py', '--destination', str(destination), '--jobs', '1']):
                with patch.object(grpc_bootstrap.urllib.request, 'urlopen', side_effect=AssertionError('cache hit must not download')):
                    grpc_bootstrap.main()
                self.assertEqual((destination / 'api.h').read_bytes(), b'api')
                # Exercise the cold-cache download gate, not just the digest helper.
                missing = root / 'test-runner/rejected'; cached.write_bytes(b'corrupt')
                with patch.object(sys, 'argv', ['bootstrap_grpc.py', '--destination', str(missing), '--jobs', '1']), \
                        patch.object(grpc_bootstrap, 'copy_archive', return_value=False), \
                        patch.object(grpc_bootstrap.urllib.request, 'urlopen', return_value=io.BytesIO(b'tampered')):
                    with self.assertRaisesRegex(RuntimeError, 'Source checksum mismatch'):
                        grpc_bootstrap.main()
                self.assertFalse(missing.exists())

    def test_grpc_provenance_checks_actual_source(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp); lock = root / 'lock.json'; lock.write_text('[]')
            source = root / 'api.h'; source.write_text('original')
            (root / 'grpc-source-provenance.json').write_text(json.dumps({
                'lock_sha256': grpc_bootstrap.sha256(lock), 'commit': grpc_bootstrap.COMMIT,
                'files': {'api.h': grpc_bootstrap.sha256(source)}}))
            with patch.object(grpc_bootstrap, 'LOCK', lock):
                self.assertTrue(grpc_bootstrap.verified(root))
                source.write_text('changed')
                self.assertFalse(grpc_bootstrap.verified(root))

    def test_archive_internal_link_is_materialized_without_symlink(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp); archive = root / 'source.tar'; staging = root / 'staging'; staging.mkdir()
            with tarfile.open(archive, 'w') as bundle:
                member = tarfile.TarInfo('source/AGENTS.md'); member.size = 4
                bundle.addfile(member, io.BytesIO(b'data'))
                member = tarfile.TarInfo('source/CLAUDE.md'); member.type = tarfile.SYMTYPE; member.linkname = 'AGENTS.md'
                bundle.addfile(member)
            extract_source(archive, staging, 'source')
            self.assertEqual((staging / 'CLAUDE.md').read_bytes(), b'data')
            self.assertFalse((staging / 'CLAUDE.md').is_symlink())

    def test_archive_path_and_link_escape_are_rejected(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            for index, (name, link) in enumerate([('../outside', None), ('source/../outside', None),
                                                 ('source/alias', '../../outside'), ('source/alias', '/outside')]):
                archive = root / ('source%d.tar' % index); staging = root / str(index); staging.mkdir()
                with tarfile.open(archive, 'w') as bundle:
                    member = tarfile.TarInfo(name)
                    if link:
                        member.type = tarfile.SYMTYPE; member.linkname = link
                        bundle.addfile(member)
                    else:
                        member.size = 4; bundle.addfile(member, io.BytesIO(b'data'))
                with self.assertRaises(RuntimeError):
                    extract_source(archive, staging, 'source')
            self.assertFalse((root / 'outside').exists())

    def test_defaults_are_resource_bounded(self):
        self.assertEqual(environment.default_jobs(16, 32 * 1024**3), (8, 8))
        self.assertEqual(environment.default_jobs(8, 16 * 1024**3), (6, 4))
        self.assertEqual(environment.default_jobs(8, 8 * 1024**3), (3, 2))
        self.assertEqual(environment.default_jobs(16, 4 * 1024**3), (1, 1))
        self.assertEqual(environment.default_jobs(1, 512 * 1024**2), (1, 1))
        self.assertEqual(environment.default_jobs(8, 0), (1, 1))

    def test_local_cpu_probe_respects_affinity_and_linux_quota(self):
        def read(path, *args, **kwargs):
            if str(path) == '/sys/fs/cgroup/cpu.max':
                return '200000 100000'
            raise OSError('fixture path unavailable')
        with patch.object(environment.platform, 'system', return_value='Linux'), \
                patch.object(environment.os, 'cpu_count', return_value=16), \
                patch.object(environment.os, 'sched_getaffinity', return_value=set(range(4)), create=True), \
                patch.object(Path, 'read_text', read):
            self.assertEqual(environment.available_cpu_count(), 2)
        with patch.object(environment.platform, 'system', return_value='Darwin'), \
                patch.object(environment.os, 'cpu_count', return_value=8), \
                patch.object(environment.os, 'sched_getaffinity', return_value=set(range(8)), create=True), \
                patch.object(environment.subprocess, 'check_output', return_value='6\n'):
            self.assertEqual(environment.available_cpu_count(), 6)

    def test_local_memory_probe_uses_reclaimable_pages_not_total_or_swap(self):
        output = ('Mach Virtual Memory Statistics: (page size of 16384 bytes)\n'
                  'Pages free: 10.\nPages inactive: 30.\nPages active: 900.\n'
                  'Pages speculative: 20.\nPages occupied by compressor: 800.\n')
        with patch.object(environment.platform, 'system', return_value='Darwin'), \
                patch.object(environment.subprocess, 'check_output', return_value=output):
            self.assertEqual(environment.available_memory_bytes(), 40 * 16384)
        values = {'/proc/meminfo': 'MemTotal: 33554432 kB\nMemAvailable: 8388608 kB\nSwapFree: 99999999 kB\n',
                  '/sys/fs/cgroup/memory.max': str(6 * 1024**3),
                  '/sys/fs/cgroup/memory.current': str(2 * 1024**3)}
        with patch.object(environment.platform, 'system', return_value='Linux'), \
                patch.object(Path, 'read_text', lambda path, *a, **kw: values[str(path)]):
            self.assertEqual(environment.available_memory_bytes(), 4 * 1024**3)

    def test_known_cgroup_memory_limit_survives_missing_or_invalid_usage(self):
        for version, prefix, limit_name, usage_name in (
                (2, '/sys/fs/cgroup/', 'memory.max', 'memory.current'),
                (1, '/sys/fs/cgroup/memory/', 'memory.limit_in_bytes', 'memory.usage_in_bytes')):
            for limit_gib in (1, 4):
                for usage in (None, 'invalid', '-1'):
                    with self.subTest(version=version, limit_gib=limit_gib, usage=usage):
                        values = {'/proc/meminfo': 'MemAvailable: 67108864 kB\n',
                                  prefix + limit_name: str(limit_gib * 1024**3)}
                        if usage is not None:
                            values[prefix + usage_name] = usage
                        def read(path, *args, **kwargs):
                            if str(path) not in values:
                                raise OSError('fixture counter unreadable')
                            return values[str(path)]
                        with patch.object(environment.platform, 'system', return_value='Linux'), \
                                patch.object(Path, 'read_text', read):
                            available = environment.available_memory_bytes()
                        self.assertEqual(available, min(limit_gib, 2) * 1024**3)
                        self.assertEqual(environment.default_jobs(16, available), (1, 1))

    def test_local_probe_failures_fall_back_to_one_job(self):
        with patch.object(environment.platform, 'system', return_value='Darwin'), \
                patch.object(environment.subprocess, 'check_output', side_effect=OSError('probe unavailable')):
            self.assertEqual(environment.available_memory_bytes(), 2 * 1024**3)
            self.assertEqual(environment.default_jobs(), (1, 1))
        with patch.object(environment, 'available_cpu_count', side_effect=AssertionError('explicit CPU bypasses probe')), \
                patch.object(environment, 'available_memory_bytes', side_effect=AssertionError('explicit RAM bypasses probe')):
            self.assertEqual(environment.default_jobs(8, 8 * 1024**3), (3, 2))

    def test_standalone_selection_requires_host_mode(self):
        args = runner.parser().parse_args(['--tests', 'deployment_standalone'])
        runtime = runner.Runner(runner.ROOT, args)
        with self.assertRaisesRegex(runner.EnvironmentError, 'requires --standalone-host'):
            runtime.selection()
        args.standalone_host = True
        _, selection = runtime.selection()
        self.assertEqual(selection['main'], ['deployment_standalone'])

    def test_source_selection_is_complete(self):
        commands, tiers = runner.source_tests(runner.ROOT)
        selected = runner.select_tests(commands, tiers, 'all', [])
        explicit_it = {'cluster_membership_gc', 'transport_channel_reuse_scale'}
        self.assertNotIn('deployment_standalone', selected['main'])
        self.assertEqual(runner.select_tests(commands, tiers, 'e2e', ['deployment_standalone'])['main'], ['deployment_standalone'])
        for name in sorted(explicit_it):
            self.assertEqual(runner.select_tests(commands, tiers, 'it', [name])['main'], [name])
        self.assertEqual(set(selected['main']), set(commands)-explicit_it-{'deployment_standalone', 'iceberg_partition_overwrite_hdfs_real', 'iceberg_upload_inode_hdfs_real', 'pg_hdfs_iceberg_real', 'pg_hdfs_iceberg_partition_overwrite_real', 'pg_hdfs_iceberg_partition_overwrite_types_real', 'pg_iceberg_partition_overwrite_types', 'pg_iceberg_rewrite_partition_types', 'pg_hdfs_iceberg_rewrite_files_real', 'pg_hdfs_iceberg_rewrite_partition_files_real', 'pg_hdfs_iceberg_auto_rewrite_real', 'pg_hdfs_iceberg_auto_rewrite_unsealed_real', 'pg_hdfs_iceberg_auto_rewrite_before_handoff_real', 'pg_hdfs_iceberg_auto_rewrite_before_begin_real', 'pg_hdfs_iceberg_auto_rewrite_worker_proof_real', 'pg_hdfs_iceberg_native_crash_real', 'pg_hdfs_iceberg_native_unpartitioned_crash_real', 'pg_hdfs_iceberg_sql_ddl_real', 'pg_hdfs_iceberg_master_scan_real', 'pg_hdfs_iceberg_master_scan_typed_partitions_real', 'pg_hdfs_iceberg_master_scan_join_pruning_real', 'pg_hdfs_iceberg_sql_ddl_partition_identity_real', 'pg_hdfs_iceberg_sql_ddl_partition_typed_real', 'pg_hdfs_iceberg_sql_ddl_partition_recovery_real', 'pg_resident_tpcds_local', 'pg_iceberg_tpcds_partition', 'pg_iceberg_tpcds_nightly_partition', 'transport_channel_reuse_scale', 'cluster_membership_gc'})
        real_hdfs = runner.select_tests(commands, tiers, 'all', ['pg_hdfs_iceberg_real'])
        self.assertEqual(real_hdfs['main'], ['pg_hdfs_iceberg_real'])
        sql_hdfs = runner.select_tests(commands, tiers, 'all', ['pg_hdfs_iceberg_sql_ddl_real'])
        self.assertEqual(sql_hdfs['main'], ['pg_hdfs_iceberg_sql_ddl_real'])
        self.assertTrue({'native', 'metadata', 'python'} <= runner.features_for(sql_hdfs, commands))
        self.assertNotIn('hdfspp', runner.features_for(sql_hdfs, commands))
        self.assertTrue({'native', 'metadata', 'python'} <= runner.features_for(real_hdfs, commands))
        self.assertNotIn('hdfspp', runner.features_for(real_hdfs, commands))
        self.assertNotIn('hdfspp', runner.features_for(selected, commands))
        scan = runner.select_tests(commands, tiers, 'all', ['pg_hdfs_iceberg_master_scan_real'])
        self.assertTrue({'native', 'metadata', 'python', 'hdfspp', 'hdfs_writer', 'metadata_hdfs'}
                        <= runner.features_for(scan, commands))
        self.assertNotIn('metadata_hdfs', runner.features_for(real_hdfs, commands))
        self.assertEqual(selected['metadata'], ['iceberg_store', 'metadata_runtime'])
        self.assertEqual(set(selected['auxiliary']), set(runner.AUXILIARY)-{'compiler_cache_remote', 'membership_remote', 'membership_process_remote', 'scheduler_process_remote', 'scheduler_remote', 'tpcds_remote', 's3_cancel_remote', 'duckdb_initialization', 'hdfspp_contract', 'hdfs_results_remote', 'hdfs_results_performance', 'hdfs_writer_contract'})
        sdk = runner.select_tests(commands, tiers, 'all', ['hdfspp_contract'])
        self.assertEqual(sdk['auxiliary'], ['hdfspp_contract'])
        self.assertTrue({'native', 'hdfspp'} <= runner.features_for(sdk, commands))
        initialization = runner.select_tests(commands, tiers, 'all', ['duckdb_initialization'])
        self.assertEqual(initialization['auxiliary'], ['duckdb_initialization'])
        self.assertEqual(runner.features_for(initialization, commands), {'pytest'})
        tpcds_remote = runner.select_tests(commands, tiers, 'all', ['tpcds_remote'])
        self.assertEqual(tpcds_remote['auxiliary'], ['tpcds_remote'])
        self.assertEqual(runner.features_for(tpcds_remote, commands), {'pytest'})
        s3_cancel = runner.select_tests(commands, tiers, 'all', ['s3_cancel_remote'])
        self.assertEqual(s3_cancel['auxiliary'], ['s3_cancel_remote'])
        self.assertEqual(runner.features_for(s3_cancel, commands), {'pytest'})
        self.assertEqual(runner.select_tests(commands, tiers, 'all', ['membership_remote'])['auxiliary'], ['membership_remote'])
        self.assertEqual(runner.select_tests(commands, tiers, 'all', ['scheduler_remote'])['auxiliary'], ['scheduler_remote'])
        scheduler_remote = runner.select_tests(commands, tiers, 'all', ['scheduler_remote'])
        self.assertEqual(runner.features_for(scheduler_remote, commands), {'python', 'pytest'})
        remote = runner.select_tests(commands, tiers, 'all', ['membership_remote'])
        self.assertEqual(runner.features_for(remote, commands), {'python', 'pytest'})
        wire = runner.select_tests(commands, tiers, 'all', ['membership_wire'])
        self.assertEqual(runner.features_for(wire, commands), {'native', 'cppgc', 'python'})
        selected = runner.select_tests(commands, tiers, 'ut', ['pg_adapter'])
        self.assertEqual(selected['main'], ['pg_adapter'])
        self.assertEqual(runner.features_for(selected, commands), {'native', 'cppgc'})

    def test_module_build_changes_invalidate_source_fingerprint(self):
        import project_build
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            (root / 'CMakeLists.txt').write_text('include(modules/worker/client.cmake)\n')
            first = runner.source_fingerprint(root)
            configuration = project_build.signature(root, ['cmake', '-S', str(root)])
            declaration = root / 'modules/worker/client.cmake'
            declaration.parent.mkdir(parents=True)
            declaration.write_text('add_library(worker_client INTERFACE)\n')
            second = runner.source_fingerprint(root)
            self.assertNotEqual(first, second)
            self.assertNotEqual(configuration, project_build.signature(root, ['cmake', '-S', str(root)]))
            configuration = project_build.signature(root, ['cmake', '-S', str(root)])
            declaration.write_text('add_library(worker_client STATIC client.cpp)\n')
            self.assertNotEqual(second, runner.source_fingerprint(root))
            self.assertNotEqual(configuration, project_build.signature(root, ['cmake', '-S', str(root)]))
            declaration.unlink()
            self.assertEqual(first, runner.source_fingerprint(root))

    def test_foundation_selection_has_only_its_real_dependency(self):
        commands, tiers = runner.source_tests(runner.ROOT)
        for names, expected_features in ((['catalyst_trees'], {'cppgc'}),
                (['planning_heap'], {'cppgc'}), (['planning_collector'], {'cppgc'}),
                (['catalyst_trees', 'planning_heap', 'module_boundaries'], {'cppgc', 'pytest'})):
            selection = runner.select_tests(commands, tiers, 'all', names)
            self.assertTrue(runner.foundation_only(selection))
            self.assertEqual(runner.features_for(selection, commands), expected_features)
            self.assertFalse(runner.foundation_only(selection, ['lemo']))
            self.assertEqual(runner.features_for(selection, commands, ['lemo']), expected_features | {'native'})
        mixed = runner.select_tests(commands, tiers, 'all', ['catalyst_trees', 'native_read_session'])
        self.assertFalse(runner.foundation_only(mixed))
        self.assertEqual(runner.features_for(mixed, commands), {'native', 'cppgc'})
        for name in runner.FOUNDATION_MAIN:
            self.assertIn(name + '_test', runner.selected_targets(runner.ROOT, commands, [name]))

    def test_production_heap_dependency_tracks_main_configuration_only(self):
        commands, tiers = runner.source_tests(runner.ROOT)
        for name in ['native_read_planning', 'native_aqe_rdd_execution', 'scheduler_offers']:
            selection = runner.select_tests(commands, tiers, 'all', [name])
            self.assertTrue({'native', 'cppgc'} <= runner.features_for(selection, commands))
        scripts = runner.select_tests(commands, tiers, 'all', ['module_boundaries'])
        self.assertEqual(runner.features_for(scripts, commands), {'pytest'})
        self.assertTrue({'native', 'cppgc'} <= runner.features_for(scripts, commands, ['lemo']))
        for name in ['hdfspp_contract', 'hdfs_writer_contract', 'documentation']:
            selection = runner.select_tests(commands, tiers, 'all', [name])
            self.assertNotIn('cppgc', runner.features_for(selection, commands))
        metadata = {'main': [], 'auxiliary': [], 'metadata': ['catalog_contract']}
        self.assertEqual(runner.features_for(metadata, commands), {'metadata'})

    def test_documentation_selection_has_no_engine_dependencies(self):
        commands, tiers = runner.source_tests(runner.ROOT)
        for suite in ['check', 'tooling', 'all']:
            selection = runner.select_tests(commands, tiers, suite, ['documentation'])
            self.assertEqual(selection, {'main': [], 'metadata': [], 'auxiliary': ['documentation']})
            self.assertEqual(runner.features_for(selection, commands), {'pytest'})

    def test_execution_finishes_each_layer_across_all_namespaces_before_the_next(self):
        args = runner.parser().parse_args(['--suite', 'all'])
        runtime = runner.Runner(runner.ROOT, args)
        runtime.report['features'] = []
        runtime.report['layers'] = {
            'unit_main': 'ut', 'unit_metadata': 'ut', 'unit_python': 'ut',
            'integration': 'it', 'end_to_end': 'e2e', 'static_check': 'check',
        }
        selection = {'main': ['end_to_end', 'unit_main', 'static_check'],
                     'metadata': ['unit_metadata'], 'auxiliary': ['integration', 'unit_python']}
        calls = []
        def execute_stage(environment, stage, env, layer):
            calls.append((layer, stage))
            for namespace, names in stage.items():
                for name in names:
                    runtime.report['results'].append({
                        'namespace': namespace, 'name': name,
                        'status': 'failed' if name == 'unit_main' else 'passed',
                    })
        with patch.object(runtime, '_execute_stage', side_effect=execute_stage), \
             contextlib.redirect_stdout(io.StringIO()):
            self.assertFalse(runtime.execute(SimpleNamespace(extensions=Path('/extensions')), selection))
        self.assertEqual([layer for layer, _ in calls], ['ut', 'it', 'e2e', 'check'])
        self.assertEqual(calls[0][1], {'main': ['unit_main'], 'metadata': ['unit_metadata'],
                                      'auxiliary': ['unit_python']})
        self.assertEqual([phase['status'] for phase in runtime.report['execution_phases']],
                         ['failed', 'passed', 'passed', 'passed'])
        self.assertEqual([result['name'] for result in runtime.report['results']],
                         ['unit_main', 'unit_metadata', 'unit_python', 'integration', 'end_to_end', 'static_check'])

    def test_layered_execution_preserves_each_ctest_junit_file(self):
        with tempfile.TemporaryDirectory() as temporary:
            args = runner.parser().parse_args(['--suite', 'all', '--build-dir', 'build/custom-release'])
            runtime = runner.Runner(runner.ROOT, args)
            runtime.output = Path(temporary)
            runtime.report['features'] = []
            runtime.report['layers'] = {'unit': 'ut', 'integration': 'it'}
            selection = {'main': ['integration', 'unit'], 'metadata': [], 'auxiliary': []}
            def command(argv, **kwargs):
                self.assertEqual(kwargs['env']['LEMO_WIRE_FIXTURE'],
                                 str(runner.ROOT / 'build/custom-release/protocol_wire_fixture'))
                xml = Path(argv[argv.index('--output-junit') + 1])
                name = 'unit' if 'unit' in argv[-1] else 'integration'
                xml.write_text('<testsuite><testcase name="' + name + '" time="0"/></testsuite>')
                return SimpleNamespace(returncode=0)
            with patch.dict('os.environ', LEMO_WIRE_FIXTURE='/stale/protocol_wire_fixture'), \
                 patch.object(runtime, 'command', side_effect=command), contextlib.redirect_stdout(io.StringIO()):
                self.assertTrue(runtime.execute(SimpleNamespace(extensions=Path('/extensions'),
                                                                metadata=Path('/metadata')), selection))
            results = runtime.report['results']
            self.assertEqual([result['name'] for result in results], ['unit', 'integration'])
            self.assertNotEqual(results[0]['junit'], results[1]['junit'])
            for result in results:
                self.assertIn('name="' + result['name'] + '"', Path(result['junit']).read_text())

    def test_shared_ctest_preserves_explicit_charge_and_default_one_slot(self):
        for charge, expected_slots in ((None, 1), (4, 4)):
            with self.subTest(charge=charge), tempfile.TemporaryDirectory() as temporary:
                runtime = runner.Runner(runner.ROOT, runner.parser().parse_args(['--jobs', '8']))
                runtime.output = Path(temporary)
                runtime.report['features'] = []
                runtime.report['layers'] = {'first': 'it', 'second': 'it'}
                runtime.report['main_registration'] = [
                    {'name': 'first', 'properties': []},
                    {'name': 'second', 'properties': ([] if charge is None else
                        [{'name': 'PROCESSORS', 'value': charge}])},
                ]
                selection = {'main': ['first', 'second'], 'metadata': [], 'auxiliary': []}
                def command(argv, **kwargs):
                    self.assertEqual(argv[argv.index('-j') + 1], expected_slots)
                    xml = Path(argv[argv.index('--output-junit') + 1])
                    xml.write_text('<testsuite><testcase name="first" time="0"/>'
                                   '<testcase name="second" time="0"/></testsuite>')
                    return SimpleNamespace(returncode=0)
                with patch.object(runtime, 'command', side_effect=command), contextlib.redirect_stdout(io.StringIO()):
                    runtime._execute_stage(SimpleNamespace(metadata=Path('/metadata')), selection,
                        {'LEMO_IT_SHARED_SOCKET': '/run-local/fixture'}, 'it', share_it=False)
                self.assertEqual([r['status'] for r in runtime.report['results']], ['passed', 'passed'])

    def test_execution_stops_after_interruption_instead_of_starting_later_layers(self):
        runtime = runner.Runner(runner.ROOT, runner.parser().parse_args(['--suite', 'all']))
        runtime.report['features'] = []
        runtime.report['layers'] = {'first': 'ut', 'later': 'it'}
        selection = {'main': ['first', 'later'], 'metadata': [], 'auxiliary': []}
        with patch.object(runtime, '_execute_stage', side_effect=KeyboardInterrupt) as stage, \
             contextlib.redirect_stdout(io.StringIO()), self.assertRaises(KeyboardInterrupt):
            runtime.execute(SimpleNamespace(extensions=Path('/extensions')), selection)
        stage.assert_called_once()
        self.assertEqual(runtime.report['execution_phases'][0]['status'], 'interrupted')

    def test_tooling_compatibility_scope_preserves_engineering_entries(self):
        commands, tiers = runner.source_tests(runner.ROOT)
        for name in ('file_io_contracts', 'metadata_model', 'lemo_identity', 'module_boundaries',
                     'deployment', 'compiler_cache_remote', 'documentation'):
            with self.subTest(name=name):
                selected = runner.select_tests(commands, tiers, 'tooling', [name])
                self.assertEqual(sum(selected.values(), []), [name])
        selected = runner.select_tests(commands, tiers, 'check', ['module_boundaries', 'documentation'])
        self.assertEqual(selected['main'], ['module_boundaries'])
        self.assertEqual(selected['auxiliary'], ['documentation'])
        with self.assertRaisesRegex(environment.EnvironmentError, 'outside suite'):
            runner.select_tests(commands, tiers, 'check', ['deployment'])

    def test_typo_and_wrong_tier_do_not_silently_pass(self):
        commands, tiers = runner.source_tests(runner.ROOT)
        for suite, names in [('ut', ['typo']), ('ut', ['hudi_cow'])]:
            with self.assertRaises(environment.EnvironmentError):
                runner.select_tests(commands, tiers, suite, names)

    def test_layers_partition_default_selection_and_reject_partial_matches(self):
        commands, tiers = runner.source_tests(runner.ROOT)
        whole = runner.select_tests(commands, tiers, 'all', [])
        seen = set()
        for suite in ('ut', 'it', 'e2e', 'check'):
            selected = runner.select_tests(commands, tiers, suite, [])
            current = {(space, name) for space, names in selected.items() for name in names}
            self.assertFalse(seen & current)
            seen |= current
        self.assertEqual(seen, {(space, name) for space, names in whole.items() for name in names})
        self.assertEqual(runner.select_tests(commands, tiers, 'it', ['iceberg_store'])['metadata'], ['iceberg_store'])
        for suite, names in [('ut', ['pg_adapter', 'pg_resident']),
                             ('ut', ['iceberg_store']), ('it', ['documentation'])]:
            with self.subTest(suite=suite, names=names), self.assertRaisesRegex(environment.EnvironmentError, 'outside suite'):
                runner.select_tests(commands, tiers, suite, names)
        for suite in ('ut', 'it', 'e2e', 'check', 'tooling', 'all'):
            selected = runner.select_tests(commands, tiers, suite, [])
            self.assertFalse({'membership_remote', 'scheduler_remote', 'tpcds_remote', 's3_cancel_remote', 'duckdb_initialization'} & set(selected['auxiliary']))

    def test_test_framework_registration_rejects_new_unwrapped_entries(self):
        for tier, framework in (('ut', 'GoogleTest'), ('it', 'GoogleTest'), ('e2e', 'pytest'), ('check', 'pytest')):
            with self.subTest(tier=tier), self.assertRaisesRegex(runner.EnvironmentError, framework):
                runner.require_test_framework('new_contract', tier, googletest=False, pytest=False)
        runner.require_test_framework('console_diagnostics', 'ut', googletest=False, pytest=True)
        with self.assertRaises(runner.EnvironmentError):
            runner.require_test_framework('pg_adapter_null_query', 'ut', googletest=False, pytest=False)
        with self.assertRaisesRegex(runner.EnvironmentError, 'GoogleTest'):
            runner.require_test_framework('pg_adapter_null_query', 'it', googletest=False, pytest=False)

    def test_source_registration_rejects_duplicate_e2e_case_ids(self):
        source_text = runner.cmake_test_sources.source_text

        def invalid_workflow(root, entry='CMakeLists.txt'):
            text = source_text(root, entry)
            if entry == 'CMakeLists.txt':
                text += '\nlemo_add_e2e_workflows(duplicate_contract --cases repeated repeated -- python fixture.py)\n'
            return text

        with patch.object(runner.cmake_test_sources, 'source_text', side_effect=invalid_workflow):
            with self.assertRaisesRegex(runner.EnvironmentError, 'Invalid E2E case declaration for duplicate_contract'):
                runner.source_tests(runner.ROOT)

    def test_actual_registration_requires_framework_evidence(self):
        for tier, framework in (('ut', 'GoogleTest'), ('it', 'GoogleTest'), ('e2e', 'pytest'), ('check', 'pytest')):
            labels = [tier, 'worker']
            entry = {'name': 'new_contract', 'command': [sys.executable],
                     'properties': [{'name': 'LABELS', 'value': labels}]}
            with self.subTest(tier=tier), self.assertRaisesRegex(runner.EnvironmentError, framework):
                runner.validate_registration([entry], ['new_contract'], 4)
            if tier in ('e2e', 'check'):
                entry['command'].append(str(runner.ROOT / 'scripts/run_e2e_pytest.py'))
            else:
                labels.append('googletest')
            self.assertEqual(runner.validate_registration([entry], ['new_contract'], 4), [entry])

    def test_registered_layer_must_match_source(self):
        entry = {'name': 'a', 'command': [sys.executable],
                 'properties': [{'name': 'LABELS', 'value': ['it', 'worker']}]}
        with self.assertRaisesRegex(environment.EnvironmentError, 'differs from source'):
            runner.validate_registration([entry], ['a'], 4, expected_tiers={'a': 'ut'})

    def test_engineering_selection_and_explicit_runtime_preparation(self):
        args = runner.parser().parse_args(['--tests', 'module_boundaries', '--list'])
        with contextlib.redirect_stdout(io.StringIO()):
            checks = runner.Runner(runner.ROOT, args)
            self.assertEqual(checks.run(), 0)
        self.assertEqual(checks.report['features'], ['pytest'])
        self.assertEqual(checks.build.name, 'test-runner-scripts')
        args = runner.parser().parse_args(['--suite', 'ut', '--tests', 'console_diagnostics', '--list'])
        with contextlib.redirect_stdout(io.StringIO()):
            console = runner.Runner(runner.ROOT, args)
            self.assertEqual(console.run(), 0)
        self.assertEqual(console.report['layers'], {'console_diagnostics': 'ut'})
        self.assertEqual(console.report['features'], ['pytest'])
        self.assertEqual(console.build.name, 'test-runner-scripts')
        commands, tiers = runner.source_tests(runner.ROOT)
        for name in ('catalog', 'catalog_gc', 'executor', 'native_plan'):
            self.assertEqual(runner.select_tests(commands, tiers, 'ut', [name])['main'], [name])
        with self.assertRaisesRegex(environment.EnvironmentError, 'outside suite'):
            runner.select_tests(commands, tiers, 'tooling', ['console_diagnostics'])

        args = runner.parser().parse_args(['--tests', 'module_boundaries', '--prepare-target', 'lemo', '--list'])
        with contextlib.redirect_stdout(io.StringIO()):
            runtime = runner.Runner(runner.ROOT, args)
            self.assertEqual(runtime.run(), 0)
        self.assertIn('native', runtime.report['features'])
        self.assertEqual(runtime.build.name, 'test-runner')

    def test_allocation_probe_is_a_manual_build_target_not_a_test(self):
        commands, tiers = runner.source_tests(runner.ROOT)
        self.assertNotIn('native_allocation_probe', commands)
        self.assertNotIn('native_allocation_probe', tiers)
        for suite in ('all', 'it', 'tooling'):
            selected = runner.select_tests(commands, tiers, suite, [])
            self.assertNotIn('native_allocation_probe', selected['main'])
        with self.assertRaisesRegex(environment.EnvironmentError, 'Unknown test names'):
            runner.select_tests(commands, tiers, 'all', ['native_allocation_probe'])
        args = runner.parser().parse_args(['--tests', 'module_boundaries',
            '--prepare-target', 'native_allocation_probe', '--list'])
        with contextlib.redirect_stdout(io.StringIO()):
            instance = runner.Runner(runner.ROOT, args)
            self.assertEqual(instance.run(), 0)
        self.assertEqual(instance.report['prepare_targets'], ['native_allocation_probe'])
        self.assertIn('native', instance.report['features'])
        self.assertEqual(instance.report['selection']['main'], ['module_boundaries'])

    def test_local_tpcds_observation_requires_explicit_selection(self):
        commands, tiers = runner.source_tests(runner.ROOT)
        for suite in ('all', 'e2e'):
            self.assertNotIn('pg_resident_tpcds_local',
                             runner.select_tests(commands, tiers, suite, [])['main'])
            self.assertIn('pg_resident_tpcds_local',
                          runner.select_tests(commands, tiers, suite, ['pg_resident_tpcds_local'])['main'])

    def test_optional_dependencies_cannot_hide_expected_tests(self):
        with self.assertRaisesRegex(environment.EnvironmentError, 'hudi_cow'):
            runner.validate_registration([], ['hudi_cow'], 4)

    def test_full_registration_does_not_silently_omit_new_tests(self):
        tests = [{'name': 'new_test', 'command': [sys.executable]}]
        with self.assertRaisesRegex(environment.EnvironmentError, 'source selection manifest'):
            runner.validate_registration(tests, [], 4, complete=True)

    def test_bad_case_and_parallel_arguments_fail_early(self):
        args = runner.parser().parse_args(['--tests', 'pg_resident', '--case', 'case_that_does_not_exist'])
        with self.assertRaisesRegex(environment.EnvironmentError, 'Unknown pg_resident case'):
            runner.Runner(runner.ROOT, args).selection()
        with contextlib.redirect_stderr(io.StringIO()), self.assertRaises(SystemExit):
            runner.parser().parse_args(['--jobs', '0'])

    def test_read_only_dependency_never_calls_bootstrap(self):
        args = runner.parser().parse_args(['--duckdb-root', '/some/existing/installation'])
        calls = []
        env = environment.Environment(runner.ROOT, args, lambda command: calls.append(command))
        with self.assertRaisesRegex(environment.EnvironmentError, 'read-only'):
            env.provision('duckdb_root', 'bootstrap_duckdb.py', ['--destination', env.duckdb])
        self.assertEqual(calls, [])

    def test_explicit_grpc_is_validated_even_when_dependency_packages_exist(self):
        import dependency_reuse
        import native_package
        import build_cache
        args = runner.parser().parse_args(['--grpc-prefix', '/invalid/grpc'])
        env = environment.Environment(runner.ROOT, args, lambda command: self.fail('must not prepare'))
        with patch.object(native_package, 'acquire', side_effect=AssertionError('must not ignore explicit path')), \
                patch.object(dependency_reuse, 'grpc_install', side_effect=build_cache.BuildCacheError('invalid explicit gRPC')):
            with self.assertRaisesRegex(build_cache.BuildCacheError, 'invalid explicit gRPC'):
                env.ensure({'native'}, prepare=False)

    def test_hdfs_environment_resolves_grpc_before_sdk_and_preserves_read_only_mode(self):
        import build_cache
        import dependency_reuse
        from unittest.mock import Mock
        for prepare in (True, False):
            with self.subTest(prepare=prepare), tempfile.TemporaryDirectory() as temp:
                root = Path(temp)
                (root / 'scripts').mkdir()
                for name in ('bootstrap_boost.py', 'boost-headers.json'):
                    shutil.copyfile(runner.ROOT / 'scripts' / name, root / 'scripts' / name)
                args = runner.parser().parse_args(['--dependency-reuse', 'off', '--pg-deps', str(root / 'pg')])
                calls = []
                with patch.object(environment, 'fingerprint', return_value='fixture'):
                    env = environment.Environment(root, args, calls.append)
                sdk = Mock()
                prefix = root / 'grpc' / 'install'
                staging = prefix.parent / 'build'
                staging.mkdir(parents=True)
                (staging / 'object.o').write_bytes(b'intermediate object')
                def verify_sdk(*arguments):
                    self.assertEqual(env.grpc_prefix, str(prefix))
                    return True
                sdk.verified.side_effect = verify_sdk
                with patch.object(dependency_reuse, 'grpc_install', return_value=None), \
                        patch.object(environment, 'load_module', side_effect=lambda _, name: sdk if name == 'bootstrap_hdfspp' else SimpleNamespace(verified=lambda _: True)), \
                        patch.object(environment, 'verify_duckdb', return_value=True), \
                        patch.object(environment, 'verify_pg', return_value=True), \
                        patch.object(environment, 'verify_boost', return_value=True), \
                        patch.object(env, 'cache_archives'), \
                        patch.object(env, 'bootstrap', side_effect=AssertionError('unexpected bootstrap')), \
                        patch.object(build_cache, 'launcher', return_value=''), \
                        patch.object(build_cache, 'grpc_package', return_value=prefix) as package:
                    env.ensure({'native', 'hdfspp'}, prepare=prepare)
                self.assertEqual(package.call_args.args[-1], prepare)
                sdk.verified.assert_called_once()
                self.assertEqual(staging.exists(), not prepare)
                self.assertTrue(all(command[0] == sys.executable for command in calls))

    def test_native_reuse_skips_bootstrap_and_protects_foreign_install(self):
        import component_package
        args = runner.parser().parse_args([])
        calls = []
        env = environment.Environment(runner.ROOT, args, lambda command: calls.append(command))
        foreign = Path('/verified/foreign')
        with patch.object(component_package, 'acquire_all', return_value={name: foreign / name for name in ('duckdb', 'pg', 'grpc')}), \
                patch.object(environment, 'verify_boost', return_value=True), \
                patch.object(env, 'bootstrap', side_effect=AssertionError('must not bootstrap a cache hit')):
            env.ensure({'native'}, prepare=False)
        self.assertEqual(env.duckdb, foreign / 'duckdb')
        self.assertEqual(env.pg, foreign / 'pg')
        self.assertEqual(env.grpc_prefix, str(foreign / 'grpc'))
        self.assertEqual(len(calls), 1)  # Runtime DuckDB library version check.
        with self.assertRaisesRegex(environment.EnvironmentError, 'read-only'):
            env.provision('pg_deps', 'bootstrap_pg.py', ['--deps', env.pg])

    def test_disabled_reuse_keeps_missing_dependency_preflight_local_and_read_only(self):
        import dependency_reuse
        args = runner.parser().parse_args(['--dependency-reuse', 'off'])
        env = environment.Environment(runner.ROOT, args, lambda command: self.fail('must not prepare'))
        with patch.object(dependency_reuse, 'checkouts', side_effect=AssertionError('must not scan siblings')), \
                patch.object(dependency_reuse, 'grpc_install', return_value=None) as find, \
                patch.object(environment, 'verify_duckdb', return_value=False), \
                patch.object(environment, 'verify_pg', return_value=False):
            with self.assertRaisesRegex(environment.EnvironmentError, 'prepare-only'):
                env.ensure({'native'}, prepare=False)
        self.assertEqual(find.call_args.args[1], [runner.ROOT])
        self.assertTrue(env.duckdb.is_relative_to(runner.ROOT))
        self.assertTrue(env.pg.is_relative_to(runner.ROOT))

    def test_archive_cache_is_read_only_and_preserves_partial_download(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp); (root / '.deps').mkdir()
            (root / 'scripts').mkdir()
            (root / 'scripts/grpc-sources.json').write_text(json.dumps([{'archive': 'grpc-source.tar.gz'}]))
            cache = root / 'cache'
            source = cache / 'metadata-build/_deps/croaring-subbuild/croaring-populate-prefix/src/v4.7.1.tar.gz'
            source.parent.mkdir(parents=True); source.write_bytes(b'reusable archive')
            grpc_source = cache / 'grpc-source.tar.gz'; grpc_source.write_bytes(b'fixed source archive')
            target = root / '.deps/croaring-v4.7.1.tar.gz'; target.write_bytes(b'partial evidence')
            env = environment.Environment.__new__(environment.Environment)
            env.root = root; env.deps = root / '.deps'; env.metadata = root / '.deps/test-runner/metadata-build'
            env.duckdb = root / '.deps/test-runner/duckdb'; env.pg = root / '.deps/test-runner/pg'
            env.extensions = root / '.deps/test-runner/extensions'; env.args = runner.parser().parse_args([])
            env.cache_archives(cache)
            self.assertEqual(source.read_bytes(), b'reusable archive')
            self.assertEqual((root / '.deps/grpc-downloads/grpc-source.tar.gz').read_bytes(), grpc_source.read_bytes())
            self.assertEqual(target.read_bytes(), b'reusable archive')
            retained = list(target.parent.glob(target.name + '.retained-*'))
            self.assertEqual(len(retained), 1)
            self.assertEqual(retained[0].read_bytes(), b'partial evidence')

    def test_missing_binary_and_labels_fail_preflight(self):
        for test in [{'name': 'a', 'properties': []},
                     {'name': 'a', 'properties': [{'name': 'LABELS', 'value': ['ut', 'worker']}]}]:
            with self.assertRaises(environment.EnvironmentError):
                runner.validate_registration([test], ['a'], 4)

    def test_test_proxy_cleanup_does_not_change_download_environment(self):
        original = {'HTTP_PROXY': 'http://example.invalid', 'all_proxy': 'x',
                    'LEMO_PRIVATE_PG_DEBUG': '1', 'KEEP': 'yes'}
        actual = runner.test_environment(original, Path('/extensions'))
        self.assertNotIn('HTTP_PROXY', actual)
        self.assertNotIn('all_proxy', actual)
        self.assertNotIn('LEMO_PRIVATE_PG_DEBUG', actual)
        self.assertEqual(actual['KEEP'], 'yes')
        self.assertIn('HTTP_PROXY', original)

    def test_foreign_path_and_symlink_are_never_mutated(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp) / 'checkout'; root.mkdir()
            foreign = Path(tmp) / 'active-main'; foreign.mkdir()
            sentinel = foreign / 'sentinel'; sentinel.write_text('preserve')
            (root / '.deps').symlink_to(foreign, target_is_directory=True)
            with self.assertRaises(environment.EnvironmentError):
                environment.local_path(root, root / '.deps/new')
            self.assertEqual(sentinel.read_text(), 'preserve')
            self.assertFalse((foreign / 'new').exists())

    def test_oracle_receipt_detects_source_and_class_drift(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp); (root / 'source').write_text('session support')
            out = root / 'installation'; out.mkdir(); (out / 'Oracle.class').write_bytes(b'new')
            write_receipt(root, out, ['source'], ['Oracle.class'])
            self.assertTrue(verify_receipt(root, out, ['source'], ['Oracle.class']))
            (root / 'source').write_text('changed session support')
            self.assertFalse(verify_receipt(root, out, ['source'], ['Oracle.class']))
            (root / 'source').write_text('session support'); (out / 'Oracle.class').write_bytes(b'old')
            self.assertFalse(verify_receipt(root, out, ['source'], ['Oracle.class']))

    def test_python_mismatch_is_not_accepted_as_present(self):
        result = subprocess.CompletedProcess([], 0, json.dumps({**environment.PYTHON_PACKAGES, 'duckdb': '1.4.3'}))
        with patch('test_environment.subprocess.run', return_value=result):
            self.assertNotEqual(environment.python_versions('/existing/python'), environment.PYTHON_PACKAGES)

    def test_venv_requires_a_runtime_supported_by_pinned_packages(self):
        with patch('test_environment.subprocess.run', return_value=subprocess.CompletedProcess([], 0, '[3,10]')):
            self.assertEqual(environment.venv_python('/old/python'), (None, 'unavailable'))
        with patch('test_environment.subprocess.run', return_value=subprocess.CompletedProcess([], 0, '[3,12]')):
            self.assertEqual(environment.venv_python('/new/python'), ('/new/python', '3.12'))

    def test_pg_patch_mismatch_is_not_accepted_as_present(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp); deps = root / 'pg'; deps.mkdir()
            (root / 'patches/postgresql').mkdir(parents=True)
            (root / 'patches/postgresql/0001-portal-engine.patch').write_text('new patch')
            (deps / 'portal-build.json').write_text(json.dumps({'archive_sha256': 'archive', 'patch_sha256': 'old'}))
            class Pin:
                VERSION = '17.4'
                SHA256 = 'archive'
            with patch('test_environment.load_module', return_value=Pin), patch('test_environment.subprocess.check_output', return_value='PostgreSQL 17.4'):
                self.assertFalse(environment.verify_pg(root, deps))

    def test_extension_payload_is_verified_against_signed_archive(self):
        with tempfile.TemporaryDirectory() as tmp:
            directory = Path(tmp); archive = gzip.compress(b'version 2.0.0 extension')
            (directory / 'httpfs.gz').write_bytes(archive)
            (directory / 'httpfs.duckdb_extension').write_bytes(b'version 1.4.3 extension')
            class Pin:
                PLATFORM_PINS = {'host': {'httpfs': hashlib.sha256(archive).hexdigest()}}
                @staticmethod
                def native_platform():
                    return 'host'
            with patch('test_environment.load_module', return_value=Pin):
                self.assertFalse(environment.verify_extensions(directory, directory))
                (directory / 'httpfs.duckdb_extension').write_bytes(gzip.decompress(archive))
                self.assertTrue(environment.verify_extensions(directory, directory))

    def test_skipped_and_missing_are_not_passes(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / 'results.xml'
            path.write_text('<testsuite><testcase name="skip"><skipped/></testcase><testcase name="bad"><failure/></testcase></testsuite>')
            actual = runner.junit_results(path, 'main', ['skip', 'bad', 'missing'])
            self.assertEqual([r['status'] for r in actual], ['skipped', 'failed', 'not-run'])
            path.write_text('<truncated')
            self.assertEqual(runner.junit_results(path, 'main', ['missing'])[0]['status'], 'not-run')

    def test_pytest_entry_duration_uses_suite_time_and_preserves_ctest_time(self):
        with tempfile.TemporaryDirectory() as tmp:
            output = Path(tmp)
            (output / 'pytest').mkdir()
            xml = output / 'pytest' / 'example.xml'
            xml.write_text('<testsuites><testsuite time="2.5"><testcase name="ok" time="0.1"/></testsuite></testsuites>')
            result = {'name': 'example', 'status': 'passed'}
            runner.attach_pytest_cases(result, output)
            self.assertEqual(result['seconds'], 2.5)
            self.assertEqual(result['case_results'][0]['seconds'], 0.1)
            self.assertEqual(result['status'], 'passed')
            result['seconds'] = 3.0
            runner.attach_pytest_cases(result, output)
            self.assertEqual(result['seconds'], 3.0)

    def test_pytest_suite_duration_zero_missing_invalid_and_multiple_suites(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / 'entry.xml'
            self.assertIsNone(runner.pytest_suite_seconds(path))
            for text, expected in [
                ('<testsuite time="0"/>', 0.0),
                ('<testsuites><testsuite time="1.2"/><testsuite time="2.3"/></testsuites>', 3.5),
                ('<testsuite/>', None), ('<testsuites/>', None),
                ('<truncated', None), ('<testsuite time="bad"/>', None),
                ('<testsuite time="NaN"/>', None), ('<testsuite time="inf"/>', None),
                ('<testsuite time="-1"/>', None),
                ('<testsuites><testsuite time="1"/><testsuite/></testsuites>', None),
            ]:
                with self.subTest(xml=text):
                    path.write_text(text)
                    self.assertEqual(runner.pytest_suite_seconds(path), expected)

    def test_pytest_checkpoint_distinguishes_finished_interrupted_and_pending_cases(self):
        from html_test_report import render

        with tempfile.TemporaryDirectory() as tmp:
            output = Path(tmp)
            directory = output / 'pytest'
            directory.mkdir()
            checkpoint = directory / 'example.json'
            checkpoint.write_text(json.dumps([
                {'name': 'completed', 'status': 'passed', 'seconds': 0.1},
                {'name': 'interrupted', 'status': 'running', 'seconds': 0.2},
                {'name': 'pending', 'status': 'not-run', 'seconds': 0},
            ]))
            result = {'namespace': 'main', 'name': 'example', 'status': 'failed'}
            runner.attach_pytest_cases(result, output)
            self.assertEqual([case['status'] for case in result['case_results']], ['passed', 'failed', 'not-run'])
            html = render({'status': 'failed', 'suite': 'e2e', 'commands': [],
                           'selection': {'main': ['example']}, 'layers': {'example': 'e2e'},
                           'results': [result]}, output)
            self.assertIn('interrupted · 失败', html)
            self.assertIn('pending · 未执行', html)
            self.assertIn('pytest checkpoint', html)

            checkpoint.unlink()
            (directory / 'example.xml').write_text(
                '<testsuites><testsuite><testcase name="broken" time="0.1">'
                '<error message="fixture failed"/></testcase></testsuite></testsuites>')
            runner.attach_pytest_cases(result, output)
            self.assertEqual(result['case_results'][0]['detail'], 'fixture failed')
            self.assertEqual(result['case_log_label'], 'pytest JUnit XML')

    def test_googletest_failure_is_visible_in_html(self):
        from html_test_report import render

        with tempfile.TemporaryDirectory() as tmp:
            output = Path(tmp)
            path = output / 'catalyst_eliminate_limits_test.xml'
            path.write_text(
                '<testsuites><testsuite>'
                '<testcase classname="EliminateLimits" name="BoundsAndZero" status="run"/>'
                '<testcase classname="EliminateLimits" name="Combinations" status="run">'
                '<failure message="expected bound &lt; 10"/></testcase>'
                '<testcase classname="EliminateLimits" name="Failures" status="notrun"/>'
                '</testsuite></testsuites>'
            )
            cases = runner.googletest_cases(path)
            self.assertEqual([case['status'] for case in cases], ['passed', 'failed', 'not-run'])
            report = {
                'status': 'failed', 'suite': 'ut', 'commands': [],
                'selection': {'main': ['catalyst_eliminate_limits', 'legacy']},
                'layers': {'catalyst_eliminate_limits': 'ut', 'legacy': 'ut'},
                'results': [{'namespace': 'main', 'name': 'catalyst_eliminate_limits',
                             'status': 'failed', 'case_results': cases, 'case_log': str(path)}],
            }
            html = render(report, output)
            self.assertIn('EliminateLimits.Combinations · 失败', html)
            self.assertIn('expected bound &lt; 10', html)
            self.assertIn('<td rowspan="4">UT</td><td>成功</td><td>0</td><td>1</td>', html)
            self.assertIn('<td>失败</td><td>1</td><td>1</td>', html)
            self.assertIn('<td>未执行</td><td>1</td><td>1</td>', html)
            path.write_text('<truncated')
            self.assertEqual(runner.googletest_cases(path), [])

    def test_report_shows_entry_times_and_failure_table_before_layer_details(self):
        from html_test_report import render
        with tempfile.TemporaryDirectory() as tmp:
            output = Path(tmp)
            xml = output / 'cases.xml'
            xml.write_text('<testsuites><testsuite>'
                '<testcase classname="Suite" name="broken" time="1.234">'
                '<failure message="bad &lt;value&gt;"/></testcase>'
                '<testcase classname="Suite" name="missing" time="invalid"/>'
                '<testcase classname="Suite" name="zero" time="0"/>'
                '</testsuite></testsuites>')
            cases = runner.googletest_cases(xml)
            self.assertEqual(cases[0]['seconds'], 1.234)
            self.assertNotIn('seconds', cases[1])
            self.assertEqual(cases[2]['seconds'], 0)
            report = {'status': 'test-failure', 'suite': 'it', 'commands': [],
                'selection': {'main': ['broken', 'pending', 'entry_only']},
                'layers': dict.fromkeys(['broken', 'pending', 'entry_only'], 'it'),
                'results': [{'namespace': 'main', 'name': 'broken', 'status': 'failed',
                    'seconds': 5.5, 'case_results': cases, 'case_log': str(xml)},
                    {'namespace': 'main', 'name': 'entry_only', 'status': 'failed', 'seconds': 2.5}]}
            html = render(report, output)
            self.assertNotIn('已采集用例', html)
            self.assertNotIn('未采集用例的入口', html)
            self.assertNotIn('无用例明细的入口', html)
            self.assertIn('8.000 秒（2/3 入口有耗时记录）', html)
            self.assertIn('执行耗时 5.500 秒', html)
            self.assertIn('Suite.missing · 通过 · —', html)
            self.assertIn('Suite.zero · 通过 · 0.000 秒', html)
            failure_table = html.split('<h2>失败用例</h2>')[1].split('<section>')[0]
            self.assertIn('<td>Suite.broken</td><td>1.234 秒</td>', failure_table)
            self.assertIn('bad &lt;value&gt;', failure_table)
            self.assertIn('href="cases.xml"', failure_table)
            self.assertIn('entry_only', failure_table)
            self.assertIn('pending（未执行，缺少用例明细）', failure_table)
            self.assertIn('未列出的用例', failure_table)
            summary_table = html.split('<h2>结果汇总</h2>')[1].split('</table>')[0]
            self.assertIn('<td>失败</td><td>2</td><td>1</td>', summary_table)
            self.assertIn('<td>跳过</td><td>0</td><td>0</td>', summary_table)
            self.assertIn('<td>未执行</td><td>1</td><td>0</td>', summary_table)
            self.assertEqual(summary_table.count('<tr>'), 5)
            self.assertNotIn('<td>Suite.missing</td>', failure_table)
            self.assertLess(html.index('<h2>失败用例</h2>'), html.index('<section>'))
            self.assertLess(html.index('<h2>结果汇总</h2>'), html.index('<h2>失败用例</h2>'))
            self.assertLess(html.index('未列出的用例'), html.index('<h2>所有明细</h2>'))
            report['results'] = []
            html = render(report, output)
            self.assertIn('没有已记录的失败用例', html)
            self.assertIn('<td rowspan="4">—</td>', html)

    def test_failure_table_collapses_long_errors_without_losing_full_diagnostics(self):
        from html_test_report import render
        with tempfile.TemporaryDirectory() as tmp:
            detail = 'first <failure>\n' + 'diagnostic ' * 40 + 'LAST_LINE'
            report = {'status': 'test-failure', 'suite': 'it', 'commands': [],
                'selection': {'main': ['broken']}, 'layers': {'broken': 'it'},
                'results': [{'namespace': 'main', 'name': 'broken', 'status': 'failed',
                    'case_results': [{'name': 'Suite.broken', 'status': 'failed', 'detail': detail}]}]}
            html = render(report, Path(tmp))
            table = html.split('<h2>失败用例</h2>')[1].split('</table>')[0]
            self.assertIn('first &lt;failure&gt;', table)
            self.assertIn('…</div><details><summary>展开错误详情</summary>', table)
            self.assertIn('LAST_LINE</pre></details>', table)
            self.assertNotIn('<details open', table)


@unittest.skipUnless(shutil.which('cmake') and shutil.which('ctest') and shutil.which('ninja'), 'CMake/CTest/Ninja required')
class RealDriver(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory(prefix='lemo-runner-contract-')
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        (self.root / 'cmake').mkdir(); (self.root / 'scripts').mkdir()
        self.marker = self.root / 'executions.txt'
        fixture = self.root / 'fixture.py'
        fixture.write_text('import pathlib,sys\np=pathlib.Path(sys.argv[1]); p.open("a").write(sys.argv[2]+"\\n")\nsys.exit(1 if sys.argv[2]=="bad" else 0)\n')
        (self.root / 'CMakeLists.txt').write_text(
            'cmake_minimum_required(VERSION 3.20)\nproject(runner_fixture NONE)\nenable_testing()\n'
            + ''.join('add_test(NAME %s COMMAND "%s" "%s" "%s" %s)\n' % (n, sys.executable, fixture, self.marker, n) for n in ('ok', 'bad'))
            + 'include(cmake/TestLabels.cmake)\n')
        (self.root / 'cmake/TestLabels.cmake').write_text('''function(lemo_label_tests label)
foreach(name IN LISTS ARGN)
if(TEST ${name})
set_property(TEST ${name} APPEND PROPERTY LABELS ${label})
endif()
endforeach()
endfunction()
lemo_label_tests(ut ok bad)
lemo_label_tests(it
)
lemo_label_tests(e2e
)
lemo_label_tests(check
)
lemo_label_tests(tooling ok bad)
''')
        # These process fixtures use Python stand-ins for all test commands.
        # Framework enforcement is exercised against registration records in Contracts.
        framework_gate = patch('run_tests.require_test_framework')
        framework_gate.start(); self.addCleanup(framework_gate.stop)
        # A real CTest process is used, while dependency downloads/builds are
        # replaced by an explicit empty environment owned by this fixture.
        class EmptyEnvironment:
            def __init__(self, root, args, command):
                self.python = Path(sys.executable)
                self.extensions = root / 'extensions'
                self.metadata = root / 'metadata'
            def ensure(self, features, prepare):
                pass
            def cmake_arguments(self, features):
                return []
            def identity(self, features):
                return {}
            def metadata_configuration(self):
                return {'fixture': True}
            def build_metadata(self):
                pass
        self.environment = patch('run_tests.Environment', EmptyEnvironment)
        self.environment.start(); self.addCleanup(self.environment.stop)
        # This fixture deliberately has no dependency inputs. Material-gate
        # behavior is exercised by test_native_preflight's real Runner cases.
        gate = patch('native_preflight.inspect', return_value={'status': 'ready', 'components': [], 'errors': []})
        gate.start(); self.addCleanup(gate.stop)

    def invoke(self, *arguments):
        args = runner.parser().parse_args(['--suite', 'ut', '--jobs', '2', *arguments])
        with contextlib.redirect_stdout(io.StringIO()):
            instance = runner.Runner(self.root, args)
            result = instance.run()
        return result, instance

    def test_metadata_independent_phase_lifecycle_and_artifact_guards(self):
        service = self.root / 'modules/catalog/service'
        service.mkdir(parents=True)
        (service / 'fixture.cpp').write_text('int main() { return 0; }')
        (service / 'CMakeLists.txt').write_text(
            'cmake_minimum_required(VERSION 3.20)\nproject(metadata_fixture LANGUAGES CXX)\n'
            'add_executable(lemo-metadata fixture.cpp)\n'
            'add_executable(metadata_test fixture.cpp)\nenable_testing()\n'
            'add_test(NAME metadata_runtime COMMAND metadata_test $<TARGET_FILE:lemo-metadata>)\n'
            'set_tests_properties(metadata_runtime PROPERTIES LABELS "it;storage" PROCESSORS 1)\n')
        labels = self.root / 'cmake/TestLabels.cmake'
        labels.write_text(labels.read_text().replace('lemo_label_tests(it\n)',
                                                    'lemo_label_tests(it metadata_runtime\n)'))
        dependency = self.root / 'environment-ready'
        calls = []
        class MetadataEnvironment:
            def __init__(env, root, args, command):
                env.root, env.args, env.command = root, args, command
                env.grpc_prefix = '/fixture/prepared'
                env.python = Path(sys.executable)
                env.extensions = root / 'extensions'
                env.metadata = root / 'metadata'
            def ensure(env, features, prepare):
                calls.append(('environment', prepare))
                if prepare:
                    dependency.touch()
                elif not dependency.exists():
                    raise runner.EnvironmentError('Metadata dependencies missing')
            def identity(env, features):
                return {'metadata': str(env.metadata)}
            def cmake_arguments(env, features):
                return []
            def metadata_configuration(env):
                return {'fixture': True, 'build_type': env.args.build_type}
            def build_metadata(env):
                calls.append(('build', True))
                env.command(['cmake', '-S', service, '-B', env.metadata, '-G', 'Ninja'])
                env.command(['cmake', '--build', env.metadata, '-j', str(env.args.build_jobs)])
        def invoke(mode):
            return self.invoke('--suite', 'it', '--tests', 'metadata_runtime', mode, '--build-keep-going')
        with patch('run_tests.Environment', MetadataEnvironment):
            with self.assertRaisesRegex(runner.EnvironmentError, 'dependencies missing'):
                invoke('--build-only')
            self.assertFalse((self.root / 'metadata').exists())
            invoke('--environment-only')
            self.assertFalse((self.root / 'metadata').exists())
            result, built = invoke('--build-only')
            self.assertEqual(result, 0)
            self.assertFalse(any('output-junit' in c['argv'] for c in built.report['commands']))
            metadata_build, = [c['argv'] for c in built.report['commands'] if c['argv'][:2] == ['cmake', '--build']]
            self.assertNotIn('--', metadata_build)
            count = len(calls)
            result, executed = invoke('--execute-only')
            self.assertEqual(result, 0)
            self.assertEqual(calls[count:], [('environment', False)])
            self.assertFalse(any(c['argv'][0] == 'cmake' for c in executed.report['commands']))
            self.assertEqual(executed.report['results'][0]['status'], 'passed')
            binary = self.root / 'metadata/lemo-metadata'
            original = binary.read_bytes()
            binary.write_bytes(original + b'changed')
            with self.assertRaisesRegex(runner.EnvironmentError, 'binary changed'):
                invoke('--execute-only')
            binary.write_bytes(original)
            (service / 'fixture.cpp').write_text('int main() { return 1; }')
            with self.assertRaisesRegex(runner.EnvironmentError, 'stale'):
                invoke('--execute-only')

    def test_no_change_build_reuses_configuration_and_recipe_change_reconfigures(self):
        self.invoke('--tests', 'ok', '--build-only')
        _, repeated = self.invoke('--tests', 'ok', '--build-only')
        self.assertFalse(any(c['argv'][:2] == ['cmake', '-S'] for c in repeated.report['commands']))
        labels = self.root / 'cmake/TestLabels.cmake'
        labels.write_text(labels.read_text() + '\n# changed configuration recipe\n')
        _, changed = self.invoke('--tests', 'ok', '--build-only')
        self.assertTrue(any(c['argv'][:2] == ['cmake', '-S'] for c in changed.report['commands']))

    def test_main_build_keep_going_only_adds_native_ninja_options(self):
        with (self.root / 'CMakeLists.txt').open('a') as stream:
            stream.write('add_custom_target(fixture_build)\n')
        with patch.object(runner, 'selected_targets', return_value=['fixture_build']):
            _, default = self.invoke('--tests', 'ok', '--prepare-only', '--build-jobs', '3')
            _, enabled = self.invoke('--tests', 'ok', '--prepare-only', '--build-jobs', '3', '--build-keep-going')
        def build_command(instance):
            return next(c['argv'] for c in instance.report['commands'] if c['argv'][:2] == ['cmake', '--build'])
        original = build_command(default)
        changed = build_command(enabled)
        self.assertNotIn('--', original)
        self.assertEqual(changed[:changed.index('--')], original)
        self.assertEqual(changed[changed.index('--') + 1:], ['-k', '0'])
        self.assertEqual(changed[changed.index('-j') + 1], '3')

    def test_keep_going_build_failure_keeps_original_report_and_stops_before_tests(self):
        popen = subprocess.Popen
        def fail_build(command, **kwargs):
            if command[:2] == ['cmake', '--build']:
                return popen([sys.executable, '-c', 'import sys; print("independent build failure"); sys.exit(17)'], **kwargs)
            return popen(command, **kwargs)
        with patch.object(runner, 'selected_targets', return_value=['fixture_build']), \
                patch.object(runner.subprocess, 'Popen', side_effect=fail_build):
            with self.assertRaisesRegex(environment.EnvironmentError, 'Command failed \\(17\\)'):
                self.invoke('--tests', 'ok', '--build-keep-going', '--prepare-timeout', '123')
        report_path, = (self.root / 'runs/test-runner').glob('*/report.json')
        report = json.loads(report_path.read_text())
        build, = [c for c in report['commands'] if c['argv'][:2] == ['cmake', '--build']]
        self.assertEqual(build['returncode'], 17)
        self.assertEqual(build['argv'][-3:], ['--', '-k', '0'])
        self.assertIn('independent build failure', Path(build['log']).read_text())
        self.assertEqual(report['status'], 'environment-failure')
        self.assertFalse(self.marker.exists())
        receipt = json.loads((self.root / 'build/test-runner/test-runner.json').read_text())
        self.assertEqual(receipt['status'], 'configuring')

    def test_keep_going_never_builds_in_read_only_or_execute_only_modes(self):
        self.invoke('--tests', 'ok', '--prepare-only')
        original = runner.Runner.command
        def reject_build(instance, command, **kwargs):
            self.assertNotEqual(list(command[:2]), ['cmake', '--build'])
            return original(instance, command, **kwargs)
        with patch.object(runner.Runner, 'command', reject_build):
            for mode in ('--list', '--check-only', '--execute-only'):
                with self.subTest(mode=mode):
                    result, _ = self.invoke('--tests', 'ok', mode, '--build-keep-going')
                    self.assertEqual(result, 0)

    def test_configuration_replays_options_after_cmake_cache_reset(self):
        original = runner.Runner.command
        configured = []
        def reset_once(instance, arguments, **kwargs):
            result = original(instance, arguments, **kwargs)
            if arguments[0] == 'cmake' and '-S' in arguments:
                configured.append(arguments)
                if len(configured) == 1:
                    cache = instance.build / 'CMakeCache.txt'
                    cache.write_text('\n'.join(
                        line.split('=', 1)[0] + '=reset-marker' if line.startswith('LEMO_GRPC_PREFIX:') else line
                        for line in cache.read_text().splitlines()) + '\n')
            return result
        with patch.object(runner.Runner, 'command', reset_once):
            result, instance = self.invoke('--tests', 'ok', '--prepare-only')
        self.assertEqual(result, 0)
        self.assertEqual(len(configured), 2)
        self.assertIn('LEMO_GRPC_PREFIX:', (instance.build / 'CMakeCache.txt').read_text())

    def test_jvm_resource_lock_serializes_only_its_group(self):
        names = ('external_catalog', 'jvm_peer_a', 'jvm_peer_b', 'background')
        fixture = self.root / 'resource_fixture.py'
        fixture.write_text("""import json,pathlib,sys,time
root=pathlib.Path(sys.argv[1]); name=sys.argv[2]
active=root/'jvm-active'; ready=root/'background-ready'
# Python 3.9 on macOS uses a process-local monotonic epoch.
started=time.time(); deadline=time.monotonic()+5
if name=='background':
    while not active.exists():
        assert time.monotonic()<deadline, 'JVM fixture never started'
        time.sleep(.005)
    ready.write_text('ready')
    while active.exists():
        assert time.monotonic()<deadline, 'JVM fixture never completed'
        time.sleep(.005)
else:
    active.mkdir()  # Fails if another JVM fixture is running.
    try:
        while not ready.exists():
            assert time.monotonic()<deadline, 'background was globally serialized'
            time.sleep(.005)
        time.sleep(.05)
    finally:
        active.rmdir()
(root/(name+'.json')).write_text(json.dumps([started,time.time()]))
""")
        shutil.copyfile(runner.ROOT / 'cmake/TestResources.cmake', self.root / 'cmake/TestResources.cmake')
        (self.root / 'CMakeLists.txt').write_text(
            'cmake_minimum_required(VERSION 3.20)\nproject(resource_fixture NONE)\nenable_testing()\n'
            + ''.join('add_test(NAME %s COMMAND "%s" "%s" "%s" %s)\n' %
                      (n, sys.executable, fixture, self.root, n) for n in names)
            + 'include(cmake/TestResources.cmake)\n'
            # Exercise the real resource group's lock with fixture-only peers;
            # retired integration test names must not define current membership.
            + 'get_property(jvm_lock TEST external_catalog PROPERTY RESOURCE_LOCK)\n'
            + 'set_tests_properties(jvm_peer_a jvm_peer_b PROPERTIES RESOURCE_LOCK "${jvm_lock}")\n'
            + 'include(cmake/TestLabels.cmake)\n')
        labels = self.root / 'cmake/TestLabels.cmake'
        labels.write_text(labels.read_text().replace('ut ok bad', 'ut ' + ' '.join(names))
                          .replace('tooling ok bad', 'tooling ' + ' '.join(names)))
        result, instance = self.invoke('--tests', *names)
        self.assertEqual(result, 0)
        intervals = [json.loads((self.root / (n + '.json')).read_text()) for n in names]
        for i in range(3):
            for j in range(i+1, 3):
                self.assertGreaterEqual(max(intervals[i][0], intervals[j][0]),
                                        min(intervals[i][1], intervals[j][1]))
        self.assertTrue(any(max(a[0], intervals[3][0]) < min(a[1], intervals[3][1])
                            for a in intervals[:3]))
        for test in instance.report['main_registration']:
            properties = {p['name']: p['value'] for p in test['properties']}
            self.assertFalse(properties.get('RUN_SERIAL', False))
            if test['name'] != 'background':
                self.assertIn('lemo_hudi_oracle', properties['RESOURCE_LOCK'])

    def test_real_failure_report_and_only_failed_rerun(self):
        result, first = self.invoke('--tests', 'ok', 'bad')
        self.assertEqual(result, 1)
        report = first.output / 'report.json'
        self.assertEqual(json.loads(report.read_text())['status'], 'test-failure')
        result, second = self.invoke('--rerun-failed', str(report))
        self.assertEqual(result, 1)
        self.assertEqual(second.report['selection']['main'], ['bad'])
        executions = self.marker.read_text().splitlines()
        self.assertCountEqual(executions[:2], ['bad', 'ok'])
        self.assertEqual(executions[2:], ['bad'])

    def test_list_and_check_only_do_not_execute_or_create_runs(self):
        result, _ = self.invoke('--list', '--tests', 'ok')
        self.assertEqual(result, 0); self.assertFalse((self.root / 'runs').exists())
        self.invoke('--prepare-only', '--tests', 'ok')
        before = {str(p.relative_to(self.root)) for p in self.root.rglob('*')}
        result, _ = self.invoke('--check-only', '--tests', 'ok')
        self.assertEqual(result, 0)
        self.assertEqual(before, {str(p.relative_to(self.root)) for p in self.root.rglob('*')})
        self.assertFalse(self.marker.exists())
        with (self.root / 'CMakeLists.txt').open('a') as stream:
            stream.write('\n# registration changed\n')
        with self.assertRaisesRegex(environment.EnvironmentError, 'stale'):
            self.invoke('--check-only', '--tests', 'ok')

    def test_environment_failure_stops_before_ctest(self):
        with patch.object(runner.Environment, 'ensure', side_effect=environment.EnvironmentError('wrong DuckDB')):
            with self.assertRaises(environment.EnvironmentError):
                self.invoke('--tests', 'ok')
        reports = list((self.root / 'runs/test-runner').glob('*/report.json'))
        self.assertEqual(json.loads(reports[0].read_text())['status'], 'environment-failure')
        self.assertFalse(self.marker.exists())

    def test_existing_unmanaged_build_is_preserved(self):
        build = self.root / 'active-build'; build.mkdir()
        marker = build / 'CMakeCache.txt'; marker.write_text('active main terminal')
        with self.assertRaisesRegex(environment.EnvironmentError, 'unmanaged'):
            self.invoke('--build-dir', str(build), '--tests', 'ok')
        self.assertEqual(marker.read_text(), 'active main terminal')

    def test_check_only_rejects_replaced_binary(self):
        cmake = self.root / 'CMakeLists.txt'
        executable = self.root / 'build/test-runner/local'
        snippet = ('file(WRITE "${CMAKE_BINARY_DIR}/local" "#!%s\\nprint(1)\\n")\n' % sys.executable
                   + 'file(CHMOD "${CMAKE_BINARY_DIR}/local" PERMISSIONS OWNER_READ OWNER_WRITE OWNER_EXECUTE)\n'
                   + 'add_test(NAME local COMMAND "${CMAKE_BINARY_DIR}/local")\n')
        cmake.write_text(cmake.read_text().replace('include(cmake/TestLabels.cmake)', snippet + 'include(cmake/TestLabels.cmake)'))
        labels = self.root / 'cmake/TestLabels.cmake'
        labels.write_text(labels.read_text().replace('lemo_label_tests(ut ok bad)', 'lemo_label_tests(ut ok bad local)')
                          .replace('lemo_label_tests(tooling ok bad)', 'lemo_label_tests(tooling ok bad local)'))
        self.invoke('--prepare-only', '--tests', 'local')
        executable.write_text('#!%s\nprint(2)\n' % sys.executable)
        with self.assertRaisesRegex(environment.EnvironmentError, 'Prepared binary changed'):
            self.invoke('--check-only', '--tests', 'local')

    def test_timeout_stops_only_the_owned_process_group(self):
        other = subprocess.Popen([sys.executable, '-c', 'import time;time.sleep(20)'])
        try:
            args = runner.parser().parse_args(['--suite', 'ut', '--tests', 'ok'])
            instance = runner.Runner(self.root, args)
            with contextlib.redirect_stdout(io.StringIO()):
                result = instance.command([sys.executable, '-c', 'import time;time.sleep(20)'],
                                          allow_failure=True, timeout=.2)
            self.assertEqual(result.returncode, 124)
            self.assertTrue(instance.report['commands'][0]['timed_out'])
            self.assertIsNone(other.poll())
        finally:
            other.terminate(); other.wait(timeout=5)

    def test_metadata_only_check_rejects_replaced_binary(self):
        source = self.root / 'modules/catalog/service'; source.mkdir(parents=True)
        (source / 'CMakeLists.txt').write_text(
            'cmake_minimum_required(VERSION 3.20)\nproject(metadata_fixture NONE)\nenable_testing()\n'
            + 'file(WRITE "${CMAKE_BINARY_DIR}/iceberg_store" "#!%s\\nprint(1)\\n")\n' % sys.executable
            + 'file(CHMOD "${CMAKE_BINARY_DIR}/iceberg_store" PERMISSIONS OWNER_READ OWNER_WRITE OWNER_EXECUTE)\n'
            + 'configure_file("${CMAKE_BINARY_DIR}/iceberg_store" "${CMAKE_BINARY_DIR}/lemo-metadata" COPYONLY)\n'
            + 'add_test(NAME iceberg_store COMMAND "${CMAKE_BINARY_DIR}/iceberg_store")\n'
            + 'set_tests_properties(iceberg_store PROPERTIES LABELS "it;table")\n')
        subprocess.run(['cmake', '-S', str(source), '-B', str(self.root / 'metadata'), '-G', 'Ninja'],
                       check=True, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
        labels = self.root / 'cmake/TestLabels.cmake'
        labels.write_text(labels.read_text().replace('lemo_label_tests(it\n)', 'lemo_label_tests(it iceberg_store)'))
        self.invoke('--suite', 'it', '--prepare-only', '--tests', 'iceberg_store')
        result, _ = self.invoke('--suite', 'it', '--check-only', '--tests', 'iceberg_store')
        self.assertEqual(result, 0)
        (self.root / 'metadata/iceberg_store').write_text('#!%s\nprint(2)\n' % sys.executable)
        with self.assertRaisesRegex(environment.EnvironmentError, 'Prepared metadata binary changed'):
            self.invoke('--suite', 'it', '--check-only', '--tests', 'iceberg_store')

    def test_case_is_recorded_as_only_that_scenario(self):
        with (self.root / 'CMakeLists.txt').open('a') as stream:
            stream.write('add_test(NAME pg_resident COMMAND "%s" "%s" "%s" pg_resident)\n' %
                         (sys.executable, self.root / 'fixture.py', self.marker))
            stream.write('set_tests_properties(pg_resident PROPERTIES LABELS "e2e;frontend" TIMEOUT 3)\n')
        labels = self.root / 'cmake/TestLabels.cmake'
        labels.write_text(labels.read_text().replace('lemo_label_tests(e2e\n)',
                                                     'lemo_label_tests(e2e pg_resident)'))
        (self.root / 'scripts/test_pg_resident.py').write_text("parser.add_argument('--case', choices=['tiny'])\n")
        result, instance = self.invoke('--suite', 'e2e', '--tests', 'pg_resident', '--case', 'tiny')
        self.assertEqual(result, 0)
        self.assertEqual(instance.report['results'][0]['case'], 'tiny')
        self.assertEqual(instance.report['commands'][-1]['argv'][-2:], ['--case', 'tiny'])

    def test_parallel_slots_and_run_serial_with_real_ctest(self):
        root = self.root / 'parallel'; (root / 'cmake').mkdir(parents=True)
        shutil.copyfile(runner.ROOT / 'cmake/TestLabels.cmake', root / 'cmake/TestLabels.cmake')
        shutil.copyfile(runner.ROOT / 'cmake/TestResources.cmake', root / 'cmake/TestResources.cmake')
        script = root / 'overlap.py'; events = root / 'events.jsonl'
        script.write_text('''import json,os,sys,time
def emit(phase):
    # Use the same clock epoch across fixture processes.
    data=(json.dumps([sys.argv[2],phase,time.time()])+"\\n").encode()
    fd=os.open(sys.argv[1],os.O_WRONLY|os.O_APPEND|os.O_CREAT,0o600)
    os.write(fd,data);os.close(fd)
emit('start');time.sleep(.3);emit('end')
''')
        names = ['module_boundaries', 'transport_rpc', 'network_cluster']
        (root / 'CMakeLists.txt').write_text('cmake_minimum_required(VERSION 3.20)\nproject(slots NONE)\nenable_testing()\n'
            + ''.join('add_test(NAME %s COMMAND "%s" "%s" "%s" %s)\n' % (n, sys.executable, script, events, n) for n in names)
            + 'set_tests_properties(network_cluster PROPERTIES RUN_SERIAL TRUE)\ninclude(cmake/TestLabels.cmake)\n')
        for command in [['cmake', '-S', root, '-B', root / 'build', '-G', 'Ninja', '-DLEMO_TEST_PARALLEL_JOBS=4'],
                        ['ctest', '--test-dir', root / 'build', '-j', '4', '--output-on-failure']]:
            subprocess.run(list(map(str, command)), check=True, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
        intervals = {}
        for line in events.read_text().splitlines():
            name, phase, stamp = json.loads(line); intervals.setdefault(name, {})[phase] = stamp
        a, b, serial = [intervals[n] for n in names]
        self.assertLess(max(a['start'], b['start']), min(a['end'], b['end']))
        for other in (a, b):
            self.assertTrue(serial['end'] <= other['start'] or other['end'] <= serial['start'])
        raw = subprocess.check_output(['ctest', '--test-dir', str(root / 'build'), '--show-only=json-v1'], text=True)
        test = next(t for t in json.loads(raw)['tests'] if t['name'] == 'network_cluster')
        properties = {p['name']: p['value'] for p in test['properties']}
        self.assertEqual(properties['PROCESSORS'], 4)
        self.assertTrue(properties['RUN_SERIAL'])

    def test_production_manifest_registers_layers_owners_and_independent_costs(self):
        _, tiers = runner.source_tests(runner.ROOT)
        names = sorted(tiers)
        for filename in ('TestLabels.cmake', 'TestResources.cmake'):
            shutil.copyfile(runner.ROOT / 'cmake' / filename, self.root / 'cmake' / filename)
        (self.root / 'CMakeLists.txt').write_text(
            'cmake_minimum_required(VERSION 3.20)\nproject(manifest NONE)\nenable_testing()\n'
            + ''.join('add_test(NAME %s COMMAND "%s" -c "pass")\n' % (n, sys.executable) for n in names)
            + 'include(cmake/TestLabels.cmake)\n')
        # This registration-only fixture substitutes every runtime artifact.
        (self.root / 'metadata').mkdir()
        (self.root / 'metadata' / 'lemo-metadata').write_text('metadata artifact fixture')
        _, instance = self.invoke('--suite', 'all', '--tests', *names, '--prepare-only', '--standalone-host')
        registered = {test['name']: {p['name']: p['value'] for p in test['properties']}
                      for test in instance.report['main_registration']}
        self.assertEqual(set(registered), set(names))
        for name, properties in registered.items():
            labels = set(properties['LABELS'])
            self.assertEqual(labels & set(runner.TIERS.values()), {tiers[name]})
            self.assertTrue(labels & runner.AREAS)
            self.assertEqual(len(labels & {'resource_1', 'resource_2', 'resource_4'}), 1)
        for name, layer, cost in [('worker_execution', 'it', 1), ('pg_resident', 'e2e', 2),
                                  ('network_cluster', 'it', 4), ('external_catalog', 'e2e', 4),
                                  ('metadata_runtime', 'it', 1)]:
            self.assertIn(layer, registered[name]['LABELS'])
            self.assertIn('resource_' + str(cost), registered[name]['LABELS'])
            self.assertEqual(registered[name].get('PROCESSORS', 1), min(cost, 2))


class ParquetDiagnosticProvenance(unittest.TestCase):
    def test_patch_recipe_library_and_source_are_all_checked(self):
        import duckdb_parquet_diagnostics as diagnostic
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            (root / 'diagnostic-source').mkdir()
            source = root / 'diagnostic-source/source.cpp'
            source.write_text('original')
            library = root / 'libduckdb.so'
            library.write_bytes(b'library')
            manifest = root / 'parquet-source-manifest.json'
            manifest.write_text(json.dumps({'source.cpp': diagnostic.sha(source)}))
            receipt = {'identity': diagnostic.identity(), 'library_sha256': diagnostic.sha(library),
                       'source_manifest_sha256': diagnostic.sha(manifest),
                       'installed_headers': {'source/src/include/api.hpp': diagnostic.sha(source)}}
            header = root / 'source/src/include/api.hpp'
            header.parent.mkdir(parents=True); header.write_bytes(source.read_bytes())
            (root / 'parquet-diagnostics.json').write_text(json.dumps(receipt))
            self.assertTrue(diagnostic.verify(root, library.name))
            header.write_text('changed')
            self.assertFalse(diagnostic.verify(root, library.name))
            header.write_text('original')
            source.write_text('changed')
            self.assertFalse(diagnostic.verify(root, library.name))
            source.write_text('original')
            library.write_bytes(b'changed')
            self.assertFalse(diagnostic.verify(root, library.name))
            library.write_bytes(b'library')
            sdk = receipt['identity']['sdk_recipe_sha256']
            receipt['identity']['sdk_recipe_sha256'] = 'old-sdk'
            (root / 'parquet-diagnostics.json').write_text(json.dumps(receipt))
            self.assertFalse(diagnostic.verify(root, library.name))
            receipt['identity']['sdk_recipe_sha256'] = sdk
            receipt['identity']['patch_sha256'] = 'changed'
            (root / 'parquet-diagnostics.json').write_text(json.dumps(receipt))
            self.assertFalse(diagnostic.verify(root, library.name))


class ResourceSamplingContracts(unittest.TestCase):
    def test_descendants_exclude_other_jobs_and_sampler(self):
        from test_resource_sampling import descendants, cpu_seconds
        rows = [dict(pid=p, ppid=q, name=n) for p,q,n in
                [(20,10,'ctest'),(21,20,'worker'),(22,10,'ps'),(30,1,'other-worker')]]
        self.assertEqual([r['pid'] for r in descendants(rows,10)], [20,21])
        self.assertEqual(cpu_seconds('1-02:03:04.50'), 93784.5)

    def test_unwritable_sample_file_is_reported(self):
        from test_resource_sampling import ResourceSampling
        with tempfile.TemporaryDirectory() as directory:
            sample = ResourceSampling(Path(directory) / 'missing' / 'samples.jsonl')
            sample.collect()
            self.assertEqual(len(sample.errors), 1)
            self.assertEqual(sample.samples, 0)

    def test_sampling_failure_is_reported_without_hiding_results(self):
        from test_resource_sampling import ResourceSampling
        with tempfile.TemporaryDirectory() as directory:
            sample = ResourceSampling(Path(directory) / 'samples.jsonl')
            with patch.object(sample, 'snapshot', side_effect=OSError('ps unavailable')):
                sample.started = 0
                sample.stop_event.wait = lambda _: sample.stop_event.set()
                sample.collect()
            self.assertEqual(sample.errors, ['ps unavailable'])
            self.assertEqual(sample.samples, 0)


if __name__ == '__main__':
    unittest.main()
