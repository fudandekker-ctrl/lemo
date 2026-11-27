"""Cold/offline/missing-input contracts. No engine or dependency compilation."""
import contextlib
import hashlib
import io
import json
import os
from pathlib import Path
import socket
import subprocess
import tarfile
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import patch, Mock

import bootstrap_boost as boost
import bootstrap_cppgc as collector
import bootstrap_duckdb as duckdb
import bootstrap_duckdb_cancel as adapter
import bootstrap_pg as pg
import cppgc_materials as materials
import native_preflight as preflight
import repository_downloads as downloads
import run_tests as runner
from test_environment import EnvironmentError


class PreparationContracts(unittest.TestCase):
    def test_header_refresh_preflight_reuses_verified_component_without_archives(self):
        source = self.root / 'verified-component'
        expected = {'format': 1, 'component': 'duckdb', 'inputs': {}}
        with patch('component_package.identity', return_value=expected), \
                patch('component_package.cached_duckdb_source', return_value=source) as cached:
            self.assertEqual(preflight.component_ready(self.environment, 'duckdb'),
                             'verified source component: ' + str(source))
        cached.assert_called_once_with(self.root, self.root / 'cache', expected)

    def setUp(self):
        self.temp = tempfile.TemporaryDirectory(); self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name).resolve()
        (self.root / 'scripts').mkdir()
        self.materials = self.root / 'downloads'; self.materials.mkdir()
        self.records = []
        env = patch.dict(os.environ, {'LEMO_DOWNLOADS_DIR': '', 'CSPARK_DOWNLOADS_DIR': ''})
        env.start(); self.addCleanup(env.stop)
        args = runner.parser().parse_args(['--dependency-cache', str(self.root / 'cache')])
        self.environment = SimpleNamespace(root=self.root, args=args, deps=self.root / '.deps',
            base=self.root / '.deps/test-runner', boost=self.root / '.deps/boost',
            duckdb=self.root / '.deps/duckdb', pg=self.root / '.deps/pg')
        self.objects = {'include/boost/multiprecision/cpp_int.hpp': b'fixed integer',
                        'include/boost/config.hpp': b'fixed config', 'LICENSE_1_0.txt': b'license'}
        modules = []
        for name, (path, data) in zip(('multiprecision', 'config', 'boost'), self.objects.items()):
            modules.append({'repository': 'boostorg/' + name, 'commit': name,
                'files': [{'path': path, 'size': len(data), 'git_blob': boost.git_blob(data)}]})
        (self.root / 'scripts/boost-headers.json').write_text(json.dumps({'version': boost.VERSION, 'modules': modules}))
        archive = self.materials / 'boost.tar.bz2'
        with tarfile.open(archive, 'w:bz2') as stream:
            for path, data in self.objects.items():
                name = path.removeprefix('include/')
                entry = tarfile.TarInfo('boost_1_84_0/' + name); entry.size = len(data)
                stream.addfile(entry, io.BytesIO(data))
        self.record(archive)

    def test_aggregate_cache_uses_selected_grpc_install_for_explicit_hdfs_sdk(self):
        kit = self.root / 'aggregate'
        (kit / 'grpc').mkdir(parents=True)
        sdk = self.root / 'hdfspp'
        self.environment.hdfspp = sdk
        self.environment.args.hdfspp_root = sdk
        self.environment.args.native_package_only = True
        with patch('native_package.acquire', return_value=kit), \
                patch('bootstrap_boost.verified', return_value=True), \
                patch('bootstrap_hdfspp.verified', side_effect=lambda root, directory, grpc: grpc == str(kit / 'grpc')) as verify:
            plan = preflight.inspect(self.environment, {'native', 'hdfspp'})
        self.assertEqual(plan['status'], 'ready', plan['errors'])
        verify.assert_called_once_with(self.root, sdk, str(kit / 'grpc'))

    def test_diagnostic_explicit_root_is_archive_source_not_a_reusable_sdk(self):
        import shutil
        ordinary = self.root / 'ordinary-sdk'
        ordinary.mkdir()
        self.environment.args.duckdb_root = ordinary
        self.environment.args.duckdb_parquet_diagnostics = True
        self.environment.diagnostic_source = ordinary
        ready = preflight.component_ready
        with self.sources(), patch('test_environment.verify_duckdb', return_value=False) as verify:
            self.assertIsNone(ready(self.environment, 'duckdb'))
            verify.assert_called_once_with(self.root, self.environment.duckdb)
            with self.assertRaisesRegex(RuntimeError, 'Diagnostic DuckDB archive missing'):
                preflight.component_sources(self.environment, 'duckdb')
            for name in ('duckdb-shared-libs-linux-amd64.tar.gz', 'v2.0.0-source.tar.gz'):
                shutil.copyfile(self.materials / name, ordinary / name)
            inputs = preflight.component_sources(self.environment, 'duckdb')
            self.assertEqual(inputs[:2], [str(ordinary / name) for name in
                ('duckdb-shared-libs-linux-amd64.tar.gz', 'v2.0.0-source.tar.gz')])
        with patch('test_environment.verify_duckdb', return_value=True):
            self.assertEqual(ready(self.environment, 'duckdb'), str(self.environment.duckdb))

    def test_cold_diagnostics_without_explicit_root_uses_repository_archives(self):
        self.environment.args.duckdb_parquet_diagnostics = True
        self.environment.diagnostic_source = self.environment.duckdb
        self.environment.duckdb = self.root / 'diagnostic-sdk'
        with self.sources():
            inputs = preflight.component_sources(self.environment, 'duckdb')
        self.assertEqual(inputs, [str(self.materials / name) for name in
            ('duckdb-shared-libs-linux-amd64.tar.gz', 'v2.0.0-source.tar.gz', 'httpfs-source.tar.gz')])

    def record(self, path):
        self.records = [r for r in self.records if r['name'] != path.name]
        self.records.append({'name': path.name, 'path': 'downloads/' + path.name,
            'size': path.stat().st_size, 'sha256': downloads.sha256(path)})
        (self.materials / 'manifest.json').write_text(json.dumps({'format': 1, 'files': self.records}))

    def bytes(self, name, data=b'fixed archive'):
        path = self.materials / name; path.write_bytes(data); self.record(path)
        return downloads.sha256(path)

    def sources(self):
        release = self.bytes('duckdb-shared-libs-linux-amd64.tar.gz')
        duck = self.bytes('v2.0.0-source.tar.gz')
        httpfs = self.bytes('httpfs-source.tar.gz')
        postgres = self.bytes('postgresql-17.4.tar.bz2')
        grpc = self.bytes('grpc.tar.gz')
        (self.root / 'scripts/grpc-sources.json').write_text(json.dumps([{'archive': 'grpc.tar.gz', 'sha256': grpc}]))
        stack = contextlib.ExitStack()
        stack.enter_context(patch('native_package.preflight', return_value=None))
        stack.enter_context(patch.object(preflight, 'component_ready', return_value=None))
        stack.enter_context(patch.object(preflight, 'collector_ready', return_value=None))
        stack.enter_context(patch('cppgc_package.identity', return_value={'collector': {'build_type': 'Debug'}}))
        stack.enter_context(patch.object(duckdb, 'native_target', return_value='linux-amd64'))
        stack.enter_context(patch.object(duckdb, 'ARTIFACTS', {'linux-amd64': (release, 13, 'libduckdb.so')}))
        stack.enter_context(patch.object(duckdb, 'SOURCE_SHA256', duck))
        stack.enter_context(patch.object(adapter, 'HTTPFS_SHA256', httpfs))
        stack.enter_context(patch.object(pg, 'SHA256', postgres))
        return stack

    def git_sources(self):
        original = self.root / 'original'; original.mkdir()
        def git(directory, *arguments):
            return subprocess.check_output(['git', '-C', str(directory), *arguments], text=True, stderr=subprocess.DEVNULL).strip()
        for name in ('v8', 'gn'):
            directory = original / name; directory.mkdir()
            git(directory, 'init', '--quiet')
            git(directory, 'config', 'user.name', 'Fixture')
            git(directory, 'config', 'user.email', 'fixture@example.invalid')
            git(directory, 'config', 'commit.gpgsign', 'false')
            git(directory, 'commit', '--allow-empty', '-m', 'root')
            if name == 'gn':
                root_commit = git(directory, 'rev-parse', 'HEAD')
                git(directory, 'tag', '-a', 'initial-commit', '-m', 'root')
                tag = git(directory, 'rev-parse', 'initial-commit')
            git(directory, 'commit', '--allow-empty', '-m', 'pinned')
        pins = {'sources': [{'path': '.', 'commit': git(original / 'v8', 'rev-parse', 'HEAD')}],
                'gn': {'commit': git(original / 'gn', 'rev-parse', 'HEAD'), 'root_tag': 'initial-commit',
                       'root_tag_object': tag, 'root_commit': root_commit}}
        (self.root / 'scripts/cppgc-sources.json').write_text(json.dumps(pins))
        archive = self.materials / materials.SOURCE_ARCHIVE
        with tarfile.open(archive, 'w:gz') as stream:
            for name in ('v8', 'gn'): stream.add(original / name / '.git', arcname=name + '/.git')
        self.record(archive)
        return pins

    def test_cold_offline_complete_inputs_reach_ready_without_building(self):
        self.git_sources()
        with self.sources(), patch.object(socket, 'create_connection', side_effect=AssertionError('network forbidden')), \
                patch.object(materials, 'checkout', side_effect=AssertionError('no fetch/checkout in preflight')):
            result = preflight.inspect(self.environment, {'native', 'cppgc'})
        self.assertEqual(result['errors'], [])
        self.assertEqual(len(result['components']), 5)
        self.assertTrue(all(x['action'].startswith('prepare') for x in result['components']))
        self.assertFalse(self.environment.deps.exists())

    def test_hdfs_materials_are_checked_by_the_shared_preflight(self):
        import bootstrap_hdfspp as sdk
        self.environment.hdfspp = self.root / 'sdk'
        archive = self.bytes('hadoop.tar.gz', b'pinned hdfs source')
        with self.sources(), patch.object(sdk, 'PINS', {'hadoop.tar.gz': ('fixed-url', archive)}):
            result = preflight.inspect(self.environment, {'native', 'hdfspp'})
            self.assertEqual(result['errors'], [])
            self.assertEqual(result['components'][-1]['name'], 'hdfspp')
            self.assertEqual(result['components'][-1]['action'], 'prepare')
            (self.materials / 'hadoop.tar.gz').write_bytes(b'corrupt')
            result = preflight.inspect(self.environment, {'native', 'hdfspp'})
            self.assertEqual(result['components'][-1]['action'], 'blocked')
            self.assertTrue(result['errors'])
        self.assertFalse(self.environment.deps.exists())

    def test_hdfs_explicit_sdk_requires_the_selected_grpc(self):
        import bootstrap_hdfspp as sdk
        self.environment.hdfspp = self.root / 'sdk'
        self.environment.args.hdfspp_root = self.environment.hdfspp
        grpc = self.root / 'grpc'; grpc.mkdir()
        with self.sources(), patch.object(preflight, 'component_ready', return_value=str(grpc)), \
                patch.object(sdk, 'verified', return_value=True) as verified:
            result = preflight.inspect(self.environment, {'native', 'hdfspp'})
        self.assertEqual(result['errors'], [])
        self.assertEqual(result['components'][-1]['action'], 'reuse')
        verified.assert_called_once_with(self.root, self.environment.hdfspp, str(grpc))
        with self.sources(), patch.object(sdk, 'verified', return_value=False):
            result = preflight.inspect(self.environment, {'native', 'hdfspp'})
        self.assertIn('Explicit libhdfspp SDK', '\n'.join(result['errors']))

    def test_missing_inputs_are_aggregated_before_any_prepare(self):
        with self.sources():
            (self.materials / 'postgresql-17.4.tar.bz2').unlink()
            (self.materials / 'boost.tar.bz2').unlink()
            result = preflight.inspect(self.environment, {'native', 'cppgc'})
        self.assertEqual([i['name'] for i in result['components'] if i['action'] == 'blocked'], ['pg', 'boost', 'cppgc'])
        with self.assertRaisesRegex(EnvironmentError, 'before compilation'):
            preflight.require(result)
        self.assertFalse(self.environment.deps.exists())

    def test_matching_collector_prebuilt_precedes_sources_without_installing(self):
        archive = self.materials / 'matching-prebuilt.tar.gz'
        with self.sources(), patch('cppgc_package.check_prebuilt', return_value=archive), \
                patch.object(materials, 'check_source_archive', side_effect=AssertionError('sources not needed')):
            result = preflight.inspect(self.environment, {'cppgc'})
        self.assertEqual(result['errors'], [])
        self.assertEqual(result['components'], [{'name': 'cppgc', 'action': 'import-prebuilt', 'source': str(archive)}])
        self.assertFalse(self.environment.deps.exists())

    def test_existing_checkout_collector_precedes_download_materials(self):
        import cppgc_package
        expected = {'collector': {'build_type': 'Debug'}}
        source = self.environment.base / ('cppgc-' + cppgc_package.key_for(expected))
        self.environment.args.cppgc_dependency_cache = self.root.parent / (self.root.name + '-absent-cache')
        with patch.object(cppgc_package, 'identity', return_value=expected), \
                patch.object(cppgc_package, 'checkouts', return_value=[]), \
                patch.object(cppgc_package, 'install_matches', side_effect=lambda root, path, identity: path == source), \
                patch.object(cppgc_package, 'check_prebuilt', side_effect=AssertionError('local install must win')):
            result = preflight.inspect(self.environment, {'cppgc'})
        self.assertEqual(result['components'], [{'name': 'cppgc', 'action': 'reuse', 'source': str(source)}])

    def test_invalid_matching_prebuilt_blocks_instead_of_using_sources(self):
        with self.sources(), patch('cppgc_package.check_prebuilt', side_effect=RuntimeError('invalid package')), \
                patch.object(materials, 'check_source_archive', side_effect=AssertionError('do not hide corruption')):
            result = preflight.inspect(self.environment, {'cppgc'})
        self.assertEqual(result['status'], 'blocked')
        self.assertIn('invalid package', result['errors'][0])

    def test_explicit_downloads_do_not_fall_back_to_default_or_network(self):
        other = self.root / 'other'; other.mkdir()
        with patch.dict(os.environ, {'LEMO_DOWNLOADS_DIR': str(other)}), \
                patch.object(boost, 'download', side_effect=AssertionError('network forbidden')):
            with self.assertRaisesRegex(downloads.DownloadError, 'manifest missing'):
                boost.install(self.root, self.environment.boost, self.environment.deps / 'boost-downloads')
        self.assertFalse(self.environment.boost.exists())

    def test_repository_boost_installs_offline_and_rejects_corruption(self):
        # Real extraction, blob checks and receipts, no injected fetch function.
        for name in boost.SOURCES:
            if not (self.root / name).exists():
                (self.root / name).write_bytes((boost.ROOT / name).read_bytes())
        with patch.object(boost, 'download', side_effect=AssertionError('network forbidden')):
            boost.install(self.root, self.environment.boost, self.environment.deps / 'boost-downloads')
        self.assertTrue(boost.verified(self.root, self.environment.boost))
        source = self.materials / 'boost.tar.bz2'; source.write_bytes(b'corrupt')
        with self.assertRaisesRegex(downloads.DownloadError, 'checksum/size'):
            boost.source_objects(self.root, self.root / 'empty')

    def test_collector_import_is_offline_and_preserves_complete_gn_history(self):
        pins = self.git_sources(); destination = self.environment.base / 'cppgc-material'
        with patch.object(materials, 'checkout', side_effect=AssertionError('network forbidden')):
            materials.ensure_source_material(self.root, destination, pins)
            materials.verify_source_material(destination, pins)
        (destination / 'gn/.git/shallow').write_text(pins['gn']['commit'] + '\n')
        with self.assertRaisesRegex(RuntimeError, 'complete pinned HEAD history'):
            materials.verify_source_material(destination, pins)

    def test_cached_components_need_neither_sources_nor_builds(self):
        with patch.object(preflight, 'component_ready', return_value='/verified/component'), \
                patch.object(preflight, 'collector_ready', return_value='/verified/cppgc'), \
                patch.object(boost, 'verified', return_value=True), \
                patch.object(preflight, 'component_sources', side_effect=AssertionError('unused source')), \
                patch.object(materials, 'check_source_archive', side_effect=AssertionError('unused archive')):
            result = preflight.inspect(self.environment, {'native', 'cppgc'})
        self.assertEqual(result['errors'], [])
        self.assertTrue(all(i['action'] == 'reuse' for i in result['components']))

    def test_formal_runner_refuses_missing_materials_before_environment_or_build(self):
        args = runner.parser().parse_args(['--tests', 'module_boundaries', '--prepare-only'])
        instance = runner.Runner(self.root, args)
        env = Mock(spec=['ensure'])
        plan = {'status': 'blocked', 'components': [], 'errors': ['boost: missing', 'cppgc: missing']}
        with patch.object(runner, 'Environment', return_value=env), \
                patch.object(runner, 'features_for', return_value={'native', 'cppgc'}), \
                patch.object(runner, 'require_tools', return_value={}), \
                patch.object(instance, 'selection', return_value=({}, {'main': ['module_boundaries'], 'auxiliary': [], 'metadata': []})), \
                patch.object(preflight, 'inspect', return_value=plan), \
                patch.object(instance, 'prepare_build', side_effect=AssertionError('compiler forbidden')):
            with self.assertRaisesRegex(EnvironmentError, 'before compilation'):
                instance.run()
        self.assertEqual(instance.report['status'], 'environment-failure')
        self.assertEqual(instance.report['dependency_preflight'], plan)
        self.assertEqual(instance.report['commands'], [])

    def test_formal_preflight_ready_never_prepares_or_builds(self):
        args = runner.parser().parse_args(['--tests', 'module_boundaries', '--preflight-only'])
        instance = runner.Runner(self.root, args); env = Mock(spec=['ensure'])
        plan = {'status': 'ready', 'components': [], 'errors': []}
        with patch.object(runner, 'Environment', return_value=env), \
                patch.object(runner, 'features_for', return_value={'native', 'cppgc'}), \
                patch.object(runner, 'require_tools', return_value={}), \
                patch.object(instance, 'selection', return_value=({}, {'main': ['module_boundaries'], 'auxiliary': [], 'metadata': []})), \
                patch.object(preflight, 'inspect', return_value=plan), \
                patch.object(instance, 'prepare_build', side_effect=AssertionError('compiler forbidden')):
            self.assertEqual(instance.run(), 0)
        env.ensure.assert_not_called()
        self.assertEqual(instance.report['status'], 'preflighted')
        self.assertEqual(instance.report['commands'], [])

    def test_material_fetch_failure_has_environment_status(self):
        args = runner.parser().parse_args(['--tests', 'module_boundaries', '--prepare-materials-only'])
        instance = runner.Runner(self.root, args); env = Mock(spec=['ensure'])
        with patch.object(runner, 'Environment', return_value=env), \
                patch.object(instance, 'selection', return_value=({}, {'main': ['module_boundaries'], 'auxiliary': [], 'metadata': []})), \
                patch.object(runner, 'features_for', return_value={'native', 'cppgc'}), \
                patch.object(instance, 'command', side_effect=subprocess.CalledProcessError(128, ['git', 'fetch'])), \
                patch.object(instance, 'prepare_build', side_effect=AssertionError('compiler forbidden')):
            with self.assertRaises(subprocess.CalledProcessError): instance.run()
        self.assertEqual(instance.report['status'], 'environment-failure')
        env.ensure.assert_not_called()

    def test_formal_export_is_material_only_and_forwards_profile(self):
        args = runner.parser().parse_args(['--tests', 'module_boundaries', '--export-cppgc-package-only',
            '--build-type', 'Release', '--cppgc-dependency-cache', '/verified/cache'])
        instance = runner.Runner(self.root, args); env = Mock(spec=['ensure'])
        def export(command):
            self.assertIn('--export-downloads', command)
            self.assertEqual(command[command.index('--build-type') + 1], 'Release')
            self.assertEqual(str(command[command.index('--cppgc-dependency-cache') + 1]), '/verified/cache')
            Path(command[command.index('--result') + 1]).write_text(json.dumps({'status': 'exported'}))
        with patch.object(runner, 'Environment', return_value=env), \
                patch.object(instance, 'selection', return_value=({}, {'main': ['module_boundaries'], 'auxiliary': [], 'metadata': []})), \
                patch.object(runner, 'features_for', return_value={'native', 'cppgc'}), \
                patch.object(instance, 'command', side_effect=export), \
                patch.object(instance, 'prepare_build', side_effect=AssertionError('compiler forbidden')):
            self.assertEqual(instance.run(), 0)
        self.assertEqual(instance.report['status'], 'materials-prepared')
        env.ensure.assert_not_called()

    def test_cppgc_managed_bootstrap_always_imports_before_offline_build(self):
        from test_environment import Environment
        pins = self.git_sources()
        environment = Environment.__new__(Environment)
        environment.root = self.root; environment.command = Mock()
        destination = self.environment.base / 'cppgc-test'
        with patch.object(materials, 'ensure_source_material') as source:
            environment.bootstrap('bootstrap_cppgc.py', ['--destination', destination, '--jobs', '2'])
        source.assert_called_once_with(self.root, destination.parent / 'cppgc-material', pins)
        self.assertIn('--offline', environment.command.call_args.args[0])
        self.assertEqual(environment.command.call_args.kwargs['env']['GIT_ALLOW_PROTOCOL'], '')


    def test_explicit_material_export_registers_verified_git_objects_without_compiling(self):
        pins = self.git_sources()
        for relative, pin in materials.source_repositories(pins):
            original = self.root / 'original' / relative
            pin['url'] = original.as_uri()
        (self.root / 'scripts/cppgc-sources.json').write_text(json.dumps(pins))
        real_run = subprocess.run
        calls = []
        def git_only(command, *args, **kwargs):
            self.assertEqual(str(command[0]), 'git', 'material export must never invoke a compiler')
            calls.append(list(map(str, command)))
            return real_run(command, *args, **kwargs)
        with patch.dict(os.environ, {'GIT_ALLOW_PROTOCOL': 'file'}), \
                patch.object(subprocess, 'run', side_effect=git_only):
            result = materials.export_source_materials(self.root)
        archive = downloads.archive(self.root, materials.SOURCE_ARCHIVE)
        self.assertEqual(result['sha256'], downloads.sha256(archive))
        self.assertTrue(any('fetch' in c for c in calls))
        materials.check_source_archive(self.root)

    def test_unsafe_collector_archive_is_rejected_before_git(self):
        archive = self.root / 'unsafe.tar.gz'
        with tarfile.open(archive, 'w:gz') as stream:
            entry = tarfile.TarInfo('../outside'); entry.size = 3
            stream.addfile(entry, io.BytesIO(b'bad'))
        target = self.root / 'target'; target.mkdir()
        with patch.object(materials, 'run', side_effect=AssertionError('no Git on unsafe archive')):
            with self.assertRaisesRegex(RuntimeError, 'Unsafe'):
                materials.extract_source_archive(archive, target)
        self.assertFalse((self.root / 'outside').exists())


    def test_missing_pg_tools_are_reported_before_other_components_build(self):
        def tools(pg_build=False):
            if pg_build: raise RuntimeError('missing bison')
        with self.sources(), patch('native_package.preflight', side_effect=tools):
            plan = preflight.inspect(self.environment, {'native'})
        self.assertEqual(len(plan['errors']), 1)
        self.assertIn('pg: missing bison', plan['errors'][0])
        self.assertFalse(self.environment.deps.exists())


    def test_explicit_old_boost_download_objects_are_seen_before_import(self):
        extra = self.root / 'old-cache'; cache = extra / 'boost-downloads'
        for module in boost.manifest(self.root)['modules']:
            base = cache / (module['repository'].split('/')[-1] + '-' + module['commit'])
            for entry in module['files']:
                path = base / entry['path']; path.parent.mkdir(parents=True, exist_ok=True)
                path.write_bytes(self.objects[entry['path']])
        self.environment.args.cache_from = [extra]
        with self.sources():
            (self.materials / 'boost.tar.bz2').unlink()
            plan = preflight.inspect(self.environment, {'native'})
        self.assertEqual(plan['errors'], [])
        self.assertFalse(self.environment.deps.exists())

    def test_local_archives_are_verified_but_explicit_downloads_never_fall_back(self):
        local = self.root / 'old-archives'; local.mkdir()
        archive = local / 'source.tar.gz'; archive.write_bytes(b'fixed bytes')
        sha = downloads.sha256(archive)
        self.assertEqual(preflight.source_archive(self.environment, archive.name, sha, local), str(archive))
        other = self.root / 'explicit-materials'; other.mkdir()
        with patch.dict(os.environ, {'LEMO_DOWNLOADS_DIR': str(other)}):
            with self.assertRaisesRegex(downloads.DownloadError, 'manifest missing'):
                preflight.source_archive(self.environment, archive.name, sha, local)
        archive.write_bytes(b'wrong bytes')
        with self.assertRaisesRegex(RuntimeError, 'checksum mismatch'):
            preflight.source_archive(self.environment, archive.name, sha, local)


    def test_daily_preflight_does_not_override_an_explicit_build_phase(self):
        import prepare_dev
        with patch.object(prepare_dev, 'default_jobs', return_value=(2, 2)), \
                patch.object(prepare_dev.subprocess, 'run', side_effect=AssertionError('no command on conflicting modes')):
            for arguments in (['--preflight-only', '--phase', 'build'],
                              ['--prepare-materials-only', '--dependencies-only'],
                              ['--export-cppgc-package-only', '--phase', 'build'],
                              ['--export-cppgc-package-only', '--dependencies-only']):
                with self.subTest(arguments=arguments), contextlib.redirect_stderr(io.StringIO()):
                    with self.assertRaises(SystemExit): prepare_dev.main(arguments)


    def test_preflight_resolves_the_same_independent_component_keys_and_checks_bytes(self):
        import component_package
        import native_package
        checkout = self.root / 'checkout'; checkout.mkdir()
        self.environment.root = checkout
        cache = self.root / 'component-cache'
        self.environment.args.dependency_cache = cache
        def identity(root, name, build_type): return {'component': name}
        paths = {}
        for name in ('duckdb', 'pg', 'grpc'):
            expected = identity(checkout, name, 'Debug')
            directory = cache / 'components-v1' / name / native_package.key_for(expected)
            directory.mkdir(parents=True); (directory / 'lib').write_bytes(b'fixed')
            native_package.seal(directory, expected); paths[name] = directory
        with patch.object(component_package, 'identity', side_effect=identity):
            for name, directory in paths.items():
                self.assertEqual(preflight.component_ready(self.environment, name), str(directory))
            library = paths['pg'] / 'lib'; library.chmod(0o644); library.write_bytes(b'changed')
            with self.assertRaisesRegex(RuntimeError, 'modified'):
                preflight.component_ready(self.environment, 'pg')
            self.assertEqual(preflight.component_ready(self.environment, 'duckdb'), str(paths['duckdb']))
            self.assertEqual(preflight.component_ready(self.environment, 'grpc'), str(paths['grpc']))


    def test_cppgc_foreign_destination_is_rejected_before_import(self):
        from test_environment import Environment
        environment = Environment.__new__(Environment)
        environment.root = self.root; environment.command = Mock()
        with tempfile.TemporaryDirectory() as outside, \
                patch.object(materials, 'ensure_source_material') as source:
            with self.assertRaises(EnvironmentError):
                environment.bootstrap('bootstrap_cppgc.py', ['--destination', Path(outside) / 'install'])
        source.assert_not_called(); environment.command.assert_not_called()


    def test_collector_partial_clone_cannot_hide_missing_objects_or_fetch_lazily(self):
        pins = self.git_sources()
        config = self.root / 'original/v8/.git/config'
        with config.open('a') as stream: stream.write('\n[remote "origin"]\n    promisor = true\n')
        with patch.object(materials, 'run', side_effect=AssertionError('reject partial clone before Git can fetch')):
            with self.assertRaisesRegex(RuntimeError, 'self-contained'):
                materials.verify_source_material(self.root / 'original', pins)



if __name__ == '__main__': unittest.main()
