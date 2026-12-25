"""Real immutable publisher contracts with tiny SDK producers; no toolchain build."""
from concurrent.futures import ThreadPoolExecutor
import json
from pathlib import Path
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import patch

import component_package
import native_package
import sdk_package
import project_build
import nightly_remote


class SDKPackages(unittest.TestCase):
    def test_explicit_component_does_not_disable_other_component_caches(self):
        import run_tests
        from test_environment import Environment
        from unittest.mock import Mock
        for explicit, expected, preparing in [(name, components, preparing)
                for name, components in [('duckdb-root', ['grpc', 'pg']), ('pg-deps', ['grpc', 'duckdb'])]
                for preparing in (True, False)]:
            with self.subTest(explicit=explicit, prepare=preparing), tempfile.TemporaryDirectory() as temporary:
                root = Path(temporary)
                args = run_tests.parser().parse_args(['--' + explicit, '/readonly/install'])
                env = SimpleNamespace(root=root, args=args, deps=root / '.deps', base=root / '.deps/test-runner',
                    grpc=root / '.deps/grpc', duckdb=root / '.deps/duckdb', pg=root / '.deps/pg',
                    boost=root / '.deps/boost', diagnostic_source=None, cache_archives=Mock(), command=Mock())
                with patch('component_package.acquire', side_effect=lambda e, c, n, p: Path('/cache') / n) as acquire, \
                     patch('component_package.cache_root', return_value=Path('/cache')), \
                     patch('sdk_package.acquire', return_value=Path('/cache/boost')) as acquire_sdk, \
                     patch('test_environment.verify_duckdb', return_value=True), \
                     patch('test_environment.verify_pg', return_value=True), \
                     patch('test_environment.verify_boost', return_value=True), \
                     patch('test_environment.load_module', return_value=SimpleNamespace(verified=lambda *a: True)):
                    Environment.ensure(env, {'native'}, prepare=preparing)
                self.assertEqual([call.args[2] for call in acquire.call_args_list], expected)
                self.assertEqual(env.boost, Path('/cache/boost'))
                acquire_sdk.assert_called_once_with(env, 'boost', preparing)

    def test_lookup_rejects_symlinked_cache_even_when_package_is_missing(self):
        with tempfile.TemporaryDirectory() as temporary:
            base = Path(temporary)
            env, adapter, _, _, _ = self.environment(base, 'boost')
            cache, outside = base / 'cache', base / 'outside'
            cache.mkdir(); outside.mkdir()
            (cache / 'components-v1').symlink_to(outside, target_is_directory=True)
            with patch('test_environment.load_module', return_value=adapter):
                with self.assertRaisesRegex(native_package.PackageError, 'symlink'):
                    sdk_package.lookup(env, 'boost')

    def test_remote_callers_share_cache_paths_and_respect_compiler_cache_selection(self):
        site = {'remote_parent': '/owned', 'images': {'build': 'sha256:fixed'}, 'compiler_cache': True}
        shared = nightly_remote.build_cache_options(site)
        self.assertEqual({target for _, target, _ in shared['mounts']},
                         {'/native-cache', '/cppgc-cache', '/metadata-cache', '/compiler-cache'})
        self.assertEqual(shared['environment']['CCACHE_DIR'], '/compiler-cache')
        flags = nightly_remote.cache_container_arguments(shared)
        self.assertIn('type=bind,src=/owned/lemo-native-packages-v1,dst=/native-cache', flags)
        self.assertIn('--metadata-dependency-cache', shared['arguments'])
        disabled = nightly_remote.build_cache_options(dict(site, compiler_cache=False))
        self.assertNotIn('--compiler-cache', disabled['arguments'])
        self.assertEqual(disabled['environment'], {})

    def test_packaged_and_native_source_transfer_skip_unchanged_bundle(self):
        from unittest.mock import Mock
        site = {'remote_parent': '/owned', 'images': {'build': 'sha256:fixed'}}
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            remote = Mock()
            for previous, remote_head, expected in [('', '', {'delta': False, 'bundle': True}),
                    ('{"file":"checksum"}', 'a' * 40, {'delta': True, 'bundle': False})]:
                remote.run.side_effect = [previous, remote_head] + ([''] if not remote_head else [])
                with patch.object(nightly_remote.subprocess, 'check_output', return_value='a' * 40), \
                     patch.object(nightly_remote, 'snapshot', return_value='source') as snapshot:
                    self.assertEqual(nightly_remote.snapshot_build_source(root, root, remote, site), 'source')
                self.assertEqual(json.loads((root / 'source-transfer.json').read_text()), expected)
                self.assertEqual(snapshot.call_args.kwargs['include_bundle'], expected['bundle'])
                self.assertEqual(snapshot.call_args.kwargs['previous'], json.loads(previous) if previous else None)

    def test_configuration_tracks_membership_and_configuration_inputs_not_cpp_contents(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            (root / 'modules/a').mkdir(parents=True)
            (root / 'modules/a/CMakeLists.txt').write_text('add_library(a a.cpp)')
            source = root / 'modules/a/a.cpp'
            source.write_text('first implementation')
            before = project_build.signature(root, ['cmake', '-S', str(root)])
            source.write_text('changed implementation')
            self.assertEqual(before, project_build.signature(root, ['cmake', '-S', str(root)]))
            (source.parent / 'new.cpp').write_text('new target member')
            self.assertNotEqual(before, project_build.signature(root, ['cmake', '-S', str(root)]))
            before = project_build.signature(root, ['cmake', '-S', str(root)])
            (source.parent / 'CMakeLists.txt').write_text('changed configure recipe')
            self.assertNotEqual(before, project_build.signature(root, ['cmake', '-S', str(root)]))
            before = project_build.signature(root, ['cmake', '-S', str(root)])
            (source.parent / 'header.h.in').write_text('configure template')
            self.assertNotEqual(before, project_build.signature(root, ['cmake', '-S', str(root)]))

    def environment(self, base, name, root_name='checkout'):
        root = base / root_name
        root.mkdir(exist_ok=True)
        (root / 'recipe.txt').write_text('fixed recipe')
        (root / 'cmake').mkdir(exist_ok=True)
        (root / 'cmake/MetadataToolchain.cmake').write_text('fixed metadata ABI')
        grpc = base / 'grpc'
        grpc.mkdir(exist_ok=True)
        (grpc / 'package.json').write_text('{"identity":"fixed grpc"}')
        compiler = base / 'compiler'
        compiler.write_bytes(b'fixed compiler')
        env = SimpleNamespace(root=root, base=root / '.deps', boost=root / '.deps/boost',
            args=SimpleNamespace(build_type='Debug', build_jobs=2, dependency_cache=base / 'cache'),
            component_package_info={})
        outputs = {'boost': ['include/boost.hpp', 'licenses/boost/LICENSE_1_0.txt', 'bootstrap-provenance.json'],
                   'hdfspp': ['install/lib/libhdfspp_static.a', 'boost/include/boost.hpp',
                              'boost/lib/libboost.a', 'receipt.json', 'install/share/hdfspp/LICENSE.txt',
                              'install/share/hdfspp/NOTICE.txt', 'install/share/hdfspp/BOOST_LICENSE_1_0.txt'],
                   'hdfs_writer': ['lib/libhdfs_bridge.a', 'bin/hdfs-writer-contract', 'receipt.json',
                                   'share/hdfs-writer/LICENSE']}[name]
        def verified(root, path, *args):
            return all((path / p).is_file() and (path / p).read_bytes() == b'fixed' for p in outputs)
        adapter = SimpleNamespace(SOURCES=['recipe.txt'], verified=verified)
        calls = []
        def bootstrap(script, argv):
            calls.append(script)
            destination = Path(argv[argv.index('--destination') + 1])
            for relative in outputs:
                path = destination / relative
                path.parent.mkdir(parents=True, exist_ok=True)
                path.write_bytes(b'fixed')
        env.bootstrap = bootstrap
        return env, adapter, calls, grpc, compiler

    def test_all_sdks_share_publisher_and_reuse_across_worktrees(self):
        for name in ('boost', 'hdfspp', 'hdfs_writer'):
            with self.subTest(name=name), tempfile.TemporaryDirectory() as temporary:
                base = Path(temporary)
                env, adapter, calls, grpc, _ = self.environment(base, name)
                other, _, other_calls, _, _ = self.environment(base, name, 'other')
                binding = grpc if name == 'hdfspp' else None
                with patch('test_environment.load_module', return_value=adapter), \
                     patch('build_cache.identity', return_value={'sources': {}, 'toolchain': 'fixed'}):
                    self.assertIsNone(sdk_package.lookup(env, name, binding))
                    self.assertFalse((base / 'cache').exists())
                    first = sdk_package.acquire(env, name, True, binding)
                    self.assertEqual(sdk_package.acquire(other, name, False, binding), first)
                    self.assertEqual(sdk_package.lookup(other, name, binding), first)
                    self.assertEqual(len(calls), 1)
                    self.assertEqual(other_calls, [])
                    self.assertFalse((other.base).exists())
                    self.assertFalse(any(p.name in ('source', 'build', 'target', 'rust') for p in first.rglob('*')))
                    artifact = next(p for p in first.rglob('*') if p.is_file() and p.name != 'package.json')
                    artifact.chmod(0o644)
                    artifact.write_bytes(b'broken')
                    with self.assertRaisesRegex(native_package.PackageError, 'modified'):
                        sdk_package.acquire(other, name, True, binding)
                    self.assertEqual(artifact.read_bytes(), b'broken')
                    self.assertEqual(other_calls, [])

    def test_writer_hit_packs_without_producer_and_rejects_incomplete_evidence(self):
        import io
        import shutil
        import sys
        import tarfile
        import bootstrap_hdfs_extension as writer
        import deploy_cluster as deploy
        import run_tests
        from cache_test_fixtures import install_component, install_files

        with tempfile.TemporaryDirectory() as temp:
            base = Path(temp).resolve()
            env, _, _, _, _ = self.environment(base, 'hdfs_writer')
            env.root = Path(__file__).resolve().parents[1]
            source = base / 'producer'
            bridge = source / 'upstream/hdfs-bridge'
            bridge.mkdir(parents=True)
            (bridge.parent / 'LICENSE').write_bytes(b'upstream')
            (bridge / 'Cargo.lock').write_bytes(b'locked')
            (source / 'crates').mkdir()
            with tarfile.open(source / 'crates/demo-1.crate', 'w:gz') as archive:
                for filename in ('LICENSE-MIT', 'NOTICE', 'src/lib.rs'):
                    member = tarfile.TarInfo('demo-1/' + filename)
                    member.size = 4
                    archive.addfile(member, io.BytesIO(b'demo'))
            writer.stage_evidence(bridge, source, [{'name': 'demo', 'version': '1'}])
            install_files(source, ['lib/libhdfs_bridge.a', 'bin/hdfs-writer-contract'])
            (source / 'bin/hdfs-writer-contract').chmod(0o755)
            (source / 'receipt.json').write_text(json.dumps({
                'source': writer.fingerprint(env.root, writer.SOURCES), 'upstream': writer.REF,
                'platform': [writer.platform.system(), writer.platform.machine()],
                'outputs': writer.fingerprint(source, writer.OUTPUTS)}))
            with patch('build_cache.identity', return_value={'sources': {}}), \
                    patch.object(sdk_package.Recipe, 'produce', return_value=source) as build:
                cached = sdk_package.acquire(env, 'hdfs_writer', True)
                shutil.rmtree(source)
                self.assertEqual(sdk_package.acquire(env, 'hdfs_writer', False), cached)
                build.assert_called_once()
                self.assertEqual(env.component_package_info['hdfs_writer']['status'], 'hit')
                self.assertFalse((cached / 'crates').exists())
                args = SimpleNamespace(source=env.root, build=base / 'build', pg_deps=base / 'pg',
                                       duckdb_root=base / 'duckdb', without_metadata=True, output=base / 'base.tar.gz')
                install_component(args.pg_deps, 'pg')
                files = install_files(args.build, ['lemo', 'lemo_pg.so', 'generated/transport_pb2.py',
                                                   'generated/values_pb2.py'])
                (args.build / 'test-runner.json').write_text(json.dumps({
                    'root': str(env.root), 'source_sha256': 'fixed', 'build_type': 'Release',
                    'dependencies': {'hdfs_writer': str(cached),
                                     'hdfs_writer_receipt': deploy.digest(cached / 'receipt.json')},
                    'artifacts_sha256': {str(args.build / name): digest for name, digest in files.items()}}))
                with patch.object(deploy, 'platform') as platform, patch.object(sys, 'path', list(sys.path)), \
                        patch.object(deploy, 'verify_native_dependency', return_value=True), \
                        patch.object(deploy, 'copy_libraries'), patch.object(deploy, 'output', return_value='fixture'), \
                        patch.object(run_tests, 'source_fingerprint', return_value='fixed'):
                    platform.system.return_value = 'Linux'
                    platform.machine.return_value = 'x86_64'
                    deploy.pack(args)
                with tarfile.open(args.output) as bundle:
                    prefix = 'third_party/hdfs-writer/'
                    self.assertEqual(bundle.extractfile(prefix + 'LICENSE').read(), b'upstream')
                    self.assertEqual(bundle.extractfile(prefix + 'Cargo.lock').read(), b'locked')
                    self.assertEqual(bundle.extractfile(prefix + 'licenses/demo-1/NOTICE').read(), b'demo')
                    self.assertNotIn(prefix + 'licenses/demo-1/src/lib.rs', bundle.getnames())
                (cached / writer.EVIDENCE / 'licenses/demo-1/NOTICE').unlink()
                expected = json.loads((cached / 'package.json').read_text())['identity']
                (cached / 'package.json').unlink()
                native_package.seal(cached, expected)
                with self.assertRaisesRegex(native_package.PackageError, 'modified'):
                    sdk_package.acquire(env, 'hdfs_writer', True)
                build.assert_called_once()

    def test_concurrent_cold_worktrees_build_once(self):
        with tempfile.TemporaryDirectory() as temporary:
            base = Path(temporary)
            env, adapter, calls, grpc, _ = self.environment(base, 'hdfspp')
            other, _, other_calls, _, _ = self.environment(base, 'hdfspp', 'other')
            with patch('test_environment.load_module', return_value=adapter), \
                 patch('build_cache.identity', return_value={'sources': {}, 'toolchain': 'fixed'}):
                with ThreadPoolExecutor(max_workers=2) as pool:
                    results = list(pool.map(lambda e: sdk_package.acquire(e, 'hdfspp', True, grpc), [env, other]))
            self.assertEqual(results[0], results[1])
            self.assertEqual(len(calls) + len(other_calls), 1)

    def test_recipe_grpc_and_compiler_changes_select_different_packages(self):
        with tempfile.TemporaryDirectory() as temporary:
            base = Path(temporary)
            env, adapter, _, grpc, compiler = self.environment(base, 'hdfspp')
            with patch('test_environment.load_module', return_value=adapter), \
                 patch('build_cache.identity', return_value={'sources': {}, 'toolchain': 'fixed'}):
                before = sdk_package.Recipe(env, 'hdfspp', grpc).identity()
                metadata = sdk_package.Recipe(env, 'hdfspp', grpc, compiler).identity()
                self.assertNotEqual(before, metadata)
                (env.root / 'unrelated.cpp').write_text('business change')
                self.assertEqual(before, sdk_package.Recipe(env, 'hdfspp', grpc).identity())
                (grpc / 'package.json').write_text('{"identity":"changed grpc"}')
                self.assertNotEqual(before, sdk_package.Recipe(env, 'hdfspp', grpc).identity())
                compiler.write_bytes(b'new compiler')
                self.assertNotEqual(metadata, sdk_package.Recipe(env, 'hdfspp', grpc, compiler).identity())
                metadata = sdk_package.Recipe(env, 'hdfspp', grpc, compiler).identity()
                (env.root / 'cmake/MetadataToolchain.cmake').write_text('changed metadata ABI')
                self.assertNotEqual(metadata, sdk_package.Recipe(env, 'hdfspp', grpc, compiler).identity())
                (env.root / 'recipe.txt').write_text('changed recipe')
                self.assertNotEqual(before, sdk_package.Recipe(env, 'hdfspp', grpc).identity())

    def test_failed_producer_does_not_publish_or_hide_failure(self):
        with tempfile.TemporaryDirectory() as temporary:
            base = Path(temporary)
            env, adapter, _, grpc, _ = self.environment(base, 'hdfspp')
            env.bootstrap = lambda *args: (_ for _ in ()).throw(RuntimeError('compiler failed'))
            with patch('test_environment.load_module', return_value=adapter), \
                 patch('build_cache.identity', return_value={'sources': {}, 'toolchain': 'fixed'}):
                with self.assertRaisesRegex(RuntimeError, 'compiler failed'):
                    sdk_package.acquire(env, 'hdfspp', True, grpc)
            self.assertEqual(list((base / 'cache').rglob('package.json')), [])

    def test_configuration_tracks_source_membership_but_not_compiler_inputs(self):
        import project_build
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            (root / 'modules').mkdir()
            cmake = root / 'CMakeLists.txt'; cmake.write_text('project(fixture)')
            source = root / 'modules/main.cpp'; source.write_text('old implementation')
            header = root / 'modules/api.hpp'; header.write_text('old declarations')
            before = project_build.signature(root, ['cmake', '-S', str(root)])
            source.write_text('new implementation'); header.write_text('new declarations')
            self.assertEqual(before, project_build.signature(root, ['cmake', '-S', str(root)]))
            new = root / 'modules/new.cpp'; new.write_text('new target source')
            self.assertNotEqual(before, project_build.signature(root, ['cmake', '-S', str(root)]))
            new.unlink(); cmake.write_text('changed configuration')
            self.assertNotEqual(before, project_build.signature(root, ['cmake', '-S', str(root)]))
