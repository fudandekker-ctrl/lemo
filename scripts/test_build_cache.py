"""Dependency reuse contracts; production integration is exercised through the runner."""
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

import build_cache
import dependency_reuse
import prepare_dev
import native_package


class Contracts(unittest.TestCase):
    def test_cancellation_dependency_receipt_checks_patch_and_output_bytes(self):
        import bootstrap_duckdb_cancel as adapter
        from bootstrap_provenance import write_receipt
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp) / 'repo'; root.mkdir()
            install = Path(tmp) / 'install'; install.mkdir()
            for name in adapter.SOURCES:
                path = root / name
                if name.startswith('patches/'):
                    path = path / 'fixture.patch'
                path.parent.mkdir(parents=True, exist_ok=True)
                path.write_text('fixed source')
            for name in adapter.outputs('libduckdb.so'):
                path = install / name
                if name == 'source/src/include':
                    path = path / 'duckdb.hpp'
                path.parent.mkdir(parents=True, exist_ok=True)
                path.write_text('fixed artifact')
            (install / 'cancel-build.json').write_text(json.dumps({
                'httpfs_commit': adapter.HTTPFS_COMMIT, 'httpfs_static': True,
                'machine': adapter.platform.machine()}))
            write_receipt(root, install, adapter.SOURCES, adapter.outputs('libduckdb.so'))
            self.assertTrue(adapter.verified(root, install, 'libduckdb.so'))
            (install / 'libduckdb.so').write_text('wrong artifact')
            self.assertFalse(adapter.verified(root, install, 'libduckdb.so'))
            (install / 'libduckdb.so').write_text('fixed artifact')
            (root / 'patches/httpfs/fixture.patch').write_text('changed patch')
            self.assertFalse(adapter.verified(root, install, 'libduckdb.so'))

    def test_cancellation_bootstrap_reuse_does_not_restore_official_library(self):
        import bootstrap_duckdb as bootstrap
        import bootstrap_duckdb_cancel as adapter
        import sys
        with tempfile.TemporaryDirectory() as tmp:
            destination = Path(tmp)
            library = bootstrap.ARTIFACTS[bootstrap.native_target()][2]
            (destination / library).write_bytes(b'patched library')
            with patch.object(sys, 'argv', ['bootstrap_duckdb.py', '--cpp', '--request-cancellation',
                                           '--destination', str(destination)]), \
                    patch.object(adapter, 'verified', return_value=True), \
                    patch.object(bootstrap.urllib.request, 'urlopen', side_effect=AssertionError('unexpected download')):
                bootstrap.main()
            self.assertEqual((destination / library).read_bytes(), b'patched library')

    def test_cancellation_source_extraction_rejects_escaping_links(self):
        import bootstrap_duckdb_cancel as adapter
        import tarfile
        with tempfile.TemporaryDirectory() as tmp:
            directory = Path(tmp)
            archive = directory / 'source.tar.gz'
            with tarfile.open(archive, 'w:gz') as bundle:
                member = tarfile.TarInfo('source/escape')
                member.type = tarfile.SYMTYPE; member.linkname = '../../outside'
                bundle.addfile(member)
            with self.assertRaisesRegex(ValueError, 'unsafe source archive link'):
                adapter.extract(archive, directory / 'output', 'source/')

    def test_packaging_preflight_reports_all_missing_tools(self):
        for system, tools in [('Linux', ['patchelf']),
                              ('Darwin', ['otool', 'install_name_tool', 'codesign'])]:
            with self.subTest(system=system), \
                    patch.object(native_package.platform, 'system', return_value=system), \
                    patch.object(native_package.shutil, 'which', return_value=None):
                with self.assertRaises(native_package.PackageError) as error:
                    native_package.preflight(pg_build=True)
                for tool in [*tools, 'make', 'patch', 'bison', 'flex']:
                    self.assertIn(tool, str(error.exception))

    def test_missing_packaging_tools_fail_before_dependency_bootstrap(self):
        from types import SimpleNamespace
        environment = SimpleNamespace(root=Path('/fixture'), args=SimpleNamespace(compiler_cache='auto'))
        with patch.object(native_package, 'checkouts', return_value=[]), \
                patch.object(native_package, 'find_install', return_value=None), \
                patch.object(native_package.platform, 'system', return_value='Linux'), \
                patch.object(native_package.shutil, 'which', return_value=None):
            # This environment deliberately has no bootstrap method: a missing
            # prerequisite must be diagnosed before attempting any dependency.
            with self.assertRaisesRegex(native_package.PackageError, 'patchelf'):
                native_package.make_kit(environment, Path('/unused'), {})

    def test_existing_pg_does_not_require_pg_build_tools(self):
        with patch.object(native_package.platform, 'system', return_value='Linux'), \
                patch.object(native_package.shutil, 'which', side_effect=lambda name: '/bin/patchelf' if name == 'patchelf' else None):
            native_package.preflight()

    def test_receipt_checks_bytes_identity_and_paths(self):
        with tempfile.TemporaryDirectory() as tmp:
            prefix = Path(tmp) / 'install'; prefix.mkdir()
            artifact = prefix / 'lib.a'; artifact.write_bytes(b'archive')
            identity = {'compiler': 'fixed'}
            receipt = {'identity': identity, 'files': {'lib.a': build_cache.sha(artifact)}}
            (prefix / 'cspark-build-receipt.json').write_text(json.dumps(receipt))
            self.assertTrue(build_cache.verified(prefix, identity))
            self.assertFalse(build_cache.verified(prefix, {'compiler': 'other'}))
            artifact.write_bytes(b'changed')
            self.assertFalse(build_cache.verified(prefix, identity))
            outside = prefix.parent / 'outside'; outside.write_bytes(b'archive')
            receipt['files'] = {'../outside': build_cache.sha(outside)}
            (prefix / 'cspark-build-receipt.json').write_text(json.dumps(receipt))
            self.assertFalse(build_cache.verified(prefix, identity))

    def test_verified_install_reused_without_building(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            calls = []
            expected = {'compiler': 'fixed', 'compilers': {'CC': ['/cc'], 'CXX': ['/c++']}}
            def command(argv):
                calls.append(argv)
                if '--target' in argv:
                    prefix = Path(argv[2]).parent / 'install'
                    prefix.mkdir()
                    (prefix / 'lib.a').write_bytes(b'archive')
            with patch.object(build_cache, 'identity', return_value=expected):
                first = build_cache.grpc_package(root, root, 'Debug', 2, '', command, True)
                self.assertEqual(len(calls), 2)
                calls.clear()
                self.assertEqual(build_cache.grpc_package(root, root, 'Debug', 2, '', command, False), first)
                self.assertFalse(calls)
                (first / 'lib.a').write_bytes(b'bad')
                with self.assertRaises(RuntimeError):
                    build_cache.grpc_package(root, root, 'Debug', 2, '', command, False)
                self.assertFalse(calls)
                with patch.object(build_cache, 'identity', return_value=dict(expected, compiler='changed')):
                    second = build_cache.grpc_package(root, root, 'Debug', 2, '', command, True)
                    self.assertNotEqual(first, second)

    def test_build_identity_separates_flags_and_build_type(self):
        with patch.object(build_cache.platform, 'platform', return_value='test-system'), \
                patch.object(build_cache.platform, 'system', return_value='Linux'), \
                patch.object(build_cache.shutil, 'which', return_value='/usr/bin/true'), \
                patch.object(build_cache, 'sha', return_value='pinned'), \
                patch.object(build_cache.subprocess, 'check_output', return_value='tool-version'), \
                patch.dict(build_cache.os.environ, {'CXXFLAGS': ''}):
            baseline = build_cache.identity(Path('/fixture'), 'Debug')
            self.assertNotEqual(baseline, build_cache.identity(Path('/fixture'), 'Release'))
            with patch.dict(build_cache.os.environ, {'CXXFLAGS': '-DOTHER_ABI'}):
                self.assertNotEqual(baseline, build_cache.identity(Path('/fixture'), 'Debug'))

    def test_compiler_cache_selection(self):
        with patch.object(build_cache.shutil, 'which', return_value=None):
            self.assertEqual(build_cache.launcher('auto'), '')
            self.assertEqual(build_cache.launcher('off'), '')
            with self.assertRaises(RuntimeError):
                build_cache.launcher('ccache')

    def test_worktree_discovery_keeps_current_first_and_preserves_spaces(self):
        with tempfile.TemporaryDirectory(prefix='dependency reuse ') as tmp:
            root = Path(tmp).resolve()
            output = 'worktree /other checkout\0HEAD abc\0\0worktree ' + str(root) + '\0\0'
            with patch.object(dependency_reuse.subprocess, 'check_output', return_value=output):
                self.assertEqual(dependency_reuse.checkouts(root), [root, Path('/other checkout')])
            with patch.object(dependency_reuse.subprocess, 'check_output', side_effect=OSError):
                self.assertEqual(dependency_reuse.checkouts(root), [root])

    def test_reuse_skips_wrong_identity_and_rejects_modified_explicit_install(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp).resolve()
            first = root / '.deps/test-runner/grpc-builds/a/install'
            second = root / '.deps/test-runner/grpc-builds/b/install'
            for prefix, identity in [(first, {'compiler': 'old'}), (second, {'compiler': 'current'})]:
                prefix.mkdir(parents=True)
                (prefix / 'lib.a').write_bytes(b'compiled')
                (prefix / 'cspark-build-receipt.json').write_text(json.dumps({
                    'identity': identity, 'files': {'lib.a': build_cache.sha(prefix / 'lib.a')}}))
            with patch.object(build_cache, 'identity', return_value={'compiler': 'current'}):
                self.assertEqual(dependency_reuse.grpc_install(root, [root], 'Debug'), second)
                (second / 'lib.a').write_bytes(b'changed')
                self.assertIsNone(dependency_reuse.grpc_install(root, [root], 'Debug'))
                with self.assertRaisesRegex(build_cache.BuildCacheError, 'Read-only'):
                    dependency_reuse.grpc_install(root, [root], 'Debug', second)

    def test_daily_preparation_previews_same_targets_and_propagates_failure(self):
        from types import SimpleNamespace
        with patch.object(prepare_dev.sys, 'argv', ['prepare_dev.py', '--build-jobs', '2']), \
                patch.object(prepare_dev, 'default_jobs', return_value=(2, 2)), \
                patch.object(prepare_dev.subprocess, 'run', return_value=SimpleNamespace(returncode=0)) as run:
            self.assertEqual(prepare_dev.main(), 0)
            commands = [call.args[0] for call in run.call_args_list]
            normalized = []
            for command in commands:
                command = list(command[:-1])
                command[command.index('--report-dir') + 1] = '<phase-report>'
                normalized.append(command)
            self.assertTrue(all(command == normalized[0] for command in normalized))
            self.assertEqual([c[-1] for c in commands], ['--list', '--prepare-only'])
            self.assertIn('cspark_pg', commands[1])
            self.assertIn('cspark', commands[1])
        with patch.object(prepare_dev.sys, 'argv', ['prepare_dev.py']), \
                patch.object(prepare_dev, 'default_jobs', return_value=(2, 2)), \
                patch.object(prepare_dev.subprocess, 'run', return_value=SimpleNamespace(returncode=2)) as run:
            self.assertEqual(prepare_dev.main(), 2)
            self.assertEqual(run.call_count, 1)

    def test_package_archive_survives_producer_deletion_and_detects_corruption(self):
        import shutil
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp).resolve()
            producer = root / 'producer'; producer.mkdir()
            (producer / 'library.a').write_bytes(b'compiled dependency')
            expected = {'compiler': 'fixed'}
            native_package.seal(producer, expected)
            archive = root / 'kit.tar.gz'
            native_package.export_archive(producer, archive)
            shutil.rmtree(producer)
            consumer = root / 'consumer'; consumer.mkdir()
            native_package.unpack(archive, consumer, expected)
            self.assertTrue(native_package.verify(consumer, expected))
            self.assertFalse(native_package.verify(consumer, {'compiler': 'different'}))
            artifact = consumer / 'library.a'
            artifact.chmod(0o644); artifact.write_bytes(b'corrupted'); artifact.chmod(0o444)
            self.assertFalse(native_package.verify(consumer, expected))

    def test_archive_rejects_escape_and_symlinks(self):
        import tarfile
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp).resolve()
            for name, kind in [('../escape', tarfile.REGTYPE), ('link', tarfile.SYMTYPE)]:
                archive = root / 'bad.tar.gz'
                with tarfile.open(archive, 'w:gz') as bundle:
                    member = tarfile.TarInfo(name); member.type = kind
                    member.linkname = '/outside'
                    bundle.addfile(member)
                target = root / 'target'; target.mkdir(exist_ok=True)
                with self.assertRaisesRegex(native_package.PackageError, 'Invalid'):
                    native_package.unpack(archive, target, {})
            self.assertFalse((root / 'escape').exists())

    def test_concurrent_package_publication_builds_once_and_restores_archive(self):
        import concurrent.futures
        import shutil
        from types import SimpleNamespace
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp).resolve(); checkout = root / 'checkout'; checkout.mkdir()
            args = SimpleNamespace(build_type='Debug', dependency_cache=root / 'cache')
            expected = {'compiler': 'fixed'}
            calls = []
            def build(env, destination, identity):
                calls.append(destination)
                (destination / 'lib.a').write_bytes(b'compiled')
                native_package.seal(destination, identity)
            with patch.object(native_package, 'identity', return_value=expected), \
                    patch.object(native_package, 'checkouts', return_value=[checkout]), \
                    patch.object(native_package, 'make_kit', side_effect=build):
                with concurrent.futures.ThreadPoolExecutor(max_workers=2) as pool:
                    paths = list(pool.map(lambda _: native_package.acquire(
                        SimpleNamespace(root=checkout, args=args), True), range(2)))
                self.assertEqual(paths[0], paths[1])
                self.assertEqual(len(calls), 1)
                shutil.rmtree(paths[0])
                restored = native_package.acquire(SimpleNamespace(root=checkout, args=args), True)
                self.assertTrue(native_package.verify(restored, expected))
                self.assertEqual(len(calls), 1)

    def test_macos_pg_dependency_relocation_is_loader_relative_and_resigned(self):
        from types import SimpleNamespace
        with tempfile.TemporaryDirectory() as tmp:
            install = Path(tmp) / 'install'; (install / 'bin').mkdir(parents=True)
            binary = install / 'bin/psql'; binary.write_bytes(b'\xcf\xfa\xed\xfe')
            calls = []
            def command(argv, **kwargs):
                calls.append(list(map(str, argv)))
                return SimpleNamespace(stdout='psql:\n /old/install/lib/libpq.5.dylib (compatibility version 5.0)\n')
            with patch.object(native_package.platform, 'system', return_value='Darwin'):
                native_package.relocate_pg(install, Path('/old/install'), command)
            self.assertEqual(calls[1], ['install_name_tool', '-change', '/old/install/lib/libpq.5.dylib',
                                       '@loader_path/../lib/libpq.5.dylib', str(binary)])
            self.assertEqual(calls[2][0], 'codesign')

    def test_failed_package_creation_is_not_published(self):
        from types import SimpleNamespace
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp).resolve(); checkout = root / 'checkout'; checkout.mkdir()
            args = SimpleNamespace(build_type='Debug', dependency_cache=root / 'cache')
            expected = {'compiler': 'fixed'}
            with patch.object(native_package, 'identity', return_value=expected), \
                    patch.object(native_package, 'checkouts', return_value=[checkout]), \
                    patch.object(native_package, 'make_kit', side_effect=native_package.PackageError('interrupted')):
                with self.assertRaisesRegex(native_package.PackageError, 'interrupted'):
                    native_package.acquire(SimpleNamespace(root=checkout, args=args), True)
            key = native_package.key_for(expected)
            self.assertFalse((args.dependency_cache / key).exists())
            self.assertFalse((args.dependency_cache / (key + '.tar.gz')).exists())

    def test_linux_pg_relocation_uses_origin_without_source_prefix(self):
        from types import SimpleNamespace
        with tempfile.TemporaryDirectory() as tmp:
            install = Path(tmp) / 'install'; (install / 'bin').mkdir(parents=True)
            binary = install / 'bin/psql'; binary.write_bytes(b'\x7fELF')
            calls = []
            def command(argv, **kwargs):
                calls.append(list(map(str, argv)))
                return SimpleNamespace(stdout='/old/install/lib:/usr/lib\n', returncode=0)
            with patch.object(native_package.platform, 'system', return_value='Linux'), \
                    patch.object(native_package.shutil, 'which', return_value='/usr/bin/patchelf'):
                native_package.relocate_pg(install, Path('/old/install'), command)
            self.assertEqual(calls[-1], ['patchelf', '--set-rpath', '$ORIGIN/../lib:/usr/lib', str(binary)])

    def test_pkgconfig_relocates_absolute_include_and_library_directories(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            pc = root / 'absl.pc'
            pc.write_text('prefix=/old/install\nlibdir=/old/install/lib\nincludedir=/old/install/include\n')
            native_package.relocate_pkgconfig(root, Path('/old/install'))
            self.assertEqual(pc.read_text(), 'prefix=${pcfiledir}/../..\nlibdir=${prefix}/lib\nincludedir=${prefix}/include\n')


if __name__ == '__main__':
    unittest.main()


class MetadataPackages(unittest.TestCase):
    def fixture(self, root):
        kit = root / 'kit'
        kit.mkdir()
        (kit / 'lib.a').write_bytes(b'fixed dependency')
        external = root / 'runtime.dylib'
        external.write_bytes(b'compiler runtime')
        (kit / 'external-inputs.json').write_text(json.dumps({str(external): build_cache.sha(external)}))
        expected = {'format': 1, 'cxx_standard': 23}
        native_package.seal(kit, expected)
        return kit, external, expected

    def test_metadata_archive_relocates_and_verifies_external_runtime(self):
        import metadata_package
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            kit, external, expected = self.fixture(root)
            archive = root / 'kit.tar.gz'
            native_package.export_archive(kit, archive)
            destination = root / 'new-location'
            destination.mkdir()
            native_package.unpack(archive, destination, expected)
            self.assertTrue(metadata_package.verify(destination, expected))
            external.write_bytes(b'changed runtime')
            self.assertFalse(metadata_package.verify(destination, expected))

    def test_metadata_cache_hit_and_archive_import_never_build(self):
        import metadata_package
        from types import SimpleNamespace
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            kit, external, expected = self.fixture(root)
            archive = root / 'kit.tar.gz'
            native_package.export_archive(kit, archive)
            args = SimpleNamespace(dependency_reuse='auto', build_jobs=2, metadata_dependency_cache=root / 'cache',
                                   metadata_dependency_archive=archive)
            env = SimpleNamespace(root=root / 'checkout', base=root / 'checkout/.deps', args=args)
            with patch.object(metadata_package, 'identity', return_value=expected), \
                 patch.object(metadata_package, 'checkouts', return_value=[env.root]), \
                 patch.object(metadata_package, 'make_kit', side_effect=AssertionError('must not build')):
                result = metadata_package.acquire(env, True)
                self.assertEqual(env.metadata_package_info['status'], 'published')
                self.assertEqual(build_cache.sha(Path(env.metadata_package_info['archive'])), build_cache.sha(archive))
                self.assertEqual(metadata_package.acquire(env, False), result)
                self.assertEqual(env.metadata_package_info['status'], 'hit')
                with self.assertRaisesRegex(native_package.PackageError, 'changed'):
                    external.write_bytes(b'changed runtime')
                    metadata_package.acquire(env, False)

    def test_service_source_does_not_invalidate_metadata_dependency_identity(self):
        import metadata_package
        from types import SimpleNamespace
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            for name in metadata_package.RECIPES:
                path = root / name
                path.parent.mkdir(parents=True, exist_ok=True)
                path.write_text('recipe fixture')
            compiler = root / 'clang++'
            compiler.write_bytes(b'compiler')
            env = SimpleNamespace(root=root, args=SimpleNamespace(build_type='Debug'),
                                  metadata_configuration=lambda: {'compiler': str(compiler)})
            with patch.object(build_cache, 'identity', return_value={'compilers': {}}), \
                 patch.object(metadata_package, 'pinned_wheel', return_value={'platform': 'fixture'}), \
                 patch.object(metadata_package.subprocess, 'check_output', return_value='fixture compiler'):
                before = metadata_package.identity(env)
                (root / 'services/catalog/main.cpp').write_text('changed service')
                self.assertEqual(before, metadata_package.identity(env))
                (root / 'cmake/MetadataDependencies.cmake').write_text('changed dependency recipe')
                self.assertNotEqual(before, metadata_package.identity(env))


    def test_parallel_verification_retains_permission_and_byte_checks(self):
        import metadata_package
        with tempfile.TemporaryDirectory() as tmp:
            kit, external, expected = self.fixture(Path(tmp))
            for jobs in (1, 4):
                self.assertTrue(metadata_package.verify(kit, expected, jobs))
            artifact = kit / 'lib.a'
            original = artifact.read_bytes()
            times = artifact.stat()
            artifact.chmod(0o644)
            artifact.write_bytes(b'x' * len(original))
            import os
            os.utime(artifact, ns=(times.st_atime_ns, times.st_mtime_ns))
            artifact.chmod(0o444)
            for jobs in (1, 4):
                self.assertFalse(metadata_package.verify(kit, expected, jobs))

    def test_packaging_recipe_changes_reuse_only_a_matching_local_toolchain_tree(self):
        import metadata_package
        from types import SimpleNamespace
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            checkout = root / 'checkout'
            base = checkout / '.deps/test-runner'
            cache = root / 'cache'
            kit, external, expected = self.fixture(root)
            expected.update(toolchain={'compilers': {'CC': ['/cc', 'sha', 'v'], 'CXX': ['/cxx', 'sha', 'v']},
                                      'build_type': 'Debug', 'sources': {'scripts/grpc-sources.json': 'pins', 'cmake/GrpcSource.cmake': 'old policy'}},
                            iceberg=['revision', 'sha'], arrow={'sha256': 'fixed'})
            (kit / 'package.json').chmod(0o644)
            (kit / 'package.json').unlink()
            native_package.seal(kit, expected)
            cache.mkdir()
            old = cache / 'old-recipe'
            kit.rename(old)
            build = base / 'metadata-packaging/old-recipe'
            build.mkdir(parents=True)
            (build / 'CMakeCache.txt').write_text('CMAKE_HOME_DIRECTORY:INTERNAL=' + str(checkout / 'cmake/metadata-dependencies')
                                                + '\nCMAKE_C_COMPILER:STRING=/cc\nCMAKE_CXX_COMPILER:STRING=/cxx\nCMAKE_BUILD_TYPE:STRING=Debug')
            env = SimpleNamespace(root=checkout, base=base,
                                  args=SimpleNamespace(metadata_dependency_cache=cache, build_jobs=2))
            new = dict(expected, recipe_sha256='changed packaging recipe')
            selected, _, _ = metadata_package.build_workspace(env, new, 'new-recipe')
            self.assertEqual(selected, build)
            policy_change = dict(new, toolchain=dict(new['toolchain'], sources={
                'scripts/grpc-sources.json': 'pins', 'cmake/GrpcSource.cmake': 'new download policy'}))
            selected, _, _ = metadata_package.build_workspace(env, policy_change, 'policy-change')
            self.assertEqual(selected, build)
            incompatible = dict(new, toolchain={'compiler': 'different'})
            selected, _, _ = metadata_package.build_workspace(env, incompatible, 'different-recipe')
            self.assertNotEqual(selected, build)
