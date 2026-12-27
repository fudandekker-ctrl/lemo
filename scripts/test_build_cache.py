"""Dependency reuse contracts; production integration is exercised through the runner."""
import json
import hashlib
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

import build_cache
from cache_test_fixtures import GRPC_FILES, install_component, install_files
import dependency_reuse
import prepare_dev
import native_package


class Contracts(unittest.TestCase):
    def test_sealed_component_missing_consumed_output_is_never_a_hit(self):
        import component_package
        from types import SimpleNamespace
        for name, missing in [('grpc', 'bin/grpc_cpp_plugin'), ('pg', 'install/bin/initdb'),
                              ('duckdb', 'source/src/include/duckdb.hpp')]:
            with self.subTest(component=name), tempfile.TemporaryDirectory() as temp:
                cache = Path(temp)
                env = SimpleNamespace(root=cache, args=SimpleNamespace(build_type='Release'))
                expected = {'component': name}
                directory = component_package.package_directory(cache, name, expected)
                def incomplete(env, source, target, name):
                    install_component(target, name)
                    (target / missing).unlink()
                with patch.object(component_package, 'identity', return_value=expected), \
                        patch.object(component_package, 'producer', return_value=cache), \
                        patch.object(component_package, 'copy_component', side_effect=incomplete), \
                        patch.object(native_package, 'preflight'):
                    with self.assertRaisesRegex(native_package.PackageError, 'integrity'):
                        component_package.acquire(env, cache, name, True)
                    self.assertFalse(directory.exists())
                    incomplete(env, cache, directory, name)
                    native_package.seal(directory, expected)
                    with self.assertRaisesRegex(native_package.PackageError, 'modified'):
                        component_package.acquire(env, cache, name, False)

    def test_linux_toolchain_tracks_selected_standard_library_and_abi(self):
        root = Path(build_cache.__file__).resolve().parents[1]
        compiler = str(root / 'scripts/build_cache.py')
        def identity(release, abi):
            def output(command, **kwargs):
                if '-dM' in command:
                    self.assertEqual(command[0], compiler)
                    self.assertIn('-std=c++23', command)
                    return (f'#define _GLIBCXX_RELEASE {release}\n#define __GLIBCXX__ 20250101\n'
                            f'#define _GLIBCXX_USE_CXX11_ABI {abi}\n')
                return 'fixed'
            with patch.object(build_cache.platform, 'system', return_value='Linux'), \
                    patch.object(build_cache.shutil, 'which', return_value=compiler), \
                    patch.object(build_cache.subprocess, 'check_output', side_effect=output):
                return build_cache.identity(root, 'Release', compiler=compiler, standard=23)
        old = identity(13, 1)
        self.assertNotEqual(old, identity(14, 1))
        self.assertNotEqual(old, identity(13, 0))
        self.assertEqual(old, identity(13, 1))

    def test_component_concurrent_publication_and_failed_build(self):
        import component_package as package
        from concurrent.futures import ThreadPoolExecutor
        from types import SimpleNamespace
        import time
        with tempfile.TemporaryDirectory() as temp:
            base = Path(temp); root = base / 'repo'; root.mkdir(); cache = base / 'cache'
            expected = {'component': 'grpc', 'version': 1}
            def environment():
                return SimpleNamespace(root=root, args=SimpleNamespace(build_type='Debug'), component_package_info={})
            def copy(env, source, target, name):
                time.sleep(0.05)
                install_component(target, name)
            with patch.object(package, 'identity', return_value=expected), \
                    patch.object(package, 'producer', return_value=base) as producer, \
                    patch.object(package, 'copy_component', side_effect=copy), \
                    patch.object(native_package, 'preflight'):
                with ThreadPoolExecutor(max_workers=2) as pool:
                    results = list(pool.map(lambda _: package.acquire(environment(), cache, 'grpc', True), range(2)))
                self.assertEqual(results[0], results[1])
                producer.assert_called_once()
                self.assertTrue(native_package.verify(results[0], expected))
            with patch.object(package, 'identity', return_value=dict(expected, version=2)), \
                    patch.object(package, 'producer', side_effect=RuntimeError('build failed')), \
                    patch.object(native_package, 'preflight'):
                with self.assertRaisesRegex(RuntimeError, 'build failed'):
                    package.acquire(environment(), cache, 'grpc', True)
            self.assertEqual(len(list((cache / 'components-v1/grpc').glob('*/package.json'))), 1)

    def test_component_imports_only_compatible_bytes_from_old_kit(self):
        import component_package as package
        from types import SimpleNamespace
        with tempfile.TemporaryDirectory() as temp:
            base = Path(temp); root = base / 'repo'; root.mkdir(); cache = base / 'cache'
            old = cache / 'old'; grpc = old / 'grpc'; grpc.mkdir(parents=True)
            (grpc / 'lib.a').write_bytes(b'old fixed binary')
            recorded = {'compiler': 'fixed'}
            (grpc / 'lemo-build-receipt.json').write_text(json.dumps({
                'identity': recorded, 'files': {**install_files(grpc, GRPC_FILES), 'lib.a': build_cache.sha(grpc / 'lib.a')}}))
            (old / 'pg').mkdir(); (old / 'pg/unused').write_text('unrelated component')
            native_package.seal(old, {'format': 1, 'grpc': recorded})
            # Another component's corruption must not invalidate a good gRPC.
            unused = old / 'pg/unused'; unused.chmod(0o644); unused.write_text('changed')
            expected = {'component': 'grpc', 'inputs': recorded}
            env = SimpleNamespace(root=root, args=SimpleNamespace(build_type='Debug'), component_package_info={})
            with patch.object(package, 'identity', return_value=expected), \
                    patch.object(package, 'producer', side_effect=AssertionError('must import')), \
                    patch.object(native_package, 'preflight'):
                target = package.acquire(env, cache, 'grpc', True)
            self.assertEqual((target / 'lib.a').read_bytes(), b'old fixed binary')
            self.assertEqual(env.component_package_info['grpc']['status'], 'imported')
            self.assertTrue(build_cache.verified(target, recorded))
            artifact = grpc / 'lib.a'; artifact.chmod(0o644); artifact.write_text('corrupt')
            self.assertFalse(package.old_component_matches(root, old, 'grpc', expected))

    def test_component_pg_build_receipt_and_parent_symlinks(self):
        import component_package as package
        from types import SimpleNamespace
        with tempfile.TemporaryDirectory() as temp:
            base = Path(temp); root = base / 'repo'; root.mkdir(); source = base / 'source'
            (source / 'install/lib').mkdir(parents=True)
            library = source / 'install/lib/pg.so'; library.write_bytes(b'fixed')
            (source / 'portal-build.json').write_text('{}')
            expected = {'component': 'pg'}
            stamp = {'identity': expected, 'files': {
                'install/lib/pg.so': build_cache.sha(library),
                'portal-build.json': build_cache.sha(source / 'portal-build.json')}}
            (source / 'component-build.json').write_text(json.dumps(stamp))
            with patch('test_environment.verify_pg', return_value=True):
                self.assertTrue(package.pg_producer_matches(source, expected, root))
                library.write_bytes(b'corrupt')
                self.assertFalse(package.pg_producer_matches(source, expected, root))
            cache = base / 'cache'; cache.mkdir(); outside = base / 'outside'; outside.mkdir()
            (cache / 'components-v1').symlink_to(outside, target_is_directory=True)
            env = SimpleNamespace(root=root, args=SimpleNamespace(build_type='Debug'), component_package_info={})
            with patch.object(package, 'identity', return_value=expected):
                with self.assertRaisesRegex(native_package.PackageError, 'symlink'):
                    package.acquire(env, cache, 'pg', True)
            self.assertEqual(list(outside.iterdir()), [])

    def test_component_duckdb_imports_verified_legacy_cache_without_bootstrapping(self):
        import component_package as package
        from types import SimpleNamespace
        env = SimpleNamespace(root=Path('/repo'), duckdb=Path('/workspace/duckdb'),
                              args=SimpleNamespace(cache_from=[Path('/legacy-cache')]))
        with patch('duckdb_package.source_compatible', return_value=False), \
                patch('duckdb_package.identity', return_value={'toolchain': 'fixed'}), \
                patch('duckdb_package.cached_source', return_value=Path('/legacy-cache/verified')) as cached:
            self.assertEqual(package.duckdb_source(env, 'fixed'), Path('/legacy-cache/verified'))
        cached.assert_called_once_with(env.root, Path('/legacy-cache'), {'toolchain': 'fixed'})
        with patch('duckdb_package.source_compatible', return_value=False), \
                patch('duckdb_package.identity', return_value={'toolchain': 'fixed'}), \
                patch('duckdb_package.cached_source', side_effect=native_package.PackageError('corrupt cache')):
            with self.assertRaisesRegex(native_package.PackageError, 'corrupt cache'):
                package.duckdb_source(env, 'fixed')

    def test_component_duckdb_repackages_sealed_install_without_copying_old_manifest(self):
        import component_package as package
        import hashlib
        import io
        import tarfile
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            source, target = root / 'old', root / 'new'
            (source / 'source/src/include').mkdir(parents=True)
            (source / 'source/src/include/duckdb.hpp').write_bytes(b'public header')
            library = 'libduckdb.dylib' if native_package.platform.system() == 'Darwin' else 'libduckdb.so'
            install_files(source, [library, 'duckdb.h', 'cancel-build.json'])
            header = 'extension/core_functions/include/functions.hpp'
            content = b'fixed native declaration'
            with tarfile.open(source / 'v2.0.0-source.tar.gz', 'w:gz') as bundle:
                member = tarfile.TarInfo('duckdb-2.0.0/' + header)
                member.size = len(content)
                bundle.addfile(member, io.BytesIO(content))
            native_package.seal(source, {'old': 'layout'})
            old_manifest = (source / 'package.json').read_bytes()
            target.mkdir()
            with patch.object(native_package, 'DUCKDB_SOURCE_HEADERS', {header: hashlib.sha256(content).hexdigest()}), \
                    patch.object(native_package, 'DUCKDB_SOURCE_SHA256', build_cache.sha(source / 'v2.0.0-source.tar.gz')):
                package.copy_component(None, source, target, 'duckdb')
                self.assertFalse((target / 'package.json').exists())
                native_package.seal(target, {'component': 'duckdb'})
                self.assertTrue(native_package.verify(target, {'component': 'duckdb'}))
            self.assertEqual((source / 'package.json').read_bytes(), old_manifest)
            self.assertEqual((source / library).stat().st_mode & 0o222, 0)

    def test_component_identities_are_independent(self):
        import component_package as package
        import shutil
        original = Path(__file__).resolve().parents[1]
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            for name in ['scripts', 'patches', 'cmake']:
                shutil.copytree(original / name, root / name)
            with patch.object(package.duckdb_adapter, 'toolchain_identity', return_value={'compiler': 'fixed'}), \
                    patch.object(build_cache, 'identity', side_effect=lambda root, mode, **kw: {'sources': {'recipe': build_cache.sha(root / 'scripts/grpc-build-recipe.json')}}):
                before = {n: package.identity(root, n, 'Debug') for n in ('duckdb', 'pg', 'grpc')}
                (root / 'src').mkdir()
                application = root / 'src/application.cpp'
                application.write_text('int application() { return 1; }\n')
                application.write_text('int application() { return 2; }\n')
                self.assertEqual(before, {n: package.identity(root, n, 'Debug') for n in before})
                for changed, path in [('duckdb', 'patches/duckdb/0001-request-cancellation.patch'),
                                      ('pg', 'scripts/bootstrap_pg.py'), ('grpc', 'scripts/grpc-build-recipe.json')]:
                    target = root / path
                    old = target.read_bytes(); target.write_bytes(old + b'\n')
                    after = {n: package.identity(root, n, 'Debug') for n in before}
                    self.assertEqual([n for n in before if before[n] != after[n]], [changed])
                    target.write_bytes(old)
                (root / 'scripts/build_cache.py').write_text('cache handling only')
                self.assertEqual(before['duckdb'], package.identity(root, 'duckdb', 'Debug'))

    def test_component_cross_worktree_hits_changes_and_corruption(self):
        import component_package as package
        from types import SimpleNamespace
        from unittest.mock import Mock
        import shutil
        with tempfile.TemporaryDirectory() as temp:
            base = Path(temp); cache = base / 'cache'
            calls = []
            versions = dict.fromkeys(('duckdb', 'pg', 'grpc'), 1)
            def expected(root, name, mode):
                return {'component': name, 'version': versions[name]}
            def copy(env, source, target, name):
                calls.append(name)
                install_component(target, name)
            def environment(name):
                root = base / name; root.mkdir()
                return SimpleNamespace(root=root, args=SimpleNamespace(build_type='Debug', dependency_cache=cache),
                    component_package_info={})
            first, second = environment('one'), environment('two')
            with patch.object(package, 'identity', side_effect=expected), \
                    patch.object(package, 'copy_component', side_effect=copy), \
                    patch.object(package, 'producer', return_value=base), \
                    patch.object(native_package, 'preflight'), \
                    patch.object(package, 'checkouts', side_effect=lambda root: [root]):
                paths = package.acquire_all(first, True)
                self.assertEqual(calls, ['duckdb', 'pg', 'grpc'])
                shutil.rmtree(first.root)
                self.assertEqual(package.acquire_all(second, False), paths)
                self.assertEqual(len(calls), 3)
                versions['pg'] += 1
                with self.assertRaisesRegex(native_package.PackageError, 'missing'):
                    package.acquire_all(second, False)
                updated = package.acquire_all(second, True)
                self.assertEqual(calls, ['duckdb', 'pg', 'grpc', 'pg'])
                self.assertEqual(updated['duckdb'], paths['duckdb'])
                self.assertEqual(updated['grpc'], paths['grpc'])
                artifact = updated['pg'] / 'portal-build.json'; artifact.chmod(0o644); artifact.write_text('bad')
                with self.assertRaisesRegex(native_package.PackageError, 'modified'):
                    package.acquire_all(second, True)
                self.assertEqual(artifact.read_text(), 'bad')
                self.assertEqual(len(calls), 4)

    def test_legacy_pg_toolchain_is_not_invented(self):
        import component_package as package
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp); (root / 'pg').mkdir()
            (root / 'pg/portal-build.json').write_text('{}')
            (root / 'package.json').write_text(json.dumps({'identity': {'format': 1, 'grpc': {}}, 'files': {}}))
            self.assertFalse(package.old_component_matches(root, root, 'pg', {'inputs': {}}))


    def test_pinned_ccache_installer_rejects_corrupt_archive_and_binary(self):
        from nightly import install_ccache as installer
        import io
        import tarfile
        from hashlib import sha256
        with tempfile.TemporaryDirectory() as temp:
            base = Path(temp)
            archive = base / 'ccache.tar.xz'
            with tarfile.open(archive, 'w:xz') as bundle:
                for name, data in [('ccache', b'fixed executable'), ('LICENSE.adoc', b'license')]:
                    member = tarfile.TarInfo('ccache-4.10.2-linux-x86_64/' + name)
                    member.size = len(data)
                    bundle.addfile(member, io.BytesIO(data))
            with patch.object(installer, 'ARCHIVE_SHA256', sha256(archive.read_bytes()).hexdigest()), \
                    patch.object(installer, 'BINARY_SHA256', sha256(b'fixed executable').hexdigest()):
                installer.install(archive, base / 'valid')
                self.assertEqual((base / 'valid/bin/ccache').read_bytes(), b'fixed executable')
                with patch.object(installer, 'BINARY_SHA256', 'wrong'):
                    with self.assertRaisesRegex(ValueError, 'executable checksum'):
                        installer.install(archive, base / 'wrong-binary')
                archive.write_bytes(b'corrupted')
                with self.assertRaisesRegex(ValueError, 'archive checksum'):
                    installer.install(archive, base / 'wrong-archive')
                self.assertFalse((base / 'wrong-archive').exists())

    def duckdb_fixture(self, base, name):
        import gzip
        import io
        import tarfile
        import bootstrap_duckdb as bootstrap
        import bootstrap_duckdb_cancel as adapter
        from bootstrap_provenance import write_receipt
        from types import SimpleNamespace
        root = base / name
        root.mkdir()
        for name in adapter.SOURCES:
            path = root / name
            if name.startswith('patches/'):
                path /= 'fixture.patch'
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text('fixed input')
        source = root / '.deps/test-runner/duckdb-2.0.0'
        library = bootstrap.ARTIFACTS[bootstrap.native_target()][2]
        data = b'fixed artifact'
        headers = {relative: hashlib.sha256(data).hexdigest() for relative in native_package.DUCKDB_SOURCE_HEADERS}
        archive_data = io.BytesIO()
        with tarfile.open(fileobj=archive_data, mode='w') as bundle:
            for relative in headers:
                member = tarfile.TarInfo(f'duckdb-{bootstrap.VERSION}/{relative}')
                member.size = len(data)
                bundle.addfile(member, io.BytesIO(data))
        archive_bytes = gzip.compress(archive_data.getvalue(), mtime=0)
        for field, value in [('DUCKDB_SOURCE_HEADERS', headers),
                             ('DUCKDB_SOURCE_SHA256', hashlib.sha256(archive_bytes).hexdigest())]:
            override = patch.object(native_package, field, value)
            override.start()
            self.addCleanup(override.stop)
        def build(*args):
            for name in adapter.outputs(library):
                path = source / name
                if name == 'source/src/include':
                    path /= 'duckdb.hpp'
                path.parent.mkdir(parents=True, exist_ok=True)
                path.write_text('fixed artifact')
            (source / f'v{bootstrap.VERSION}-source.tar.gz').write_bytes(archive_bytes)
            (source / 'cancel-build.json').write_text(json.dumps({
                'httpfs_commit': adapter.HTTPFS_COMMIT, 'httpfs_static': True, 'icu_static': True,
                'machine': adapter.platform.machine(), 'toolchain': {'compiler': 'fixed'}}))
            write_receipt(root, source, adapter.SOURCES, adapter.outputs(library))
        from unittest.mock import Mock
        env = SimpleNamespace(root=root, duckdb=source,
                              args=SimpleNamespace(build_jobs=2, cache_from=[]),
                              bootstrap=Mock(side_effect=build))
        return env, library

    def test_shared_duckdb_cross_worktree_patch_and_corruption(self):
        import duckdb_package as package
        import bootstrap_duckdb_cancel as adapter
        import shutil
        with tempfile.TemporaryDirectory() as temp:
            base = Path(temp)
            first, library = self.duckdb_fixture(base, 'first')
            second, _ = self.duckdb_fixture(base, 'second')
            cache = base / 'cache'
            with patch.object(adapter, 'toolchain_identity', return_value={'compiler': 'fixed'}), \
                    patch('test_environment.verify_duckdb', side_effect=lambda root, p: adapter.verified(root, p, library)):
                install = package.acquire(first, cache, True)
                first.bootstrap.assert_called_once()
                for relative in native_package.DUCKDB_SOURCE_HEADERS:
                    header = Path('source') / relative
                    self.assertEqual((install / header).read_bytes(), b'fixed artifact')
                    if relative.endswith(('math_functions.hpp', 'list_functions.hpp')):
                        self.assertFalse((first.duckdb / header).exists())
                shutil.rmtree(first.root)
                self.assertEqual(package.acquire(second, cache, False), install)
                second.bootstrap.assert_not_called()
                self.assertEqual(second.duckdb_package_info['status'], 'hit')
                (second.root / 'patches/duckdb/fixture.patch').write_text('new patch')
                self.assertIsNone(package.lookup(second.root, cache))
                with self.assertRaisesRegex(package.PackageError, 'missing'):
                    package.acquire(second, cache, False)
                updated = package.acquire(second, cache, True)
                self.assertNotEqual(updated, install)
                artifact = updated / library
                artifact.chmod(0o644)
                artifact.write_text('corrupt')
                with self.assertRaisesRegex(package.PackageError, 'modified'):
                    package.acquire(second, cache, True)
                self.assertEqual(artifact.read_text(), 'corrupt')
                self.assertEqual(second.bootstrap.call_count, 1)

    def test_duckdb_bootstrap_isolates_toolchain_but_keeps_patch_build_tree(self):
        import bootstrap_duckdb_cancel as adapter
        with tempfile.TemporaryDirectory() as temp:
            env, library = self.duckdb_fixture(Path(temp), 'repo')
            env.bootstrap()
            (env.duckdb / 'cancel-build.json').unlink()
            build_dirs = []
            def extract(archive, destination, prefix):
                destination.mkdir(parents=True, exist_ok=True)
                if prefix.startswith('duckdb-'):
                    for name in ('src/include/duckdb.h', 'src/include/duckdb.hpp',
                                 'third_party/yyjson/include/yyjson.hpp',
                                 'third_party/yyjson/include/yyjson_memory.hpp',
                                 'extension/core_functions/include/core_functions/scalar/generic_functions.hpp',
                                 'extension/core_functions/include/core_functions/aggregate/distributive_functions.hpp',
                                 'extension/json/include/json_functions.hpp',
                                 'extension/json/include/json_common.hpp'):
                        path = destination / name
                        path.parent.mkdir(parents=True, exist_ok=True)
                        path.write_text('fixed header')
            def command(args, **kwargs):
                if args[:2] == ['cmake', '--build']:
                    build = Path(args[2])
                    build_dirs.append(build)
                    (build / 'src').mkdir(parents=True, exist_ok=True)
                    (build / 'src' / library).write_text('compiled')
            with patch.object(adapter, 'toolchain_identity', return_value={'compiler': 'a'}) as toolchain, \
                    patch.object(adapter, 'httpfs_archive', return_value=env.duckdb / 'httpfs-source.tar.gz'), \
                    patch.object(adapter, 'extract', side_effect=extract), \
                    patch.object(adapter, 'apply_base_patches'), \
                    patch.object(adapter.subprocess, 'run', side_effect=command), \
                    patch.object(adapter.subprocess, 'check_output', return_value='compiler version'):
                adapter.prepare(env.root, env.duckdb, library, 2)
                adapter.prepare(env.root, env.duckdb, library, 2)
                self.assertEqual(len(build_dirs), 1)
                (env.root / 'patches/duckdb/fixture.patch').write_text('updated patch')
                adapter.prepare(env.root, env.duckdb, library, 2)
                self.assertEqual(build_dirs[0], build_dirs[1])
                toolchain.return_value = {'compiler': 'b'}
                self.assertFalse(adapter.verified(env.root, env.duckdb, library))
                adapter.prepare(env.root, env.duckdb, library, 2)
                self.assertNotEqual(build_dirs[1], build_dirs[2])
                self.assertTrue(all(path.is_dir() for path in build_dirs))
                core_header = env.duckdb / 'source/extension/core_functions/include/core_functions/scalar/generic_functions.hpp'
                self.assertEqual(core_header.read_text(), 'fixed header')
                self.assertTrue(adapter.verified(env.root, env.duckdb, library))

    def test_environment_consumes_shared_package_across_worktrees(self):
        import duckdb_package as package
        import bootstrap_duckdb_cancel as adapter
        from test_environment import Environment
        from types import SimpleNamespace
        from unittest.mock import Mock
        with tempfile.TemporaryDirectory() as temp:
            base = Path(temp)
            environments = []
            for name in ('first', 'second'):
                fixture, library = self.duckdb_fixture(base, name)
                env = object.__new__(Environment)
                env.__dict__.update(fixture.__dict__)
                env.deps = env.root / '.deps'
                env.base = env.deps / 'test-runner'
                env.pg, env.grpc = env.base / 'pg', env.base / 'grpc'
                env.boost = env.base / 'boost'
                env.diagnostic_source = None
                env.cache_archives = Mock()
                env.command = Mock()
                env.args.__dict__.update(grpc_prefix='/grpc', grpc_build='cached',
                    duckdb_dependency_cache=base / 'cache', duckdb_root=None,
                    dependency_reuse='off', pg_deps=None, build_type='Release')
                environments.append(env)
            with patch.object(adapter, 'toolchain_identity', return_value={'compiler': 'fixed'}), \
                    patch('test_environment.verify_duckdb', side_effect=lambda root, p: adapter.verified(root, p, library)), \
                    patch('test_environment.verify_pg', return_value=True), \
                    patch('test_environment.verify_boost', return_value=True), \
                    patch('test_environment.load_module', return_value=SimpleNamespace(verified=lambda _: True)), \
                    patch('dependency_reuse.grpc_install', return_value=Path('/grpc')):
                environments[0].ensure({'native'}, prepare=True)
                environments[1].ensure({'native'}, prepare=False)
                self.assertEqual(environments[0].duckdb, environments[1].duckdb)
                self.assertEqual(environments[1].duckdb_package_info['status'], 'hit')
                environments[1].bootstrap.assert_not_called()
                environments[1].cache_archives.assert_not_called()
                self.assertEqual(environments[1].command.call_args.args[0][-1],
                                 environments[1].duckdb / library)

    def test_shared_duckdb_import_and_publication_failure(self):
        import duckdb_package as package
        import bootstrap_duckdb_cancel as adapter
        with tempfile.TemporaryDirectory() as temp:
            base = Path(temp)
            producer, library = self.duckdb_fixture(base, 'producer')
            consumer, _ = self.duckdb_fixture(base, 'consumer')
            producer.bootstrap()
            producer.bootstrap.reset_mock()
            site = base / 'site'
            site.mkdir()
            producer.duckdb.rename(site / 'duckdb')
            consumer.args.cache_from = [site]
            cache = base / 'cache'
            with patch.object(adapter, 'toolchain_identity', return_value={'compiler': 'fixed'}), \
                    patch('test_environment.verify_duckdb', side_effect=lambda root, p: adapter.verified(root, p, library)):
                self.assertFalse(package.source_compatible(consumer.root, site / 'duckdb', {'compiler': 'other'}))
                with patch.object(package, 'seal', side_effect=OSError('publish failed')):
                    with self.assertRaisesRegex(OSError, 'publish failed'):
                        package.acquire(consumer, cache, True)
                self.assertIsNone(package.lookup(consumer.root, cache))
                self.assertEqual(list(cache.glob('*-preparing-*')), [])
                package.acquire(consumer, cache, True)
                consumer.bootstrap.assert_not_called()

    def test_shared_duckdb_rejects_symlinks_and_checkout_cache(self):
        import duckdb_package as package
        import bootstrap_duckdb_cancel as adapter
        with tempfile.TemporaryDirectory() as temp:
            base = Path(temp)
            env, library = self.duckdb_fixture(base, 'repo')
            with patch.object(adapter, 'toolchain_identity', return_value={'compiler': 'fixed'}), \
                    patch('test_environment.verify_duckdb', side_effect=lambda root, p: adapter.verified(root, p, library)):
                with self.assertRaisesRegex(package.PackageError, 'outside all worktrees'):
                    package.acquire(env, env.root / 'cache', True)
                install = package.acquire(env, base / 'cache', True)
                artifact = install / library
                outside = base / 'outside'
                outside.write_bytes(artifact.read_bytes())
                artifact.unlink()
                artifact.symlink_to(outside)
                with self.assertRaisesRegex(package.PackageError, 'modified'):
                    package.lookup(env.root, base / 'cache')

    def test_shared_duckdb_failed_build_not_published_and_retry(self):
        import duckdb_package as package
        import bootstrap_duckdb_cancel as adapter
        with tempfile.TemporaryDirectory() as temp:
            base = Path(temp)
            env, library = self.duckdb_fixture(base, 'repo')
            cache = base / 'cache'
            build = env.bootstrap.side_effect
            with patch.object(adapter, 'toolchain_identity', return_value={'compiler': 'fixed'}), \
                    patch('test_environment.verify_duckdb', side_effect=lambda root, p: adapter.verified(root, p, library)):
                env.bootstrap.side_effect = RuntimeError('compile failed')
                with self.assertRaisesRegex(RuntimeError, 'compile failed'):
                    package.acquire(env, cache, True)
                self.assertIsNone(package.lookup(env.root, cache))
                env.bootstrap.side_effect = build
                result = package.acquire(env, cache, True)
                self.assertTrue(package.verify(result, package.identity(env.root)))
                self.assertEqual(list(cache.glob('*-preparing-*')), [])
                with patch.object(adapter, 'toolchain_identity', return_value={'compiler': 'changed'}):
                    self.assertIsNone(package.lookup(env.root, cache))

    def test_shared_duckdb_header_export_reuses_sealed_binary_and_rejects_corruption(self):
        import shutil
        import duckdb_package as package
        import bootstrap_duckdb_cancel as adapter
        for corrupt in (False, True):
            with self.subTest(corrupt=corrupt), tempfile.TemporaryDirectory() as temp:
                base = Path(temp)
                env, library = self.duckdb_fixture(base, 'repo')
                env.bootstrap()
                env.bootstrap.reset_mock()
                with patch.object(adapter, 'toolchain_identity', return_value={'compiler': 'fixed'}), \
                        patch('test_environment.verify_duckdb', side_effect=lambda root, p: adapter.verified(root, p, library)):
                    previous = dict(package.identity(env.root), recipe='previous SDK layout')
                    previous.pop('core_headers')
                    cache = base / 'cache'
                    old = cache / package.key_for(previous)
                    shutil.copytree(env.duckdb, old)
                    package.seal(old, previous)
                    shutil.rmtree(env.duckdb)
                    before = (old / 'package.json').read_bytes()
                    if corrupt:
                        (old / library).chmod(0o644)
                        (old / library).write_bytes(b'corrupt binary')
                        with self.assertRaisesRegex(package.PackageError, 'integrity'):
                            package.acquire(env, cache, True)
                    else:
                        current = package.acquire(env, cache, True)
                        self.assertEqual((current / library).read_bytes(), (old / library).read_bytes())
                        header = 'source/extension/core_functions/include/core_functions/scalar/math_functions.hpp'
                        self.assertEqual((current / header).read_bytes(), b'fixed artifact')
                        self.assertFalse((old / header).exists())
                        self.assertTrue(package.verify(old, previous))
                        (current / header).chmod(0o644)
                        (current / header).write_bytes(b'corrupt header')
                        with self.assertRaisesRegex(package.PackageError, 'modified'):
                            package.lookup(env.root, cache)
                    env.bootstrap.assert_not_called()
                    self.assertEqual((old / 'package.json').read_bytes(), before)

    def test_shared_duckdb_concurrent_consumers_publish_once(self):
        import duckdb_package as package
        import bootstrap_duckdb_cancel as adapter
        from concurrent.futures import ThreadPoolExecutor
        import time
        with tempfile.TemporaryDirectory() as temp:
            base = Path(temp)
            a, library = self.duckdb_fixture(base, 'a')
            b, _ = self.duckdb_fixture(base, 'b')
            cache = base / 'cache'
            for env in (a, b):
                build = env.bootstrap.side_effect
                def slow_build(*args, build=build):
                    time.sleep(0.05)
                    build(*args)
                env.bootstrap.side_effect = slow_build
            with patch.object(adapter, 'toolchain_identity', return_value={'compiler': 'fixed'}), \
                    patch('test_environment.verify_duckdb', side_effect=lambda root, p: adapter.verified(root, p, library)), \
                    ThreadPoolExecutor(max_workers=2) as pool:
                results = list(pool.map(lambda env: package.acquire(env, cache, True), (a, b)))
                self.assertEqual(results[0], results[1])
                self.assertEqual(a.bootstrap.call_count + b.bootstrap.call_count, 1)
                self.assertTrue(package.verify(results[0], package.identity(a.root)))

    def test_cancellation_dependency_receipt_checks_patch_and_output_bytes(self):
        import bootstrap_duckdb_cancel as adapter
        from bootstrap_provenance import write_receipt
        with tempfile.TemporaryDirectory() as tmp, \
                patch.object(adapter, 'toolchain_identity', return_value={'compiler': 'fixed'}):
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
                'httpfs_commit': adapter.HTTPFS_COMMIT, 'httpfs_static': True, 'icu_static': True,
                'machine': adapter.platform.machine(),
                'toolchain': adapter.toolchain_identity(root)}))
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
            receipt = {'identity': identity, 'files': {**install_files(prefix, GRPC_FILES), 'lib.a': build_cache.sha(artifact)}}
            (prefix / 'lemo-build-receipt.json').write_text(json.dumps(receipt))
            self.assertTrue(build_cache.verified(prefix, identity))
            self.assertFalse(build_cache.verified(prefix, {'compiler': 'other'}))
            protoc = prefix / 'bin/protoc'
            protoc.chmod(0o644)
            self.assertFalse(build_cache.verified(prefix, identity))
            protoc.chmod(0o755)
            extra = prefix / 'unrecorded.h'
            extra.touch()
            self.assertFalse(build_cache.verified(prefix, identity))
            extra.unlink()
            artifact.write_bytes(b'changed')
            self.assertFalse(build_cache.verified(prefix, identity))
            outside = prefix.parent / 'outside'; outside.write_bytes(b'archive')
            artifact.write_bytes(b'archive')
            receipt['files']['../outside'] = build_cache.sha(outside)
            (prefix / 'lemo-build-receipt.json').write_text(json.dumps(receipt))
            self.assertFalse(build_cache.verified(prefix, identity))

    def test_verified_install_reused_without_building(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            calls = []
            (root / 'scripts').mkdir()
            original = Path(build_cache.__file__).with_name('grpc-build-recipe.json')
            (root / 'scripts/grpc-build-recipe.json').write_bytes(original.read_bytes())
            expected = {'compiler': 'fixed', 'compilers': {'CC': ['/cc'], 'CXX': ['/c++']}}
            def command(argv):
                calls.append(argv)
                if '--target' in argv:
                    prefix = Path(argv[2]).parent / 'install'
                    prefix.mkdir()
                    install_files(prefix, GRPC_FILES)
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

    def test_grpc_identity_tracks_recipe_not_preparation_helpers(self):
        import shutil
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            original = Path(build_cache.__file__).resolve().parents[1]
            names = ['scripts/grpc-build-recipe.json', 'scripts/grpc-sources.json',
                     'cmake/GrpcSource.cmake', 'scripts/bootstrap_grpc.py', 'scripts/build_cache.py']
            for name in names:
                target = root / name
                target.parent.mkdir(exist_ok=True, parents=True)
                shutil.copyfile(original / name, target)
            before = build_cache.identity(root, 'Debug')
            for name in ['scripts/bootstrap_grpc.py', 'scripts/build_cache.py']:
                (root / name).write_text('changed download/cache handling')
            with patch.dict(build_cache.os.environ, {'LEMO_DOWNLOADS_DIR': '/other/materials'}):
                self.assertEqual(before, build_cache.identity(root, 'Debug'))
            for name in names[:3]:
                path = root / name
                content = path.read_bytes()
                path.write_bytes(content + b'\n')
                self.assertNotEqual(before, build_cache.identity(root, 'Debug'))
                path.write_bytes(content)

    def test_known_legacy_grpc_recipe_is_read_only_and_still_checks_every_artifact(self):
        import copy
        root = Path(build_cache.__file__).resolve().parents[1]
        expected = build_cache.identity(root, 'Debug')
        current = copy.deepcopy(expected)
        expected['sources']['scripts/grpc-build-recipe.json'] = build_cache.LEGACY_GRPC_RECIPE_SHA256
        recorded = copy.deepcopy(expected)
        recorded['sources'].pop('scripts/grpc-build-recipe.json')
        recorded['sources'].update({
            'scripts/bootstrap_grpc.py': 'adce363f132003b34d449203cad251a9a27d5e66435cf26028f69dd679095a70',
            'scripts/build_cache.py': '347ca523534ddf6df6e8438ffae27a4b651f12915ecf07247568d53b13b9ec6c'})
        self.assertTrue(build_cache.matching_identity(recorded, expected))
        self.assertFalse(build_cache.matching_identity(recorded, current))
        with tempfile.TemporaryDirectory() as temp:
            prefix = Path(temp) / '.deps/test-runner/grpc-builds/legacy/install'
            prefix.mkdir(parents=True)
            artifact = prefix / 'lib.a'
            artifact.write_bytes(b'fixed binary')
            receipt = prefix / 'lemo-build-receipt.json'
            receipt.write_text(json.dumps({'identity': recorded, 'files': {**install_files(prefix, GRPC_FILES), 'lib.a': build_cache.sha(artifact)}}))
            receipt_bytes = receipt.read_bytes()
            with patch.object(build_cache, 'identity', return_value=expected):
                self.assertEqual(dependency_reuse.grpc_install(root, [Path(temp)], 'Debug'), prefix.resolve())
                self.assertEqual(dependency_reuse.grpc_install(root, [], 'Debug', prefix), prefix.resolve())
                artifact.write_bytes(b'corrupt binary')
                with self.assertRaises(build_cache.BuildCacheError):
                    dependency_reuse.grpc_install(root, [], 'Debug', prefix)
            self.assertEqual(receipt.read_bytes(), receipt_bytes)
        for field in ['scripts/grpc-sources.json', 'cmake/GrpcSource.cmake', 'scripts/grpc-build-recipe.json']:
            changed = copy.deepcopy(expected)
            changed['sources'][field] = 'changed'
            self.assertFalse(build_cache.matching_identity(recorded, changed))
        unknown = copy.deepcopy(recorded)
        unknown['sources']['scripts/bootstrap_grpc.py'] = 'unknown'
        self.assertFalse(build_cache.matching_identity(unknown, expected))
        for field in ['build_type', 'compilers', 'environment', 'sdk', 'cmake', 'system']:
            changed = copy.deepcopy(expected)
            changed[field] = 'different'
            self.assertFalse(build_cache.matching_identity(recorded, changed))

    def test_grpc_recipe_uses_current_cmake_install_contract(self):
        root = Path(build_cache.__file__).resolve().parents[1]
        recipe = json.loads((root / 'scripts/grpc-build-recipe.json').read_text())
        self.assertNotEqual(build_cache.sha(root / 'scripts/grpc-build-recipe.json'),
                         build_cache.LEGACY_GRPC_RECIPE_SHA256)
        self.assertEqual(recipe['project'].format_map({'root': '/project'}),
                         'cmake_minimum_required(VERSION 3.20)\nproject(lemo_grpc LANGUAGES C CXX)\n'
                         'set(CMAKE_CXX_STANDARD 17)\nset(CMAKE_POSITION_INDEPENDENT_CODE ON)\n'
                         'set(LEMO_GRPC_INSTALL ON)\ninclude("/project/cmake/GrpcSource.cmake")\n')
        entry = (root / 'cmake/GrpcSource.cmake').read_text()
        self.assertIn('if(LEMO_GRPC_INSTALL)', entry)
        self.assertIn('set(gRPC_INSTALL ${LEMO_GRPC_INSTALL}', entry)
        frontend = (root / 'cmake/Frontend.cmake').read_text()
        self.assertNotIn('add_custom_target(lemo_pg DEPENDS lemo_pg)', frontend)
        self.assertNotIn('$<TARGET_FILE_DIR:lemo_pg>/lemo_pg.so', frontend)
        self.assertEqual(recipe['configure'], ['cmake', '-S', '{project}', '-B', '{build}', '-G', 'Ninja',
                         '-DCMAKE_BUILD_TYPE={build_type}', '-DCMAKE_INSTALL_PREFIX={prefix}',
                         '-DLEMO_GRPC_SOURCE={source}', '-DCMAKE_C_COMPILER={cc}', '-DCMAKE_CXX_COMPILER={cxx}',
                         '-DCMAKE_C_COMPILER_LAUNCHER={launcher}', '-DCMAKE_CXX_COMPILER_LAUNCHER={launcher}'])
        self.assertEqual(recipe['build'], ['cmake', '--build', '{build}', '-j', '{jobs}', '--target', 'install'])

    def test_build_identity_separates_flags_and_build_type(self):
        with patch.object(build_cache.platform, 'platform', return_value='test-system'), \
                patch.object(build_cache.platform, 'system', return_value='Linux'), \
                patch.object(build_cache.shutil, 'which', return_value='/usr/bin/true'), \
                patch.object(build_cache, 'sha', return_value='pinned'), \
                patch.object(build_cache.subprocess, 'check_output', return_value='#define __GLIBCXX__ 20250101'), \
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
                (prefix / 'lemo-build-receipt.json').write_text(json.dumps({
                    'identity': identity, 'files': {**install_files(prefix, GRPC_FILES), 'lib.a': build_cache.sha(prefix / 'lib.a')}}))
            with patch.object(build_cache, 'identity', return_value={'compiler': 'current'}):
                self.assertEqual(dependency_reuse.grpc_install(root, [root], 'Debug'), second)
                (second / 'lib.a').write_bytes(b'changed')
                self.assertIsNone(dependency_reuse.grpc_install(root, [root], 'Debug'))
                with self.assertRaisesRegex(build_cache.BuildCacheError, 'Read-only'):
                    dependency_reuse.grpc_install(root, [root], 'Debug', second)

    def test_daily_preparation_previews_same_targets_and_propagates_failure(self):
        from types import SimpleNamespace
        with patch.object(prepare_dev.sys, 'argv', ['prepare_dev.py', '--build-jobs', '2',
                                                 '--duckdb-dependency-cache', '/shared']), \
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
            self.assertEqual(commands[1][commands[1].index('--duckdb-dependency-cache') + 1], '/shared')
            self.assertIn('lemo_pg', commands[1])
            self.assertIn('lemo', commands[1])
        with patch.object(prepare_dev.sys, 'argv', ['prepare_dev.py']), \
                patch.object(prepare_dev, 'default_jobs', return_value=(2, 2)), \
                patch.object(prepare_dev.subprocess, 'run', return_value=SimpleNamespace(returncode=2)) as run:
            self.assertEqual(prepare_dev.main(), 2)
            self.assertEqual(run.call_count, 1)

    def test_builtin_header_exports_cover_cmake_and_producer_receipt(self):
        import re
        import bootstrap_duckdb_cancel as adapter
        root = Path(__file__).resolve().parents[1]
        cmake = (root / 'CMakeLists.txt').read_text() + (root / 'modules/query/duckdb_binding.cmake').read_text()
        explicit = set(re.findall(r'\$\{DUCKDB_ROOT\}/source/([^"$]+\.h(?:pp)?)', cmake))
        json_headers = re.search(r'foreach\(JSON_NATIVE_HEADER\s+([^)]*)\)', cmake)
        self.assertIsNotNone(json_headers)
        required = explicit | set(json_headers.group(1).split())
        required = {path for path in required if not path.startswith('src/include')}
        self.assertTrue(required)
        exports = set(native_package.DUCKDB_SOURCE_HEADERS)
        # Physical scalar bindings authenticate the fixed factory declarations in sealed SDKs.
        self.assertIn('extension/core_functions/include/core_functions/scalar/blob_functions.hpp', exports)
        self.assertIn('extension/core_functions/include/core_functions/scalar/string_functions.hpp', exports)
        self.assertIn('extension/core_functions/include/core_functions/scalar/date_functions.hpp', exports)
        self.assertLessEqual(required, exports)
        # json_common.hpp -> cast_helpers.hpp -> fmt/format.h -> fmt/core.h.
        # These are DuckDB's renamed duckdb_fmt declarations, not system fmt.
        fmt_headers = {'third_party/fmt/include/fmt/format.h',
                       'third_party/fmt/include/fmt/core.h'}
        self.assertLessEqual(fmt_headers, exports)
        self.assertLessEqual(fmt_headers, required)
        self.assertIn('"${DUCKDB_ROOT}/source/third_party/fmt/include"', cmake)
        receipt_headers = {path.removeprefix('source/') for path in adapter.outputs('libduckdb')
                           if path.startswith('source/') and path.endswith('.hpp')}
        self.assertLessEqual(receipt_headers, exports)

    def test_pinned_generation_preserves_native_exports_and_package_checksums(self):
        import bootstrap_duckdb
        import bootstrap_duckdb_cancel as adapter
        from repository_downloads import archive
        root = Path(__file__).resolve().parents[1]
        source_archive = archive(root, 'v2.0.0-source.tar.gz', bootstrap_duckdb.SOURCE_SHA256)
        with tempfile.TemporaryDirectory() as tmp:
            source = Path(tmp) / 'source'
            adapter.extract(source_archive, source, 'duckdb-2.0.0/')
            adapter.apply_base_patches(root, source, 'duckdb')
            relative = 'extension/core_functions/include/core_functions/scalar/generic_functions.hpp'
            generated = (source / relative).read_text()
            for name in ('LemoUnscaledValueFun', 'LemoDecimalSumResultFun'):
                body = generated.split('struct ' + name + ' {', 1)[1].split('};', 1)[0]
                self.assertIn('DUCKDB_API static ScalarFunction GetFunction();', body)
            # JSON's static extension is compiled with hidden visibility. On
            # Linux DUCKDB_API is empty; the extension API exports these two
            # intrinsics through libduckdb without exposing the entire module.
            json_header = (source / 'extension/json/include/json_functions.hpp').read_text()
            for name in ('GetToJSONFunction', 'GetTransformFunction'):
                self.assertIn('DUCKDB_EXTENSION_API static ScalarFunctionSet ' + name + '();', json_header)
            ordinary = generated.split('struct StatsFun {', 1)[1].split('};', 1)[0]
            self.assertNotIn('DUCKDB_API', ordinary)
            for relative, expected in native_package.DUCKDB_SOURCE_HEADERS.items():
                if isinstance(expected, dict):
                    self.assertEqual(build_cache.sha(source / relative), expected['export'], relative)


    def test_core_builtin_headers_are_fixed_exports_and_sealed(self):
        import io
        import tarfile
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            producer = root / 'producer'; producer.mkdir()
            target = root / 'consumer'; target.mkdir()
            aggregate = 'extension/json/include/json_functions.hpp'
            self.assertIn(aggregate, native_package.DUCKDB_SOURCE_HEADERS)
            headers = {relative: ('fixed upstream declarations: ' + relative).encode()
                       for relative in native_package.DUCKDB_SOURCE_HEADERS}
            archive = producer / f'v{native_package.DUCKDB_VERSION}-source.tar.gz'
            with tarfile.open(archive, 'w:gz') as bundle:
                for relative, data in headers.items():
                    member_name = f'duckdb-{native_package.DUCKDB_VERSION}/{relative}'
                    member = tarfile.TarInfo(member_name); member.size = len(data)
                    bundle.addfile(member, io.BytesIO(data))
            before = archive.read_bytes()
            with patch.object(native_package, 'DUCKDB_SOURCE_SHA256', hashlib.sha256(before).hexdigest()), \
                    patch.object(native_package, 'DUCKDB_SOURCE_HEADERS',
                                 {relative: hashlib.sha256(data).hexdigest() for relative, data in headers.items()}):
                native_package.stage_duckdb_core_headers(producer, target)
                with self.assertRaises(FileExistsError):
                    native_package.stage_duckdb_core_headers(producer, target)
            for relative, data in headers.items():
                self.assertEqual((target / 'source' / relative).read_bytes(), data)
            self.assertEqual(archive.read_bytes(), before)
            self.assertEqual(list(producer.iterdir()), [archive])
            expected = {'purpose': 'fixed builtin header export'}
            native_package.seal(target, expected)
            self.assertTrue(native_package.verify(target, expected))
            for relative in (aggregate, 'third_party/fmt/include/fmt/format.h',
                             'third_party/fmt/include/fmt/core.h'):
                with self.subTest(corrupted=relative):
                    exported = target / 'source' / relative
                    exported.chmod(0o644); exported.write_bytes(b'corrupted'); exported.chmod(0o444)
                    self.assertFalse(native_package.verify(target, expected))
                    exported.chmod(0o644); exported.write_bytes(headers[relative]); exported.chmod(0o444)
                    self.assertTrue(native_package.verify(target, expected))

    def test_core_builtin_headers_reject_bad_sources_before_export(self):
        import io
        import tarfile
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            producer = root / 'producer'; producer.mkdir()
            first = 'extension/core_functions/include/core_functions/scalar/generic_functions.hpp'
            relative = 'extension/json/include/json_functions.hpp'
            data = b'fixed upstream declarations'
            archive = producer / f'v{native_package.DUCKDB_VERSION}-source.tar.gz'
            member_name = f'duckdb-{native_package.DUCKDB_VERSION}/{relative}'
            for kind in ['missing', 'duplicate', 'symlink', 'changed']:
                with self.subTest(kind=kind):
                    with tarfile.open(archive, 'w:gz') as bundle:
                        member = tarfile.TarInfo(
                            f'duckdb-{native_package.DUCKDB_VERSION}/{first}')
                        member.size = len(data); bundle.addfile(member, io.BytesIO(data))
                        for _ in range(2 if kind == 'duplicate' else 1):
                            member = tarfile.TarInfo('unrelated' if kind == 'missing' else member_name)
                            if kind == 'symlink':
                                member.type = tarfile.SYMTYPE; member.linkname = '/outside'; bundle.addfile(member)
                            else:
                                member.size = len(data); bundle.addfile(member, io.BytesIO(data))
                    target = root / kind
                    digest = 'wrong' if kind == 'changed' else hashlib.sha256(data).hexdigest()
                    with patch.object(native_package, 'DUCKDB_SOURCE_SHA256', build_cache.sha(archive)), \
                            patch.object(native_package, 'DUCKDB_SOURCE_HEADERS',
                                         {first: hashlib.sha256(data).hexdigest(), relative: digest}):
                        with self.assertRaises(native_package.PackageError):
                            native_package.stage_duckdb_core_headers(producer, target)
                    self.assertFalse(target.exists())
            with patch.object(native_package, 'DUCKDB_SOURCE_SHA256', 'wrong'):
                with self.assertRaisesRegex(native_package.PackageError, 'checksum-pinned'):
                    native_package.stage_duckdb_core_headers(producer, root / 'invalid-archive')
            self.assertFalse((root / 'invalid-archive').exists())

    def test_patched_builtin_header_keeps_verified_producer_bytes(self):
        import io
        import tarfile
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            relative = 'extension/json/include/json_functions.hpp'
            original, patched = b'upstream declaration', b'exported declaration'
            archive = root / f'v{native_package.DUCKDB_VERSION}-source.tar.gz'
            with tarfile.open(archive, 'w:gz') as bundle:
                member = tarfile.TarInfo(f'duckdb-{native_package.DUCKDB_VERSION}/{relative}')
                member.size = len(original); bundle.addfile(member, io.BytesIO(original))
            producer = root / 'source' / relative
            producer.parent.mkdir(parents=True)
            pins = {relative: {'archive': hashlib.sha256(original).hexdigest(),
                               'export': hashlib.sha256(patched).hexdigest()}}
            with patch.object(native_package, 'DUCKDB_SOURCE_HEADERS', pins), \
                    patch.object(native_package, 'DUCKDB_SOURCE_SHA256', build_cache.sha(archive)):
                for data in (None, b'tampered', patched):
                    with self.subTest(data=data):
                        if data is not None:
                            producer.write_bytes(data)
                        target = root / ('valid' if data == patched else 'invalid')
                        if data == patched:
                            native_package.stage_duckdb_core_headers(root, target)
                            self.assertEqual((target / 'source' / relative).read_bytes(), patched)
                            self.assertEqual(producer.read_bytes(), patched)
                        else:
                            with self.assertRaises(native_package.PackageError):
                                native_package.stage_duckdb_core_headers(root, target)
                            self.assertFalse(target.exists())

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
    def fixture(self, root, *, missing_header=None):
        kit = root / 'kit'
        kit.mkdir()
        (kit / 'lib.a').write_bytes(b'fixed dependency')
        import metadata_package
        install_files(kit, GRPC_FILES | {
            path for path in metadata_package.required_files() if not path.startswith('include/nlohmann/')})
        include = kit / 'include/nlohmann'
        include.mkdir(parents=True)
        for name in ('json.hpp', 'json_fwd.hpp'):
            if name != missing_header:
                (include / name).write_bytes(b'pinned JSON header')
        external = root / 'runtime.dylib'
        external.write_bytes(b'compiler runtime')
        (kit / 'external-inputs.json').write_text(json.dumps({str(external): build_cache.sha(external)}))
        expected = {'format': 1, 'cxx_standard': 23}
        native_package.seal(kit, expected)
        return kit, external, expected

    def test_metadata_rejects_incomplete_sealed_install(self):
        import metadata_package
        for missing in ('bin/protoc', 'include/iceberg/json_serde_internal.h',
                        'arrow/pyarrow/include/arrow/api.h', 'lib/libiceberg.a'):
            with self.subTest(missing=missing), tempfile.TemporaryDirectory() as tmp:
                kit, _, expected = self.fixture(Path(tmp))
                (kit / 'package.json').unlink()
                (kit / missing).unlink()
                native_package.seal(kit, expected)
                self.assertFalse(metadata_package.verify(kit, expected))

    def test_metadata_rejects_sealed_package_without_json_header(self):
        import metadata_package
        for name in ('json.hpp', 'json_fwd.hpp'):
            with self.subTest(header=name), tempfile.TemporaryDirectory() as tmp:
                kit, _, expected = self.fixture(Path(tmp), missing_header=name)
                self.assertFalse(metadata_package.verify(kit, expected))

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
            with patch.object(build_cache, 'identity', return_value={'compilers': {}}) as toolchain, \
                 patch.object(metadata_package, 'pinned_wheel', return_value={'platform': 'fixture'}):
                before = metadata_package.identity(env)
                toolchain.assert_called_once_with(root, 'Debug', compiler=str(compiler), standard=23)
                (root / 'modules/catalog/service/src').mkdir(parents=True, exist_ok=True)
                (root / 'modules/catalog/service/src/main.cpp').write_text('changed service')
                self.assertEqual(before, metadata_package.identity(env))
                (root / 'modules/catalog/service/iceberg_ranges_internal.h').write_text('changed collector')
                self.assertNotEqual(before['iceberg'], metadata_package.identity(env)['iceberg'])
                before = metadata_package.identity(env)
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
