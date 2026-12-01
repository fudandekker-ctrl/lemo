"""Cache publication and read-only boundaries for the standalone collector kit."""
import importlib.util
import tarfile
import hashlib
import json
from pathlib import Path
import shutil
import subprocess
import tempfile
from types import ModuleType, SimpleNamespace
import unittest
from unittest.mock import Mock, patch


SCRIPT = Path(__file__).resolve().with_name('cppgc_package.py')


class CollectorPackageTests(unittest.TestCase):
    def setUp(self):
        materials = patch.dict('os.environ', {'LEMO_DOWNLOADS_DIR': ''})
        materials.start()
        self.addCleanup(materials.stop)
        self.temporary = tempfile.TemporaryDirectory()
        self.addCleanup(self.temporary.cleanup)
        # Match the package's canonical paths (Darwin /var is a symlink to
        # /private/var), including mocked worktree roots and rename targets.
        self.home = Path(self.temporary.name).resolve()
        self.root = self.home / 'checkout'
        (self.root / 'scripts').mkdir(parents=True)
        shutil.copyfile(SCRIPT, self.root / 'scripts/cppgc_package.py')
        self.base = self.root / '.deps/test-runner'
        self.cache = self.home / 'shared-cache'
        self.adapter = ModuleType('bootstrap_cppgc')
        self.adapter.identity = Mock(side_effect=lambda root, build_type:
            {'source': 'fixed-collector', 'abi': 'c++17', 'build_type': build_type})
        self.adapter.verified = Mock(side_effect=lambda root, path:
            (Path(path) / 'include/cppgc/heap.h').is_file())
        # The package boundary is exercised with a fake build adapter and real
        # hashing/sealing. No collector/toolchain probe or download is needed.
        spec = importlib.util.spec_from_file_location('cppgc_package_under_test', SCRIPT)
        self.package = importlib.util.module_from_spec(spec)
        with patch.dict('sys.modules', {'bootstrap_cppgc': self.adapter}):
            spec.loader.exec_module(self.package)
        self.args = SimpleNamespace(build_type='Debug', build_jobs=2,
            dependency_reuse='auto', cppgc_root=None, cppgc_dependency_cache=self.cache)
        self.environment = SimpleNamespace(root=self.root, base=self.base,
            args=self.args, bootstrap=Mock(side_effect=self.bootstrap))
        self.worktrees = patch.object(self.package, 'checkouts', return_value=[self.root])
        self.worktrees.start()
        self.addCleanup(self.worktrees.stop)

    def make_install(self, directory):
        directory = Path(directory)
        (directory / 'include/cppgc').mkdir(parents=True)
        (directory / 'include/cppgc/heap.h').write_text('fixed public API\n')
        (directory / 'lib').mkdir()
        (directory / 'lib/libcppgc.a').write_bytes(b'fixed collector artifact')
        (directory / 'cppgc-manifest.json').write_text(json.dumps({
            'identity': self.adapter.identity(self.root, self.args.build_type)}))

    def bootstrap(self, script, arguments):
        self.assertEqual(script, 'bootstrap_cppgc.py')
        self.make_install(arguments[arguments.index('--destination') + 1])

    def expected_directory(self):
        identity = self.package.identity(self.root, self.args.build_type)
        return self.cache / self.package.key_for(identity)

    def prebuilt(self, manifest_identity=None, bundle_identity=None):
        expected = self.package.identity(self.root, self.args.build_type)
        source = self.home / 'prebuilt-producer'
        self.make_install(source)
        if manifest_identity is not None:
            (source / 'cppgc-manifest.json').write_text(json.dumps({'identity': manifest_identity}))
        self.package.seal(source, bundle_identity or expected)
        directory = self.root / 'downloads'; directory.mkdir(exist_ok=True)
        archive = directory / self.package.archive_name(expected)
        with tarfile.open(archive, 'w:gz') as stream:
            for path in sorted(source.rglob('*')):
                if path.is_file(): stream.add(path, arcname=str(path.relative_to(source)), recursive=False)
        value = {'format': 1, 'files': [{'name': archive.name, 'path': 'downloads/' + archive.name,
            'sha256': hashlib.sha256(archive.read_bytes()).hexdigest(), 'size': archive.stat().st_size}]}
        (directory / 'manifest.json').write_text(json.dumps(value))
        return archive

    def test_matching_download_prebuilt_imports_without_bootstrap(self):
        self.prebuilt()
        self.environment.bootstrap.side_effect = AssertionError('compiler forbidden on prebuilt hit')
        directory = self.package.acquire(self.environment, True)
        self.assertEqual(self.environment.cppgc_package_info['status'], 'imported')
        self.assertTrue(self.package.install_matches(self.root, directory, self.package.identity(self.root, 'Debug')))
        self.environment.bootstrap.assert_not_called()
        self.assertEqual(self.package.acquire(self.environment, False), directory)

    def test_existing_cache_precedes_even_an_invalid_download_manifest(self):
        directory = self.package.acquire(self.environment, True)
        materials = self.root / 'downloads'; materials.mkdir()
        (materials / 'manifest.json').write_text('invalid JSON; cache must win')
        self.environment.bootstrap.reset_mock()
        self.assertEqual(self.package.acquire(self.environment, True), directory)
        self.environment.bootstrap.assert_not_called()

    def test_other_build_type_prebuilt_falls_back_to_source(self):
        self.prebuilt()
        self.args.build_type = 'Release'
        result = self.package.acquire(self.environment, True)
        self.environment.bootstrap.assert_called_once()
        self.assertEqual(json.loads((result / 'cppgc-manifest.json').read_text())['identity']['build_type'], 'Release')

    def test_targeted_prebuilt_abi_mismatch_is_rejected_not_built_around(self):
        expected = self.package.identity(self.root, 'Debug')
        self.prebuilt(manifest_identity=dict(expected['collector'], abi='wrong-ABI'))
        with self.assertRaisesRegex(self.package.PackageError, 'ABI mismatch'):
            self.package.acquire(self.environment, True)
        self.environment.bootstrap.assert_not_called()
        self.assertFalse(self.expected_directory().exists())
        self.assertEqual(list(self.cache.glob('*.partial-*')), [])

    def test_corrupt_matching_prebuilt_is_preserved_and_rejected(self):
        archive = self.prebuilt(); archive.write_bytes(b'bad checksum')
        with self.assertRaisesRegex(OSError, 'checksum/size mismatch'):
            self.package.acquire(self.environment, True)
        self.environment.bootstrap.assert_not_called()
        self.assertEqual(archive.read_bytes(), b'bad checksum')
        self.assertFalse(self.expected_directory().exists())

    def test_valid_outer_checksum_cannot_approve_invalid_archive_format(self):
        archive = self.prebuilt(); archive.write_bytes(b'not a gzip archive')
        manifest = archive.parent / 'manifest.json'
        value = json.loads(manifest.read_text()); entry = value['files'][0]
        entry.update(size=archive.stat().st_size, sha256=hashlib.sha256(archive.read_bytes()).hexdigest())
        manifest.write_text(json.dumps(value))
        with self.assertRaisesRegex(self.package.PackageError, 'Invalid cppgc prebuilt archive'):
            self.package.acquire(self.environment, True)
        self.environment.bootstrap.assert_not_called()
        self.assertFalse(self.expected_directory().exists())

    def test_read_only_build_phase_does_not_import_a_download(self):
        self.prebuilt()
        with self.assertRaisesRegex(self.package.PackageError, 'missing'):
            self.package.acquire(self.environment, False)
        self.assertFalse(self.cache.exists()); self.environment.bootstrap.assert_not_called()

    def test_checkout_reuse_off_still_imports_prebuilt_without_compiling(self):
        self.prebuilt(); self.args.dependency_reuse = 'off'
        result = self.package.acquire(self.environment, True)
        self.environment.bootstrap.assert_not_called()
        self.assertTrue(result.is_relative_to(self.root))

    def test_export_only_requires_verified_cache_and_never_bootstraps(self):
        with self.assertRaisesRegex(self.package.PackageError, 'missing'):
            self.package.export_downloads(self.environment)
        self.environment.bootstrap.assert_not_called()
        self.assertFalse((self.root / 'downloads').exists())

    def test_export_verified_cache_round_trips_and_is_idempotent(self):
        directory = self.package.acquire(self.environment, True)
        self.environment.bootstrap.reset_mock()
        materials = self.root / 'downloads'; materials.mkdir()
        (materials / 'manifest.json').write_text(json.dumps({'format': 1, 'files': []}))
        first = self.package.export_downloads(self.environment)
        self.assertEqual(first['status'], 'exported')
        self.assertEqual(self.package.export_downloads(self.environment)['status'], 'existing')
        self.environment.bootstrap.assert_not_called()
        self.args.cppgc_dependency_cache = self.home / 'second-empty-cache'
        imported = self.package.acquire(self.environment, True)
        self.assertEqual((directory / 'package.json').read_bytes(), (imported / 'package.json').read_bytes())
        self.environment.bootstrap.assert_not_called()

    def test_hit_reuses_sealed_bytes_without_bootstrap(self):
        directory = self.package.acquire(self.environment, prepare=True)
        self.environment.bootstrap.assert_called_once()
        self.environment.bootstrap.reset_mock()
        self.assertEqual(self.package.acquire(self.environment, prepare=False), directory)
        self.environment.bootstrap.assert_not_called()
        self.assertEqual(self.environment.cppgc_package_info['status'], 'hit')

    def test_tampered_cached_artifact_is_preserved_and_rejected(self):
        directory = self.package.acquire(self.environment, prepare=True)
        artifact = directory / 'lib/libcppgc.a'
        artifact.chmod(0o644)
        artifact.write_bytes(b'changed collector artifact')
        self.environment.bootstrap.reset_mock()
        with self.assertRaisesRegex(self.package.PackageError, 'changed'):
            self.package.acquire(self.environment, prepare=True)
        self.environment.bootstrap.assert_not_called()
        self.assertEqual(artifact.read_bytes(), b'changed collector artifact')

    def test_cached_identity_mismatch_is_not_repaired_in_place(self):
        directory = self.package.acquire(self.environment, prepare=True)
        receipt = directory / 'package.json'
        value = json.loads(receipt.read_text())
        value['identity']['collector']['abi'] = 'incompatible-abi'
        receipt.chmod(0o644)
        receipt.write_text(json.dumps(value))
        before = receipt.read_bytes()
        self.environment.bootstrap.reset_mock()
        with self.assertRaisesRegex(self.package.PackageError, 'changed'):
            self.package.acquire(self.environment, prepare=True)
        self.environment.bootstrap.assert_not_called()
        self.assertEqual(receipt.read_bytes(), before)

    def test_explicit_install_is_read_only_even_during_prepare(self):
        directory = self.package.acquire(self.environment, prepare=True)
        self.args.cppgc_root = directory
        self.environment.bootstrap.reset_mock()
        self.assertEqual(self.package.acquire(self.environment, prepare=True), directory)
        self.environment.bootstrap.assert_not_called()
        self.assertEqual(self.environment.cppgc_package_info['status'], 'explicit')
        receipt = directory / 'package.json'
        before = receipt.read_bytes()
        with patch.object(self.adapter, 'verified', return_value=False):
            with self.assertRaisesRegex(self.package.PackageError, 'Read-only'):
                self.package.acquire(self.environment, prepare=True)
        self.environment.bootstrap.assert_not_called()
        self.assertEqual(receipt.read_bytes(), before)

    def test_missing_package_without_prepare_does_not_create_cache(self):
        with self.assertRaisesRegex(self.package.PackageError, 'missing'):
            self.package.acquire(self.environment, prepare=False)
        self.environment.bootstrap.assert_not_called()
        self.assertFalse(self.cache.exists())
        self.assertFalse(self.base.exists())

    def test_identity_probe_errors_become_package_errors_before_writes(self):
        for error in (RuntimeError('compiler unavailable'),
                      subprocess.CalledProcessError(1, ['clang++', '--version'])):
            with self.subTest(error=type(error).__name__):
                with patch.object(self.adapter, 'identity', side_effect=error):
                    with self.assertRaisesRegex(self.package.PackageError, 'identity failed'):
                        self.package.acquire(self.environment, prepare=True)
                self.environment.bootstrap.assert_not_called()
                self.assertFalse(self.cache.exists())
                self.assertFalse(self.base.exists())

    def test_checkout_install_with_wrong_build_type_is_rejected(self):
        self.args.dependency_reuse = 'off'
        expected = self.package.identity(self.root, self.args.build_type)
        directory = self.base / ('cppgc-' + self.package.key_for(expected))
        self.make_install(directory)
        manifest = directory / 'cppgc-manifest.json'
        contents = json.loads(manifest.read_text())
        contents['identity']['build_type'] = 'Release'
        manifest.write_text(json.dumps(contents))
        before = manifest.read_bytes()
        with self.assertRaises(self.package.PackageError):
            self.package.acquire(self.environment, prepare=False)
        self.environment.bootstrap.assert_not_called()
        self.assertEqual(manifest.read_bytes(), before)

    def test_checkout_bootstrap_success_requires_a_verified_install(self):
        self.args.dependency_reuse = 'off'
        # A successful process exit cannot substitute for a matching artifact
        # receipt. No install is produced by this injected bootstrap.
        self.environment.bootstrap.side_effect = None
        with self.assertRaises(self.package.PackageError):
            self.package.acquire(self.environment, prepare=True)
        self.environment.bootstrap.assert_called_once()
        self.assertFalse(hasattr(self.environment, 'cppgc_package_info'))

    def test_failed_publication_leaves_no_named_or_partial_package(self):
        destination = self.expected_directory()
        original_rename = Path.rename

        def fail_publication(path, target):
            if Path(target) == destination:
                raise OSError('injected atomic publication failure')
            return original_rename(path, target)

        with patch.object(Path, 'rename', fail_publication):
            with self.assertRaisesRegex(OSError, 'publication failure'):
                self.package.acquire(self.environment, prepare=True)
        self.assertFalse(destination.exists())
        self.assertEqual(list(self.cache.glob('*.partial-*')), [])
        # The lock and checkout-owned verified build may survive a failed
        # publication; neither is a published shared dependency package.
        self.assertTrue((self.cache / (destination.name + '.lock')).is_file())

    def test_cache_inside_sibling_worktree_is_rejected_before_writes(self):
        sibling = self.home / 'sibling-checkout'
        self.args.cppgc_dependency_cache = sibling / '.deps/shared-cache'
        with patch.object(self.package, 'checkouts', return_value=[self.root, sibling]):
            with self.assertRaisesRegex(self.package.PackageError, 'outside all worktrees'):
                self.package.acquire(self.environment, prepare=True)
        self.environment.bootstrap.assert_not_called()
        self.assertFalse(sibling.exists())


class RepositoryCollectorArchives(unittest.TestCase):
    def test_declared_sources_are_self_contained_and_verified_offline(self):
        import cppgc_materials
        with patch.object(cppgc_materials, 'checkout', side_effect=AssertionError('source validation must not fetch')):
            archive = cppgc_materials.check_source_archive(SCRIPT.parents[1])
        self.assertTrue(archive.is_file())

    def test_declared_archives_and_actual_matching_import(self):
        import cppgc_package as package
        import repository_downloads
        import native_package
        root = SCRIPT.parents[1]
        expected = package.identity(root, 'Debug')
        manifest = repository_downloads.manifest(root)
        entries = [p for p in manifest['files'] if p['name'].startswith('cppgc-prebuilt-')]
        self.assertTrue(entries, 'repository must publish at least one verified cppgc prebuilt')
        for entry in entries:
            archive = repository_downloads.archive(root, entry['name'])
            with tempfile.TemporaryDirectory() as temporary:
                native_package.unpack(archive, Path(temporary), entry['cppgc_identity'])
        with tempfile.TemporaryDirectory() as temporary:
            args = SimpleNamespace(build_type='Debug', build_jobs=1, dependency_reuse='auto',
                cppgc_root=None, cppgc_dependency_cache=Path(temporary) / 'empty-cache')
            env = SimpleNamespace(root=root, base=Path(temporary) / 'unused-build', args=args,
                bootstrap=Mock(side_effect=AssertionError('actual prebuilt import must not compile')))
            available = package.prebuilt_archive(root, expected)
            if available is None:
                with self.assertRaisesRegex(package.PackageError, 'Shared cppgc package missing'):
                    package.acquire(env, False)
                env.bootstrap.assert_not_called()
                print('No matching prebuilt; declared archives verified, source fallback requires preparation')
            else:
                installed = package.acquire(env, True)
                self.assertEqual(env.cppgc_package_info['status'], 'imported')
                self.assertTrue(package.install_matches(root, installed, expected))
                env.bootstrap.assert_not_called()
                self.assertFalse(env.base.exists())
                print('Actual matching cppgc prebuilt imported from downloads without building')


class CollectorConcreteCallbackTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        spec = importlib.util.spec_from_file_location('cppgc_concrete_callback_adapter',
            SCRIPT.with_name('bootstrap_cppgc.py'))
        cls.adapter = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(cls.adapter)

    def test_collector_commands_require_the_real_feature(self):
        source = Path('/fixed/v8')
        filename = str(source / 'src/heap/cppgc/heap.cc')
        self.assertEqual(self.adapter.verify_object_names(
            ['clang++', '-DCPPGC_SUPPORTS_OBJECT_NAMES'], filename, source), 'enabled')
        with self.assertRaisesRegex(RuntimeError, 'omits concrete-type callback'):
            self.adapter.verify_object_names(['clang++'], filename, source)
        for conflicting in ('-DCPPGC_SUPPORTS_OBJECT_NAMES=0', '-UCPPGC_SUPPORTS_OBJECT_NAMES'):
            with self.assertRaisesRegex(RuntimeError, 'conflicting object-names'):
                self.adapter.verify_object_names(
                    ['clang++', '-DCPPGC_SUPPORTS_OBJECT_NAMES', conflicting], filename, source)
        self.assertEqual(self.adapter.verify_object_names(['clang++'],
            str(source / 'src/base/platform/platform-posix.cc'), source),
            'not-a-cppgc-translation-unit')

    def test_receipt_cannot_approve_old_or_header_only_configuration(self):
        with tempfile.TemporaryDirectory() as temporary:
            destination = Path(temporary)
            ident = {'build_type': 'Release'}
            manifest = {'identity': ident,
                'gn_args': {'use_rtti': True, 'cppgc_enable_object_names': True},
                'defines': ['CPPGC_SUPPORTS_OBJECT_NAMES']}
            path = destination / 'cppgc-manifest.json'
            with patch.object(self.adapter, 'identity', return_value=ident), \
                    patch.object(self.adapter, 'verify_receipt', return_value=True):
                path.write_text(json.dumps(manifest))
                self.assertTrue(self.adapter.verified(destination, destination))
                manifest['gn_args']['cppgc_enable_object_names'] = False
                path.write_text(json.dumps(manifest))
                self.assertFalse(self.adapter.verified(destination, destination))
                manifest['gn_args']['cppgc_enable_object_names'] = True
                manifest['defines'] = []
                path.write_text(json.dumps(manifest))
                self.assertFalse(self.adapter.verified(destination, destination))


if __name__ == '__main__':
    unittest.main()
