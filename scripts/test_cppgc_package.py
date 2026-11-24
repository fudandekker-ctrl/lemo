"""Cache publication and read-only boundaries for the standalone collector kit."""
import importlib.util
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
