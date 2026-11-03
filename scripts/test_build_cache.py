"""Dependency reuse contracts; production integration is exercised through the runner."""
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

import build_cache


class Contracts(unittest.TestCase):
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


if __name__ == '__main__':
    unittest.main()
