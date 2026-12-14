"""Repository-only preparation input contracts, including real artifact checks."""
import hashlib
import json
import os
import shutil
import subprocess
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

import repository_downloads as downloads

ROOT = Path(__file__).resolve().parents[1]


class RepositoryDownloads(unittest.TestCase):
    def setUp(self):
        self.selected_directory = os.environ.get('LEMO_DOWNLOADS_DIR', '')
        if self._testMethodName in (
                'test_actual_repository_bundle_is_complete',
                'test_nightly_cold_hdfspp_plan_reads_repository_archive_names',
                'test_hdfs_lockfile_crates_and_git_bundle_are_complete',
                'test_manifest_covers_bootstrap_pins_for_bundled_platforms'):
            return
        isolation = patch.dict(os.environ, {'LEMO_DOWNLOADS_DIR': ''})
        isolation.start()
        self.addCleanup(isolation.stop)

    def test_configured_directory(self):
        with tempfile.TemporaryDirectory() as temp:
            current = str(Path(temp) / 'materials')
            with patch.dict(os.environ, {'LEMO_DOWNLOADS_DIR': current}):
                self.assertEqual(downloads.directory('/unused'), Path(current).resolve())

    def fixture(self, root, name='fixed.tar.gz', payload=b'fixed archive'):
        path = root / 'downloads/core' / name
        path.parent.mkdir(parents=True)
        path.write_bytes(payload)
        digest = hashlib.sha256(payload).hexdigest()
        item = {'name': name, 'path': str(path.relative_to(root)), 'sha256': digest, 'size': len(payload)}
        (root / 'downloads/manifest.json').write_text(json.dumps({'format': 1, 'files': [item]}))
        return path, digest

    def test_copy_checks_both_pins_preserves_source_and_rejects_corruption(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            source, digest = self.fixture(root)
            target = root / '.deps/fixed.tar.gz'
            self.assertTrue(downloads.copy_archive(root, source.name, digest, target))
            self.assertEqual(target.read_bytes(), source.read_bytes())
            with self.assertRaisesRegex(downloads.DownloadError, 'pin differs'):
                downloads.copy_archive(root, source.name, 'wrong pin', target)
            target.write_bytes(b'corrupt install')
            with self.assertRaisesRegex(downloads.DownloadError, 'Preserving mismatched'):
                downloads.copy_archive(root, source.name, digest, target)
            self.assertEqual(source.read_bytes(), b'fixed archive')
            target.unlink()
            source.write_bytes(b'corrupt repository')
            with self.assertRaisesRegex(downloads.DownloadError, 'checksum/size mismatch'):
                downloads.copy_archive(root, source.name, digest, target)
            self.assertFalse(target.exists())

    def test_missing_manifest_missing_file_and_lfs_pointer_fail_closed(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            with self.assertRaisesRegex(downloads.DownloadError, 'manifest missing'):
                downloads.archive(root, 'missing')
            source, digest = self.fixture(root)
            source.unlink()
            with self.assertRaisesRegex(downloads.DownloadError, 'git lfs pull'):
                downloads.copy_archive(root, source.name, digest, root / '.deps/fixed')
            source.write_text('version https://git-lfs.github.com/spec/v1\noid sha256:missing\nsize 10\n')
            with self.assertRaisesRegex(downloads.DownloadError, 'Unmaterialized Git LFS'):
                downloads.archive(root, source.name, digest)

    def test_preparation_materializes_only_a_matching_pointer(self):
        with tempfile.TemporaryDirectory() as temp, patch.object(downloads.subprocess, 'run') as smudge, \
                patch.object(downloads, 'refresh_material_index'), \
                patch.object(downloads.subprocess, 'check_output') as read_index:
            root = Path(temp).resolve()
            payload = b'fixed archive'
            source, digest = self.fixture(root, payload=payload)
            pointer = (f'version https://git-lfs.github.com/spec/v1\n'
                       f'oid sha256:{digest}\nsize {len(payload)}\n').encode()

            read_index.return_value = pointer

            def materialize(args, **kwargs):
                self.assertEqual(args, ['git-lfs', 'smudge', '--', str(source.relative_to(root))])
                self.assertEqual(kwargs['input'], pointer)
                kwargs['stdout'].write(payload)
                return subprocess.CompletedProcess(args, 0, stderr=b'')

            smudge.side_effect = materialize
            with downloads.material_preparation(True):
                self.assertEqual(downloads.archive(root, source.name), source)
                smudge.assert_not_called()
                source.write_bytes(pointer.replace(b'oid sha256:', b'oid sha256:1'))
                with self.assertRaisesRegex(downloads.DownloadError, 'pointer disagrees'):
                    downloads.archive(root, source.name)
                smudge.assert_not_called()
                source.write_bytes(pointer)
                with downloads.material_preparation(False):
                    with self.assertRaisesRegex(downloads.DownloadError, 'Unmaterialized'):
                        downloads.archive(root, source.name)
                smudge.assert_not_called()
                with patch.dict(os.environ, {'LEMO_DOWNLOADS_DIR': str(root / 'downloads')}):
                    with self.assertRaisesRegex(downloads.DownloadError, 'Unmaterialized'):
                        downloads.archive(root, source.name)
                smudge.assert_not_called()
                source.write_bytes(pointer)
                self.assertEqual(downloads.archive(root, source.name).read_bytes(), payload)
                smudge.assert_called_once()
                source.unlink()
                self.assertEqual(downloads.archive(root, source.name).read_bytes(), payload)
                source.write_bytes(pointer)
                smudge.side_effect = None
                smudge.return_value = subprocess.CompletedProcess([], 1, stderr=b'object unavailable')
                with self.assertRaisesRegex(downloads.DownloadError, 'object unavailable'):
                    downloads.archive(root, source.name)
                self.assertEqual(source.read_bytes(), pointer)
                smudge.return_value = subprocess.CompletedProcess([], 0, stderr=b'')
                with self.assertRaisesRegex(downloads.DownloadError, 'checksum/size mismatch'):
                    downloads.archive(root, source.name)
                self.assertEqual(source.read_bytes(), pointer)

    @unittest.skipUnless(shutil.which('git-lfs'), 'Git LFS is unavailable')
    def test_preparation_uses_actual_git_lfs_local_object(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            subprocess.run(['git', 'init', '-q', temp], check=True)
            source, digest = self.fixture(root)
            data = source.read_bytes()
            def git(*args, **kwargs):
                return subprocess.check_output(['git', *args], cwd=root, **kwargs)
            git('config', 'user.name', 'Fixture')
            git('config', 'user.email', 'fixture@example.invalid')
            git('lfs', 'install', '--local')
            (root / '.gitattributes').write_text('downloads/core/** filter=lfs diff=lfs merge=lfs -text\n')
            (root / 'other.txt').write_text('original')
            git('add', '.')
            git('commit', '-qm', 'Fixture materials')
            relative = str(source.relative_to(root))
            pointer = git('show', ':' + relative)
            source.write_bytes(pointer)
            git('add', '--', relative)
            (root / 'other.txt').write_text('staged change')
            git('add', 'other.txt')
            staged_tree = git('write-tree')
            with patch.dict(os.environ, {'GIT_LFS_SKIP_SMUDGE': '1'}), downloads.material_preparation(True):
                lock = root / '.git/index.lock'
                lock.touch()
                try:
                    with self.assertRaisesRegex(downloads.DownloadError, 'Could not prepare Git LFS'):
                        downloads.archive(root, source.name, digest)
                    self.assertEqual(source.read_bytes(), data)
                finally:
                    lock.unlink()
                self.assertEqual(downloads.archive(root, source.name, digest).read_bytes(), data)
                self.assertEqual(git('status', '--porcelain', '--', 'downloads'), b'')
                self.assertEqual(git('write-tree'), staged_tree)
                self.assertEqual(downloads.archive(root, source.name, digest).read_bytes(), data)
                linked = root / 'linked'
                git('worktree', 'add', '--detach', str(linked), 'HEAD')
                linked_tree = subprocess.check_output(['git', 'write-tree'], cwd=linked)
                self.assertEqual(downloads.archive(linked, source.name, digest).read_bytes(), data)
                self.assertEqual(subprocess.check_output(
                    ['git', 'status', '--porcelain', '--', 'downloads'], cwd=linked), b'')
                self.assertEqual(subprocess.check_output(['git', 'write-tree'], cwd=linked), linked_tree)
                self.assertEqual(git('write-tree'), staged_tree)
                # Refreshing stats must preserve a separately staged executable bit.
                git('update-index', '--chmod=+x', relative)
                staged_mode_tree = git('write-tree')
                downloads.archive(root, source.name, digest)
                self.assertEqual(git('write-tree'), staged_mode_tree)
                git('update-index', '--chmod=-x', relative)
                source.write_bytes(b'actual material edit')
                with self.assertRaisesRegex(downloads.DownloadError, 'checksum/size mismatch'):
                    downloads.archive(root, source.name, digest)
                self.assertIn(relative.encode(), git('status', '--porcelain'))
                source.write_bytes(pointer)
                # A separately staged version must not be overwritten by preparation.
                changed = pointer.replace(digest.encode(), b'0' * 64)
                blob = git('hash-object', '-w', '--stdin', input=changed).strip().decode()
                git('update-index', '--cacheinfo', '100644', blob, relative)
                before = git('write-tree')
                with self.assertRaisesRegex(downloads.DownloadError, 'Preserving changed Git index'):
                    downloads.archive(root, source.name, digest)
                self.assertEqual(git('write-tree'), before)
                self.assertEqual(source.read_bytes(), pointer)

    def test_source_paths_and_repository_are_not_writable_destinations(self):
        with tempfile.TemporaryDirectory() as temp, tempfile.TemporaryDirectory() as other:
            root = Path(temp)
            source, digest = self.fixture(root)
            with self.assertRaisesRegex(downloads.DownloadError, 'read-only'):
                downloads.copy_archive(root, source.name, digest, source)
            source.unlink()
            outside = Path(other) / source.name
            outside.write_bytes(b'fixed archive')
            source.symlink_to(outside)
            with self.assertRaisesRegex(downloads.DownloadError, 'unavailable'):
                downloads.archive(root, source.name, digest)

    def test_hdfs_bootstrap_uses_repo_without_network(self):
        import bootstrap_hdfs_extension as writer
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            source, digest = self.fixture(root)
            with patch.object(writer, '__file__', str(root / 'scripts/bootstrap_hdfs_extension.py')), \
                    patch.object(writer.urllib.request, 'urlopen', side_effect=AssertionError('network forbidden')):
                destination = root / '.deps/fixed.tar.gz'
                writer.download('https://example.invalid/archive', destination, digest)
            self.assertEqual(destination.read_bytes(), source.read_bytes())

    def test_duckdb_bootstrap_reads_archives_without_network(self):
        import bootstrap_duckdb as duckdb
        import io
        import sys
        import tarfile
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            directory = root / 'downloads/core'
            directory.mkdir(parents=True)
            def bundle(name, members):
                path = directory / name
                with tarfile.open(path, 'w:gz') as archive:
                    for name, payload in members.items():
                        member = tarfile.TarInfo(name)
                        member.size = len(payload)
                        archive.addfile(member, io.BytesIO(payload))
                return path
            release = bundle('duckdb-shared-libs-test.tar.gz', {'duckdb.h': b'api', 'libduckdb': b'lib'})
            json_header = 'duckdb-test/third_party/yyjson/include/yyjson.hpp'
            source = bundle('vtest-source.tar.gz', {'duckdb-test/src/include/api.hpp': b'cpp',
                                                   json_header: b'json header'})
            records = [{'name': p.name, 'path': str(p.relative_to(root)), 'size': p.stat().st_size,
                        'sha256': downloads.sha256(p)} for p in [release, source]]
            (root / 'downloads/manifest.json').write_text(json.dumps({'format': 1, 'files': records}))
            destination = root / '.deps/duckdb'
            with patch.object(duckdb, '__file__', str(root / 'scripts/bootstrap_duckdb.py')), \
                    patch.object(duckdb, 'VERSION', 'test'), \
                    patch.object(duckdb, 'ARTIFACTS', {'test': (downloads.sha256(release), release.stat().st_size, 'libduckdb')}), \
                    patch.object(duckdb, 'SOURCE_SHA256', downloads.sha256(source)), \
                    patch.object(duckdb, 'YYJSON_HEADER', json_header), \
                    patch.object(duckdb, 'native_target', return_value='test'), \
                    patch.object(duckdb.urllib.request, 'urlopen', side_effect=AssertionError('network forbidden')), \
                    patch.object(sys, 'argv', ['bootstrap_duckdb.py', '--cpp', '--destination', str(destination)]):
                duckdb.main()
            self.assertEqual((destination / 'libduckdb').read_bytes(), b'lib')
            self.assertEqual((destination / 'source/src/include/api.hpp').read_bytes(), b'cpp')

    def test_python_install_arguments_are_offline_and_hash_required(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            self.fixture(root)
            args = downloads.python_arguments(root)
            for option in ['--disable-pip-version-check', '--no-index', '--find-links', '--require-hashes']:
                self.assertIn(option, args)

    def test_custom_materials_directory_is_used_by_bootstrap_and_python(self):
        import bootstrap_hdfs_extension as writer
        with tempfile.TemporaryDirectory() as temp:
            base = Path(temp)
            project = base / 'project'
            project.mkdir()
            source, digest = self.fixture(base / 'materials')
            external = base / 'materials/downloads'
            with patch.dict('os.environ', {'LEMO_DOWNLOADS_DIR': str(external)}):
                with patch.object(writer, '__file__', str(project / 'scripts/bootstrap_hdfs_extension.py')), \
                        patch.object(writer.urllib.request, 'urlopen', side_effect=AssertionError('network forbidden')):
                    writer.download('https://example.invalid', project / '.deps/fixed.tar.gz', digest)
                self.assertEqual((project / '.deps/fixed.tar.gz').read_bytes(), source.read_bytes())
                self.assertIn(str(external.resolve() / 'python'), downloads.python_arguments(project))
                with self.assertRaisesRegex(downloads.DownloadError, 'read-only'):
                    downloads.copy_archive(project, source.name, digest, external / 'new.tar.gz')
                source.write_bytes(b'bad')
                with self.assertRaises(downloads.DownloadError):
                    downloads.archive(project, source.name, digest)
            with patch.dict('os.environ', {'LEMO_DOWNLOADS_DIR': str(base / 'missing')}):
                with self.assertRaisesRegex(downloads.DownloadError, 'manifest missing'):
                    downloads.manifest(project, required=False)

    def test_actual_repository_bundle_is_complete(self):
        with patch.dict(os.environ, {'LEMO_DOWNLOADS_DIR': self.selected_directory}):
            result = downloads.verify(ROOT)
        self.assertGreater(result['files'], 0)
        self.assertGreater(result['bytes'], 0)

    def test_nightly_cold_hdfspp_plan_reads_repository_archive_names(self):
        from types import SimpleNamespace
        import native_preflight
        import run_tests
        environment = SimpleNamespace(root=ROOT, hdfspp=Path('/fixture/sdk'),
                                      args=run_tests.parser().parse_args([]))
        result = native_preflight.inspect(environment, {'hdfspp'})
        self.assertEqual(result['errors'], [])
        self.assertIn(str(downloads.archive(ROOT, 'boost.tar.bz2')), result['components'][0]['source'])

    def test_hdfs_lockfile_crates_and_git_bundle_are_complete(self):
        import re
        import subprocess
        import tarfile
        records = {item['name']: item for item in downloads.manifest(ROOT)['files']}
        with tarfile.open(downloads.archive(ROOT, 'hdfs-extension.tar.gz')) as bundle:
            locks = [m for m in bundle if m.name.endswith('/hdfs-bridge/Cargo.lock')]
            self.assertEqual(len(locks), 1)
            lock = bundle.extractfile(locks[0]).read().decode()
        for block in lock.split('[[package]]')[1:]:
            if 'source = "registry+' not in block:
                continue
            fields = {key: re.search(r'^' + key + r' = "([^"\n]+)"', block, re.M).group(1)
                      for key in ('name', 'version', 'checksum')}
            name = fields['name'] + '-' + fields['version'] + '.crate'
            self.assertEqual(records[name]['sha256'], fields['checksum'])
        bundle = downloads.archive(ROOT, 'hdfs-native-8f0f6588.bundle')
        with tempfile.TemporaryDirectory() as temp:
            subprocess.run(['git', 'init', '--bare', '-q', temp], check=True)
            subprocess.run(['git', '-C', temp, 'bundle', 'verify', str(bundle)], check=True,
                           capture_output=True)
            subprocess.run(['git', '-C', temp, 'fetch', str(bundle),
                            '8f0f6588e54b97a37ff3a2d87a6027bb8f0aec72:refs/heads/lemo-pinned'], check=True,
                           capture_output=True)
            actual = subprocess.check_output(['git', '-C', temp, 'rev-parse', 'lemo-pinned'], text=True).strip()
            self.assertEqual(actual, '8f0f6588e54b97a37ff3a2d87a6027bb8f0aec72')

    def test_manifest_covers_bootstrap_pins_for_bundled_platforms(self):
        import bootstrap_duckdb as duckdb
        import bootstrap_duckdb_cancel as cancel
        import bootstrap_hdfspp as hdfspp
        import bootstrap_hdfs_extension as writer
        import bootstrap_iceberg as iceberg
        import bootstrap_pg as pg
        import bootstrap_duckdb_extensions as extensions
        records = {item['name']: item for item in downloads.manifest(ROOT)['files']}
        expected = {'v2.0.0-source.tar.gz': duckdb.SOURCE_SHA256,
                    'httpfs-source.tar.gz': cancel.HTTPFS_SHA256,
                    'postgresql-17.4.tar.bz2': pg.SHA256,
                    'hdfs-extension.tar.gz': writer.ARCHIVE_SHA,
                    'iceberg-cpp-source.tar.gz': iceberg.SHA256}
        for target in ['osx-universal', 'linux-amd64']:
            expected['duckdb-shared-libs-' + target + '.tar.gz'] = duckdb.ARTIFACTS[target][0]
        for pin in json.loads((ROOT / 'scripts/grpc-sources.json').read_text()):
            expected[pin['archive']] = pin['sha256']
        expected.update({name: pin for name, (_, pin) in hdfspp.PINS.items()})
        for triple, pins in writer.RUST.values():
            for name, pin in zip(['cargo', 'rustc', 'rust-std'], pins):
                expected[name + '-1.88.0-' + triple + '.tar.xz'] = pin
        for platform in ['osx_arm64', 'linux_amd64']:
            expected.update({'extensions/' + platform + '/' + name + '.gz': pin
                             for name, pin in extensions.PLATFORM_PINS[platform].items()})
        for name, pin in expected.items():
            self.assertIn(name, records)
            self.assertEqual(records[name]['sha256'], pin)
