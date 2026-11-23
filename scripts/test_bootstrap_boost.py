"""Offline provenance and extraction contracts for pinned Boost headers."""
import base64
import io
import json
from pathlib import Path
import subprocess
import tarfile
import tempfile
import unittest
from unittest.mock import patch

import bootstrap_boost as boost


class Contracts(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory(prefix='cspark-boost-contract-')
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        (self.root / 'scripts').mkdir()
        for name in boost.SOURCES:
            (self.root / name).write_bytes((boost.ROOT / name).read_bytes())
        self.destination = self.root / '.deps/headers'
        self.cache = self.root / '.deps/downloads'
        self.objects = {'include/boost/multiprecision/cpp_int.hpp': b'integer header',
                        'include/boost/config.hpp': b'configuration header',
                        'LICENSE_1_0.txt': b'Boost license'}
        self.modules = []
        for index, (name, path) in enumerate(zip(('multiprecision', 'config', 'boost'), self.objects)):
            data = self.objects[path]
            self.modules.append({'repository': 'boostorg/' + name, 'commit': str(index + 1) * 40,
                                 'files': [{'path': path, 'size': len(data), 'git_blob': boost.git_blob(data)}]})
        self.write_manifest()

    def write_manifest(self):
        (self.root / 'scripts/boost-headers.json').write_text(json.dumps({'version': boost.VERSION, 'modules': self.modules}))

    def fetch(self, url, target):
        path = url.split('/', 6)[-1]
        temporary = target.with_suffix('.partial')
        temporary.write_bytes(self.objects[path])
        return temporary

    def install(self, fetch=None):
        boost.install(self.root, self.destination, self.cache, fetch or self.fetch)

    def test_actual_pin_and_complete_header_manifest(self):
        value = boost.manifest(boost.ROOT)
        modules = value['modules']
        self.assertEqual([m['commit'] for m in modules], [
            'de3aded8632e0ef0f17dcaf274f5699a25139738',
            'cbeca533d2113efbcffa84326111ad15a6a1f57a',
            'ad09f667e61e18f5c31590941e748ac38e5a81bf'])
        self.assertEqual(sum(len(m['files']) for m in modules), 183)
        self.assertTrue(all(m['tag'] == 'boost-1.84.0' for m in modules))
        self.assertEqual(modules[2]['files'][0]['git_blob'], '36b7cd93cdfbac762f5be4c6ce276df2ea6305c2')

    def test_install_reuse_and_dirty_destination_preserved(self):
        self.install()
        self.assertTrue(boost.verified(self.root, self.destination))
        self.install(lambda *_: self.fail('verified SDK must not download'))
        path = self.destination / 'include/boost/config.hpp'
        path.write_text('preserve dirty evidence')
        self.assertFalse(boost.verified(self.root, self.destination))
        with self.assertRaisesRegex(RuntimeError, 'Preserving unverified'):
            self.install()
        self.assertEqual(path.read_text(), 'preserve dirty evidence')

    def test_wrong_blob_never_published(self):
        def wrong(url, target):
            result = self.fetch(url, target)
            result.write_bytes(b'incorrect')
            return result
        with self.assertRaisesRegex(RuntimeError, 'checksum mismatch'):
            self.install(wrong)
        self.assertFalse(self.destination.exists())
        self.assertEqual(list(self.destination.parent.glob('*.preparing-*')), [])

    def test_recipe_manifest_and_unrecorded_output_invalidate(self):
        self.install()
        recipe = self.root / boost.SOURCES[0]
        original = recipe.read_bytes()
        recipe.write_bytes(original + b'\n# changed')
        self.assertFalse(boost.verified(self.root, self.destination))
        recipe.write_bytes(original)
        extra = self.destination / 'include/boost/extra.hpp'
        extra.write_text('unrecorded')
        self.assertFalse(boost.verified(self.root, self.destination))
        extra.unlink()
        extra.symlink_to(self.destination / 'include/boost/config.hpp')
        self.assertFalse(boost.verified(self.root, self.destination))
        extra.unlink()
        self.modules[0]['files'][0]['git_blob'] = '0' * 40
        self.write_manifest()
        self.assertFalse(boost.verified(self.root, self.destination))

    def test_unsafe_manifest_rejected(self):
        for path in ('../escape', '/escape', 'include/boost/../../escape'):
            self.modules[0]['files'][0]['path'] = path
            self.write_manifest()
            with self.assertRaisesRegex(RuntimeError, 'Unsafe'):
                self.install()
            self.assertFalse(self.destination.exists())

    def test_archive_supplies_only_verified_regular_objects(self):
        module = self.modules[0]
        archive = self.cache / ('multiprecision-' + module['commit'] + '.tar.gz')
        archive.parent.mkdir(parents=True)
        path = module['files'][0]['path']
        with tarfile.open(archive, 'w:gz') as stream:
            member = tarfile.TarInfo('upstream/' + path)
            member.size = len(self.objects[path])
            stream.addfile(member, io.BytesIO(self.objects[path]))
        fetched = []
        def remaining(url, target):
            fetched.append(url)
            return self.fetch(url, target)
        self.install(remaining)
        self.assertEqual(len(fetched), 2)
        self.assertFalse(any('multiprecision' in url for url in fetched))
        self.assertTrue(boost.verified(self.root, self.destination))

    def test_selected_archive_symlink_rejected(self):
        module = self.modules[0]
        archive = self.cache / ('multiprecision-' + module['commit'] + '.tar.gz')
        archive.parent.mkdir(parents=True)
        with tarfile.open(archive, 'w:gz') as stream:
            member = tarfile.TarInfo('upstream/' + module['files'][0]['path'])
            member.type = tarfile.SYMTYPE
            member.linkname = '/outside'
            stream.addfile(member)
        with self.assertRaisesRegex(RuntimeError, 'regular files'):
            self.install()
        self.assertFalse(self.destination.exists())

    def test_raw_failure_uses_official_api_without_relaxing_tls(self):
        calls = []
        target = self.root / 'download'
        def run(command, check):
            calls.append(command)
            if len(calls) == 1:
                raise subprocess.CalledProcessError(22, command)
            Path(command[command.index('--output') + 1]).write_text(json.dumps({
                'encoding': 'base64', 'type': 'file', 'content': base64.b64encode(b'object').decode()}))
        with patch.object(boost.shutil, 'which', return_value='/usr/bin/curl'), patch.object(boost.subprocess, 'run', side_effect=run):
            result = boost.download('https://raw.githubusercontent.com/boostorg/config/' + '1' * 40 + '/include/boost/config.hpp', target)
        self.assertEqual(result.read_bytes(), b'object')
        self.assertIn('https://api.github.com/repos/boostorg/config/contents/include/boost/config.hpp?ref=' + '1' * 40, calls[1])
        self.assertTrue(all('-k' not in c and '--insecure' not in c for c in calls))


if __name__ == '__main__':
    unittest.main()
