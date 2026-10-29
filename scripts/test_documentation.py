import tempfile
from pathlib import Path
import unittest

from check_documents import ROOT, anchors, check_documents


class DocumentationChecks(unittest.TestCase):
    def fixture(self, files):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        root = Path(tmp.name)
        for name, text in files.items():
            path = root / name
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text(text)
        return root

    def test_local_unicode_fragments_references_and_code_fences(self):
        root = self.fixture({
            'README.md': '[guide](docs/guide.md#regr_count与空值)\n[again][g]\n[g]: docs/guide.md#regr_count与空值-1\n```md\n[ignored](missing.md)\n```\n`[also ignored](missing.md)`',
            'docs/guide.md': '# REGR_COUNT与空值\n# REGR_COUNT与空值\n<a id="stable"></a>\n[explicit](#stable)\n[space](<other%20page.md>)\n',
            'docs/other page.md': '# Other\n'})
        result = check_documents(root, changed=[])
        self.assertEqual(result['errors'], [])
        self.assertIn('regr_count与空值-1', anchors((root / 'docs/guide.md').read_text()))

    def test_missing_target_and_fragment_fail_independently(self):
        root = self.fixture({'README.md': '[missing](absent.md)\n[bad](docs/guide.md#absent)',
                             'docs/guide.md': '# Present'})
        errors = check_documents(root, changed=[])['errors']
        self.assertEqual(len(errors), 2)
        self.assertTrue(any('missing target' in error for error in errors))
        self.assertTrue(any('missing anchor' in error for error in errors))

    def test_reference_definition_is_checked_without_network_requests(self):
        root = self.fixture({'README.md': '[external](https://example.invalid/path#missing)\n[local][x]\n[x]: docs/no.md'})
        errors = check_documents(root, changed=[])['errors']
        self.assertEqual(len(errors), 1)
        self.assertIn('docs/no.md', errors[0])

    def test_only_changed_current_orphans_and_process_text_warn(self):
        root = self.fixture({'README.md': '# Root', 'docs/orphan.md': '# Orphan\n本轮新增功能',
                             'docs/history/old.md': '# Old\n当前分支未合回main'})
        result = check_documents(root, changed=['docs/orphan.md', 'docs/history/old.md'])
        self.assertEqual(result['errors'], [])
        self.assertEqual(len(result['warnings']), 2)
        self.assertFalse(any('history' in warning for warning in result['warnings']))
        self.assertEqual(check_documents(root, changed=[])['warnings'], [])

    def test_duplicate_contract_paragraph_is_advisory(self):
        paragraph = 'This contract is maintained in exactly one owning document. ' * 4
        root = self.fixture({'README.md': '[a](docs/a.md) [b](docs/b.md)',
                             'docs/a.md': '# A\n\n' + paragraph, 'docs/b.md': '# B\n\n' + paragraph})
        result = check_documents(root, changed=['docs/a.md'])
        self.assertEqual(result['errors'], [])
        self.assertTrue(any('duplicated paragraph/ownership' in warning for warning in result['warnings']))

    def test_repository_documents(self):
        result = check_documents(ROOT)
        print('Documentation: %d Markdown files; %d errors; %d review hints' %
              (result['files'], len(result['errors']), len(result['warnings'])))
        for warning in result['warnings'][:6]:
            print('Review: ' + warning)
        self.assertEqual(result['errors'], [], '\n'.join(result['errors']))
