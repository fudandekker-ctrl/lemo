import tempfile
import subprocess
import os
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

    def track(self, root, *names):
        subprocess.run(['git', '-C', str(root), 'init', '--quiet'], check=True)
        subprocess.run(['git', '-C', str(root), 'add', '--', *names], check=True)

    def test_existing_ignored_and_untracked_targets_are_not_deliverable(self):
        root = self.fixture({'README.md': '[report](runs/report.json)\n[other](untracked.txt)\n[good](tracked.txt)',
            '.gitignore': 'runs/\n', 'runs/report.json': '{}', 'untracked.txt': 'local', 'tracked.txt': 'delivered'})
        self.track(root, 'README.md', '.gitignore', 'tracked.txt')
        errors = check_documents(root, changed=[])['errors']
        self.assertEqual(len(errors), 2)
        self.assertTrue(all('target not delivered by Git' in e for e in errors))
        self.assertTrue(any('runs/report.json' in e for e in errors))
        self.assertTrue(any('untracked.txt' in e for e in errors))
        # An explicitly archived file is deliverable even under an ignore rule.
        subprocess.run(['git', '-C', str(root), 'add', '--force', 'runs/report.json'], check=True)
        self.assertEqual(len(check_documents(root, changed=[])['errors']), 1)

    def test_tracked_archive_and_directory_are_allowed_but_local_directory_is_not(self):
        root = self.fixture({'README.md': '[archive](evidence/report.json) [dir](evidence/) [local](runs/)',
            'evidence/report.json': '{}', 'runs/local.json': '{}'})
        self.track(root, 'README.md', 'evidence/report.json')
        errors = check_documents(root, changed=[])['errors']
        self.assertEqual(len(errors), 1)
        self.assertIn('target not delivered by Git: runs/', errors[0])

    def test_git_check_handles_encoded_paths_references_and_code_examples(self):
        root = self.fixture({'README.md': '[good](docs/a%20b.md#heading)\n[bad][r]\n[r]: runs/report.json\n'
            '`[example](runs/example.json)`\n```md\n[example](runs/example.json)\n```',
            'docs/a b.md': '# Heading', 'runs/report.json': '{}'})
        self.track(root, 'README.md', 'docs/a b.md')
        errors = check_documents(root, changed=[])['errors']
        self.assertTrue(errors)
        self.assertTrue(all('target not delivered by Git: runs/report.json' in e for e in errors))

    def test_untracked_file_cannot_impersonate_a_tracked_directory(self):
        root = self.fixture({'README.md': '[evidence](evidence)', 'evidence/report.json': '{}'})
        self.track(root, 'README.md', 'evidence/report.json')
        (root / 'evidence/report.json').unlink()
        (root / 'evidence').rmdir()
        (root / 'evidence').write_text('local replacement, absent from the Git index')
        errors = check_documents(root, changed=[])['errors']
        self.assertEqual(len(errors), 1)
        self.assertIn('target not delivered by Git: evidence', errors[0])

    def test_existing_target_outside_repository_is_rejected(self):
        root = self.fixture({'README.md': '[external local file](../outside.txt)'})
        with tempfile.TemporaryDirectory() as temporary:
            outside = Path(temporary) / 'outside.txt'; outside.write_text('not delivered')
            relative = os.path.relpath(outside.resolve(), root.resolve())
            (root / 'README.md').write_text('[external local file](' + relative + ')')
            self.track(root, 'README.md')
            errors = check_documents(root, changed=[])['errors']
            self.assertEqual(len(errors), 1)
            self.assertIn('target not delivered by Git', errors[0])

    def test_file_url_does_not_bypass_local_delivery_checks(self):
        root = self.fixture({'README.md': '', '.gitignore': 'runs/\n', 'runs/report.json': '{}'})
        local = (root / 'runs/report.json').resolve().as_uri()
        (root / 'README.md').write_text('[local](' + local + ') [external](https://example.invalid/report.json)')
        self.track(root, 'README.md', '.gitignore')
        errors = check_documents(root, changed=[])['errors']
        self.assertEqual(len(errors), 1)
        self.assertIn('non-portable local file URL', errors[0])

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
