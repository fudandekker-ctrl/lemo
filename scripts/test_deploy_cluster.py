"""Deployment boundary fixtures: no SSH, Docker, services or dependency downloads."""
import copy
import io
import json
import os
from pathlib import Path
import platform
import subprocess
import sys
import tarfile
import tempfile
import unittest
from types import SimpleNamespace
from unittest.mock import patch

import deploy_cluster as deploy
import run_tests as runner

ROOT = Path(__file__).resolve().parents[1]


class DeploymentContracts(unittest.TestCase):
    def config(self):
        return deploy.load_config(ROOT / 'examples/deployment/cluster.json')

    def test_invalid_target_and_data_paths_rejected_before_ssh(self):
        base = self.config()
        for mutate in (lambda c: c.update(root='/'),
                       lambda c: c['nodes'][0].update(host='-oProxyCommand=bad'),
                       lambda c: c['nodes'][0].update(image='mutable:latest'),
                       lambda c: c.update(pg_port=c['master_port']),
                       lambda c: c.update(tables={'orders': [{'path': '/data/../x', 'sha256': '0' * 64}]})):
            config = copy.deepcopy(base); mutate(config)
            with tempfile.TemporaryDirectory() as tmp:
                path = Path(tmp) / 'config.json'; path.write_text(json.dumps(config))
                with self.assertRaises(ValueError):
                    deploy.load_config(path)

    def test_dynamic_dependency_closure_includes_libpq_and_ssl(self):
        found = deploy.libraries('libpq.so.5 => /pg/lib/libpq.so.5 (0x1)\n'
                                 'libssl.so.3 => /lib/libssl.so.3 (0x2)\n'
                                 'libc.so.6 => /lib/libc.so.6 (0x3)\n')
        self.assertEqual(set(found), {'libpq.so.5', 'libssl.so.3'})
        with self.assertRaisesRegex(ValueError, 'unresolved'):
            deploy.libraries('libpq.so.5 => not found')

    def test_unsafe_archive_and_corruption_are_rejected(self):
        for name, kind in [('../outside', tarfile.REGTYPE), ('link', tarfile.SYMTYPE)]:
            with tempfile.TemporaryDirectory() as tmp:
                root = Path(tmp); bundle = root / 'x.tar.gz'; target = root / 'target'; target.mkdir()
                with tarfile.open(bundle, 'w:gz') as archive:
                    item = tarfile.TarInfo(name); item.type = kind; item.size = 1 if kind == tarfile.REGTYPE else 0
                    item.linkname = '/outside'
                    archive.addfile(item, io.BytesIO(b'x') if item.size else None)
                with self.assertRaises(ValueError):
                    deploy.extract(bundle, target)
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp); (root / 'cspark').write_bytes(b'changed')
            manifest = {'files': {'cspark': '0' * 64}}
            (root / 'manifest.json').write_text(json.dumps(manifest))
            with self.assertRaisesRegex(ValueError, 'digest differs'):
                deploy.verify_files(root, manifest)

    def test_start_preserves_existing_state_without_launching(self):
        config = self.config()
        with tempfile.TemporaryDirectory() as tmp:
            config['root'] = tmp
            root = Path(tmp); (root / 'deployment.json').write_text(json.dumps(config))
            release = root / 'releases/a'; release.mkdir(parents=True)
            (release / 'manifest.json').write_text(json.dumps({'files': {}, 'machine': platform.machine()}))
            (root / 'state').mkdir(); (root / 'state/evidence').write_text('keep')
            with patch.object(deploy.subprocess, 'run', return_value=subprocess.CompletedProcess([], 1)), patch.object(deploy, 'command') as command:
                with self.assertRaisesRegex(ValueError, 'state already exists'):
                    deploy.node_action(config, config['nodes'][0], 'start', 'a')
                command.assert_not_called()
            self.assertEqual((root / 'state/evidence').read_text(), 'keep')

    def test_container_from_another_deployment_is_never_used(self):
        with patch.object(deploy, 'output', return_value=json.dumps([{'Config': {'Labels': {}}, 'Mounts': []}])):
            with self.assertRaisesRegex(ValueError, 'ownership'):
                deploy.owned_container(self.config(), 'control', Path('/srv/release'))

    def test_missing_libpq_fails_target_runtime_check(self):
        config = self.config()
        config['tables'] = {}
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp); config['root'] = tmp
            (root / 'deployment.json').write_text(json.dumps(config))
            release = root / 'releases/a'; (release / 'pg/install/bin').mkdir(parents=True)
            (release / 'bin').mkdir(); (release / 'lib').mkdir()
            (release / 'bin/cspark').write_bytes(bytes([127, 69, 76, 70]))
            (release / 'lib/cspark_pg.so').write_bytes(bytes([127, 69, 76, 70]))
            files = {str(p.relative_to(release)): deploy.digest(p) for p in release.rglob('*') if p.is_file()}
            (release / 'manifest.json').write_text(json.dumps({'files': files, 'machine': platform.machine()}))
            def execute_runtime(argv):
                code = argv[argv.index('-c') + 1].replace('/release', str(release))
                with patch.object(sys, 'argv', ['-c', str(os.getuid()), 'fixture', platform.machine(), '[]']), \
                     patch('pwd.getpwuid') as user, \
                     patch.object(subprocess, 'run', return_value=subprocess.CompletedProcess([], 0, 'libpq.so.5 => not found', '')):
                    user.return_value.pw_name = 'fixture'
                    exec(compile(code, '<runtime-check>', 'exec'), {})
            with patch.object(deploy, 'command', side_effect=execute_runtime):
                with self.assertRaisesRegex(AssertionError, 'libpq.so.5'):
                    deploy.node_action(config, config['nodes'][0], 'runtime', 'a')

    def test_deploy_checks_all_runtimes_before_any_start(self):
        config = self.config(); seen = []
        def remote(config, node, action, release):
            seen.append((action, node['host']))
            if action == 'runtime' and node['host'] == config['nodes'][1]['host']:
                raise ValueError('missing library')
        with tempfile.NamedTemporaryFile() as bundle, \
             patch.object(deploy, 'load_config', return_value=config), \
             patch.object(deploy, 'stage'), patch.object(deploy, 'remote', side_effect=remote), \
             patch.object(sys, 'argv', ['deploy_cluster.py', 'deploy', '--config', 'unused', '--bundle', bundle.name]):
            with self.assertRaisesRegex(ValueError, 'missing library'):
                deploy.main()
        self.assertFalse(any(action == 'start' for action, _ in seen))

    def test_prepare_uses_native_runner_without_python_test_dependencies(self):
        with patch.object(deploy.platform, 'system', return_value='Linux'), patch.object(deploy, 'command') as invoke:
            deploy.prepare(SimpleNamespace(source=ROOT, build=Path('build'), pg_deps=ROOT / '.deps/pg',
                                           duckdb_root=ROOT / '.deps/duckdb', build_jobs=2))
        self.assertEqual(invoke.call_count, 2)
        commands, _ = runner.source_tests(ROOT)
        for call in invoke.call_args_list:
            args = runner.parser().parse_args(call.args[0][2:])
            self.assertEqual(args.prepare_target, ['cspark', 'cspark_pg'])
            self.assertEqual(runner.features_for({'main': args.tests, 'metadata': [], 'auxiliary': []},
                                                 commands, args.prepare_target), {'native'})
        self.assertIn('deployment', runner.AUXILIARY)

    def test_prepare_target_records_module_digest(self):
        # A real isolated CMake fixture exercises build/registration/receipt plumbing.
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp); (root / 'cmake').mkdir(); (root / 'scripts').mkdir()
            (root / 'tests').mkdir()
            (root / 'tests/ok.c').write_text('int main(void) { return 0; }\n')
            (root / 'CMakeLists.txt').write_text('cmake_minimum_required(VERSION 3.21)\nproject(fixture C)\nenable_testing()\nadd_executable(cspark tests/ok.c)\nadd_library(cspark_pg MODULE tests/ok.c)\nset_target_properties(cspark_pg PROPERTIES PREFIX "" SUFFIX ".so")\nadd_test(NAME worker_resources COMMAND $<TARGET_FILE:cspark>)\nset_tests_properties(worker_resources PROPERTIES LABELS "it;worker")\n')
            args = runner.parser().parse_args(['--tests', 'worker_resources', '--prepare-target', 'cspark_pg', '--prepare-only', '--jobs', '1', '--build-jobs', '1'])
            instance = runner.Runner(root, args)
            instance.report['layers'] = {'worker_resources': 'it'}
            instance.output = root / 'runs/report'; instance.output.mkdir(parents=True)
            class Environment:
                metadata = root / '.deps/metadata'
                def cmake_arguments(self, features): return []
                def identity(self, features): return {}
            commands = {'worker_resources': '$<TARGET_FILE:cspark>'}
            instance.prepare_build(Environment(), {'native'}, commands, {'main': ['worker_resources'], 'metadata': []}, prepare=True)
            receipt = json.loads((root / 'build/test-runner/test-runner.json').read_text())
            self.assertIn(str((root / 'build/test-runner/cspark_pg.so').resolve()), receipt['artifacts_sha256'])


if __name__ == '__main__':
    unittest.main()
