"""Direct contracts for PG frontend deployment and binding helpers; no PG process."""
import argparse
import copy
import importlib.util
import json
import os
from pathlib import Path
from types import SimpleNamespace
import tempfile
import unittest
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[1]


def load_module(name, filename):
    spec = importlib.util.spec_from_file_location(name, ROOT / filename)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


frontend = load_module('pg_frontend_contract_subject', 'modules/frontend/postgres/runtime/pg_frontend.py')
binding = load_module('pg_binding_contract_subject', 'modules/frontend/postgres/runtime/catalog_binding.py')


class PgFrontendContracts(unittest.TestCase):
    def test_supervised_start_refuses_an_existing_postmaster_even_before_bootstrap(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory).resolve()
            conf = root / 'conf'
            conf.mkdir()
            (conf / 'pg-password').write_bytes(b'test-only')
            (conf / 'pg-password').chmod(0o600)
            (conf / 'frontend.json').write_text(json.dumps(dict(
                version=1, portal_abi=2, socket=str(root / 'tmp/socket'), managed_socket=True,
                port=5432, install='unused')))
            with patch.object(frontend.subprocess, 'run', return_value=SimpleNamespace(returncode=0)) as run:
                with self.assertRaisesRegex(RuntimeError, 'cannot take over'):
                    frontend.main(['start', str(root)], supervise=self.fail)
                self.assertEqual(run.call_count, 1)
                self.assertEqual(run.call_args.args[0][-1], 'status')

    def test_supervised_start_timeout_stops_only_its_new_postmaster(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory).resolve()
            conf = root / 'conf'
            conf.mkdir()
            (conf / 'pg-password').write_bytes(b'test-only')
            (conf / 'pg-password').chmod(0o600)
            (conf / 'frontend.json').write_text(json.dumps(dict(
                version=1, portal_abi=2, socket=str(root / 'tmp/socket'), managed_socket=True,
                port=5432, install='unused')))
            def start_or_stop(argv):
                if argv[-1] == 'start':
                    (root / 'tmp/data/postmaster.pid').write_text('123\n')
                    raise RuntimeError('pg_ctl timeout')
            def rebuild(runtime, config, guard):
                (runtime / 'data').mkdir()
            with patch.object(frontend.subprocess, 'run', side_effect=[
                    SimpleNamespace(returncode=4), SimpleNamespace(returncode=0)]) as probe, \
                 patch.object(frontend, 'rebuild_cluster', side_effect=rebuild), \
                 patch.object(frontend, 'command', side_effect=start_or_stop) as command:
                with self.assertRaisesRegex(RuntimeError, 'pg_ctl timeout'):
                    frontend.main(['start', str(root)], supervise=self.fail)
                self.assertEqual(probe.call_count, 2)
                self.assertEqual([call.args[0][-1] for call in command.call_args_list], ['start', 'stop'])
                self.assertEqual(command.call_args.args[0][2], root / 'tmp/data')

    def test_sql_quoting_keeps_literal_and_identifier_domains(self):
        self.assertEqual(frontend.literal("a'b"), "'a''b'")
        self.assertEqual(frontend.identifier('a"b'), '"a""b"')
        self.assertEqual(frontend.literal(''), "''")
        self.assertEqual(frontend.identifier(''), '""')

    def test_network_parser_accepts_explicit_networks_and_rejects_hosts_with_bits(self):
        for value in ('samehost', 'samenet', '127.0.0.1/32', '::1/128'):
            with self.subTest(value=value):
                self.assertEqual(frontend.host_network(value), value)
        for value in ('127.0.0.1/24', 'anywhere', '10.0.0.0/99'):
            with self.subTest(value=value), self.assertRaises(argparse.ArgumentTypeError):
                frontend.host_network(value)

    def test_password_file_is_single_line_and_does_not_mutate_environment(self):
        with tempfile.TemporaryDirectory() as directory:
            password = Path(directory) / 'password'
            args = SimpleNamespace(password_file=password)
            with patch.dict(os.environ, {'PGPASSWORD': 'original'}):
                password.write_text("secret's\r\n")
                self.assertEqual(frontend.password_environment(args)['PGPASSWORD'], "secret's")
                self.assertEqual(os.environ['PGPASSWORD'], 'original')
                password.write_text(' keep spaces \n')
                self.assertEqual(frontend.password_environment(args)['PGPASSWORD'], ' keep spaces ')
                for text in ('', '\n', '  \t\n', 'first\nsecond', 'first\rsecond'):
                    password.write_text(text)
                    with self.subTest(text=text), self.assertRaisesRegex(ValueError, 'one nonempty line'):
                        frontend.password_environment(args)
                self.assertEqual(frontend.password_environment(SimpleNamespace(password_file=None))['PGPASSWORD'], 'original')

    def test_deployment_metadata_version_and_portal_abi_are_separate(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            for config, message in (({'version': 2, 'portal_abi': 2}, 'unsupported'),
                                    ({'version': 1, 'portal_abi': 1}, 'Old execution-path'),
                                    ({'version': 1}, 'Old execution-path')):
                (root/'conf').mkdir(exist_ok=True)
                (root / 'conf/frontend.json').write_text(json.dumps(config))
                with self.subTest(config=config), self.assertRaisesRegex(ValueError, message):
                    frontend.load(root)
            config = {'version': 1, 'portal_abi': 2, 'socket': '/tmp/owned-pg'}
            (root / 'conf/frontend.json').write_text(json.dumps(config))
            self.assertEqual(frontend.load(root), config)

    def test_socket_limit_counts_encoded_path_and_port(self):
        frontend.check_socket_path('/state/instances/frontend/tmp/socket', 5432)
        with self.assertRaisesRegex(ValueError, 'frontend-pg-socket-directory'):
            frontend.check_socket_path('/'+'测'*32, 65535)

    def test_preflight_rejects_existing_root_and_foreign_socket_without_creation(self):
        with tempfile.TemporaryDirectory() as directory:
            parent = Path(directory)
            root, socket = parent / 'frontend', parent / 'socket'
            with patch.object(frontend, 'require_unprivileged_user'):
                frontend.preflight_init(root, socket)
                self.assertFalse(root.exists())
                self.assertFalse(socket.exists())
                root.mkdir()
                with self.assertRaisesRegex(ValueError, 'already exists'):
                    frontend.preflight_init(root, socket)
                root.rmdir()
                socket.write_text('not a directory')
                with self.assertRaisesRegex(ValueError, 'owned by the current OS user'):
                    frontend.preflight_init(root, socket)
                self.assertEqual(socket.read_text(), 'not a directory')


class PgBindingContracts(unittest.TestCase):
    @staticmethod
    def mapping():
        return {'fields': [{'field_id': 42, 'name': 'id', 'type': 'int64', 'nullable': False}]}

    def test_mapping_field_domains_and_uniqueness(self):
        mapping = self.mapping()
        self.assertIs(binding.validate_mapping(mapping), mapping)
        for change in ({'field_id': 0}, {'field_id': True}, {'field_id': 2**32},
                       {'name': ''}, {'name': 'bad\0name'}, {'name': '界' * 22},
                       {'type': 'unknown'}, {'nullable': 1}):
            invalid = copy.deepcopy(mapping)
            invalid['fields'][0].update(change)
            with self.subTest(change=change), self.assertRaisesRegex(ValueError, 'invalid source field'):
                binding.validate_mapping(invalid)
        for field in ({'field_id': 42, 'name': 'other', 'type': 'text', 'nullable': True},
                      {'field_id': 99, 'name': 'id', 'type': 'text', 'nullable': True}):
            invalid = copy.deepcopy(mapping)
            invalid['fields'].append(field)
            with self.subTest(field=field), self.assertRaisesRegex(ValueError, 'invalid source field'):
                binding.validate_mapping(invalid)
        for fields in ([], 'not a list', mapping['fields'] * 1601):
            with self.subTest(size=len(fields)), self.assertRaisesRegex(ValueError, 'invalid field count'):
                binding.validate_mapping({'fields': fields})

    def test_resolve_rejects_configuration_and_names_before_external_access(self):
        config = {'version': 1, 'mounts': {'cat': {'kind': 'internal', 'endpoint': 'unused'}}}
        with patch.object(binding, 'internal_binding') as internal, patch.object(binding, 'external_binding') as external:
            for invalid in ({'version': 2, 'mounts': {}}, {'version': True, 'mounts': {}},
                            {'version': 1, 'mounts': {}, 'extra': True}):
                with self.subTest(config=invalid), self.assertRaisesRegex(ValueError, 'mount configuration'):
                    binding.resolve(invalid, 'cat.ns.table', Path('unused'), Path('unused'))
            for source in ('cat.ns', 'cat..table', 'cat.ns.bad\nname', 'cat.ns.bad=name'):
                with self.subTest(source=source), self.assertRaises(ValueError):
                    binding.resolve(config, source, Path('unused'), Path('unused'))
            internal.assert_not_called()
            external.assert_not_called()

    def test_internal_resolve_preserves_canonical_identity_and_mapping(self):
        config = {'version': 1, 'mounts': {'cat': {'kind': 'internal', 'endpoint': 'catalog:123', 'storage': 's3'}}}
        fields = self.mapping()['fields']
        snapshot = {'table_id': 'stable-table', 'snapshot_id': 7}
        with patch.object(binding, 'internal_binding', return_value=(snapshot, fields)) as internal:
            result = binding.resolve(config, 'cat.ns.orders', Path('lemo'), Path('extensions'))
        internal.assert_called_once_with(Path('lemo'), 'catalog:123', 'ns.orders', 's3', Path('extensions'), 'cat.ns.orders')
        self.assertEqual(result['source'], 'cat.ns.orders')
        self.assertEqual(result['catalog_table'], 'ns.orders')
        self.assertEqual(result['catalog_endpoint'], 'catalog:123')
        self.assertEqual(result['mapping']['pg_schema'], 'cat.ns')
        self.assertEqual(result['mapping']['pg_relation'], 'orders')
        self.assertEqual(result['snapshot'], snapshot)

    def test_external_revision_and_storage_are_validated_before_resolution(self):
        mount = {'kind': 'iceberg', 'revision': 1}
        with patch.object(binding, 'external_binding', return_value=({}, self.mapping()['fields'])) as external:
            for revision in (0, -1, True, 2**63):
                config = {'version': 1, 'mounts': {'cat': dict(mount, revision=revision)}}
                with self.subTest(revision=revision), self.assertRaisesRegex(ValueError, 'revision must be positive'):
                    binding.resolve(config, 'cat.ns.orders', Path('unused'), Path('unused'))
            external.assert_not_called()
            config = {'version': 1, 'mounts': {'cat': dict(mount, storage='unsupported')}}
            with self.assertRaisesRegex(ValueError, 'unsupported storage'):
                binding.resolve(config, 'cat.ns.orders', Path('unused'), Path('unused'))
            external.assert_not_called()
            config['mounts']['cat'] = mount
            result = binding.resolve(config, 'cat.ns.orders', Path('unused'), Path('unused'))
            external.assert_called_once_with(mount, 'ns.orders')
            self.assertIsNone(result['catalog_endpoint'])
            self.assertIsNone(result['catalog_table'])


if __name__ == '__main__':
    unittest.main()
