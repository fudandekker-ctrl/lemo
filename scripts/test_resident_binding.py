#!/usr/bin/env python3
"""Focused checks for the resident fixture's process-free mapping setup."""
import unittest
import os
from pathlib import Path
import subprocess
import sys
import tempfile
from unittest.mock import patch
from test_pg_resident import bind_test_source


class BindingTest(unittest.TestCase):
    def test_import_without_generated_rpc_messages(self):
        with tempfile.TemporaryDirectory() as directory:
            env = dict(os.environ, LEMO_RPC_PYTHON_MODULE_DIRECTORY=str(Path(directory) / 'unbuilt/generated'),
                       PYTHONPATH=str(Path(__file__).resolve().parent))
            result = subprocess.run([sys.executable, '-c',
                "import sys; import test_pg_resident; assert 'transport_pb2' not in sys.modules"],
                cwd=directory, env=env, capture_output=True, text=True, timeout=30)
            self.assertEqual(result.returncode, 0, result.stdout + result.stderr)

    def invoke(self, replies):
        clients=[]

        class Socket:
            def settimeout(self, value):
                self.timeout=value

            def close(self):
                self.closed=True

        class Client:
            def __init__(self, path, **kwargs):
                self.socket=Socket();self.sql=[];clients.append(self)

            def query(self, sql):
                self.sql.append(sql)
                rows,errors=replies.pop(0)
                return rows,errors,None,b'Z'

        return patch('test_pg_resident.Client',Client),clients

    def test_fresh_connections_and_quoted_identity(self):
        context,clients=self.invoke([([['CREATE FOREIGN TABLE "odd"."a" () SERVER lemo']],[]),([],[])])
        with context:
            bind_test_source('/unused','a',"source's",schema='odd"schema')
        self.assertEqual(len(clients),2)
        self.assertIn("'odd\"schema','a','source''s'",clients[0].sql[0])
        self.assertEqual(clients[1].sql[0],'BEGIN; CREATE SCHEMA IF NOT EXISTS "odd""schema"; CREATE FOREIGN TABLE "odd"."a" () SERVER lemo; COMMIT')
        self.assertTrue(all(c.socket.closed and c.socket.timeout==30 for c in clients))

    def test_source_error_does_not_execute_ddl(self):
        context,clients=self.invoke([([],[{'C':'42704'}])])
        with context,self.assertRaises(AssertionError):
            bind_test_source('/unused','items','missing')
        self.assertEqual(len(clients),1)
        self.assertTrue(clients[0].socket.closed)

    def test_ddl_error_closes_transaction_connection(self):
        context,clients=self.invoke([([['CREATE FOREIGN TABLE business.items () SERVER lemo']],[]),([],[{'C':'42P07'}])])
        with context,self.assertRaises(AssertionError):
            bind_test_source('/unused','items','items')
        self.assertTrue(all(c.socket.closed for c in clients))

    def test_handshake_timeout_closes_socket(self):
        from test_pg_custom_scan import Client
        from unittest.mock import Mock
        channel=Mock()
        channel.recv.side_effect=TimeoutError('handshake stalled')
        with patch('test_pg_custom_scan.socket.socket', return_value=channel), \
             patch('test_pg_custom_scan.time.monotonic', return_value=10):
            with self.assertRaises(TimeoutError):
                Client('/unused', deadline=55)
        self.assertEqual(channel.method_calls[0][0], 'settimeout')
        channel.settimeout.assert_called_with(45)
        channel.close.assert_called_once()

    def test_handshake_reads_use_remaining_deadline(self):
        from test_pg_custom_scan import Client
        from unittest.mock import Mock
        channel=Mock()
        channel.recv.return_value=b'Z'
        with patch('test_pg_custom_scan.socket.socket', return_value=channel), \
             patch('test_pg_custom_scan.time.monotonic', side_effect=[0, 1, 2, 46]):
            with self.assertRaises(TimeoutError):
                Client('/unused', deadline=45)
        self.assertEqual([c.args[0] for c in channel.settimeout.call_args_list], [45, 44, 43])
        channel.recv.assert_called_once()
        channel.close.assert_called_once()

    def test_only_explicit_metadata_busy_retries_then_executes_ddl_once(self):
        busy = {'C': '08006', 'M': 'lemo: metadata planning registry busy; retry'}
        context, clients = self.invoke([([], [busy]), ([['CREATE FOREIGN TABLE business.items () SERVER lemo']], []), ([], [])])
        with context, patch('test_pg_resident.time.sleep'):
            bind_test_source('/unused', 'items', 'items', retry_metadata_busy=True, timeout=45)
        self.assertEqual(len(clients), 3)
        self.assertTrue(all(c.sql[0].startswith('SELECT pg_catalog.lemo_source_ddl') for c in clients[:2]))
        self.assertTrue(clients[2].sql[0].startswith('BEGIN;'))
        self.assertTrue(all(c.socket.closed for c in clients))
        self.assertTrue(all(0 < c.socket.timeout <= 45 for c in clients))

    def test_busy_retry_is_opt_in_and_does_not_retry_other_errors(self):
        busy = {'C': '08006', 'M': 'lemo: metadata planning registry busy; retry'}
        for enabled, error in ((False, busy), (True, {'C': '08006', 'M': 'connection lost'}),
                               (True, {'C': 'XX000', 'M': busy['M']})):
            context, clients = self.invoke([([], [error])])
            with self.subTest(enabled=enabled, error=error), context, self.assertRaises(AssertionError):
                bind_test_source('/unused', 'items', 'items', retry_metadata_busy=enabled)
            self.assertEqual(len(clients), 1)
            self.assertTrue(clients[0].socket.closed)

    def test_ddl_busy_is_not_replayed(self):
        busy = {'C': '08006', 'M': 'lemo: metadata planning registry busy; retry'}
        context, clients = self.invoke([([['CREATE FOREIGN TABLE business.items () SERVER lemo']], []), ([], [busy])])
        with context, self.assertRaises(AssertionError):
            bind_test_source('/unused', 'items', 'items', retry_metadata_busy=True)
        self.assertEqual(len(clients), 2)
        self.assertTrue(all(c.socket.closed for c in clients))

    def test_retry_and_ddl_share_one_deadline(self):
        busy = {'C': '08006', 'M': 'lemo: metadata planning registry busy; retry'}
        context, clients = self.invoke([([], [busy]), ([['CREATE FOREIGN TABLE business.items () SERVER lemo']], [])])
        with context, patch('test_pg_resident.time.monotonic', side_effect=[0, 0, 1, 2, 46]), \
             patch('test_pg_resident.time.sleep'), self.assertRaises(TimeoutError):
            bind_test_source('/unused', 'items', 'items', retry_metadata_busy=True, timeout=45)
        self.assertEqual(len(clients), 2)
        self.assertTrue(all(c.socket.closed for c in clients))


if __name__=='__main__':
    unittest.main()
