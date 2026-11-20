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
            def __init__(self, path):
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


if __name__=='__main__':
    unittest.main()
