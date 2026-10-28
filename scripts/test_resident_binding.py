#!/usr/bin/env python3
"""Focused checks for the resident fixture's process-free mapping setup."""
import unittest
from unittest.mock import patch
from test_pg_resident import bind_test_source


class BindingTest(unittest.TestCase):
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
        context,clients=self.invoke([([['CREATE FOREIGN TABLE "odd"."a" () SERVER cspark']],[]),([],[])])
        with context:
            bind_test_source('/unused','a',"source's",schema='odd"schema')
        self.assertEqual(len(clients),2)
        self.assertIn("'odd\"schema','a','source''s'",clients[0].sql[0])
        self.assertEqual(clients[1].sql[0],'BEGIN; CREATE SCHEMA IF NOT EXISTS "odd""schema"; CREATE FOREIGN TABLE "odd"."a" () SERVER cspark; COMMIT')
        self.assertTrue(all(c.socket.closed and c.socket.timeout==30 for c in clients))

    def test_source_error_does_not_execute_ddl(self):
        context,clients=self.invoke([([],[{'C':'42704'}])])
        with context,self.assertRaises(AssertionError):
            bind_test_source('/unused','items','missing')
        self.assertEqual(len(clients),1)
        self.assertTrue(clients[0].socket.closed)

    def test_ddl_error_closes_transaction_connection(self):
        context,clients=self.invoke([([['CREATE FOREIGN TABLE business.items () SERVER cspark']],[]),([],[{'C':'42P07'}])])
        with context,self.assertRaises(AssertionError):
            bind_test_source('/unused','items','items')
        self.assertTrue(all(c.socket.closed for c in clients))


if __name__=='__main__':
    unittest.main()
