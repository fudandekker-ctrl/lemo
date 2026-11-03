#!/usr/bin/env python3
"""Compatibility and precision checks for the console's diagnostic contracts."""
import json
from pathlib import Path
import sys
import tempfile
import threading
import unittest
from unittest.mock import Mock, patch
from types import SimpleNamespace as Record
ROOT=Path(__file__).resolve().parents[1]
sys.path.insert(0,str(ROOT/'tools/console'))
from diagnostics import attempts,parse_plan
from resident import Catalog,Tokens,process_info
from server import Console


class DiagnosticContracts(unittest.TestCase):
    def test_completion_waits_for_execution_association(self):
        for failed in (False,True):
            with self.subTest(failed=failed),tempfile.TemporaryDirectory() as directory:
                console=Console.__new__(Console)
                console.closed=threading.Event();console.lock=threading.RLock()
                console.gate=threading.Semaphore(1);console.cancels={};console.config={}
                connection=Mock();connection.pid=123;connection.query.return_value=[['plan']]
                connection.execute.return_value=iter([([{'name':'n'}],[['1']])])
                if failed:connection.execute.side_effect=RuntimeError('query failed')
                console.pg=Mock();console.pg.connect.return_value=connection
                job={'id':'job','sql':'SELECT 1','mode':'execute','partitions':2,
                     'folder':Path(directory),'status':'queued','execution_id':None}
                def associate(current):
                    self.assertEqual(current['status'],'running')
                    current['execution_id']='pg-123-query'
                console._associate=associate
                def publish(current,**values):
                    if values.get('status') in ('succeeded','failed'):
                        self.assertEqual(current['execution_id'],'pg-123-query')
                        connection.close.assert_called_once()
                    current.update(values)
                console._set=publish
                console._run(job)
                self.assertEqual(job['status'],'failed' if failed else 'succeeded')

    def test_json_event_round_trip_and_truncated_tail(self):
        event = dict(log_version=1, event='attempt_state', query_id='q',
                     task='stage-1-task-2-attempt-3', stage_id=1, task_id=2, attempt_id=3,
                     worker='w:1', state='failed', message='error\n"中文"', stage_round=4,
                     started_ms=1000, finished_ms=1050, duration_ns=50000001)
        text = json.dumps(event, ensure_ascii=False)
        rows = attempts('{broken tail\n' + text)
        self.assertEqual(len(rows), 1)
        self.assertEqual(rows[0]['detail'], event['message'])
        self.assertEqual(rows[0]['stage_round'], 4)
        self.assertEqual(rows[0]['duration_ns'], '50000001')
        self.assertEqual(attempts(text.replace('50000001', '-1')), [])
        self.assertEqual(attempts(text.replace('"log_version": 1', '"log_version": 2')), [])
        self.assertEqual(attempts('{"event":"dispatch","log_version":1}'), [])

    def test_query_identity_separates_same_task_and_round(self):
        def event(query,request,session='master'):
            return json.dumps(dict(master_session=session,log_version=1,event='attempt_state',query_id=query,request_id=request,
                task='stage-0-task-0-attempt-0',stage_id=0,task_id=0,attempt_id=0,stage_round=1,
                worker='w:1',incarnation='inc',registration='reg',worker_id='worker',state='selected',message=''))
        measured='"stage-0-task-0-attempt-0" 1 CSPARK_ATTEMPT_TIMINGS 1 1 1000 1001 1000000 0 1000000 0'
        rows=attempts(event('q1','r1')+'\n'+event('q2','r2'),task_timings=measured)
        self.assertEqual({(row['query_id'],row['request_id']) for row in rows},{('q1','r1'),('q2','r2')})
        self.assertTrue(all(row['task_id']==0 and row['registration']=='reg' for row in rows))
        self.assertTrue(all(row['clock_source']=='unknown' for row in rows))
        rebooted=attempts(event('q','same','boot-one')+'\n'+event('q','same','boot-two'))
        self.assertEqual({row['master_session'] for row in rebooted},{'boot-one','boot-two'})

    def test_attempt_terminal_tail_retains_exact_duration(self):
        rows=attempts('"query" stage-1-task-0-attempt-0 worker:1 selected "" round=2 started_ms=100000 finished_ms=100050 duration_ns=50000123')
        self.assertEqual(len(rows),1)
        self.assertEqual(rows[0]['stage_round'],2)
        self.assertEqual(rows[0]['duration_ns'],'50000123')
        self.assertEqual(rows[0]['started_at'],100)
        self.assertAlmostEqual(rows[0]['elapsed_seconds'],.050000123)
    def test_retry_and_running_attempt_are_separate(self):
        rows=attempts('''"q" stage-1-task-0-attempt-0 worker:1 lost "timeout" round=1 started_ms=100000 finished_ms=100020 duration_ns=20000000
"q" stage-1-task-0-attempt-1 worker:2 running "" round=1 started_ms=100030''',100.080)
        self.assertEqual(len(rows),2)
        self.assertEqual(rows[0]['state'],'lost')
        self.assertAlmostEqual(rows[1]['elapsed_seconds'],.05)
        self.assertIsNone(rows[1]['finished_at'])
        self.assertIsNone(rows[1]['duration_ns'])
    def test_legacy_and_recovered_unknown_times_are_not_invented(self):
        row=attempts('"q" stage-0-task-0-attempt-0 worker:1 selected "restored"',123)[0]
        self.assertIsNone(row['elapsed_seconds'])
        self.assertIsNone(row['started_at'])
        self.assertEqual(attempts('truncated "event'),[])
    def test_round_identity_and_invalidated_time(self):
        rows=attempts('''"q" stage-0-task-0-attempt-0 w:1 selected "" round=1 started_ms=10 finished_ms=20 duration_ns=10000000
"q" stage-0-task-0-attempt-0 w:1 invalidated "repair" round=1 started_ms=10 finished_ms=20 duration_ns=10000000
"q" stage-0-task-0-attempt-0 w:2 running "" round=2 started_ms=30''')
        self.assertEqual(len(rows),2)
        self.assertEqual(rows[0]['state'],'invalidated')
        self.assertEqual(rows[0]['duration_ns'],'10000000')
    def test_native_plan_truncated_dependency(self):
        stages=parse_plan('stage 1 local_plan\ntask 0\nproducer 0 0 0 0\nproducer ')
        self.assertEqual(stages[0]['tasks'],1)
        self.assertEqual(stages[0]['parents'],[0])
    def test_worker_phase_measurement_takes_precedence(self):
        event='"q" stage-0-task-0-attempt-0 w:1 selected "" round=3 started_ms=1000 finished_ms=1090 duration_ns=90000000'
        measured='"stage-0-task-0-attempt-0" 3 CSPARK_ATTEMPT_TIMINGS 1 1 1020 1080 60000000 10000000 40000000 5000000'
        row=attempts(event,2,measured)[0]
        self.assertEqual(row['clock_source'],'worker')
        self.assertEqual(row['duration_ns'],'60000000')
        self.assertEqual(row['started_at'],1.02)
        self.assertEqual(row['worker_timings']['compute_ns'],'40000000')
        bad=measured.replace('60000000','1')
        self.assertEqual(attempts(event,2,bad)[0]['clock_source'],'master')
    def test_process_identity_and_restart_fence(self):
        with patch('resident.rpc',return_value=Record(pid=1234,incarnation='session-new')):
            self.assertEqual(process_info('worker:1','session-new'),1234)
            with self.assertRaises(ValueError):process_info('worker:1','session-old')
        for invalid in (Record(pid=0,incarnation='session'),Record(pid=123,incarnation='')):
            with patch('resident.rpc',return_value=invalid),self.assertRaises(ValueError):process_info('worker:1')
    def test_bucket_layout_contract(self):
        # Protocol fixture only: this does not claim partitioned execution support.
        service=Catalog('unused')
        value=Record(table=Record(table_id='table',revision=3,snapshot=9223372036854775000),
                     layout=Record(default_spec_id=2,specs=[Record(spec_id=2,fields=[Record(source_id=1,field_id=1000,name='id_bucket',transform='bucket[16]')])]))
        service.call=lambda *args:value
        constructors=Record(MetadataLayoutRequest=lambda **kwargs:Record(**kwargs),MetadataTable=lambda **kwargs:Record(**kwargs))
        with patch('resident.messages',return_value=constructors):
            layout=service.layout('local.ns.table','metadata')
        self.assertEqual(layout['snapshot_id'],'9223372036854775000')
        self.assertEqual(layout['specs'][0]['fields'][0]['transform'],'bucket[16]')
        self.assertNotIn('files',layout)
        self.assertNotIn('record_count',layout)


if __name__=='__main__':unittest.main()
