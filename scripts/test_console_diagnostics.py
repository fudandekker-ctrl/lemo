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
sys.path.insert(0,str(ROOT/'modules/application/console'))
from diagnostics import attempts,parse_plan,plan_summary
from resident import Catalog,process_info
from server import Console, options


class DiagnosticContracts(unittest.TestCase):
    def test_canonical_cli_units_and_deprecated_alias_conflict(self):
        current=options(['--console-master-endpoint','localhost:1234',
                         '--console-result-retention-ms','1250','--console-cleanup-interval-ms','500'])
        self.assertEqual((current.result_retention_seconds,current.cleanup_interval_seconds),(1.25,0.5))
        old=options(['--master','localhost:1234','--result-retention-seconds','1.25'])
        self.assertEqual(old.result_retention_seconds,current.result_retention_seconds)
        with self.assertRaises(SystemExit):
            options(['--master','localhost:1234','--console-master-endpoint','localhost:1234'])
        with self.assertRaises(SystemExit):
            options(['--master','localhost:1234','--result-retention-seconds','1',
                     '--console-result-retention-ms','1000'])

    def query_console(self, directory):
        console=Console.__new__(Console)
        console.root=Path(directory);console.closed=threading.Event();console.lock=threading.RLock()
        console.jobs={};console.query_threads=[];console.cancels={};console.config={}
        console.retention_seconds=3600;console.cleanup_interval=30;console.cleanup_event=threading.Event()
        console.cleanup_error='';console.retiring={};console.downloads=0
        console.gate=threading.Semaphore(2);console.pg=Mock()
        console.pg.connect.return_value.query.return_value=[['plan']]
        console.pg.connect.return_value.execute.return_value=[([{'name':'n'}],[['1']])]
        console._associate=lambda job:None
        console.sampler=threading.Thread(target=lambda:None);console.sampler.start()
        return console

    def test_completed_query_threads_do_not_accumulate(self):
        with tempfile.TemporaryDirectory() as directory:
            console=self.query_console(directory)
            try:
                for _ in range(24):
                    result=console.submit({'sql':'SELECT 1','mode':'execute'})
                    thread=console.query_threads[-1];thread.join(timeout=5)
                    self.assertFalse(thread.is_alive())
                    self.assertEqual(console.jobs[result['id']]['status'],'succeeded')
                    self.assertEqual(len(console.query_threads),1)
                    with console.result_file(result['id']) as (stream,size):
                        self.assertGreater(size,0);self.assertTrue(stream.read())
                self.assertEqual(len(console.jobs),24)
                self.assertEqual(len(list(console.root.glob('*/query.json'))),24)
                self.assertEqual(len(list(console.root.glob('*/result.csv'))),24)
            finally:
                console.close()

    def test_thread_reaping_preserves_active_query_and_shutdown(self):
        with tempfile.TemporaryDirectory() as directory:
            console=self.query_console(directory)
            entered=threading.Event();release=threading.Event();finished=threading.Event()
            run=console._run
            def blocked(job):
                if job['sql']=='SELECT 1 /* blocked */':
                    entered.set();release.wait(5)
                run(job)
            console._run=blocked
            closer=None;threads=[];errors=[]
            try:
                result=console.submit({'sql':'SELECT 1 /* blocked */','mode':'explain'})
                active=console.query_threads[-1];threads.append(active)
                self.assertTrue(entered.wait(5))
                console.submit({'sql':'SELECT 2','mode':'explain'})
                completed=console.query_threads[-1];threads.append(completed);completed.join(timeout=5)
                self.assertFalse(completed.is_alive())
                console.submit({'sql':'SELECT 3','mode':'explain'})
                newest=console.query_threads[-1];threads.append(newest);newest.join(timeout=5)
                self.assertFalse(newest.is_alive())
                self.assertIn(active,console.query_threads)
                self.assertNotIn(completed,console.query_threads)
                def close():
                    try:console.close()
                    except BaseException as error:errors.append(error)
                    finally:finished.set()
                closer=threading.Thread(target=close);closer.start()
                self.assertTrue(console.closed.wait(5))
                self.assertFalse(finished.wait(.05))
                release.set();closer.join(timeout=5)
                self.assertTrue(finished.is_set())
                self.assertFalse(errors)
                self.assertFalse(active.is_alive())
                self.assertEqual(console.jobs[result['id']]['status'],'interrupted')
                with self.assertRaisesRegex(ValueError,'Web 已停止'):
                    console.submit({'sql':'SELECT 4','mode':'explain'})
            finally:
                release.set()
                for thread in threads:thread.join(timeout=5)
                if closer and closer.ident is not None:closer.join(timeout=5)
                console.close()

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
        rows=attempts(event('q1','r1')+'\n'+event('q2','r2'))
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
    def test_stage_summary_does_not_count_or_reparent_samples(self):
        text='LEMO_PLAN 1\nsummary stages 2 tasks 10003\nstage 2 native_fragment\ntask_count 10001\ntask_id_envelope 7 30007\ninput_summary port 1 kind 0 exchange 0 producer_stage_id 0 output_port 0 records 10001 shared_reads 0 source_records 10001 empty_records 0\nstage 9 native_fragment\ntask_count 2\ntask_id_envelope 11 19\ninput_summary port 1 kind 2 exchange 5 producer_stage_id 2 output_port 0 records 2 shared_reads 2 source_records 0 empty_records 0\ntask_detail stage_id 2 task_id 7\nproducer 77 0 0 0\ntask_details shown 1 omitted 10002\n'
        stages=parse_plan(text)
        self.assertEqual([stage['tasks'] for stage in stages],[10001,2])
        self.assertEqual([stage['parents'] for stage in stages],[[],[2]])
        from plan_description import task_counts,producer_stages,source_stages,stage_sections,first_task_id
        self.assertEqual(task_counts(text),{2:10001,9:2})
        self.assertEqual(producer_stages(text,9),{2})
        self.assertEqual(source_stages(text),{2})
        self.assertEqual(first_task_id(stage_sections(text)[1]),11)
        partial=text.split('task_count 2')[0]+'description_truncated omitted_stages 0\n'
        self.assertIsNone(parse_plan(partial)[1]['tasks'])
        with self.assertRaises(AssertionError):task_counts(partial)
        omitted=text.split('stage 9 native_fragment')[0]+'description_truncated omitted_stages 1\n'
        self.assertEqual(len(parse_plan(omitted)),1)
        self.assertEqual(plan_summary(omitted),{'planned_stages':2,'planned_tasks':10003})
        console=Console.__new__(Console);console.jobs={}
        detail=console._execution({'id':'q','plan':omitted,'events':''})
        self.assertEqual(detail['planned_tasks'],10003)
        self.assertEqual(detail['planned_stages'],2)
        with self.assertRaises(AssertionError):task_counts(omitted)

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


from test_console_retention import RetentionContracts

if __name__=='__main__':unittest.main()
