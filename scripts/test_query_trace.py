import json
import tempfile
import unittest
from pathlib import Path
from summarize_query_trace import summarize
from server_trace import load_server_trace


class QueryTraceTest(unittest.TestCase):
    def test_missing_is_not_complete(self):
        with tempfile.TemporaryDirectory() as temp:
            result = summarize(Path(temp))
            self.assertFalse(result['complete'])
            self.assertEqual(result['boundary'], 'server_request')
            self.assertNotIn('missing:client_request_boundaries', result['findings'])
            self.assertIn('missing:gateway-timings.json', result['findings'])
            self.assertEqual(result['traceEvents'], [])

    def test_overlap_and_missing_attempt_are_preserved(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            value = {'timeline': {'dropped_spans': 1, 'spans': [['session', 1000, 9000], ['fetch_rpc', 2000, 3000]]}}
            (root/'gateway-timings.json').write_text(json.dumps(value))
            (root/'task-timings.log').write_text('"stage-0-task-0-attempt-0" 1\n')
            result = summarize(root)
            self.assertEqual(len(result['traceEvents']), 2)
            self.assertIn('dropped:gateway-timings.json', result['findings'])
            self.assertIn('missing_worker_attempt:stage-0-task-0-attempt-0', result['findings'])
            self.assertFalse(result['complete'])

    def test_worker_execution_identity_differs_from_request(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp) / 'request-id'; root.mkdir()
            workers = Path(temp) / 'workers'; workers.mkdir()
            task = 'stage-0-task-0-attempt-0'
            (root/'events.log').write_text('"execution-id" '+task+' 127.0.0.1 running ""\n')
            (root/'task-timings.log').write_text('"'+task+'" 1\n')
            (workers/'attempt.intervals').write_text('CSPARK_WORKER_INTERVALS 1 1 "execution-id" '+task+'\nattempt 1000 2000\n')
            result = summarize(root, [workers])
            self.assertEqual(result['execution_id'], 'execution-id')
            self.assertNotIn('missing_worker_attempt:'+task, result['findings'])
            self.assertTrue(any(e['cat'].startswith('worker:') for e in result['traceEvents']))

    def test_server_protocol_terminal_and_unclosed(self):
        with tempfile.TemporaryDirectory() as temp:
            root=Path(temp)
            row=dict(kind='request',backend='b',request_id='r',message=81,begin_ns=1,
                     dispatch_end_ns=3,end_ns=5,outcome='failed',delivery='sent',statement='',portal='')
            records=[dict(kind='receive',request_id='r'), row,
                     dict(kind='link',backend='b',request_id='r',query_id='q',portal='',at_ns=2)]
            path=root/'frontend-test.jsonl'
            path.write_text(''.join(json.dumps(r)+'\n' for r in records))
            server=load_server_trace(root)
            self.assertEqual(server['query_requests']['q'],{'r'})
            self.assertFalse(server['findings'])
            path.write_text(json.dumps(dict(kind='receive',request_id='unfinished'))+'\n')
            self.assertTrue(any(issue.startswith('unclosed_request:unfinished:') for issue in load_server_trace(root)['findings']))

    def test_prepared_reuse_and_portal_generation(self):
        with tempfile.TemporaryDirectory() as temp:
            root=Path(temp);records=[]
            def request(identity,message,at,statement='',portal=''):
                records.append(dict(kind='request',backend='b',request_id=identity,message=ord(message),
                                    begin_ns=at,dispatch_end_ns=at+1,end_ns=at+2,outcome='succeeded',
                                    delivery='sent',statement=statement,portal=portal))
            request('parse','P',1,'statement')
            request('bind1','B',4,'statement','portal')
            records.append(dict(kind='link',backend='b',request_id='exec1',query_id='q1',portal='portal',at_ns=8))
            request('exec1','E',7,portal='portal')
            request('bind2','B',10,'statement','portal')
            request('exec2','E',13,portal='portal')
            records.append(dict(kind='link',backend='b',request_id='exec2',query_id='q2',portal='portal',at_ns=14))
            (root/'frontend-test.jsonl').write_text(''.join(json.dumps(r)+'\n' for r in records))
            server=load_server_trace(root)
            self.assertEqual(server['query_requests']['q1'],{'parse','bind1','exec1'})
            self.assertEqual(server['query_requests']['q2'],{'parse','bind2','exec2'})

    def test_corrupt_records_and_footer_are_findings(self):
        with tempfile.TemporaryDirectory() as temp:
            root=Path(temp)
            (root/'frontend-broken.jsonl').write_text('[]\n{\n'+json.dumps(dict(kind='exit',requests_seen=2,dropped_events=0))+'\n')
            result=load_server_trace(root)
            self.assertTrue(any('invalid_record' in issue for issue in result['findings']))
            self.assertTrue(any('receive_count_mismatch' in issue for issue in result['findings']))
            (root/'query-service-timings.json').write_text('{')
            self.assertIn('invalid_json:query-service-timings.json',summarize(root)['findings'])

    def test_worker_footer_and_queued_cancel(self):
        with tempfile.TemporaryDirectory() as temp:
            root=Path(temp)/'query';root.mkdir();workers=Path(temp)/'workers';workers.mkdir()
            (root/'query-service-timings.json').write_text(json.dumps(dict(execution_id='exec',timeline=dict(spans=[]))))
            path=workers/'queued.intervals'
            path.write_text('CSPARK_WORKER_INTERVALS 2 1 "exec" task\nqueue 1 3\nqueued_cancelled 3 3\nCSPARK_WORKER_END 2\n')
            self.assertNotIn('truncated_attempt:task',summarize(root,[workers])['findings'])
            path.write_text('CSPARK_WORKER_INTERVALS 2 1 "exec" task\nqueue 1 3\n')
            self.assertIn('truncated_attempt:task',summarize(root,[workers])['findings'])

    def test_missing_timeline_cannot_pass(self):
        with tempfile.TemporaryDirectory() as temp:
            root=Path(temp)
            (root/'gateway-timings.json').write_text('{}')
            self.assertIn('missing_spans:gateway-timings.json',summarize(root)['findings'])

    def test_master_assigned_query_is_linked_through_operation(self):
        with tempfile.TemporaryDirectory() as temp:
            root=Path(temp);query=root/'q-master-1';query.mkdir()
            (query/'gateway-timings.json').write_text(json.dumps(dict(operation_id='operation',query_id='q-master-1')))
            request=dict(kind='request',backend='b',request_id='r',message=81,begin_ns=1,
                         dispatch_end_ns=3,end_ns=5,outcome='succeeded',delivery='sent',statement='',portal='')
            link=dict(kind='link',backend='b',request_id='r',operation_id='operation',portal='',at_ns=2)
            (root/'frontend-test.jsonl').write_text(json.dumps(request)+'\n'+json.dumps(link)+'\n')
            server=load_server_trace(root)
            self.assertEqual(server['query_requests'],{'q-master-1':{'r'}})
            self.assertFalse(server['findings'])


if __name__ == '__main__':
    unittest.main()
