"""Isolated workflow fixtures; never connect to remote hosts or execute SQL."""
import copy
import json
from pathlib import Path
import tempfile
import unittest
from nightly_report import preview, retain, validate_config, write


class NightlyReport(unittest.TestCase):
    def test_trace_execution_preflight_is_inside_host_lock_but_check_only_is_read_only(self):
        from unittest.mock import Mock, patch
        from types import SimpleNamespace
        from nightly_remote import workflow
        with tempfile.TemporaryDirectory() as temp:
            root=Path(temp);events=[]
            lock=Mock()
            lock.stdout.readline.side_effect=lambda: events.append('locked') or b'LOCKED\n'
            lock.stdin.close.side_effect=lambda: events.append('unlock')
            deployment=Mock()
            deployment.remote=SimpleNamespace(prefix=[],options=[],target='fixture',environment={})
            deployment.cleanup.side_effect=lambda: events.append('cleanup') or True
            def preflight(_):
                self.assertEqual(events,['locked'])
                events.append('preflight')
                raise RuntimeError('fixture environment failure')
            site={'host':'fixture','remote_parent':'/fixture'}
            with patch('nightly_remote.site_config',return_value=site), patch('nightly_remote.prepared_input',return_value=(root,{})), \
                    patch('nightly_remote.Deployment',return_value=deployment), patch('nightly_remote.subprocess.Popen',return_value=lock) as spawn, \
                    patch('nightly_remote.preflight',side_effect=preflight):
                with self.assertRaisesRegex(RuntimeError,'fixture environment failure'):
                    workflow(root,trace_queries=[72])
                self.assertIn('flock -w 600',spawn.call_args.args[0][-1])
            self.assertEqual(events,['locked','preflight','cleanup','unlock'])
            with patch('nightly_remote.site_config',return_value=site), patch('nightly_remote.prepared_input',return_value=(root,{})), \
                    patch('nightly_remote.preflight',return_value={'checked':True}), patch('nightly_remote.subprocess.Popen') as spawn:
                self.assertEqual(workflow(root,trace_queries=[72],check_only=True),{'checked':True})
                spawn.assert_not_called()

    def fixture(self, root):
        directory = root / 'runs/example'
        directory.mkdir(parents=True)
        config = {'main_commit':'fixture', 'queries':list(range(1,100)), 'rounds':[0,1,2,3], 'engines':['cspark','spark'],
                  'nightly':{'time':'2026-11-04T12:00:00+08:00','series':'fixture','environment':{'host':'fixture'},'resources':{'cpu':2},'dataset':{'scale':10},'procedure':['fixture only'],
                             'cohorts':{str(n):list(range(1,n+1)) for n in (65,91,99)}}}
        items = []
        for q in range(1,100):
            item={'query':q}
            for engine in ('cspark','spark'):
                item[engine]=[{'round':r,'status':'failed' if q==99 else 'succeeded','seconds':100 if r==0 else (1 if engine=='cspark' else 2)} for r in range(4)]
            for key in ('checks','oracle_checks'):
                item[key]=[{'round':r,'comparison_ok':q!=99} for r in range(4)]
            items.append(item)
        write(directory/'comparison.json',{'status':'complete','main_commit':'fixture','groups':{'tpcds_sf10':items}})
        write(directory/'nightly-config.json',config)
        return directory, config

    def test_preview_and_explicit_idempotent_archive(self):
        with tempfile.TemporaryDirectory() as temp:
            root=Path(temp);directory,config=self.fixture(root)
            report=preview(directory,config)
            self.assertFalse((root/'docs').exists())
            self.assertEqual(report['totals'][0]['cspark'],65)
            self.assertEqual(report['totals'][2]['failed_queries'],1)
            self.assertIn('<details>',(directory/'nightly.html').read_text())
            retain(root,directory)
            pending=root/'docs/testing/nightly-history/.pending-interrupted'
            pending.mkdir()
            write(pending/'nightly.json',dict(report,status='archived'))
            retain(root,directory)
            archive=root/'docs/testing/nightly-history'
            self.assertEqual(len([p for p in archive.glob('*/nightly.json') if not p.parent.name.startswith('.')]),1)
            self.assertEqual(len(json.loads((archive/'history.json').read_text())),1)
            self.assertTrue((archive/'index.html').exists())

    def test_history_single_record_preserves_evidence_and_links(self):
        from nightly_report import render_history
        with tempfile.TemporaryDirectory() as temp:
            directory, config = self.fixture(Path(temp))
            report = preview(directory, config)
            report['metadata']['series'] = '<script>unsafe</script>'
            report['queries'][0]['spark_oracle_checks'] = None
            original = copy.deepcopy(report)
            ident = 'a' * 64
            page = render_history([(ident, report)])
            self.assertIn(ident + '/index.html', page)
            self.assertIn('趋势正在积累', page)
            self.assertIn('<svg', page)
            self.assertIn('&lt;script&gt;unsafe&lt;/script&gt;', page)
            self.assertNotIn('<script>unsafe</script>', page)
            self.assertIn('data-view="trends"', page)
            self.assertEqual(report, original)

    def test_history_trends_require_matching_configuration(self):
        from nightly_report import render_history
        with tempfile.TemporaryDirectory() as temp:
            directory, config = self.fixture(Path(temp))
            first = preview(directory, config)
            second = copy.deepcopy(first)
            second['metadata']['time'] = '2026-11-05T12:00:00+08:00'
            records = [('a' * 64, first), ('b' * 64, second)]
            page = render_history(list(reversed(records)))
            self.assertIn('<svg', page)
            self.assertIn('2026-11-05 12:00 +08:00', page)
            self.assertIn('65 SQL · 尝试耗时', page)
            self.assertIn('2 次归档观测', page)
            self.assertIn('data-trend-segment', page)
            second['metadata']['resources'] = {'cpu': 4}
            self.assertIn('<svg', render_history(records))
            self.assertNotIn('data-trend-segment', render_history(records))
            self.assertIn('尚无归档记录', render_history([]))

    def test_history_uses_actual_time_and_keeps_unknown_comparisons(self):
        from nightly_report import render_history
        from html.parser import HTMLParser
        class Content(HTMLParser):
            def __init__(self):
                super().__init__()
                self.text = []
                self.links = []
            def handle_data(self, value):
                self.text.append(value)
            def handle_starttag(self, tag, attributes):
                if tag == 'a':
                    self.links.extend(value for key, value in attributes if key == 'href')
        with tempfile.TemporaryDirectory() as temp:
            directory, config = self.fixture(Path(temp))
            older = preview(directory, config)
            older['metadata']['time'] = '2026-11-05T08:00:00+08:00'
            newer = copy.deepcopy(older)
            newer['metadata']['time'] = '2026-11-05T01:00:00Z'
            newer['main_commit'] = 'newest-commit'
            for query in newer['queries']:
                query['spark_oracle_checks'] = None
            newer['queries'][0]['oracle_checks'] = None
            records = [('a' * 64, older), ('b' * 64, newer)]
            original = copy.deepcopy(records)
            page = render_history(records)
            document = Content()
            document.feed(page)
            self.assertEqual(document.links[0], 'b' * 64 + '/index.html')
            text = ' '.join(document.text)
            self.assertIn('2026-11-05 09:00 +08:00', text)
            self.assertIn('1 条未验证', text)
            self.assertIn('Spark 与 oracle 严格一致 未验证', text)
            self.assertIn('按测试时间倒序，最新在前', text)
            self.assertLess(page.index('第 2 次 · Nightly'), page.index('第 1 次 · Nightly'))
            self.assertEqual(records, original)

    def test_retention_appends_after_first_baseline_without_changing_evidence(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            directory, config = self.fixture(root)
            report = preview(directory, config)
            baseline = root / 'docs/testing/baselines/round-01'
            baseline.mkdir(parents=True)
            write(baseline / 'report.json', dict(report, status='单轮 cspark；复用历史 Spark / oracle'))
            write(baseline / 'baseline-provenance.json', {
                'baseline': 'round-01', 'time': {'start': '2026-11-04T17:25:38+08:00'}})
            (baseline / 'report.html').write_text('<html>historical report</html>')
            original = {p.name: p.read_bytes() for p in baseline.iterdir()}
            retain(root, directory)
            archive = root / 'docs/testing/nightly-history'
            page = (archive / 'index.html').read_text()
            self.assertIn('第 1 次 · round-01', page)
            self.assertIn('../baselines/round-01/report.html', page)
            self.assertIn('单轮 cspark；复用历史 Spark / oracle', page)
            self.assertIn('round-01', (archive / 'README.md').read_text())
            self.assertIn('<svg', page)
            history = json.loads((archive / 'history.json').read_text())
            self.assertEqual(len(history), 2)
            self.assertEqual(history[0]['archive_id'], 'baseline-round-01')
            retain(root, directory)
            self.assertEqual(json.loads((archive / 'history.json').read_text()), history)
            config['nightly']['time'] = '2026-11-06T12:00:00+08:00'
            write(directory / 'nightly-config.json', config)
            preview(directory, config)
            retain(root, directory)
            appended = json.loads((archive / 'history.json').read_text())
            self.assertEqual(len(appended), 3)
            self.assertEqual(appended[:2], history)
            self.assertEqual({p.name: p.read_bytes() for p in baseline.iterdir()}, original)

    def test_history_mixed_sampling_unknowns_and_real_points(self):
        from nightly_report import render_history
        from html.parser import HTMLParser
        class Points(HTMLParser):
            def __init__(self):
                super().__init__()
                self.values = []
            def handle_starttag(self, tag, attrs):
                attrs = dict(attrs)
                if tag == 'circle':
                    self.values.append(attrs)
        with tempfile.TemporaryDirectory() as temp:
            directory, config = self.fixture(Path(temp))
            first = preview(directory, config)
            baseline = dict(copy.deepcopy(first), record_kind='baseline', status='单轮；复用历史 Spark',
                            report_url='../baselines/round-01/report.html')
            baseline['metadata']['time'] = '2026-11-03T12:00:00+08:00'
            second = copy.deepcopy(first)
            second['metadata']['time'] = '2026-11-05T12:00:00+08:00'
            for q in second['queries']:
                q['checks'] = None
            records = [('baseline', baseline), ('first', first), ('second', second)]
            original = copy.deepcopy(records)
            page = render_history(records)
            points = Points(); points.feed(page)
            self.assertEqual({p['data-record'] for p in points.values}, {'baseline', 'first', 'second'})
            self.assertTrue(any(p['data-record'] == 'baseline' and p['data-metric'] == 'cspark' and p['data-value'] == '65' for p in points.values))
            self.assertFalse(any(p['data-record'] == 'second' and p['data-metric'] == '双引擎一致' for p in points.values))
            self.assertIn('未验证', page)
            self.assertIn('../baselines/round-01/report.html', page)
            self.assertIn('单轮；复用历史 Spark', page)
            mixed = render_history(records[:2])
            self.assertNotIn('data-trend-segment', mixed)
            self.assertIn('data-trend-segment', page)
            self.assertEqual(records, original)
            only_baseline = render_history(records[:1])
            self.assertNotIn('正式 R1–R3 均成功', only_baseline)

    def test_partial_and_duplicate_rounds_rejected(self):
        with tempfile.TemporaryDirectory() as temp:
            directory,config=self.fixture(Path(temp))
            partial=copy.deepcopy(config);partial['queries']=[23,30,59,81]
            with self.assertRaises(ValueError):validate_config(partial)
            raw=json.loads((directory/'comparison.json').read_text())
            raw['groups']['tpcds_sf10'][0]['spark'][1]['round']=0
            write(directory/'comparison.json',raw)
            with self.assertRaises(ValueError):preview(directory,config)

    def test_changed_preview_cannot_be_archived(self):
        with tempfile.TemporaryDirectory() as temp:
            root=Path(temp);directory,config=self.fixture(root)
            report=preview(directory,config);report['totals'][0]['cspark']=0
            write(directory/'nightly.json',report)
            with self.assertRaises(ValueError):retain(root,directory)
            self.assertFalse((root/'docs').exists())

    def test_exact_comparison_preserves_duplicates_and_tie_keys(self):
        from nightly_compare import normalize, compare
        a=normalize([['1','a'],['1','b'],['1','a']],['BIGINT','VARCHAR'])
        b=normalize([['1','b'],['1','a'],['1','a']],['BIGINT','VARCHAR'])
        self.assertTrue(compare(a,b,True,[0])['comparison_ok'])
        self.assertFalse(compare(a,b[:-1],False,None)['comparison_ok'])
        self.assertFalse(compare(a,b,True,None)['comparison_ok'])
        self.assertNotEqual(normalize([['0.1']],['DOUBLE'],True),normalize([['0.10000000000000002']],['DOUBLE'],True))

    def test_temporary_auth_is_not_in_command_arguments(self):
        from unittest.mock import patch
        from nightly_remote import Remote
        import subprocess
        with tempfile.TemporaryDirectory() as temp:
            auth=Path(temp)/'auth.json'
            write(auth,{'user':'root','hosts':['fixture'],'password':'test-secret'})
            auth.chmod(0o600)
            with patch('nightly_remote.shutil.which',return_value='/fake/sshpass'), patch('nightly_remote.subprocess.run',return_value=subprocess.CompletedProcess([],0,'ok','')) as run:
                remote=Remote({'host':'fixture','user':'root','auth_file':str(auth)})
                remote.run(['hostname'])
                args,kwargs=run.call_args
                self.assertNotIn('test-secret',repr(args))
                self.assertEqual(kwargs['env']['SSHPASS'],'test-secret')
            auth.chmod(0o644)
            with self.assertRaises(ValueError):Remote({'host':'fixture','user':'root','auth_file':str(auth)})

    def test_prepare_only_does_not_execute_or_archive(self):
        import io
        from unittest.mock import patch, MagicMock
        import nightly_remote
        with tempfile.TemporaryDirectory() as temp:
            root=Path(temp);root.mkdir(exist_ok=True)
            _,config=self.fixture(root)
            deployment=MagicMock()
            deployment.base='/owned/fixture'
            deployment.remote.prefix=[];deployment.remote.options=[]
            deployment.remote.target='root@fixture';deployment.remote.environment={}
            deployment.cleanup.return_value=True
            lock=MagicMock();lock.stdout=io.BytesIO(b'LOCKED\n')
            site={'host':'fixture','remote_parent':'/owned'}
            with patch.object(nightly_remote,'site_config',return_value=site), patch.object(nightly_remote,'preflight',return_value={'time':'fixture'}), patch.object(nightly_remote,'snapshot',return_value='fixture'), patch.object(nightly_remote,'make_config',return_value=config), patch.object(nightly_remote,'Deployment',return_value=deployment), patch.object(nightly_remote.subprocess,'Popen',return_value=lock):
                directory=nightly_remote.workflow(root,prepare_only=True)
            deployment.prepare.assert_called_once()
            deployment.execute.assert_not_called()
            deployment.cleanup.assert_called_once()
            self.assertFalse((root/'docs').exists())
            self.assertEqual(json.loads((directory/'state.json').read_text())['sql_executed'],False)

    def test_incremental_source_preserves_objects_and_invalidates_edits(self):
        import hashlib
        from nightly_remote import sync_build_source
        with tempfile.TemporaryDirectory() as temp:
            root=Path(temp);snapshot=root/'run';workspace=root/'cache'
            (snapshot/'source/src').mkdir(parents=True)
            def stage(files):
                for name,value in files.items():
                    (snapshot/'source'/name).write_text(value)
                write(snapshot/'source-manifest.json',{
                    name:hashlib.sha256(value.encode()).hexdigest() for name,value in files.items()})
            stage({'src/a.cpp':'old','src/deleted.cpp':'gone'})
            sync_build_source(snapshot,workspace)
            source=workspace/'source';stamp=(source/'src/a.cpp').stat().st_mtime_ns
            (source/'build').mkdir();(source/'build/object.o').write_bytes(b'object')
            sync_build_source(snapshot,workspace)
            self.assertEqual((source/'src/a.cpp').stat().st_mtime_ns,stamp)
            stage({'src/a.cpp':'changed'})
            sync_build_source(snapshot,workspace)
            self.assertEqual((source/'src/a.cpp').read_text(),'changed')
            self.assertFalse((source/'src/deleted.cpp').exists())
            self.assertEqual((source/'build/object.o').read_bytes(),b'object')
            write(snapshot/'source-manifest.json',{'../escape':'bad'})
            with self.assertRaises(ValueError):sync_build_source(snapshot,workspace)
            unmanaged=root/'other';unmanaged.mkdir()
            with self.assertRaises(FileNotFoundError):sync_build_source(snapshot,unmanaged)

    def test_java_mounts_and_fail_fast_compilation(self):
        import inspect
        from nightly_remote import java_mounts, Deployment, site_config
        site=site_config()
        self.assertIn((site['java_tzdb'],'/usr/share/javazi-1.8/tzdb.dat',True),java_mounts(site))
        source=inspect.getsource(Deployment.prepare)
        self.assertIn("(base,'/snapshot',True)",source)
        self.assertIn("sync_script,'/snapshot','/build-cache'",source)
        self.assertLess(source.index('scala.tools.nsc.Main'),source.index("scripts/prepare_dev.py"))

    def test_site_and_fixed_sql_manifest(self):
        import hashlib
        from nightly_remote import site_config, ROOT
        config=site_config()
        self.assertEqual(config['host'],'172.18.128.194')
        self.assertNotIn('password',config)
        pin=json.loads((ROOT/'scripts/tpcds/query-manifest.json').read_text())['query_sha256']
        self.assertEqual(len(pin),99)
        # Some original SQLs are supplied by the pinned data bundle/extension.
        # Preflight verifies all 99 on the host; validate checked-in overrides here.
        for path in (ROOT/'scripts/tpcds/queries').glob('*.sql'):
            self.assertEqual(hashlib.sha256(path.read_bytes()).hexdigest(),pin[path.name])

    def test_raw_evidence_to_preview_without_publishing(self):
        import struct
        from nightly_compare import assemble
        with tempfile.TemporaryDirectory() as temp:
            root=Path(temp);directory,config=self.fixture(root)
            for folder in ('results','spark-results','oracle'):
                (directory/folder).mkdir()
            for q in range(1,100):
                ref={'status':'succeeded','types':['BIGINT'],'rows':[[str(q)]],'ordered':True,'order_keys':[0]}
                write(directory/'oracle'/('q%d.json'%q),ref)
                for r in range(4):
                    prefix='q%d-r%d'%(q,r)
                    for engine,folder in (('cspark','results'),('spark','spark-results')):
                        write(directory/folder/(prefix+'-timing.json'),{'round':r,'status':'succeeded','seconds':100 if r==0 else 1 if engine=='cspark' else 2})
                        write(directory/folder/(prefix+'-actual.json'),[[str(q)]])
                    write(directory/'spark-results'/(prefix+'-schema.json'),{'fields':[{'name':'x','type':'long'}]})
                    description=struct.pack('!H',1)+b'x\0'+struct.pack('!IhIhih',0,0,20,8,-1,0)
                    (directory/'results'/(prefix+'-description.hex')).write_text(description.hex())
            config['source_sha256']='fixture-source'
            assemble(directory,config)
            report=preview(directory,config)
            self.assertTrue(all(r['oracle_checks'] and r['checks'] and r['spark_oracle_checks'] for r in report['queries']))
            self.assertEqual(report['totals'][2]['spark'],198)
            self.assertEqual(report['source_sha256'],'fixture-source')
            self.assertFalse((root/'docs').exists())
            write(directory/'spark-results/q1-r1-actual.json', [['999']])
            write(directory/'spark-results/q2-r2-timing.json', {'round':2,'status':'failed','seconds':0})
            assemble(directory,config)
            changed=preview(directory,config)['queries']
            self.assertTrue(changed[0]['oracle_checks'])
            self.assertFalse(changed[0]['spark_oracle_checks'])
            self.assertFalse(changed[1]['spark_oracle_checks'])
            self.assertTrue(changed[2]['spark_oracle_checks'])

    def test_container_logs_include_stderr_without_merging_other_commands(self):
        from unittest.mock import Mock
        from nightly_remote import Deployment
        deployment=object.__new__(Deployment)
        deployment.remote=Mock()
        deployment.docker('logs','--tail','1000','owned-worker')
        deployment.remote.run.assert_called_once_with(
            ['sh','-c','docker logs --tail 1000 owned-worker 2>&1'],timeout=90)
        deployment.remote.reset_mock()
        deployment.docker('inspect','owned-worker')
        deployment.remote.run.assert_called_once_with(['docker','inspect','owned-worker'],timeout=90)

    def test_log_failure_does_not_prevent_owned_container_cleanup(self):
        from unittest.mock import Mock
        from nightly_remote import Deployment
        with tempfile.TemporaryDirectory() as temp:
            deployment=object.__new__(Deployment)
            deployment.directory=Path(temp);deployment.run_id='fixture';deployment.owned=['owned-build']
            state=[{'Config':{'Labels':{'cspark.nightly':'fixture'}}}]
            deployment.docker=Mock(side_effect=[json.dumps(state),RuntimeError('logs EOF'),'removed'])
            self.assertTrue(deployment.cleanup())
            self.assertEqual(deployment.docker.call_args.args,('rm','-f','owned-build'))
            outcome=json.loads((Path(temp)/'cleanup.json').read_text())[0]
            self.assertTrue(outcome['removed'])
            self.assertIn('logs EOF',outcome['log_error'])

    def test_default_missing_artifact_never_prepares(self):
        from unittest.mock import patch
        import nightly_remote
        with tempfile.TemporaryDirectory() as temp, patch.object(nightly_remote,'preflight') as preflight, patch.object(nightly_remote.Deployment,'prepare') as prepare:
            with self.assertRaisesRegex(ValueError,'不会自动编译'):
                nightly_remote.workflow(Path(temp))
            prepare.assert_not_called()
            preflight.assert_not_called()

    def test_heartbeat_reports_and_failure_page(self):
        import time
        from nightly_remote import Progress
        with tempfile.TemporaryDirectory() as temp:
            directory=Path(temp)
            with Progress(directory,interval=.01) as progress:
                progress.stage='等待 cspark R1'
                deadline=time.monotonic()+1
                while time.monotonic()<deadline and json.loads((directory/'state.json').read_text())['status']!='等待 cspark R1':
                    time.sleep(.02)
                self.assertEqual(json.loads((directory/'state.json').read_text())['status'],'等待 cspark R1')
                progress.update('失败：fixture')
            self.assertIn('失败：fixture',(directory/'nightly.html').read_text())
            self.assertFalse((directory/'history.json').exists())

    def test_failed_build_collects_runner_diagnostics(self):
        from unittest.mock import Mock
        from nightly_remote import Deployment
        with tempfile.TemporaryDirectory() as temp:
            deployment=object.__new__(Deployment)
            deployment.directory=Path(temp)
            deployment.docker=Mock(side_effect=[RuntimeError('configure failed'),
                'report.json\ncommand-003.log',
                '{"status":"environment-failure"}', 'CMake Error: missing pinned input\ndetails'])
            with self.assertRaisesRegex(RuntimeError, 'missing pinned input'):
                deployment.build_step('build', ['runner'], '--prepare-only')
            self.assertTrue((Path(temp)/'build-prepare.log').exists())
            self.assertTrue((Path(temp)/'build-runner/report.json').exists())
            self.assertTrue((Path(temp)/'build-runner/command-003.log').exists())
            invocation = deployment.docker.call_args_list[0].args
            report_directory = invocation[invocation.index('--report-dir') + 1]
            self.assertEqual(deployment.docker.call_args_list[1].args,
                             ('exec', 'build', 'ls', '/work/source/' + report_directory))

    def test_report_separates_engine_failures_and_result_differences(self):
        with tempfile.TemporaryDirectory() as temp:
            directory,config=self.fixture(Path(temp))
            path=directory/'comparison.json'
            raw=json.loads(path.read_text())
            items=raw['groups']['tpcds_sf10']
            items[0]['cspark'][1]['status']='failed'
            items[1]['spark'][2]['status']='failed'
            for key in ('checks','oracle_checks'):
                items[2][key][1]['comparison_ok']=False
            items[3]['oracle_checks']=[]
            write(path,raw)
            preview(directory,config)
            page=(directory/'nightly.html').read_text()
            self.assertIn('cspark 与 oracle 相同',page)
            self.assertIn('执行失败（cspark / Spark）',page)
            self.assertIn('oracle 相同（cspark / Spark）',page)
            self.assertIn('2 / 2',page)
            self.assertIn(' / —',page)
            self.assertIn('双引擎结果一致',page)
            self.assertIn('<details><summary>基本信息与测试过程</summary>',page)
            self.assertNotIn('<h3>功能</h3>',page)
            self.assertNotIn('执行失败 SQL：',page)


class SelectedTrace(unittest.TestCase):
    def test_selected_queries_oracle_and_same_process_task_intervals(self):
        from nightly_compare import assemble_cspark_once
        from tpcds_trace import render_trace
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            (root / 'results').mkdir()
            (root / 'oracle').mkdir()
            queries = [72, 67, 64]
            (root / 'results/master/logs').mkdir(parents=True)
            (root / 'results/master/logs/scheduling.log').write_text(json.dumps(
                {'event': 'dispatch', 'request_id': 'query72', 'query_id': 'execution72',
                 'stage_id': 1, 'task_id': 0, 'attempt_id': 0}) + '\n')
            for q in queries:
                write(root / 'results' / ('q%d-r0-timing.json' % q),
                      {'query': q, 'status': 'succeeded', 'seconds': 1, 'query_id': 'query%d' % q})
                write(root / 'results' / ('q%d-r0-actual.json' % q), [])
                (root / 'results' / ('q%d-r0-description.hex' % q)).write_text('0000')
                write(root / 'oracle' / ('q%d.json' % q),
                      {'status': 'succeeded', 'types': [], 'rows': [], 'ordered': False})
            config = {'mode': 'cspark-trace', 'queries': queries, 'main_commit': 'fixture', 'source_sha256': 'digest'}
            observation = assemble_cspark_once(root, config)
            self.assertEqual([q['query'] for q in observation['queries']], queries)
            self.assertEqual(observation['oracle_matched'], 3)
            self.assertFalse((root / 'spark-reuse').exists())
            spans = [
                dict(event='rpc_span', span_id='submit-client', side='CLIENT', process='master',
                     method='/SubmitTask', begin_steady_ns=1000000, duration_ns=500000, status_observed=1),
                dict(event='rpc_span', span_id='submit-server', parent_span_id='submit-client', side='SERVER', process='worker',
                     method='/SubmitTask', begin_steady_ns=9000000, duration_ns=200000, status_observed=1),
                dict(event='rpc_span', span_id='notification', side='SERVER', process='master',
                     method='/TaskStatusUpdates', begin_steady_ns=6000000, duration_ns=100000, status_observed=1),
                dict(event='rpc_task_link', span_id='notification', linked_span_id='submit-server',
                     query_id='execution72', state='succeeded', stage_id=1, task_id=0, attempt_id=0)]
            spans.append(dict(event='shuffle_writer_timing', output_path='/tasks/q' +
                              'execution72'.encode().hex() + '-stage-1-task-0-attempt-0/output.tmp/port-0.parquet',
                              hash_ns=100, sink_ns=1000, write_ns=50))
            log = root / 'cspark-nightly-fixture-control.log'
            log.write_text('\n'.join(json.dumps(r) for r in spans + spans))
            report = render_trace(root)
            self.assertEqual(report['span_count'], 3)
            self.assertEqual(report['queries'][0]['writer_breakdown'][0]['hash_ns'], 100)
            self.assertFalse(report['queries'][1]['writer_breakdown'])
            self.assertEqual(report['queries'][0]['linked_tasks'], 1)
            self.assertTrue(report['queries'][0]['task_link_coverage_complete'])
            self.assertFalse(report['queries'][1]['task_link_coverage_complete'])
            self.assertEqual(report['queries'][0]['stages'][0]['max_task_ms'], 5)
            self.assertEqual(report['queries'][1]['linked_tasks'], 0)
            # A foreign process clock cannot be subtracted, even with matched IDs.
            spans[2]['process'] = 'other-master'
            log.write_text('\n'.join(json.dumps(r) for r in spans))
            self.assertEqual(render_trace(root)['queries'][0]['linked_tasks'], 0)


    def test_trace_cleanup_keeps_full_logs_and_checks_ownership(self):
        from unittest.mock import Mock
        from nightly_remote import Deployment
        with tempfile.TemporaryDirectory() as temp:
            deployment = object.__new__(Deployment)
            deployment.directory = Path(temp)
            deployment.run_id = 'fixture'
            deployment.owned = ['container']
            deployment.trace = True
            deployment.docker = Mock(side_effect=[json.dumps([{'Config': {'Labels': {'cspark.nightly': 'fixture'}}}]), 'all logs', ''])
            self.assertTrue(deployment.cleanup())
            self.assertIn((('logs', 'container'), {}), deployment.docker.call_args_list)
            deployment.docker = Mock(return_value=json.dumps([{'Config': {'Labels': {'cspark.nightly': 'other'}}}]))
            self.assertFalse(deployment.cleanup())
            self.assertEqual(deployment.docker.call_count, 1)

class RuntimeFilterTraceOptions(unittest.TestCase):
    def test_runtime_filter_override_is_trace_only(self):
        from nightly_remote import workflow
        for value,queries in [('on',None),('invalid',[72])]:
            with self.assertRaisesRegex(ValueError,'Runtime filter override'):
                workflow(runtime_filter=value,trace_queries=queries)
