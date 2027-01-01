"""Isolated workflow fixtures; never connect to remote hosts or execute SQL."""
import copy
import hashlib
import json
from pathlib import Path
import tempfile
import unittest
from nightly_report import preview, retain, validate_config, write


class NightlyReport(unittest.TestCase):
    def setUp(self):
        from unittest.mock import patch
        isolation = patch.dict('os.environ', {'LEMO_DOWNLOADS_DIR': ''})
        isolation.start()
        self.addCleanup(isolation.stop)

    def test_upload_budgets_large_local_archives_and_preserves_timeout_failures(self):
        from nightly_remote import Remote
        from unittest.mock import patch
        import subprocess
        remote = object.__new__(Remote)
        remote.prefix, remote.options, remote.target, remote.environment = [], [], 'fixture', {}
        remote.site = {}
        with tempfile.TemporaryDirectory() as temp:
            archive = Path(temp) / 'source.tar.gz'
            for size in (1, 1200 * 1024 * 1024):
                with archive.open('wb') as stream:
                    stream.truncate(size)
                sent = []
                def receive(command, **kwargs):
                    self.assertTrue(kwargs['check'])
                    sent.append((len(kwargs['input']), kwargs['timeout']))
                with patch('nightly_remote.subprocess.run', new=receive):
                    remote.upload(archive, '/remote/source.tar.gz')
                self.assertEqual(sum(n for n, _ in sent), size)
                self.assertLessEqual(max(n for n, _ in sent), 16 * 1024 * 1024)
                self.assertEqual(sent[0][1], 300 if size == 1 else 1260)
                self.assertTrue(all(a[1] >= b[1] > 0 for a, b in zip(sent, sent[1:])))
            with patch('nightly_remote.subprocess.run',
                       side_effect=subprocess.TimeoutExpired('fixture', 1260)) as run:
                with self.assertRaises(subprocess.TimeoutExpired):
                    remote.upload(archive, '/remote/source.tar.gz')
            run.assert_called_once()

    def test_compiler_cache_mount_is_shared_without_worktree_paths(self):
        from nightly_remote import compiler_cache_settings
        site = {'remote_parent': '/remote', 'images': {'build': 'sha256:abc'}, 'compiler_cache': True}
        settings = compiler_cache_settings(site)
        self.assertEqual(settings['root'], '/remote/lemo-ccache-v1/abc')
        self.assertEqual(settings['mount'], (settings['root'], '/compiler-cache', False))
        self.assertEqual(settings['environment'], {'CCACHE_DIR': '/compiler-cache',
                                                   'CCACHE_STATSLOG': '/work/ccache-stats.log'})
        self.assertIsNone(compiler_cache_settings(dict(site, compiler_cache=False)))
        site.pop('compiler_cache')
        self.assertIsNone(compiler_cache_settings(site))

    def test_compiler_cache_statistics_are_per_run_and_collection_failure_is_retained(self):
        from nightly_remote import Deployment
        from unittest.mock import Mock
        with tempfile.TemporaryDirectory() as temp:
            deployment = object.__new__(Deployment)
            deployment.site = {'remote_parent': '/remote', 'images': {'build': 'sha256:abc'},
                               'compiler_cache': True}
            deployment.directory = Path(temp)
            deployment.base = '/remote/run'
            deployment.remote = Mock()
            deployment.docker = Mock(return_value=json.dumps({'direct_cache_hit': 3, 'cache_miss': 1}))
            deployment.collect_compiler_cache('build')
            report = json.loads((Path(temp) / 'compiler-cache.json').read_text())
            self.assertEqual(report['statistics']['direct_cache_hit'], 3)
            self.assertIn('--print-log-stats', deployment.docker.call_args.args)
            self.assertNotIn('--zero-stats', deployment.docker.call_args.args)
            deployment.docker.side_effect = RuntimeError('fixture compile exited')
            deployment.collect_compiler_cache('build')
            report = json.loads((Path(temp) / 'compiler-cache.json').read_text())
            self.assertIn('fixture compile exited', report['collection_error'])


    def test_trace_without_oracle_reports_unverified_results(self):
        from nightly_compare import assemble_lemo_once
        with tempfile.TemporaryDirectory() as temp:
            directory = Path(temp)
            (directory/'results').mkdir()
            write(directory/'results/q22-r0-timing.json', {'status': 'succeeded'})
            config = {'mode': 'lemo-trace', 'trace_skip_oracle': True, 'queries': [22],
                      'main_commit': 'fixture', 'source_sha256': 'fixture'}
            report = assemble_lemo_once(directory, config)
            self.assertEqual(report['succeeded'], 1)
            self.assertIsNone(report['oracle_matched'])
            self.assertEqual(report['queries'][0]['oracle_status'], 'skipped')
            self.assertIsNone(report['queries'][0]['check']['comparison_ok'])
            config.update(mode='lemo-single-round', skip_oracle=True)
            report = assemble_lemo_once(directory, config, render_preview=False)
            self.assertIsNone(report['oracle_matched'])
            self.assertEqual(report['queries'][0]['oracle_status'], 'skipped')



    def test_missing_build_inputs_fail_together_before_source_upload(self):
        import subprocess
        from unittest.mock import Mock
        from nightly_remote import Deployment
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            (root / 'downloads').mkdir()
            (root / 'downloads/manifest.json').write_text('{}')
            deployment = object.__new__(Deployment)
            deployment.site = {k: str(root / k) for k in ('spark', 'java', 'java_tzdb', 'pg_archive')}
            deployment.site['downloads_dir'] = str(root / 'downloads')
            deployment.base = str(root / 'run')
            deployment.remote = Mock()
            def verify(command, **kwargs):
                result = subprocess.run(command, capture_output=True, text=True, **kwargs)
                self.assertNotEqual(result.returncode, 0)
                self.assertIn('manifest.json: OK', result.stdout)
                for suffix in ('pg_archive', 'java_tzdb', 'java/bin/java', 'spark/jars'):
                    self.assertIn(str(root / suffix), result.stderr)
                raise RuntimeError('missing inputs')
            deployment.remote.run.side_effect = verify
            with self.assertRaisesRegex(RuntimeError, 'missing inputs'):
                deployment.prepare(root, {}, 4, {})
            deployment.remote.upload.assert_not_called()

    def test_nightly_passes_cache_locations_to_the_shared_preparation_entry(self):
        from unittest.mock import Mock, patch
        from nightly_remote import Deployment
        for explicit in (False, True):
            with self.subTest(explicit=explicit), tempfile.TemporaryDirectory() as temp:
                deployment = object.__new__(Deployment)
                deployment.directory = Path(temp)
                write(deployment.directory / 'source-transfer.json', {'delta': False, 'bundle': True})
                deployment.base = '/remote/run'
                deployment.site = {
                    'remote_parent': '/remote', 'downloads_dir': '/materials', 'images': {'build': 'sha256:build'},
                    'resources': {'control_cpus': '1'}, 'build_memory': '48g',
                    '_build_cpu_affinity': ','.join(map(str, range(16))),
                    'dependencies': '/deps', 'grpc_archives': '/archives',
                    'pg_archive': '/pg.tar', 'spark': '/spark', 'java': '/java', 'java_tzdb': '/tzdb',
                    'dependency_cache': '/shared/native', 'cppgc_dependency_cache': '/shared/cppgc',
                    'hdfspp_archive_cache': '/hdfspp-cache', 'hdfs_dataset': {'prefix': 'hdfs://fixture/data/'},
                }
                if explicit:
                    deployment.site.update(duckdb_root='/readonly/duckdb', grpc_install='/readonly/grpc',
                                           hdfs_writer_root='/readonly/writer')
                (Path(temp) / 'downloads').mkdir()
                (Path(temp) / 'downloads/manifest.json').write_text('{}')
                deployment.remote = Mock()
                deployment.remote.run.return_value = '/deps\n/hdfspp-cache\n/readonly/duckdb\n/readonly/grpc\n/readonly/writer\n'
                deployment.launch = Mock(return_value='build')
                deployment.docker = Mock(return_value='')
                deployment.build_step = Mock(side_effect=RuntimeError('shared preflight rejected inputs'))
                deployment.site['spark_jars_sha256'] = '5' * 64
                with self.assertRaisesRegex(RuntimeError, 'shared preflight rejected inputs'), patch('nightly_remote.verify_spark'):
                    deployment.prepare(Path(temp), {'source_sha256': 'fixture'}, 4, {})
                deployment.build_step.assert_called_once()
                command = deployment.build_step.call_args.args[1]
                self.assertEqual(command[:2], ['python3', 'scripts/prepare_dev.py'])
                self.assertEqual(deployment.build_step.call_args.args[2], 'all')
                for option, expected in [('--dependency-reuse', 'auto'), ('--dependency-cache', '/native-cache'),
                                         ('--cppgc-dependency-cache', '/cppgc-cache'), ('--build-jobs', '4')]:
                    self.assertEqual(command[command.index(option) + 1], expected)
                self.assertIn('--with-hdfspp', command)
                self.assertEqual('--grpc-prefix' in command, explicit)
                self.assertEqual('--duckdb-root' in command, explicit)
                mounts = deployment.launch.call_args.args[5]
                self.assertIn('--with-hdfs-writer', command)
                self.assertEqual('--hdfs-writer-root' in command, explicit)
                self.assertEqual(('/readonly/writer', '/hdfs-writer-install', True) in mounts, explicit)
                if explicit:
                    self.assertEqual(command[command.index('--hdfs-writer-root') + 1], '/hdfs-writer-install')
                self.assertEqual(deployment.launch.call_args.args[3], ','.join(map(str, range(16))))
                self.assertEqual(deployment.launch.call_args.args[4], '48g')
                self.assertIn(('/shared/native', '/native-cache', False), mounts)
                self.assertIn(('/shared/cppgc', '/cppgc-cache', False), mounts)
                self.assertIn(('/remote/lemo-duckdb-packages-v1', '/duckdb-cache', True), mounts)
                self.assertTrue(any('scala.tools.nsc.Main' in call.args for call in deployment.docker.call_args_list))

    def test_nightly_preflight_and_build_receive_the_same_preparation_arguments(self):
        from unittest.mock import Mock, patch
        from nightly_remote import Deployment
        with tempfile.TemporaryDirectory() as temp:
            deployment = object.__new__(Deployment)
            deployment.directory, deployment.base = Path(temp), '/remote/run'
            write(deployment.directory / 'source-transfer.json', {'delta': False, 'bundle': True})
            deployment.site = {
                'remote_parent': '/remote', 'downloads_dir': '/materials', 'images': {'build': 'sha256:build'},
                'resources': {'control_cpus': '1'}, 'build_memory': '1g',
                'dependencies': '/deps', 'grpc_archives': '/archives', 'pg_archive': '/pg.tar',
                'spark': '/spark', 'java': '/java', 'java_tzdb': '/tzdb'}
            (Path(temp) / 'downloads').mkdir()
            (Path(temp) / 'downloads/manifest.json').write_text('{}')
            deployment.remote = Mock()
            deployment.remote.run.return_value = ''
            deployment.launch = Mock(return_value='build')
            plan = {'status': 'ready', 'components': [], 'errors': []}
            deployment.docker = Mock(side_effect=lambda *args, **kwargs:
                json.dumps({'dependency_preflight': plan}) if 'cat' in args else '')
            deployment.build_step = Mock(side_effect=RuntimeError('stop before native build'))
            deployment.site['spark_jars_sha256'] = '5' * 64
            with self.assertRaisesRegex(RuntimeError, 'stop before native build'), patch('nightly_remote.verify_spark'):
                deployment.prepare(Path(temp), {'source_sha256': 'fixture'}, 4, {})
            deployment.build_step.assert_called_once()
            build = deployment.build_step.call_args
            self.assertEqual(build.args[2], 'all')
            self.assertEqual(build.args[1][-1], '--phase')
            self.assertNotIn('--preflight-only', build.args[1])

    def test_legacy_adapter_cannot_restore_an_independent_precheck(self):
        from unittest.mock import patch
        from nightly_remote import workflow
        with patch('nightly_stages.test_deployment') as execute:
            with self.assertRaisesRegex(ValueError, 'No separate nightly precheck'):
                workflow(check_only=True)
            execute.assert_not_called()

    def fixture(self, root):
        directory = root / 'runs/example'
        directory.mkdir(parents=True)
        config = {'main_commit':'fixture', 'queries':list(range(1,100)), 'rounds':[0,1,2,3], 'engines':['lemo','spark'],
                  'nightly':{'time':'2026-11-04T12:00:00+08:00','series':'fixture','environment':{'host':'fixture'},'resources':{'cpu':2},'dataset':{'scale':10},'procedure':['fixture only'],
                             'cohorts':{str(n):list(range(1,n+1)) for n in (65,91,99)}}}
        items = []
        for q in range(1,100):
            item={'query':q}
            for engine in ('lemo','spark'):
                item[engine]=[{'round':r,'status':'failed' if q==99 else 'succeeded','seconds':100 if r==0 else (1 if engine=='lemo' else 2)} for r in range(4)]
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
            self.assertEqual(report['totals'][0]['lemo'],65)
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

    def test_report_header_uses_build_and_actual_sql_window(self):
        with tempfile.TemporaryDirectory() as temp:
            directory, config = self.fixture(Path(temp))
            config['nightly']['build_configuration'] = dict(build_type='Debug', optimization='O0')
            config['nightly']['resources'].update(worker_cpus=['0,1', '2,3'], worker_memory='8g')
            raw = json.loads((directory / 'comparison.json').read_text())
            items = raw['groups']['tpcds_sf10']
            for item in items:
                for sample in item['lemo']:
                    sample['begin_epoch'] = 1704067201
                for sample in item['spark']:
                    sample['begin_ms'] = 1704067202000
            # Include warmup, idle time, and a failed final Spark attempt.
            items[0]['lemo'][0]['begin_epoch'] = 1704067200
            items[-1]['spark'][-1]['begin_ms'] = 1704070860000
            write(directory / 'comparison.json', raw)
            preview(directory, config)
            header = (directory / 'nightly.html').read_text().split('结论摘要')[0]
            for value in ('Debug', 'O0', '2 个 × 8g', '双引擎', 'UTC+8',
                          '2024-01-01 08:00:00', '2024-01-01 09:01:02', '01:01:02'):
                self.assertIn(value, header)

    def test_report_header_does_not_infer_missing_timing_or_build(self):
        with tempfile.TemporaryDirectory() as temp:
            directory, config = self.fixture(Path(temp))
            preview(directory, config)
            header = (directory / 'nightly.html').read_text().split('结论摘要')[0]
            for key in ('编译方式', '优化等级', '测试开始', '测试结束', '测试耗时'):
                self.assertIn(f'<dt>{key}</dt><dd>未记录</dd>', header)
            self.assertIn('环境记录时间', header)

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
            write(baseline / 'report.json', dict(report, status='单轮 lemo；复用历史 Spark / oracle'))
            write(baseline / 'baseline-provenance.json', {
                'baseline': 'round-01', 'time': {'start': '2026-11-04T17:25:38+08:00'}})
            (baseline / 'report.html').write_text('<html>historical report</html>')
            original = {p.name: p.read_bytes() for p in baseline.iterdir()}
            retain(root, directory)
            archive = root / 'docs/testing/nightly-history'
            page = (archive / 'index.html').read_text()
            self.assertIn('第 1 次 · round-01', page)
            self.assertIn('../baselines/round-01/report.html', page)
            self.assertIn('单轮 lemo；复用历史 Spark / oracle', page)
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
            self.assertTrue(any(p['data-record'] == 'baseline' and p['data-metric'] == 'lemo' and p['data-value'] == '65' for p in points.values))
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
            report=preview(directory,config);report['totals'][0]['lemo']=0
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
        self.assertTrue(compare([], [], True, [0])['comparison_ok'])
        self.assertFalse(compare(a, [], True, [0])['comparison_ok'])
        with self.assertRaises(ValueError):
            compare([], [], True, [1], ['BIGINT'])
        self.assertNotEqual(normalize([['0.1']],['DOUBLE'],True),normalize([['0.10000000000000002']],['DOUBLE'],True))

    def test_order_keys_require_complete_unambiguous_output_positions(self):
        from nightly.order_keys import order_keys
        def column(*names):
            return {'type': 'COLUMN_REF', 'column_names': names}

        node = {'select_list': [column('t', 'brand'), column('hour'), column('minute')]}
        def resolve(*terms):
            return order_keys(node, ['id', 'hour', 'minute'], [{'expression': term} for term in terms])

        self.assertEqual(resolve(column('brand'), column('hour')), [0, 1])
        self.assertEqual(resolve(column('id'), column('t', 'brand')), [0, 0])
        self.assertEqual(resolve({'type': 'VALUE_CONSTANT', 'value': {'value': 3}}), [2])
        self.assertIsNone(resolve(column('id'), column('unseen')))
        self.assertIsNone(resolve(column('t', 'hour')))
        self.assertIsNone(resolve({'type': 'FUNCTION'}))
        node['select_list'][1] = column('other', 'brand')
        self.assertIsNone(resolve(column('brand')))

    def test_double_roundoff_keeps_strict_evidence_and_exact_keys(self):
        import math
        from nightly_compare import compare, normalize
        types = ['BIGINT', 'VARCHAR', 'DOUBLE']
        def check(left, right, keys=(0,)):
            return compare(normalize(left, types, True), normalize(right, types, True), True, keys, types)

        one = 1.0
        near = one + 4 * math.ulp(one)
        outside = math.nextafter(near, math.inf)
        ref = [[1, 'a', one], [1, 'b', one], [2, 'c', one]]
        tied = check([ref[1], ref[0], ref[2]], ref)
        self.assertTrue(tied['comparison_ok'] and tied['tie_order_equivalent'])
        self.assertFalse(tied['strict_comparison_ok'] or tied['double_tolerance_used'])
        actual = [ref[1], [1, 'a', near], ref[2]]
        accepted = check(actual, ref)
        self.assertTrue(accepted['comparison_ok'] and accepted['double_tolerance_used'])
        self.assertFalse(accepted['strict_comparison_ok'] or accepted['row_bag_equal'])
        self.assertFalse(check(actual, ref, None)['comparison_ok'])
        self.assertFalse(check(actual, ref, (0, 1))['comparison_ok'])
        self.assertFalse(check(actual[::-1], ref)['comparison_ok'])
        self.assertFalse(check([ref[0], ref[0], ref[2]], ref)['comparison_ok'])
        for value in [outside, None, math.inf, -math.inf, math.nan, -one, 0.0]:
            self.assertFalse(check([[1, 'a', value]], ref[:1])['comparison_ok'])
        # Each position is within tolerance, but the two distinct ORDER BY
        # values have been reversed, or collapsed into one tie.
        for pair in [(near, one), (near, near)]:
            self.assertFalse(check([[1, 'a', pair[0]], [1, 'b', pair[1]]],
                                   [[1, 'a', one], [1, 'b', near]], (2,))['comparison_ok'])

    def test_double_bag_matching_handles_reassignment_and_exact_types(self):
        import math
        from nightly_compare import compare, normalize
        u = math.ulp(1.0)
        a, b = [(1.0 + 4*u,), (1.0,)], [(1.0 + 4*u,), (1.0 + 8*u,)]
        self.assertTrue(compare(a, b, False, None, ['DOUBLE'])['comparison_ok'])
        self.assertFalse(compare(a, b, False, None, ['FLOAT'])['comparison_ok'])
        self.assertFalse(compare(a, [b[1], b[1]], False, None, ['DOUBLE'])['comparison_ok'])
        for kind, x, y in [('BIGINT', '9007199254740992', '9007199254740993'),
                           ('DECIMAL(30,20)', '1.00000000000000000001', '1.00000000000000000002'),
                           ('VARCHAR', '1', '1.0')]:
            types = [kind, 'DOUBLE']
            left = normalize([[x, 1.0]], types, True)
            right = normalize([[y, 1.0+u]], types, True)
            self.assertFalse(compare(left, right, False, None, types)['comparison_ok'])

    def test_single_round_double_check_still_requires_pg_double(self):
        import struct
        from nightly_compare import assemble_lemo_once
        with tempfile.TemporaryDirectory() as temp:
            directory = Path(temp)
            for folder in ('oracle', 'results'):
                (directory / folder).mkdir()
            write(directory/'oracle/q1.json', {'status': 'succeeded', 'types': ['DOUBLE'],
                  'rows': [['1.4844936280146734']], 'ordered': True, 'order_keys': [0]})
            write(directory/'results/q1-r0-timing.json', {'status': 'succeeded'})
            write(directory/'results/q1-r0-actual.json', [['1.4844936280146732']])
            config = {'queries': [1], 'main_commit': 'fixture', 'source_sha256': 'fixture'}
            for oid in (701, 20):
                description = struct.pack('!H', 1) + b'x\0' + struct.pack('!IhIhih', 0, 0, oid, 8, -1, 0)
                (directory/'results/q1-r0-description.hex').write_text(description.hex())
                result = assemble_lemo_once(directory, config, render_preview=False)
                check = result['queries'][0]['check']
                self.assertFalse(check['strict_comparison_ok'])
                self.assertEqual(check['comparison_ok'], oid == 701)

    def test_single_round_duckdb_validates_empty_result_without_pg_describe(self):
        from nightly_compare import assemble_lemo_once
        with tempfile.TemporaryDirectory() as temp:
            directory = Path(temp)
            for folder in ('oracle', 'results'):
                (directory / folder).mkdir()
            write(directory/'oracle/q1.json', dict(status='succeeded', types=['DOUBLE'], rows=[]))
            write(directory/'results/q1-r0-actual.json', [])
            config = dict(queries=[1], main_commit='fixture', source_sha256='fixture',
                          nightly=dict(frontend='duckdb'), mode='lemo-single-round')
            for kind in ('DOUBLE', 'FLOAT'):
                write(directory/'results/q1-r0-timing.json',
                      dict(status='succeeded', query_id='q1', frontend='duckdb', types=[kind]))
                report = assemble_lemo_once(directory, config, render_preview=False)
                self.assertEqual(report['oracle_matched'], int(kind == 'DOUBLE'))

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
        from unittest.mock import patch
        from nightly_remote import workflow
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp).resolve()
            with patch('nightly_stages.build_package', return_value=root) as build, \
                 patch('nightly_stages.test_deployment') as execute:
                self.assertEqual(workflow(root, prepare_only=True), root)
            self.assertTrue(build.call_args.args[1].prepare_only)
            execute.assert_not_called()
            self.assertFalse((root / 'docs').exists())

    def test_snapshot_excludes_tracked_runtime_roots(self):
        import subprocess
        import tarfile
        from nightly_remote import snapshot, sync_build_source
        with tempfile.TemporaryDirectory() as temp:
            root=Path(temp)/'checkout';root.mkdir()
            subprocess.run(['git','init','-q',str(root)],check=True)
            files={'src/a.cpp':'source','runs/evidence.json':'evidence',
                   'build/object.o':'object','.deps/cache':'dependency'}
            for name,value in files.items():
                path=root/name;path.parent.mkdir(parents=True,exist_ok=True)
                path.write_text(value)
            subprocess.run(['git','add','.'],cwd=root,check=True)
            subprocess.run(['git','-c','user.name=Fixture','-c','user.email=fixture@example.invalid',
                            'commit','-qm','Fixture'],cwd=root,check=True)
            evidence=Path(temp)/'snapshot';evidence.mkdir()
            (root / 'downloads').mkdir()
            (root / 'downloads/large.tar.gz').write_bytes(b'archive must stay on remote host')
            subprocess.run(['git', 'add', 'downloads'], cwd=root, check=True)
            snapshot(root,evidence)
            self.assertEqual(set(json.loads((evidence/'source-manifest.json').read_text())),{'src/a.cpp'})
            with tarfile.open(evidence/'source.tar.gz') as archive:
                self.assertEqual(archive.getnames(),['src/a.cpp'])
                archive.extractall(evidence/'source')
            sync_build_source(evidence,Path(temp)/'cache')
            self.assertEqual((Path(temp)/'cache/source/src/a.cpp').read_text(),'source')
            for name,value in files.items():
                self.assertEqual((root/name).read_text(),value)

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
        self.assertNotIn("'--preflight-only'", source)
        self.assertLess(source.index('scala.tools.nsc.Main'), source.index("self.build_step(build, [*command, '--phase'], 'all')"))
        self.assertIn("(self.site['pg_archive'],'/pg-source.tar.bz2',True)", source)
        self.assertIn("'--pg-source-archive','/pg-source.tar.bz2'", source)

    def test_site_and_fixed_sql_manifest(self):
        import hashlib
        from nightly_remote import site_config, ROOT
        config=site_config()
        self.assertEqual(config['host'],'172.18.128.194')
        self.assertTrue(config['hdfs_dataset']['prefix'].startswith('hdfs://cspark-hdfs3/'))
        self.assertEqual(config['pg_archive'], '/mnt/disk1/lemo-downloads/postgresql/postgresql-17.4.tar.bz2')
        self.assertEqual(config['spark'], '/mnt/disk1/codex-cspark-comparison-20261028/spark')
        self.assertNotIn('password',config)
        pin=json.loads((ROOT/'scripts/tpcds/query-manifest.json').read_text())['query_sha256']
        self.assertEqual(len(pin),99)
        # Some original SQLs are supplied by the pinned data bundle/extension.
        # Preflight verifies all 99 on the host; validate checked-in overrides here.
        for path in (ROOT/'scripts/tpcds/queries').glob('*.sql'):
            self.assertEqual(hashlib.sha256(path.read_bytes()).hexdigest(),pin[path.name])

    def test_evidence_hardlinks_are_copied_and_unsafe_entries_rejected(self):
        import io
        import tarfile
        from nightly_remote import extract_evidence
        for kind in ('valid', 'escape', 'missing', 'cycle', 'symlink', 'alias', 'ancestor'):
            with self.subTest(kind=kind), tempfile.TemporaryDirectory() as temp:
                root=Path(temp);bundle=root/'evidence.tar.gz';output=root/'output';output.mkdir()
                with tarfile.open(bundle,'w:gz') as archive:
                    entry=tarfile.TarInfo('results/original.log');entry.size=3;archive.addfile(entry,io.BytesIO(b'log'))
                    if kind in ('alias','ancestor'):
                        conflict=tarfile.TarInfo('results/./original.log' if kind=='alias' else 'results/original.log/child')
                        conflict.size=1;archive.addfile(conflict,io.BytesIO(b'x'))
                    link=tarfile.TarInfo('results/copy.log');link.type=tarfile.SYMTYPE if kind=='symlink' else tarfile.LNKTYPE
                    link.linkname={'valid':'results/original.log','escape':'../outside','missing':'results/missing',
                                   'cycle':'results/copy.log','symlink':'results/original.log',
                                   'alias':'results/original.log','ancestor':'results/original.log'}[kind]
                    archive.addfile(link)
                if kind=='valid':
                    extract_evidence(bundle,output)
                    self.assertEqual((output/'results/copy.log').read_bytes(),b'log')
                    self.assertNotEqual((output/'results/copy.log').stat().st_ino,(output/'results/original.log').stat().st_ino)
                else:
                    with self.assertRaises(ValueError):extract_evidence(bundle,output)
                    self.assertFalse((output/'results/original.log').exists())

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
                    for engine,folder in (('lemo','results'),('spark','spark-results')):
                        write(directory/folder/(prefix+'-timing.json'),{'round':r,'status':'succeeded','seconds':100 if r==0 else 1 if engine=='lemo' else 2})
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

    def test_nightly_stages_instance_configs_before_starting_compute(self):
        from unittest.mock import Mock
        from nightly_remote import Deployment
        from start_role import launch_spec
        from parameter_names import NAMES
        hdfs = {'prefix': 'hdfs://fixture/tpcds/'}
        for object_source, has_extensions, reorder, cbo in (
                (None, False, None, None), (hdfs, True, None, None), (hdfs, False, None, None),
                (hdfs, False, 'on', None), (hdfs, False, 'off', None),
                (hdfs, False, None, 'on'), (hdfs, False, None, 'off')):
            with self.subTest(source=object_source, extensions=has_extensions, reorder=reorder, cbo=cbo), tempfile.TemporaryDirectory() as temp:
                deployment = object.__new__(Deployment)
                deployment.directory = Path(temp)
                deployment.base = '/remote/run'
                deployment.run_id = 'fixture-run'
                deployment.site = {
                    'host': '192.0.2.10', 'ports': {'master': 33190, 'worker0': 33191, 'worker1': 33192, 'metadata':33193},
                    'images': {'lemo': 'compute'},
                    'resources': {'control_cpus': '0', 'control_memory': '2g', 'worker_cpus': ['1', '2'],
                                  'worker_memory': '4g', 'slots': 3, 'threads': 5, 'worker_execution_bytes': 123456789},
                }
                write(deployment.directory/'run.json', {'manifest': {'tables': [
                    {'name': 'orders', 'files': [{'file': 'orders/a.parquet'}, {'file': 'orders/b.parquet'}]},
                ]}})
                deployment.remote = Mock()
                deployment.launch = Mock(side_effect=lambda name, *_: name)
                events = Mock()
                events.attach_mock(deployment.remote.upload, 'upload')
                events.attach_mock(deployment.launch, 'launch')
                mounts = [('/remote/run', '/work', False), ('/data', '/work/dataset', True)]
                if has_extensions:
                    deployment.site['extensions'] = '/extensions-cache'
                    mounts += [('/extensions-cache', '/extensions', True)]
                config = {'runtime_filter': 'on'} if has_extensions else {}
                if cbo:
                    config.update(mode='lemo-trace', trace_cbo=cbo)
                if reorder:
                    config['cbo_join_reorder'] = reorder
                    config['query_timeout_seconds'] = 1800
                env = {'HOME': '/home/bench', 'LEMO_FRONTEND_PG_RPC_TIMEOUT_MS': '360000'}
                if not object_source:
                    with self.assertRaisesRegex(ValueError, 'warehouse'):
                        deployment.start_compute(config, mounts, env, object_source)
                    deployment.launch.assert_not_called()
                    continue
                deployment.owned = ['catalog-init']
                deployment.docker = Mock(return_value='0')
                deployment.cleanup = Mock(return_value=True)
                names = deployment.start_compute(config, mounts, env, object_source)
                self.assertEqual(deployment.launch.call_args_list[0].args[2][-1], '--initialize-catalog')
                deployment.docker.assert_called_once_with('wait', 'catalog-init')
                deployment.cleanup.assert_called_once_with(['catalog-init'])
                self.assertFalse(deployment.owned)
                self.assertEqual(names, ['control', 'worker0', 'worker1'])
                self.assertEqual([call[0] for call in events.mock_calls], ['upload'] * 4 + ['launch'] * 4)

                for index, (upload, launch) in enumerate(zip(deployment.remote.upload.call_args_list[:3],
                                                             deployment.launch.call_args_list[1:])):
                    local, remote = upload.args
                    name, image, command, cpus, memory, role_mounts, runtime_env, uid = launch.args
                    role = 'master' if index == 0 else 'worker'
                    instance = 'control/master' if object_source and not index else name
                    self.assertEqual(remote, f'/remote/run/instances/{instance}/conf/{role}.conf')
                    self.assertEqual(command, ['python3', '/work/release/modules/application/runtime/start_role.py', 'common' if role=='master' else role,
                                               '--instance-dir', f'/work/instances/{name}'])
                    self.assertEqual((image, cpus, memory, runtime_env, uid),
                                     ('compute', str(index), '2g' if not index else '4g', {'HOME': '/home/bench'}, 1001))
                    expected_mounts = [mount for mount in mounts if mount[1] != '/work/dataset']
                    self.assertEqual(role_mounts, expected_mounts if index and object_source else mounts)
                    args, native_env = launch_spec(role, json.loads(local.read_text()), Path('/work/release'))
                    self.assertEqual(native_env['LEMO_FRONTEND_PG_RPC_TIMEOUT_MS'], '360000')
                    if object_source:
                        self.assertEqual(native_env['LEMO_METADATA_WAREHOUSE_URI'],
                                         'hdfs://fixture/lemo/nightly/fixture-run/warehouse')
                    self.assertIn(f'192.0.2.10:{33190 + index}', args)
                    for flag, expected in (('--query-cbo-enabled', 'on' if reorder else cbo), ('--query-cbo-join-reorder-enabled', reorder)):
                        if expected and not index:
                            self.assertEqual(args.count(flag), 1)
                            self.assertEqual(args[args.index(flag) + 1], expected)
                        else:
                            self.assertNotIn(flag, args)
                    if not index:
                        self.assertNotIn('--planning-engine', args)
                        if object_source:
                            self.assertIn('/work/instances/control/master', args)
                    if index:
                        self.assertEqual(args[-2:], ['--worker-heartbeat-interval-ms', '1000'])
                        self.assertIn(f'/work/instances/{name}', args)
                        self.assertEqual(native_env['LEMO_WORKER_SLOTS'], '3')
                        self.assertEqual(native_env['LEMO_WORKER_ENGINE_THREADS'], '5')
                        self.assertEqual(native_env['LEMO_WORKER_ENGINE_MEMORY_BYTES'], '123456789')
                    else:
                        option = lambda name: NAMES['cli']['master'].get(name, name)
                        self.assertEqual(args[args.index(option('--aqe'))+1], 'off' if has_extensions else 'on')
                        timeout = '1800000' if reorder else '300000'
                        self.assertEqual(args[args.index(option('--task-timeout-ms'))+1], timeout)
                        self.assertEqual(args[args.index(option('--admission-timeout-ms'))+1], timeout)
                        self.assertEqual(args[args.index('--master-metadata-endpoint')+1],'192.0.2.10:33193')
                        self.assertEqual(args[args.index('--master-managed-namespace')+1],'business=local.nightly')
                        self.assertEqual(args[args.index('--master-catalog-table') + 1],
                                         'external_orders=external.tpcds.orders')
                        self.assertNotIn('--master-shared-table',args)
                        self.assertNotIn('--master-object-table',args)
                        if has_extensions:
                            self.assertIn('runtime-filter=on', args)
                            self.assertEqual(args[args.index(option('--extensions'))+1], '/extensions')
                        else:
                            self.assertNotIn(option('--extensions'), args)

                metadata=json.loads(deployment.remote.upload.call_args_list[-1].args[0].read_text())
                _,metadata_env=launch_spec('metadata',metadata,Path('/work/release'))
                self.assertEqual(metadata['metadata_listen_endpoint'],'192.0.2.10:33193')
                if object_source:
                    self.assertEqual(metadata['metadata_state_directory'], '/work/instances/control/metadata')
                    self.assertEqual(metadata_env['LEMO_METADATA_WAREHOUSE_URI'],
                        'hdfs://fixture/lemo/nightly/fixture-run/warehouse')

    def test_first_iceberg_publication_verifies_transfer_and_cleans_only_private_staging(self):
        from unittest.mock import Mock, patch
        from nightly_remote import publish_hdfs_dataset
        prefix = 'hdfs://192.0.2.2:48400/bench/sf10/'
        site = {'hdfs_dataset': {'prefix': 'hdfs://fixture/bench/sf10/'},
                'remote_parent': '/remote', 'dataset': '/data'}
        manifest = {'tables': [{'files': [{'file': 'orders/part.parquet'}]}]}
        staging = '/remote/lemo-publication.1234567890'

        def publisher(command, *, check):
            self.assertTrue(check)
            self.assertEqual(command[-1], site['hdfs_dataset']['prefix'] + 'iceberg')
            self.assertEqual((command[-3] / 'orders/part.parquet').read_bytes(), b'input')
            command[-2].mkdir()
            (command[-2] / 'publication.json').write_text('{}')

        for failure in (None, 'sha256sum', '-put', '-mv'):
            with self.subTest(failure=failure), patch('test_environment.Environment') as environment, \
                 patch('nightly_remote.subprocess.run', side_effect=publisher):
                remote = Mock()
                remote.download.side_effect = lambda src, dst: dst.write_bytes(b'input')
                commands = []
                def upload(path, target):
                    self.assertEqual(target, staging + '/iceberg.tar')
                    commands.append(['upload', hashlib.sha256(path.read_bytes()).hexdigest()])

                def execute(command, **kwargs):
                    commands.append(command)
                    if command[0] == 'mktemp':
                        return staging
                    if command[0] == 'sha256sum':
                        self.assertEqual(kwargs['input'], commands[-2][1] + '  ' + staging + '/iceberg.tar\n')
                    if failure in command:
                        raise RuntimeError('fixture transfer or publication conflict')
                    return ''

                remote.run.side_effect = execute
                remote.upload.side_effect = upload
                args = remote, site, ['hdfs'], prefix, manifest, object()
                if failure:
                    with self.assertRaisesRegex(RuntimeError, 'fixture transfer'):
                        publish_hdfs_dataset(*args)
                else:
                    publish_hdfs_dataset(*args)
                environment.return_value.ensure.assert_called_once_with({'python'}, prepare=True)
                self.assertEqual(commands[-1], ['rm', '-r', '--', staging])
                actions = [cmd[2] for cmd in commands if cmd[0] == 'hdfs']
                if failure == 'sha256sum':
                    self.assertEqual(actions, ['-ls'])
                    continue
                pending = commands[-2][-1]
                self.assertRegex(pending.removeprefix(prefix), r'^\.publication-[0-9a-f]{32}$')
                self.assertEqual(commands[-2], ['hdfs', 'dfs', '-rm', '-r', pending])
                self.assertEqual(actions, ['-ls', '-mkdir', '-put'] +
                                 ([] if failure == '-put' else ['-mv']) + ['-rm'])
                if failure != '-put':
                    self.assertEqual(commands[-3], ['hdfs', 'dfs', '-mv', pending + '/iceberg', prefix])

    def test_host_publication_uses_owned_offline_container_and_checks_archive_before_hdfs(self):
        from unittest.mock import Mock
        from nightly_remote import Deployment, publish_hdfs_dataset
        staging = '/data/lemo-publication.0123456789'
        prefix = 'hdfs://192.0.2.1:8020/bench/'
        warehouse = 'hdfs://fixture/bench/'
        site = {'remote_parent': '/data', 'dataset': '/dataset', 'downloads_dir': '/materials',
                'hdfs_dataset': {'prefix': warehouse, 'publish_on_host': True},
                'resources': {'control_cpus': '0-3', 'control_memory': '8g'}, 'images': {'build': 'image'}}
        for checksum in ('a' * 64, 'invalid'):
            with self.subTest(checksum=checksum), tempfile.TemporaryDirectory() as tmp:
                remote = Mock()
                deployment = Mock(site=site, remote=remote, directory=Path(tmp),
                                  owned=['publisher'], prepared_base='/package')
                deployment.stage_iceberg = lambda *args: Deployment.stage_iceberg(deployment, *args)
                deployment.launch.return_value = 'publisher'
                deployment.docker.return_value = checksum
                remote.run.side_effect = lambda cmd, **kw: staging if cmd[0] == 'mktemp' else ''
                args = remote, site, ['hdfs'], prefix, {}, object(), deployment
                if checksum == 'invalid':
                    with self.assertRaisesRegex(ValueError, 'archive checksum'):
                        publish_hdfs_dataset(*args)
                else:
                    publish_hdfs_dataset(*args)
                remote.download.assert_not_called()
                remote.upload.assert_not_called()
                launch = deployment.launch.call_args
                self.assertEqual(launch.args[3:5], ('0-3', '8g'))
                self.assertEqual(launch.kwargs['network'], 'none')
                self.assertEqual(launch.args[5], [('/dataset', '/dataset', True), ('/materials', '/downloads', True),
                                                 ('/package/source', '/source', True), (staging, '/staging', False)])
                self.assertEqual(deployment.docker.call_args_list[0].args[-1], warehouse + 'iceberg')
                deployment.docker.assert_called_with('rm', '-f', 'publisher')
                self.assertFalse(deployment.owned)
                commands = [c.args[0] for c in remote.run.call_args_list]
                self.assertEqual(commands[-1], ['rm', '-r', '--', staging])
                if checksum == 'invalid':
                    self.assertFalse(any('-put' in cmd for cmd in commands))
                else:
                    check = next(c for c in remote.run.call_args_list if 'iceberg.tar' in c.kwargs.get('input', ''))
                    self.assertEqual(check.kwargs['input'], checksum + '  ' + staging + '/iceberg.tar\n')
                    self.assertLess(remote.run.call_args_list.index(check), next(i for i, c in enumerate(commands) if '-put' in c))

    def test_iceberg_publication_reuses_immutable_warehouse_and_rejects_bad_receipts(self):
        from unittest.mock import Mock
        from nightly_remote import publication_checks, publish_hdfs_dataset
        remote = Mock()
        prefix = 'hdfs://192.0.2.2:48400/bench/sf10/'
        remote.run.return_value = prefix + 'iceberg\n'
        site = {'hdfs_dataset': {'prefix': 'hdfs://fixture/bench/sf10/'}}
        publish_hdfs_dataset(remote, site, ['hdfs'], prefix, {}, object())
        remote.run.assert_called_once_with(['hdfs', 'dfs', '-ls', '-C', prefix], timeout=90)
        remote.upload.assert_not_called()
        manifest = {'tables': []}
        for receipt in ({'dataset': manifest, 'warehouse': 'other'},
                        {'dataset': manifest, 'warehouse': 'lake', 'files': {}},
                        {'dataset': manifest, 'warehouse': 'lake', 'files': {'catalog.json': 'a'*64, '../a': 'a'*64}}):
            with self.assertRaises(ValueError):
                publication_checks(json.dumps(receipt), 'lake', manifest)

    def test_hdfs_verifier_streams_each_file_and_rejects_incomplete_inputs(self):
        """Run the actual Java 8 verifier against a local test double for Hadoop's file API."""
        import shutil
        import subprocess
        if not shutil.which('javac') or not shutil.which('java'):
            self.skipTest('JDK needed for the isolated HDFS verifier fixture')
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            (root / 'HdfsConfiguration.java').write_text(
                'package org.apache.hadoop.hdfs; public class HdfsConfiguration {}')
            (root / 'Path.java').write_text("""
                package org.apache.hadoop.fs;
                public class Path {
                    final String uri;
                    public Path(String uri) { this.uri = uri; }
                }""")
            (root / 'FileSystem.java').write_text("""
                package org.apache.hadoop.fs;
                import java.io.*;
                import java.net.URI;
                import java.util.concurrent.*;
                import java.util.concurrent.atomic.AtomicInteger;
                import org.apache.hadoop.hdfs.HdfsConfiguration;
                public class FileSystem implements Closeable {
                    private static boolean created;
                    private boolean checks;
                    private final AtomicInteger active = new AtomicInteger();
                    private final AtomicInteger closed = new AtomicInteger();
                    private final CountDownLatch overlap = new CountDownLatch(
                        Boolean.getBoolean("test.overlap") ? 4 : 0);
                    public static FileSystem newInstance(URI uri, HdfsConfiguration conf) {
                        if (created || !"192.0.2.2:48400".equals(uri.getAuthority())) throw new AssertionError();
                        created = true;
                        return new FileSystem();
                    }
                    public void setVerifyChecksum(boolean value) { checks = value; }
                    public InputStream open(Path path) throws IOException {
                        if (!checks) throw new AssertionError();
                        if (active.incrementAndGet() > 4) throw new AssertionError("too many open files");
                        overlap.countDown();
                        try {
                            if (!overlap.await(5, TimeUnit.SECONDS)) throw new AssertionError("no overlap");
                        } catch (InterruptedException e) {
                            throw new IOException(e);
                        }
                        return new FilterInputStream(new FileInputStream(new File(URI.create(path.uri).getPath()).getName())) {
                            public void close() throws IOException {
                                super.close();
                                closed.incrementAndGet();
                                active.decrementAndGet();
                            }
                        };
                    }
                    public void close() { System.err.println("client closed: " + closed + " streams"); }
                }""")
            source = Path(__file__).resolve().parent / 'nightly/HdfsVerify.java'
            subprocess.run(['javac', '-proc:none', '-source', '8', '-target', '8', '-d', tmp,
                            'Path.java', 'FileSystem.java', 'HdfsConfiguration.java', str(source)],
                           cwd=tmp, check=True, timeout=30)
            prefix = 'hdfs://192.0.2.2:48400/bench/sf10/'
            files = {'empty': b'', 'data': bytes(range(256)) * 2049, 'small': b'abc'}
            for name, data in files.items():
                (root / name).write_bytes(data)
            lines = [hashlib.sha256(data).hexdigest() + '  ' + prefix + name + '\n' for name, data in files.items()]
            checks = ''.join(lines)
            batch = list(lines)
            for i in range(497):
                name = f'part-{i}'
                data = str(i).encode()
                (root / name).write_bytes(data)
                batch.append(hashlib.sha256(data).hexdigest() + '  ' + prefix + name + '\n')
            verified = subprocess.run(['java', '-Dtest.overlap=true', '-cp', tmp, 'HdfsVerify', prefix, '500'],
                                      cwd=tmp, input=''.join(batch), capture_output=True, text=True, timeout=20)
            self.assertEqual(verified.returncode, 0, verified.stderr)
            self.assertEqual(verified.stdout.strip(), 'HDFS_SHA256_OK 500')
            self.assertIn('client closed: 500 streams', verified.stderr)

            for case, payload, error in (
                    ('bad digest', checks.replace(prefix + 'data', prefix + 'small'), 'SHA-256 mismatch: ' + prefix + 'small'),
                    ('missing', checks.replace(prefix + 'empty', prefix + 'missing'), 'read failed: ' + prefix + 'missing'),
                    ('truncated', ''.join(lines[:-1]), 'Invalid HDFS checklist entry 3'),
                    ('excess', checks + lines[0], 'Unexpected extra HDFS checklist entry'),
                    ('wrong namenode', checks.replace('192.0.2.2', '192.0.2.3'), 'Invalid HDFS checklist entry 1')):
                with self.subTest(case=case):
                    result = subprocess.run(['java', '-cp', tmp, 'HdfsVerify', prefix, '3'], cwd=tmp,
                                            input=payload, capture_output=True, text=True, timeout=15)
                    self.assertIn('client closed', result.stderr)
                    self.assertNotEqual(result.returncode, 0)
                    self.assertIn(error, result.stderr)
                    self.assertNotIn('HDFS_SHA256_OK', result.stdout)

    def test_nightly_hdfs_preflight_pins_the_active_endpoint_and_files(self):
        from unittest.mock import Mock
        from nightly_remote import verify_hdfs_dataset
        remote = Mock()
        props = {'dfs.ha.namenodes.fixture': 'n1,n2',
                 'dfs.namenode.rpc-address.fixture.n1': 'nn1:48400',
                 'dfs.namenode.http-address.fixture.n1': 'nn1:9870',
                 'dfs.namenode.rpc-address.fixture.n2': '192.0.2.2:48400',
                 'dfs.namenode.http-address.fixture.n2': '0.0.0.0:48401'}
        def xml():
            return '<configuration>' + ''.join(
                f'<property><name>{k}</name><value>{v}</value></property>' for k,v in props.items()) + '</configuration>'
        manifest = {'tables': [{'name': 'orders'}]}
        index = {'tables': [{'name': 'orders', 'namespace': 'tpcds', 'metadata-location':
                             'hdfs://fixture/bench/sf10/iceberg/tpcds/orders/metadata/v1.metadata.json'}]}
        index_sha = hashlib.sha256(json.dumps(index, sort_keys=True).encode()).hexdigest()
        files = {'catalog.json': index_sha, 'tpcds/orders/metadata/v1.metadata.json': 'c' * 64,
                 'tpcds/orders/metadata/version-hint.text': 'd' * 64}
        receipt = json.dumps({'dataset': manifest, 'warehouse': 'hdfs://fixture/bench/sf10/iceberg', 'files': files})
        remote.run.side_effect = ['nn1:48400 standby\nnn2:48400 active\n',
                                  '192.0.2.2 STREAM nn2\n192.0.2.2 DGRAM\n', xml(), receipt, 'HDFS_SHA256_OK 4\n']
        site = {'java': '/java', 'hdfs_dataset': {'prefix': 'hdfs://fixture/bench/sf10/',
                                                 'hadoop': '/hadoop', 'conf': '/conf'}}
        checksum = 'a' * 64
        deployment = Mock(prepared_base='/package')
        def verify(checks):
            return verify_hdfs_dataset(remote, site, checks, manifest, deployment=deployment)
        endpoint = verify([(checksum, 'orders/part.parquet')])
        self.assertEqual(endpoint, ('192.0.2.2:48400', 'http://192.0.2.2:48401'))
        self.assertEqual(remote.run.call_args.kwargs['input'],
                         checksum + '  hdfs://192.0.2.2:48400/bench/sf10/orders/part.parquet\n' +
                         ''.join(sha + '  hdfs://192.0.2.2:48400/bench/sf10/iceberg/' + name + '\n'
                                 for name, sha in files.items()))
        self.assertEqual(remote.run.call_args.args[0], [
            'env', 'JAVA_HOME=/java', 'HADOOP_CONF_DIR=/conf', '/hadoop/bin/hadoop', 'jar',
            '/package/full-runner.jar', 'HdfsVerify', 'hdfs://192.0.2.2:48400/bench/sf10/', '4'])
        self.assertEqual(remote.run.call_args.kwargs['timeout'], 600)
        self.assertEqual(sum('jar' in call.args[0] for call in remote.run.call_args_list), 1)
        for result in ('', 'HDFS_SHA256_OK 2', RuntimeError('HDFS SHA-256 mismatch')):
            with self.subTest(result=result):
                remote.run.side_effect = ['nn2:48400 active\n', '192.0.2.2 STREAM nn2\n', xml(), receipt, result]
                with self.assertRaisesRegex((ValueError, RuntimeError), 'HDFS SHA-256'):
                    verify([])

        del props['dfs.namenode.http-address.fixture.n2']
        remote.run.side_effect = ['nn2:48400 active\n', '192.0.2.2 STREAM nn2\n', xml()]
        with self.assertRaisesRegex(ValueError, 'WebHDFS address'):
            verify([])
        props['dfs.http.policy'] = 'HTTPS_ONLY'
        props['dfs.namenode.https-address.fixture.n2'] = 'nn2:9871'
        remote.run.side_effect = ['nn2:48400 active\n', '192.0.2.2 STREAM nn2\n', xml(), receipt, 'HDFS_SHA256_OK 3\n']
        self.assertEqual(verify([]), ('192.0.2.2:48400', 'https://nn2:9871'))
        remote.reset_mock()
        remote.run.side_effect = ['nn1:48400 standby\nnn2:48400 standby\n']
        with self.assertRaisesRegex(ValueError, 'expected one active NameNode'):
            verify([(checksum, 'orders/part.parquet')])
        remote.run.assert_called_once()

    def test_import_uses_webhdfs_and_keeps_native_read_endpoint(self):
        from unittest.mock import Mock
        from nightly_remote import Deployment
        deployment = object.__new__(Deployment)
        deployment.site = {'resources': {}, 'dataset': '/data', 'hdfs_dataset': {'prefix': 'hdfs://fixture/data/'}}
        deployment.base = '/remote/run'
        deployment.start_compute = Mock(side_effect=RuntimeError('stop before launching'))
        with self.assertRaisesRegex(RuntimeError, 'stop before launching'):
            deployment.install({'nightly': {'environment': {'hdfs_web_endpoint': 'http://192.0.2.2:48401',
                                                            'hdfs_rpc_endpoint': '192.0.2.2:48400'}}})
        env = deployment.start_compute.call_args.args[2]
        self.assertEqual(env['LEMO_STORAGE_HDFS_WEB_ENDPOINT'], 'http://192.0.2.2:48401')
        self.assertEqual(env['LEMO_STORAGE_HDFS_RPC_ENDPOINT'], '192.0.2.2:48400')
        self.assertEqual(env['LEMO_STORAGE_HDFS_READ_BACKEND'], 'libhdfspp')
        self.assertEqual(env['LEMO_STORAGE_HDFS_USER'], 'bench')
        self.assertNotIn('LEMO_STORAGE_HDFS_TABLE_WRITE_BACKEND', env)
        deployment.site['hdfs_dataset']['table_write_backend'] = 'native'
        with self.assertRaisesRegex(RuntimeError, 'stop before launching'):
            deployment.install({'mode': 'lemo-single-round', 'nightly': {'environment': {
                'hdfs_web_endpoint': 'http://192.0.2.2:48401', 'hdfs_rpc_endpoint': '192.0.2.2:48400'}}})
        self.assertEqual(deployment.start_compute.call_args.args[2],
                         dict(env, LEMO_STORAGE_HDFS_TABLE_WRITE_BACKEND='native'))

    def test_nightly_pg_client_keeps_its_process_environment(self):
        from unittest.mock import Mock, patch
        from nightly_remote import Deployment
        deployment = object.__new__(Deployment)
        deployment.site = {'resources': {}, 'dataset': '/data','host':'host','ports':{'metadata':33193},
                           'object_source': {'prefix': 'hdfs://warehouse/dataset/'}, 'extensions': '/extensions'}
        deployment.directory=Path('/local/run')
        deployment.remote=Mock()
        deployment.base = '/remote/run'
        deployment.start_compute = Mock(return_value=['control', 'worker0', 'worker1'])
        deployment.docker = Mock()
        deployment.wait = Mock(side_effect=RuntimeError('stop at PG readiness'))
        with patch('nightly_remote.read',return_value={}), patch('nightly_remote.write'), \
             self.assertRaisesRegex(RuntimeError, 'stop at PG readiness'):
            deployment.install({'mode': 'lemo-trace', 'shuffle_output_budgets': {'memory': 0}})
        client = deployment.docker.call_args.args[-1]
        deployment.docker.assert_called_once_with(
            'exec', '-d', '-e', 'LEMO_FRONTEND_PG_RPC_TIMEOUT_MS=360000',
            '-e', 'LEMO_EXTENSION_DIRECTORY=/extensions',
            '-e', 'LEMO_WORKER_SHUFFLE_PARQUET_EXPERIMENT=baseline', '-e', 'LEMO_WORKER_SHUFFLE_OUTPUT_MEMORY_BYTES=0',
            'control', 'sh', '-c',
            client,
        )
        import subprocess
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            (root / 'logs').mkdir()
            script = root / 'source/scripts/nightly/lemo_client.py'
            script.parent.mkdir(parents=True)
            command = ['sh', '-c', client.replace('/work/', './')]
            error = root / 'harness-error'
            script.write_text('raise SystemExit(23)')
            self.assertEqual(subprocess.run(command, cwd=root).returncode, 23)
            self.assertIn('status 23', error.read_text())
            error.write_text('existing diagnostic')
            self.assertEqual(subprocess.run(command, cwd=root).returncode, 23)
            self.assertEqual(error.read_text(), 'existing diagnostic')
            error.unlink()
            script.write_text("open('lemo.ready', 'w').close()")
            subprocess.run(command, cwd=root, check=True)
            self.assertFalse(error.exists())
        deployment.wait.assert_called_once_with('lemo.ready', 180, ['control', 'worker0', 'worker1'])
        deployment.site['lemo_ready_timeout_seconds'] = 0
        deployment.site.pop('object_source')
        deployment.site['hdfs_dataset'] = {'prefix': 'hdfs://warehouse/dataset/'}
        with patch('nightly_remote.read', return_value={}), patch('nightly_remote.write'), \
             self.assertRaisesRegex(RuntimeError, 'stop at PG readiness'):
            deployment.install({'query_timeout_seconds': 1800, 'nightly': {'environment': {
                'hdfs_rpc_endpoint': '192.0.2.2:48400', 'hdfs_web_endpoint': 'http://192.0.2.2:48401'}}})
        deployment.wait.assert_called_with('lemo.ready', None, ['control', 'worker0', 'worker1'])
        self.assertIn('LEMO_FRONTEND_PG_RPC_TIMEOUT_MS=1860000', deployment.docker.call_args.args)

    def test_indefinite_ready_wait_still_checks_client_and_container_failure(self):
        from unittest.mock import Mock, patch
        from nightly_remote import Deployment
        deployment = object.__new__(Deployment)
        deployment.base = '/remote/run'
        deployment.remote = Mock()
        deployment.docker = Mock(return_value='true false')
        with patch('nightly_remote.time.sleep'), patch('nightly_remote.time.monotonic', return_value=1e10):
            deployment.remote.run.side_effect = ['', 'READY']
            deployment.wait('lemo.ready', None, ['control'])
            deployment.docker.assert_called_once()
            deployment.remote.run.side_effect = ['import failed', '']
            with self.assertRaisesRegex(RuntimeError, 'import failed'):
                deployment.wait('lemo.ready', None, ['control'])
            deployment.docker.return_value = 'false true'
            with self.assertRaisesRegex(RuntimeError, 'container exited or OOM'):
                deployment.wait('lemo.ready', None, ['control'])

    def test_install_records_spark_release_and_verified_jar_digest(self):
        from unittest.mock import patch
        from bootstrap_pg import SHA256
        from nightly_remote import preflight, site_config, DEFAULT_SITE, ROOT
        site = site_config(DEFAULT_SITE)
        release = 'Spark 3.5.2 (git revision bb7846dd487)'
        def run(cmd, **kwargs):
            if cmd == ['cat', site['dataset'] + '/manifest.json']:
                # The published SF10 manifest has no trailing newline.
                return (ROOT / 'scripts/nightly/dataset.json').read_text().removesuffix('\n')
            if cmd[0] == 'sha256sum':
                return '\n'.join([site['java_sha256'], site['oracle_module_sha256'], SHA256, site['java_tzdb_sha256']])
            if cmd == ['cat', site['spark'] + '/RELEASE']:
                return release
            if cmd[:2] == ['bash', '-c'] and cmd[-1] == site['spark']:
                return site['spark_jars_sha256'] + '  -'
            if cmd[:3] == ['docker', 'image', 'inspect']:
                return json.dumps([{'Id': cmd[-1], 'Architecture': 'amd64'}])
            return ''
        with patch('nightly_remote.Remote') as remote, patch('nightly_remote.verify_hdfs_dataset',
                                                              return_value=('192.0.2.1:48400', 'http://192.0.2.1:48401')):
            remote.return_value.run.side_effect = run
            facts = preflight(site)
        self.assertEqual(facts['spark_release'], release)
        self.assertEqual(facts['spark_jars_sha256'], site['spark_jars_sha256'])
        self.assertEqual(facts['hdfs_rpc_endpoint'], '192.0.2.1:48400')

    def test_native_hdfs_initialization_uses_fixed_index(self):
        from unittest.mock import Mock, patch
        from nightly_remote import Deployment
        deployment = object.__new__(Deployment)
        deployment.site = {'resources': {}, 'dataset': '/data', 'host': 'host', 'ports': {'metadata': 33193},
                           'hdfs_dataset': {'prefix': 'hdfs://fixture/tpcds/', 'table_write_backend': 'native'}}
        deployment.base = '/remote/run'
        deployment.directory = Path('/local/run')
        deployment.remote = Mock()
        deployment.start_compute = Mock(return_value=['control', 'worker0', 'worker1'])
        deployment.docker = Mock()
        deployment.wait = Mock(side_effect=RuntimeError('stop at PG readiness'))
        with patch('nightly_remote.read', return_value={}), patch('nightly_remote.write') as save, \
             self.assertRaisesRegex(RuntimeError, 'stop at PG readiness'):
            deployment.install({'nightly': {'environment': {'hdfs_rpc_endpoint': '192.0.2.1:48400',
                                                            'hdfs_web_endpoint': 'http://192.0.2.1:48401'}}})
        self.assertEqual(deployment.start_compute.call_args.args[2]['LEMO_STORAGE_HDFS_TABLE_WRITE_BACKEND'], 'native')
        run = save.call_args.args[1]
        self.assertEqual(run['external_connector'], 'iceberg-static')
        self.assertEqual(run['external_warehouse'], 'hdfs://fixture/tpcds/iceberg')

    def test_object_trace_passes_the_mounted_extension_directory(self):
        from unittest.mock import Mock
        from nightly_remote import Deployment
        deployment = object.__new__(Deployment)
        source = {'prefix': 's3://fixture/tpcds/'}
        deployment.site = {'resources': {}, 'dataset': '/data', 'object_source': source,
                           'extensions': '/pinned-extensions'}
        deployment.base = '/remote/run'
        deployment.start_compute = Mock(side_effect=RuntimeError('stop before launch'))
        with self.assertRaisesRegex(RuntimeError, 'stop before launch'):
            deployment.install({'mode': 'lemo-trace'})
        _, mounts, env, actual_source = deployment.start_compute.call_args.args
        self.assertEqual(actual_source, source)
        self.assertIn(('/pinned-extensions', '/extensions', True), mounts)
        self.assertEqual(env['LEMO_EXTENSION_DIRECTORY'], '/extensions')

    def test_nightly_preflight_requires_the_packaged_role_launcher(self):
        from nightly_remote import digest, prepared_input
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            (root/'CMakeLists.txt').touch()
            (root/'scripts').mkdir()
            launcher = root/'modules/application/runtime/start_role.py'
            launcher.parent.mkdir(parents=True)
            launcher.write_text('fixture')
            package = root/'prepared'
            package.mkdir()
            write(package/'state.json', {'status': 'prepared'})
            write(package/'source-manifest.json', {'CMakeLists.txt': digest(root/'CMakeLists.txt'),
                  str(launcher.relative_to(root)): digest(launcher)})
            write(package/'release-manifest.json', {'files': {}})
            with self.assertRaisesRegex(ValueError, '缺少当前角色启动脚本'):
                prepared_input(root, package)
            write(package/'release-manifest.json', {'files': {'modules/application/runtime/start_role.py': digest(launcher)}})
            self.assertEqual(prepared_input(root, package)[0], package)
            module = root/'modules/cluster/worker/client.cmake'
            module.parent.mkdir(parents=True)
            module.write_text('add_library(worker_client INTERFACE)\n')
            manifest = {'CMakeLists.txt': digest(root/'CMakeLists.txt'),
                        str(launcher.relative_to(root)): digest(launcher),
                        str(module.relative_to(root)): digest(module)}
            write(package/'source-manifest.json', manifest)
            self.assertEqual(prepared_input(root, package)[0], package)
            module.write_text('add_library(worker_client STATIC client.cpp)\n')
            with self.assertRaisesRegex(ValueError, '制品源码与当前构建输入不一致'):
                prepared_input(root, package)
            module.unlink()
            with self.assertRaisesRegex(ValueError, '制品源码与当前构建输入不一致'):
                prepared_input(root, package)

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
            state=[{'Config':{'Labels':{'lemo.nightly':'fixture'}}}]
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
            with self.assertRaisesRegex(ValueError,'install_deploy.py first'):
                nightly_remote.workflow(Path(temp))
            prepare.assert_not_called()
            preflight.assert_not_called()

    def test_heartbeat_reports_and_failure_page(self):
        import time
        from nightly_remote import Progress
        with tempfile.TemporaryDirectory() as temp:
            directory=Path(temp)
            with Progress(directory,interval=.01) as progress:
                progress.stage='等待 lemo R1'
                deadline=time.monotonic()+1
                while time.monotonic()<deadline and json.loads((directory/'state.json').read_text())['status']!='等待 lemo R1':
                    time.sleep(.02)
                self.assertEqual(json.loads((directory/'state.json').read_text())['status'],'等待 lemo R1')
                progress.update('失败：fixture', terminal=True)
            self.assertIn('失败：fixture',(directory/'nightly.html').read_text())
            self.assertFalse((directory/'history.json').exists())
            with Progress(directory) as progress:
                progress.update('next stage')
                self.assertIn('next stage', (directory/'nightly.html').read_text())
                (directory/'nightly.html').write_text('rendered SQL results')
                progress.update('complete', terminal=True)
            self.assertEqual((directory/'nightly.html').read_text(), 'rendered SQL results')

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
            items[0]['lemo'][1]['status']='failed'
            items[1]['spark'][2]['status']='failed'
            for key in ('checks','oracle_checks'):
                items[2][key][1]['comparison_ok']=False
            items[3]['oracle_checks']=[]
            write(path,raw)
            preview(directory,config)
            page=(directory/'nightly.html').read_text()
            self.assertIn('lemo 与 oracle 相同',page)
            self.assertIn('执行失败（lemo / Spark）',page)
            self.assertIn('oracle 相同（lemo / Spark）',page)
            self.assertIn('2 / 2',page)
            self.assertIn(' / —',page)
            self.assertIn('双引擎结果一致',page)
            self.assertIn('<details><summary>基本信息与测试过程</summary>',page)
            self.assertNotIn('<h3>功能</h3>',page)
            self.assertNotIn('执行失败 SQL：',page)


    def test_trace_rebuild_waits_for_master_and_reads_only_new_pg_events(self):
        import runpy
        from unittest.mock import Mock, patch
        with patch.object(Path, 'read_text', return_value=json.dumps({'master_endpoint': 'fixture'})):
            client = runpy.run_path(str(Path(__file__).parent / 'nightly/lemo_client.py'))
        from nightly.trace_services import start_frontend
        command = Mock(side_effect=[RuntimeError('starting'), 'header', 'header\n' + 'a b c d alive 0 0\n' * 2, ''])
        with tempfile.TemporaryDirectory() as directory, patch('time.sleep'), \
             patch.dict(client['idle'].__globals__, command=command, FRONT=Path(directory)):
            front = Path(directory)
            start_frontend(['pg'], front, command, ['bin', 'cluster-members', 'fixture'], client['idle'])
            self.assertEqual([call.args[0][1] for call in command.call_args_list], ['cluster-members'] * 3 + ['start'])
            (front / 'logs').mkdir()
            first = front / 'logs/pg-1.log'
            first.write_text('{"event":"startup_cost","old":true}\n')
            offsets = client['trace_offsets']()
            with first.open('a') as stream:
                stream.write('log\n{"event":"startup_timing"}\n')
            (front / 'logs/pg-2.log').write_text('{"event":"other"}\n{"event":"startup_cost"}\n')
            client['collect_startup'](front, offsets)
            self.assertEqual(json.loads((front / 'frontend-startup.json').read_text()),
                             [{'event': 'startup_timing'}, {'event': 'startup_cost'}])

    def test_extended_idle_wait_requires_all_workers_to_drain(self):
        import runpy
        from unittest.mock import Mock, patch
        for timeout in (300, 1800):
            config = {'master_endpoint': 'fixture', 'query_timeout_seconds': timeout}
            with patch.object(Path, 'read_text', return_value=json.dumps(config)):
                client = runpy.run_path(str(Path(__file__).parent / 'nightly/lemo_client.py'))
            idle = client['idle']
            worker = 'a b c d alive 0 0\n'
            command = Mock(side_effect=['header\n' + worker + 'a b c d alive 0 1\n', 'header\n' + worker * 2])
            with patch.dict(idle.__globals__, command=command), patch('time.sleep'), \
                 patch('time.monotonic', side_effect=[0, 1, 61]):
                if timeout == 300:
                    with self.assertRaisesRegex(RuntimeError, 'Workers did not become idle'):
                        idle()
                else:
                    idle()
                    self.assertEqual(command.call_count, 2)

    def test_nightly_duckdb_cli_preserves_empty_rows_nulls_and_escapes(self):
        from nightly.duckdb_sql import decode_rows
        self.assertEqual(decode_rows(b'', 1), [])
        self.assertEqual(decode_rows(b'\n', 1), [['']])
        self.assertEqual(decode_rows(b'\\N\t\\\\N\t\\t\\n\\r\\0\t\n', 4), [[None, r'\N', '\t\n\r\0', '']])
        for output in (b'a\n', b'a\tb'):
            with self.assertRaises(ValueError):
                decode_rows(output, 2)

    def test_nightly_duckdb_timeout_cancels_without_resubmitting(self):
        from nightly.duckdb_sql import execute
        from unittest.mock import patch
        import subprocess
        with patch('subprocess.Popen') as launch:
            client = launch.return_value.__enter__.return_value
            client.communicate.side_effect = [subprocess.TimeoutExpired('frontend', 3), (b'partial', b'')]
            rows, errors, evidence = execute('lemo', 'localhost:1234', 'SELECT 1', 3)
            self.assertEqual((rows, errors[0]['C'], evidence), ([], '57014', None))
            launch.assert_called_once()
            client.terminate.assert_called_once()
            self.assertEqual([c.kwargs['timeout'] for c in client.communicate.call_args_list], [3, 60])

    def test_nightly_duckdb_requires_binding_even_on_empty_results(self):
        from nightly_compare import check_duckdb_binding
        from nightly.duckdb_sql import binding
        raw = b'{"event":"duckdb_query_bound","types":"DOUBLE|DECIMAL(18,2)","query_id":"q1"}\n'
        sample = dict(frontend='duckdb', **binding(raw))
        check_duckdb_binding(sample, ['double', 'decimal(18,2)'])
        for bad in (dict(sample, frontend='pg'), dict(sample, query_id=''), dict(sample, types=[]),
                    dict(sample, types=['FLOAT', 'DECIMAL(18,2)'])):
            with self.assertRaises(ValueError):
                check_duckdb_binding(bad, ['DOUBLE', 'DECIMAL(18,2)'])
        with self.assertRaises(ValueError):
            binding(raw + raw)

    def test_nightly_binds_external_source_and_commits_managed_table_by_sql(self):
        from nightly.iceberg_sql import initialize
        from unittest.mock import Mock
        client = Mock()
        table = {'name': 'call_center', 'rows': 24, 'fields': [{'name': 'cc_id', 'type': 'BIGINT'}]}
        def query(sql, command_tags=None):
            if sql.startswith('INSERT'):
                command_tags.append('INSERT 0 24')
            rows = [['generated DDL']] if 'lemo_source_ddl' in sql else [['24']]
            return rows, [], None, None
        client.query.side_effect = query
        initialize(client, [table])
        statements = [c.args[0] for c in client.query.call_args_list]
        self.assertEqual(statements[3:], [
            "SELECT pg_catalog.lemo_source_ddl('external_tpcds','call_center','external_call_center')",
            'generated DDL', 'CREATE TABLE business."call_center" ("cc_id" BIGINT)',
            'INSERT INTO business."call_center" SELECT * FROM external_tpcds."call_center"',
            'SELECT count(*) FROM business."call_center"'])
        with self.assertRaisesRegex(ValueError, 'invalid SF10 table name'):
            initialize(client, [dict(table, name="a'b")])
        with self.assertRaisesRegex(RuntimeError, 'Unexpected SF10 row count'):
            initialize(client, [dict(table, rows=23)])


class SelectedTrace(unittest.TestCase):
    def test_auxiliary_explain_preserves_sql_errors_and_transport_failures(self):
        import runpy
        from unittest.mock import Mock, patch
        with patch.object(Path, 'read_text', return_value=json.dumps({'master_endpoint': 'fixture'})):
            client_module = runpy.run_path(str(Path(__file__).parent / 'nightly/lemo_client.py'))
        collect = client_module['collect_explain']
        errors = [{'C': '0A000', 'M': 'preparation executor unavailable'}]
        client = Mock()
        client.query.return_value = ([], errors, None, None)
        self.assertEqual(collect(client, 'SELECT 1'), {'status': 'failed', 'errors': errors})
        client.query.assert_called_once_with('EXPLAIN SELECT 1')
        client.query.return_value = ([['plan']], [], None, None)
        self.assertEqual(collect(client, 'SELECT 1'), [['plan']])
        client.query.side_effect = TimeoutError('transport timeout')
        with self.assertRaises(TimeoutError):
            collect(client, 'SELECT 1')

    def test_selected_queries_oracle_and_same_process_task_intervals(self):
        from nightly_compare import assemble_lemo_once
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
            config = {'mode': 'lemo-trace', 'queries': queries, 'main_commit': 'fixture', 'source_sha256': 'digest'}
            observation = assemble_lemo_once(root, config)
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
            output_path = spans[-1]['output_path']
            hdfs = dict(event='hdfs_request_summary', query_id='execution72', stage_id=1,
                        task_id=0, attempt_id=0, range_wait_ns=410, range_waits=3, range_limit=2, range_peak=2)
            spans.extend([hdfs, hdfs, dict(hdfs, query_id='foreign', range_waits=999)])
            hold = dict(event='native_hdfs_result_sealed', query_id='execution72', close_ns=13, bytes=100)
            spans.extend([hold, dict(hold, query_id='foreign', close_ns=42)])
            spans.extend([dict(event='parquet_internal_timing', output_path=output_path, buffer_ns=200, prepare_ns=600, compress_ns=150),
                          dict(event='shuffle_store_timing', output_path=output_path, copy_ns=20, disk_write_ns=30)])
            spans.extend([dict(event='shuffle_input_link', query_id='execution72', input_path='lemo-shuffle://fixture/1.parquet'),
                          dict(event='parquet_reader_timing', input_path='lemo-shuffle://fixture/1.parquet', reader_id=1, stats_checks=4, bloom_rejects=1),
                          dict(event='shuffle_input_io', input_path='lemo-shuffle://fixture/1.parquet', handle_id=1, read_bytes=256),
                          dict(event='parquet_reader_timing', input_path='lemo-shuffle://foreign/1.parquet', reader_id=2, stats_checks=999)])
            spans.append(dict(event='task_result_confirmation_timing', query_id='execution72', receipt_validation_ns=10, confirmation_ns=20))
            log = root / 'lemo-nightly-fixture-control.log'
            log.write_text('\n'.join(json.dumps(r) for r in spans + spans))
            explain_failure = {'status': 'failed', 'errors': [{'C': '0A000', 'M': 'fixture diagnostic'}]}
            write(root / 'results/q72-r0-explain.json', explain_failure)
            report = render_trace(root)
            self.assertEqual(report['queries'][0]['explain_diagnostic_failure'], explain_failure)
            self.assertEqual(report['queries'][0]['result_confirmation_timings'][0]['receipt_validation_ns'], 10)
            self.assertTrue(report['queries'][0]['oracle_check']['comparison_ok'])
            self.assertIn('EXPLAIN diagnostic failed', (root / 'nightly.html').read_text())
            self.assertEqual(report['span_count'], 3)
            self.assertEqual(report['queries'][0]['writer_breakdown'][0]['hash_ns'], 100)
            self.assertEqual(len(report['queries'][0]['parquet_breakdown']), 1)
            self.assertEqual(report['queries'][0]['parquet_breakdown'][0]['compress_ns'], 150)
            self.assertEqual(report['queries'][0]['store_breakdown'][0]['disk_write_ns'], 30)
            self.assertEqual(len(report['queries'][0]['reader_breakdown']), 1)
            self.assertEqual(report['queries'][0]['reader_breakdown'][0]['stats_checks'], 4)
            self.assertEqual(report['queries'][0]['input_io'][0]['read_bytes'], 256)
            self.assertEqual(report['queries'][0]['hdfs_reads'], [hdfs])
            self.assertEqual(report['queries'][1]['hdfs_reads'], [])
            self.assertEqual(report['queries'][0]['hdfs_result_writes'], [hold])
            self.assertEqual(report['queries'][1]['hdfs_result_writes'], [])
            self.assertFalse(report['queries'][1]['reader_breakdown'])
            self.assertFalse(report['queries'][1]['store_breakdown'])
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
            deployment.docker = Mock(side_effect=[json.dumps([{'Config': {'Labels': {'lemo.nightly': 'fixture'}}}]), 'all logs', ''])
            self.assertTrue(deployment.cleanup())
            self.assertIn((('logs', 'container'), {}), deployment.docker.call_args_list)
            deployment.docker = Mock(return_value=json.dumps([{'Config': {'Labels': {'lemo.nightly': 'other'}}}]))
            self.assertFalse(deployment.cleanup())
            self.assertEqual(deployment.docker.call_count, 1)

class RuntimeFilterTraceOptions(unittest.TestCase):
    def test_runtime_filter_override_is_trace_only(self):
        from nightly_remote import workflow
        for value,queries in [('on',None),('invalid',[72])]:
            with self.assertRaisesRegex(ValueError,'Runtime filter override'):
                workflow(runtime_filter=value,trace_queries=queries)


class DynamicResources(unittest.TestCase):
    def request(self, name='run', exclusive=False):
        return dict(run_id=name, exclusive=exclusive, cpu_count=4, memory=16,
                    host_reserve=8, disk=4, port_names=['master','worker'], build_key=None)

    def test_capacity_not_fixed_slots_and_port_cpu_isolation(self):
        from nightly_resources import choose
        records=[]
        for n in range(3):
            record=choose(self.request(str(n)),records,list(range(12)),128,128,100,[32000])
            self.assertIsNotNone(record)
            records.append(record)
        self.assertIsNone(choose(self.request(),records,list(range(12)),128,128,100,[]))
        self.assertEqual(len({c for r in records for c in r['cpus']}),12)
        self.assertEqual(len({p for r in records for p in r['ports'].values()}),6)
        self.assertNotIn(32000,{p for r in records for p in r['ports'].values()})

    def test_exclusive_memory_disk_and_build_conflicts(self):
        from nightly_resources import choose
        request=self.request()
        first=choose(request,[],list(range(16)),128,128,100,[])
        self.assertIsNone(choose(self.request(exclusive=True),[first],list(range(16)),128,128,100,[]))
        exclusive=choose(self.request(exclusive=True),[],list(range(16)),128,128,100,[])
        self.assertIsNone(choose(request,[exclusive],list(range(16)),128,128,100,[]))
        self.assertIsNone(choose(request,[],list(range(16)),128,20,100,[]))
        self.assertIsNone(choose(request,[first],list(range(16)),36,128,100,[]))
        self.assertIsNone(choose(request,[],list(range(16)),128,128,2,[]))
        request['build_key']='checkout';first['build_key']='checkout'
        self.assertIsNone(choose(request,[first],list(range(16)),128,128,100,[]))

    def test_registry_serializes_parallel_admission(self):
        from concurrent.futures import ThreadPoolExecutor
        from nightly_resources import registry, choose
        with tempfile.TemporaryDirectory() as temp:
            base=Path(temp)
            def reserve(n):
                with registry(base) as records:
                    record=choose(self.request(str(n)),records,list(range(12)),128,128,100,[])
                    if record:records.append(record)
                    return record
            with ThreadPoolExecutor(max_workers=8) as pool:
                granted=[r for r in pool.map(reserve,range(8)) if r]
            self.assertEqual(len(granted),3)
            self.assertEqual(len(json.loads((base/'leases.json').read_text())),3)
            self.assertEqual(len({c for r in granted for c in r['cpus']}),12)

    def test_dead_owner_retains_reservation_until_containers_gone(self):
        from unittest.mock import patch
        from nightly_resources import prune
        records=[dict(pid=123,process_identity='old',run_id='a')]
        with patch('nightly_resources.identity',return_value=None), patch('nightly_resources.containers',return_value=['owned']):
            prune(records);self.assertEqual(len(records),1)
        with patch('nightly_resources.identity',return_value=None), patch('nightly_resources.containers',return_value=[]):
            prune(records);self.assertEqual(records,[])
        records=[dict(pid=123,process_identity='old',run_id='a')]
        with patch('nightly_resources.identity',return_value=None), patch('nightly_resources.containers',side_effect=RuntimeError('docker unavailable')):
            with self.assertRaisesRegex(RuntimeError,'docker unavailable'):prune(records)
            self.assertEqual(len(records),1)

    def test_service_exemptions_require_exact_identity_and_role(self):
        from unittest.mock import patch
        from nightly_resources import foreign_containers
        names=['lemo-hdfs','lemo-idle','lemo-worker','unrelated']
        request={'service_containers':{
            'lemo-hdfs':{'id':'a'*64,'role':'hdfs'},
            'lemo-idle':{'id':'b'*64,'role':'idle-tool'}}}
        infos={
            'lemo-hdfs':{'Id':'a'*64,'State':{'Running':True},'Config':{'Cmd':['/hadoop/bin/hdfs','datanode']}},
            'lemo-idle':{'Id':'b'*64,'State':{'Running':True},'Config':{'Cmd':['sleep','infinity']}}}
        processes=['PID COMMAND','1 sleep']
        def output(command,**_):
            if command[1]=='inspect':return json.dumps([infos[command[2]]])
            if command[1]=='top':return '\n'.join(processes)
            raise AssertionError(command)
        with patch('nightly_resources.containers',return_value=names), patch('nightly_resources.subprocess.check_output',side_effect=output):
            self.assertEqual(foreign_containers(request),['lemo-worker'])
            self.assertEqual(foreign_containers(request,owned=['lemo-worker']),[])
            infos['lemo-hdfs']['Id']='c'*64
            self.assertEqual(foreign_containers(request),['lemo-hdfs','lemo-worker'])
            infos['lemo-hdfs']['Id']='a'*64
            infos['lemo-hdfs']['Config']['Cmd']=['worker']
            self.assertEqual(foreign_containers(request),['lemo-hdfs','lemo-worker'])
            infos['lemo-hdfs']['Config']['Cmd']=['/hadoop/bin/hdfs','datanode']
            processes.append('2 lemo')
            self.assertEqual(foreign_containers(request),['lemo-idle','lemo-worker'])
        with patch('nightly_resources.containers',return_value=[]):
            self.assertEqual(foreign_containers(request),['lemo-hdfs','lemo-idle'])
        inactive={'service_containers':{'lemo-stopped':{'id':'a'*64,'role':'inactive'}}}
        state={'Id':'a'*64,'State':{'Running':False,'Status':'exited','Pid':0}}
        with patch('nightly_resources.containers',return_value=['lemo-stopped']), patch('nightly_resources.subprocess.check_output',side_effect=lambda *a,**k:json.dumps([state])):
            self.assertEqual(foreign_containers(inactive),[])
            state['State']['Running']=True
            self.assertEqual(foreign_containers(inactive),['lemo-stopped'])
        with patch('nightly_resources.containers',return_value=names), patch('nightly_resources.subprocess.check_output',side_effect=RuntimeError('Docker unavailable')):
            with self.assertRaisesRegex(RuntimeError,'Docker unavailable'):foreign_containers(request)

    def test_sequential_budget_matches_peak_and_reports_admission_reason(self):
        from nightly_remote import ResourceLease, site_config
        from nightly_resources import choose
        site = site_config()
        gib = 1024**3
        for once, sequential, required in ((True, False, 72), (False, False, 128), (False, True, 72)):
            request = ResourceLease(None, site, Path('/fixture'), 'run', False, once, False,
                                    sequential=sequential).request
            self.assertEqual(request['memory'] + request['host_reserve'], required*gib)
            self.assertEqual('spark_master' in request['port_names'], not once)
            reasons = []
            self.assertIsNone(choose(request, [], list(range(20)), 256*gib, (required-1)*gib,
                                     200*gib, [], reasons=reasons))
            self.assertIn(f'available memory {required-1}.00 GiB, need {required}.00 GiB', reasons)
            self.assertIsNotNone(choose(request, [], list(range(20)), 256*gib, required*gib, 200*gib, []))
        site['resources']['spark_worker_memory'] = '64g'
        larger = ResourceLease(None, site, Path('/fixture'), 'run', False, False, False, sequential=True)
        self.assertEqual(larger.request['memory'], 72*gib)

    def test_request_budgets_and_explicit_flag(self):
        from unittest.mock import Mock
        from nightly_remote import ResourceLease, site_config
        from run_tests import parser
        site=site_config()
        for prepare,once,gib,cpus in [(True,False,48,16),(False,True,56,20),(False,False,112,20)]:
            lease=ResourceLease(Mock(),site,Path('/checkout'),'fixture',prepare,once,False)
            self.assertEqual(lease.request['memory'],gib*1024**3)
            self.assertEqual(lease.request['cpu_count'],cpus)
            self.assertFalse(lease.request['exclusive'])
        self.assertFalse(parser().parse_args(['--nightly']).nightly_exclusive)
        self.assertTrue(parser().parse_args(['--nightly','--nightly-exclusive']).nightly_exclusive)

    def test_preparation_cpu_allocation_preserves_query_resource_configuration(self):
        import io
        from unittest.mock import Mock, patch
        from nightly_remote import ResourceLease, site_config
        site = site_config()
        original = copy.deepcopy(site['resources'])
        remote = Mock(prefix=[], options=[], target='fixture', environment={})
        lease = ResourceLease(remote, site, Path('/checkout'), 'fixture', True, False, False)
        allocation = {'cpus': list(range(16)), 'ports': site['ports']}
        process = Mock(stdout=io.BytesIO((json.dumps({'allocated': allocation}) + '\n').encode()))
        with patch('nightly_remote.subprocess.Popen', return_value=process):
            acquired = lease.acquire(Mock())
        self.assertEqual(acquired['_build_cpu_affinity'], ','.join(map(str, range(16))))
        self.assertEqual(acquired['resources'], original)
        self.assertEqual(site['resources'], original)
        query = ResourceLease(remote, acquired, Path('/checkout'), 'query', False, True, False)
        self.assertEqual(query.request['cpu_count'], 20)
        self.assertEqual(query.request['memory'], 56 * 1024**3)

    def test_build_parallelism_uses_site_default_and_explicit_override(self):
        from nightly_remote import build_parallelism, site_config
        site = site_config()
        self.assertEqual((site['build_cpus'], site['build_memory'], build_parallelism(site)), (16, '48g', 16))
        self.assertEqual(build_parallelism(site, 7), 7)
        for value in (0, -1, True, '16'):
            with self.subTest(value=value), self.assertRaises(ValueError):
                build_parallelism(site, value)


class ResourceLeaseProcesses(unittest.TestCase):
    """Real helper processes and file locks; fake host probes, never Docker/SSH."""
    def test_container_runtime_keeps_host_resource_authority(self):
        from nightly_remote import resource_helper
        from nightly_resources import tcp_listeners
        site={'remote_parent':'/mnt/fixture','resource_helper_image':'sha256:'+'a'*64}
        from nightly_remote import site_config
        default=site_config()
        self.assertEqual(default['resource_helper_image'],default['images']['lemo'])
        self.assertEqual(resource_helper(default,'source',{})[0:2],['docker','run'])
        command=resource_helper(site,'source',{'run_id':'fixture'})
        self.assertIn('--pid=host',command)
        self.assertIn('--network=host',command)
        self.assertIn('type=bind,src=/mnt/fixture,dst=/mnt/fixture',command)
        self.assertEqual(command[-3:-1],['-c','source'])
        self.assertEqual(tcp_listeners('header\n0: 00000000:7D00 00000000:0000 0A\n1: 00000000:7D01 00000000:7D02 01'),[32000])
        self.assertEqual(tcp_listeners('header\n0: 00000000000000000000000000000000:7D03 0:0 0A'),[32003])
        with self.assertRaises(ValueError):resource_helper(dict(site,resource_helper_image='latest'),'source',{})

    def test_shared_admission_exclusive_wait_and_orphan_retention(self):
        import subprocess
        import sys
        import select
        import time
        from nightly_resources import memory_bytes
        helper = '''
import json, os, sys
from pathlib import Path
import nightly_resources as n
state=Path(sys.argv[2])
def containers(run=None):
    values=json.loads(state.read_text())
    return values.get(run,[]) if run else [x for v in values.values() for x in v]
def identity(pid):
    try:os.kill(pid,0);return str(pid)
    except ProcessLookupError:return None
n.identity=identity
n.containers=containers
n.observe=lambda _: (list(range(12)),128*1024**3,128*1024**3,1024**4,[])
n.serve(json.loads(sys.argv[1]))
'''
        with tempfile.TemporaryDirectory() as temp:
            state=Path(temp)/'containers.json';state.write_text('{}')
            children=[]
            def start(name,exclusive=False,count=4):
                request=dict(run_id=name,host='fixture',remote_parent=temp,exclusive=exclusive,
                             cpu_count=count,memory=memory_bytes('16g'),host_reserve=memory_bytes('8g'),
                             disk=4,port_names=['master','worker'],build_key=None,wait_seconds=20)
                child=subprocess.Popen([sys.executable,'-u','-c',helper,json.dumps(request),str(state)],
                                       cwd=Path(__file__).parent,stdin=subprocess.PIPE,stdout=subprocess.PIPE,stderr=subprocess.PIPE)
                children.append(child)
                return child
            def event(child):
                self.assertTrue(select.select([child.stdout],[],[],10)[0],'helper did not respond')
                line=child.stdout.readline()
                self.assertTrue(line,child.stderr.read().decode() if child.poll() is not None else 'no event')
                return json.loads(line)
            def stop(child):
                child.stdin.close();child.wait(timeout=10)
                error=child.stderr.read().decode()
                self.assertEqual(child.returncode,0,error)
            try:
                a,b,c=[start(n) for n in ['a','b','c']]
                allocations=[event(p)['allocated'] for p in [a,b,c]]
                self.assertEqual(len({v for r in allocations for v in r['cpus']}),12)
                exclusive=start('exclusive',True)
                self.assertIn('waiting',event(exclusive))
                stop(exclusive)  # cancellation while queued leaves no lease
                stop(b);stop(c)
                state.write_text(json.dumps({'a':['lemo-nightly-a-worker']}))
                stop(a)  # a disconnected owner does not release live containers
                records=json.loads((Path(temp)/'lemo-nightly-resources/leases.json').read_text())
                self.assertEqual([r['run_id'] for r in records],['a'])
                waiter=start('waiter',count=12)
                self.assertIn('waiting',event(waiter));stop(waiter)
                state.write_text('{}')
                alone=start('alone',True)
                self.assertTrue(event(alone)['allocated']['exclusive'])
                shared=start('blocked')
                self.assertIn('waiting',event(shared));stop(shared)
                stop(alone)
                self.assertEqual(json.loads((Path(temp)/'lemo-nightly-resources/leases.json').read_text()),[])
            finally:
                for child in children:
                    if child.poll() is None:
                        child.kill();child.wait(timeout=5)
                    for stream in [child.stdin,child.stdout,child.stderr]:
                        if stream and not stream.closed:stream.close()

    def test_container_creation_is_fenced_by_live_lease(self):
        from unittest.mock import patch
        from nightly_resources import guarded_launch, registry
        with tempfile.TemporaryDirectory() as temp:
            base=Path(temp)/'lemo-nightly-resources';base.mkdir()
            request=dict(remote_parent=temp,run_id='fixture',command=['run','fixture'])
            with patch('nightly_resources.subprocess.run') as run:
                with self.assertRaisesRegex(RuntimeError,'lease lost'):guarded_launch(request)
                run.assert_not_called()
                with registry(base) as records:
                    records.append(dict(run_id='fixture',pid=123,process_identity='old'))
                with patch('nightly_resources.identity',return_value='new'):
                    with self.assertRaisesRegex(RuntimeError,'lease lost'):guarded_launch(request)
                run.assert_not_called()
                with patch('nightly_resources.identity',return_value='old'):
                    guarded_launch(request)
                self.assertEqual(run.call_args.args[0],['docker','run','fixture'])
                with registry(base) as records:
                    records[0].update(exclusive=True,service_containers={'lemo-hdfs':{'id':'a'*64,'role':'hdfs'}})
                run.reset_mock()
                with patch('nightly_resources.identity',return_value='old'), patch('nightly_resources.containers',return_value=[]), patch('nightly_resources.foreign_containers',return_value=['lemo-hdfs']) as foreign:
                    with self.assertRaisesRegex(RuntimeError,'changed service'):guarded_launch(request)
                    run.assert_not_called()
                    self.assertEqual(foreign.call_args.args[1],[])
                with patch('nightly_resources.identity',return_value='old'), patch('nightly_resources.containers',return_value=[]), patch('nightly_resources.foreign_containers',return_value=[]):
                    guarded_launch(request)
                    run.assert_called_once()


class AllocationReporting(unittest.TestCase):
    def test_admission_bookkeeping_does_not_change_workload_signature(self):
        from nightly_report import resource_signature
        first=dict(worker_cpus=['0,1','2,3'],allocation=dict(exclusive=False,cpus=[0,1,2,3],run_id='a',pid=1,memory=112,ports={'master':32000}))
        second=copy.deepcopy(first)
        second['allocation'].update(run_id='b',pid=2,memory=56,ports={'master':32001})
        self.assertEqual(resource_signature(first),resource_signature(second))
        second['allocation']['exclusive']=True
        self.assertNotEqual(resource_signature(first),resource_signature(second))
        second['allocation']['exclusive']=False
        second['allocation']['cpus']=[4,5,6,7]
        self.assertNotEqual(resource_signature(first),resource_signature(second))

    def test_shared_report_marks_timings_as_reference(self):
        with tempfile.TemporaryDirectory() as temp:
            directory,config=NightlyReport().fixture(Path(temp))
            config['nightly']['resources']['allocation']=dict(exclusive=False,cpus=[0,1])
            preview(directory,config)
            page=(directory/'nightly.html').read_text()
            self.assertIn('共享环境参考',page)
            self.assertIn('不作为性能提升或退化证据',page)

    def test_single_round_reuses_baseline_with_different_lease_identity(self):
        from nightly_report import preview_lemo_once
        with tempfile.TemporaryDirectory() as temp:
            root=Path(temp)
            baseline,previous=NightlyReport().fixture(root/'baseline')
            current,config=NightlyReport().fixture(root/'current')
            allocation=dict(exclusive=False,cpus=[0,1],run_id='old',pid=1,memory=112)
            previous['nightly']['resources']['allocation']=allocation
            config['nightly']['resources']['allocation']=dict(allocation,run_id='new',pid=2,memory=56)
            for value in [config,previous]:
                value['nightly']['environment'].update(host='fixture',images={'lemo':'fixed'})
            config.update(mode='lemo-single-round',rounds=[0],source_sha256='fixture-source')
            config['nightly']['build_configuration'] = dict(build_type='Release', optimization=None)
            write(baseline/'nightly-config.json',previous)
            write(current/'nightly-config.json',config)
            for directory in [baseline,current]:
                write(directory/'source-manifest.json',{'scripts/tpcds/query-manifest.json':'fixed'})
            items=[]
            for q in range(1,100):
                items.append(dict(query=q,lemo=dict(status='succeeded',seconds=1,begin_epoch=1704067200+q),
                                  check=dict(status='compared',comparison_ok=True)))
                for directory in [current/'results',current/'oracle',baseline/'spark-results']:
                    directory.mkdir(exist_ok=True)
                write(current/'oracle'/('q%d.json'%q),dict(status='succeeded',rows=[[str(q)]],types=['BIGINT'],ordered=False))
                write(current/'results'/('q%d-r0-actual.json'%q),[[str(q)]])
                for r in [1,2,3]:
                    prefix='q%d-r%d'%(q,r)
                    write(baseline/'spark-results'/(prefix+'-timing.json'),
                          dict(query=q,round=r,status='succeeded',seconds=2,begin_ms=1600000000000))
                    write(baseline/'spark-results'/(prefix+'-actual.json'),[[str(q)]])
                    write(baseline/'spark-results'/(prefix+'-schema.json'),dict(fields=[dict(name='x',type='long')]))
            write(current/'lemo-single-round.json',dict(status='complete',main_commit=config['main_commit'],queries=items))
            write(current/'oracle/q1.json', dict(status='succeeded', rows=[['1']], types=['DOUBLE'], ordered=False))
            for r in [1, 2, 3]:
                write(baseline/'spark-results'/f'q1-r{r}-schema.json', dict(fields=[dict(name='x', type='double')]))
            write(baseline/'spark-results/q1-r2-actual.json', [['1.0000000000000002']])
            row = preview_lemo_once(current, baseline)['queries'][0]
            page = (current / 'nightly.html').read_text()
            header = page.split('结论摘要')[0]
            for value in ('Release', '默认', '复用 Spark', '共享', '2024-01-01 08:00:01',
                          '2024-01-01 08:01:40', '00:01:39'):
                self.assertIn(value, header)
            self.assertEqual(page, (current / 'lemo-single-round.html').read_text())
            self.assertEqual(page, (current / 'report.html').read_text())
            self.assertTrue(row['checks'] and row['spark_oracle_checks'])
            comparisons = row['spark_comparisons']
            self.assertEqual([c['round'] for c in comparisons], [1, 2, 3])
            for field in ('lemo_spark', 'spark_oracle'):
                self.assertEqual([c[field]['strict_comparison_ok'] for c in comparisons], [True, False, True])
                self.assertEqual([c[field]['double_tolerance_used'] for c in comparisons], [False, True, False])
            write(baseline/'spark-results/q1-r2-actual.json', [['1']])
            self.assertTrue((current/'nightly.html').is_file())
            self.assertTrue((current/'spark-reuse/manifest.json').is_file())
            config['skip_oracle'] = True
            write(current/'nightly-config.json', config)
            for path in (current/'oracle').iterdir():
                path.unlink()
            report = preview_lemo_once(current, baseline)
            self.assertTrue(all(row['checks'] is None and row['oracle_checks'] is None
                                and row['spark_oracle_checks'] is None for row in report['queries']))
            self.assertIn('跳过 oracle', (current/'nightly.html').read_text())
            config.pop('skip_oracle')
            for q in range(1, 100):
                write(current/'oracle'/('q%d.json'%q), dict(status='succeeded', rows=[[str(q)]], types=['BIGINT'], ordered=False))
            previous['nightly']['environment']['images']['build'] = 'previous-builder'
            config['nightly']['environment']['images']['build'] = 'current-builder'
            write(baseline/'nightly-config.json',previous)
            original_baseline = (baseline/'nightly-config.json').read_bytes()
            write(current/'nightly-config.json',config)
            with self.assertRaisesRegex(ValueError, 'environment differs: images'):
                preview_lemo_once(current,baseline)
            config['spark_baseline_allow_build_image_difference'] = True
            write(current/'nightly-config.json',config)
            report = preview_lemo_once(current,baseline)
            self.assertEqual(report['metadata']['spark_reuse']['environment_differences']['build_image']['current'],
                             'current-builder')
            self.assertIn('构建镜像不同', (current/'nightly.html').read_text())
            self.assertEqual((baseline/'nightly-config.json').read_bytes(), original_baseline)
            config['nightly']['environment']['images']['lemo'] = 'different-runtime'
            write(current/'nightly-config.json',config)
            with self.assertRaisesRegex(ValueError, 'environment differs: images'):
                preview_lemo_once(current,baseline)
            config['nightly']['environment']['images']['lemo'] = 'fixed'
            config['nightly']['resources']['allocation']['cpus']=[2,3]
            previous['nightly']['resources'].update(control_cpus='0', worker_cpus=['1'], spark_worker_cpus='1')
            config['nightly']['resources'].update(control_cpus='2', worker_cpus=['3'], spark_worker_cpus='3')
            write(baseline/'nightly-config.json',previous)
            write(current/'nightly-config.json',config)
            with self.assertRaisesRegex(ValueError,'baseline differs: resources'):
                preview_lemo_once(current,baseline)
            config['spark_baseline_allow_cpu_affinity_difference'] = True
            write(current/'nightly-config.json',config)
            report = preview_lemo_once(current,baseline)
            self.assertIn('cpu_affinity', report['metadata']['spark_reuse']['environment_differences'])
            self.assertIn('CPU 亲和性不同', (current/'nightly.html').read_text())
            config['nightly']['resources']['worker_cpus'] = ['3,4']
            config['nightly']['resources']['spark_worker_cpus'] = '3,4'
            config['nightly']['resources']['allocation']['cpus'] = [2,3,4]
            write(current/'nightly-config.json',config)
            with self.assertRaisesRegex(ValueError,'baseline differs: resources'):
                preview_lemo_once(current,baseline)


class PreparedExecution(unittest.TestCase):
    def test_delta_package_contains_all_manifested_sources(self):
        import hashlib
        from nightly_remote import complete_package_source
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp); workspace = root / 'workspace'; package = root / 'package'
            (workspace / 'source/scripts').mkdir(parents=True); (package / 'source/scripts').mkdir(parents=True)
            values = {'scripts/kept.py': 'unchanged', 'scripts/changed.py': 'new'}
            manifest = {name: hashlib.sha256(value.encode()).hexdigest() for name, value in values.items()}
            for name, value in values.items(): (workspace / 'source' / name).write_text(value)
            (package / 'source/scripts/changed.py').write_text('new')
            for directory in (workspace, package): write(directory / 'source-manifest.json', manifest)
            complete_package_source(workspace, package)
            self.assertEqual({name: (package / 'source' / name).read_text() for name in manifest}, values)
            (workspace / 'source/scripts/kept.py').write_text('corrupt')
            with self.assertRaisesRegex(ValueError, 'package source checksum mismatch'):
                complete_package_source(workspace, package)
            write(workspace / 'source-manifest.json', {})
            with self.assertRaisesRegex(ValueError, 'manifest differs'):
                complete_package_source(workspace, package)

    def test_delta_source_reuses_unchanged_files_and_rejects_corruption(self):
        import hashlib
        from nightly_remote import sync_build_source
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp); snap = root / 'snapshot'; snap.mkdir(); (snap / 'source').mkdir()
            workspace = root / 'workspace'
            first = {'kept': 'same', 'changed': 'old', 'deleted': 'gone'}
            def manifest(values):
                return {k: hashlib.sha256(v.encode()).hexdigest() for k, v in values.items()}
            for k, v in first.items(): (snap / 'source' / k).write_text(v)
            write(snap / 'source-manifest.json', manifest(first))
            sync_build_source(snap, workspace)
            kept = (workspace / 'source/kept').stat().st_mtime_ns
            for path in (snap / 'source').iterdir(): path.unlink()
            (snap / 'source/changed').write_text('new')
            write(snap / 'source-manifest.json', manifest({'kept': 'same', 'changed': 'new'}))
            sync_build_source(snap, workspace, delta=True)
            self.assertEqual((workspace / 'source/kept').stat().st_mtime_ns, kept)
            self.assertEqual((workspace / 'source/changed').read_text(), 'new')
            self.assertFalse((workspace / 'source/deleted').exists())
            (workspace / 'source/kept').write_text('corrupted')
            with self.assertRaisesRegex(ValueError, 'differs from delta base'):
                sync_build_source(snap, workspace, delta=True)

    def test_fast_nightly_check_rejects_changed_files_and_never_rebuilds(self):
        from unittest.mock import Mock, patch
        from nightly_readiness import verify
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp); facts = {'time': 'prepared-time'}
            write(root / 'ready-environment.json', {'version': 1, 'environment': {'files': 'old'},
                                                  'facts': facts, 'release': {'binary': 'identity'}})
            write(root / 'release-manifest.json', {'files': {'bin/lemo': 'pinned'}})
            write(root / 'source-manifest.json', {'scripts/runtime.py': 'pinned'})
            site = {'host': 'host', 'remote_parent': '/runs', 'images': {'build': 'sha256:fixed'}}
            state = {'host': 'host', 'status': 'prepared', 'remote': '/runs/lemo-nightly-ready'}
            remote = Mock(); remote.run.return_value = json.dumps([{'Id': 'sha256:fixed', 'Architecture': 'amd64'}])
            with patch('nightly_readiness.capture', return_value={'files': 'old'}), patch('nightly_readiness.metadata', return_value={'binary': 'identity'}), patch('nightly_remote.preflight') as full:
                result = verify(remote, root, site, root, state)
                self.assertEqual(result['prepared_verification_time'], 'prepared-time')
                full.assert_not_called()
            for changed in ({'files': 'new'}, {'files': 'missing'}):
                with patch('nightly_readiness.capture', return_value=changed):
                    with self.assertRaisesRegex(ValueError, 'environment changed'):
                        verify(remote, root, site, root, state)
            with patch('nightly_readiness.capture', return_value={'files': 'old'}), patch('nightly_readiness.metadata', return_value={'binary': 'replaced'}):
                with self.assertRaisesRegex(ValueError, 'environment changed'):
                    verify(remote, root, site, root, state)
            (root / 'ready-environment.json').unlink()
            with self.assertRaisesRegex(ValueError, 'checkpoint missing'):
                verify(remote, root, site, root, state)

    def test_metadata_batches_paths_without_hashing_file_contents(self):
        from unittest.mock import Mock
        from nightly_readiness import metadata
        remote = Mock(); remote.run.return_value = 'first\nsecond\n'
        self.assertEqual(metadata(remote, ['/b', '/a', '/a']), {'/a': 'first', '/b': 'second'})
        args, kwargs = remote.run.call_args
        self.assertIn('stat', args[0]); self.assertNotIn('sha256sum', args[0])
        self.assertEqual(kwargs['input'], '/a\0/b\0')
        remote.run.return_value = 'partial\n'
        with self.assertRaisesRegex(ValueError, 'incomplete'): metadata(remote, ['/a', '/b'])

    def native_workflow(self, mode, prepared_status='prepared'):
        import contextlib
        from unittest.mock import Mock, patch
        import nightly_native_tests as native
        from run_tests import parser
        with tempfile.TemporaryDirectory() as tmp, contextlib.ExitStack() as stack:
            root = Path(tmp)
            args = parser().parse_args(['--nightly', '--nightly-check-tests', 'fixture', mode])
            site = {'host': 'fixture', 'remote_parent': '/owned', 'images': {'build': 'sha256:fixed'}}
            deployment = Mock(); deployment.setup.return_value = ('container', ['official-runner'])
            deployment.phase.side_effect = lambda b, c, m, o: {'status': prepared_status if m == '--prepare-only' else 'passed', 'artifacts_sha256': {}, 'results': []}
            deployment.cleanup.return_value = True
            lease = Mock(); lease.request = {}; lease.acquire.return_value = site
            for target, value in [('site_config', site), ('signature', {'source': 'fixed'}), ('NativeTests', deployment), ('Remote', Mock()), ('ResourceLease', lease), ('prepared_files', {'binary': 'identity'})]:
                stack.enter_context(patch.object(native, target, return_value=value))
            verify = stack.enter_context(patch.object(native, 'verify_ready'))
            full = stack.enter_context(patch('nightly_remote.preflight'))
            try:
                result = native.workflow(root, args, {'main': ['fixture'], 'auxiliary': [], 'metadata': []}, set())
            except ValueError:
                if prepared_status == 'prepared': raise
                result = 1
            full.assert_not_called()
            if mode == '--check-only':
                lease.acquire.assert_not_called(); deployment.setup.assert_not_called()
                verify.assert_called_once(); self.assertEqual(result, 0)
                return
            self.assertEqual(lease.request['port_names'], [])
            deployment.cleanup.assert_called_once(); lease.close.assert_called_once()
            phases = [call.args[2] for call in deployment.phase.call_args_list]
            self.assertEqual(phases, [mode])
            if mode == '--execute-only':
                verify.assert_called_once()
                self.assertFalse(deployment.setup.call_args.args[4])
                deployment.remote.run.assert_not_called()  # no readiness publication or preparation
            elif prepared_status == 'prepared':
                self.assertTrue(deployment.setup.call_args.args[4])
                self.assertIn('native-tests-ready.json', str(deployment.remote.run.call_args))
            else:
                deployment.remote.run.assert_not_called()
            report = next((root / 'runs/remote-tests').glob('*/report.json'))
            self.assertEqual(json.loads(report.read_text())['status'], 'environment-failure' if result else 'prepared' if mode == '--prepare-only' else 'passed')

    def test_native_prepare_only_does_not_run_tests(self):
        self.native_workflow('--prepare-only')

    def test_native_execute_only_does_not_prepare(self):
        self.native_workflow('--execute-only')

    def test_native_check_only_has_no_container_or_admission(self):
        self.native_workflow('--check-only')

    def test_failed_native_prepare_does_not_publish_readiness(self):
        self.native_workflow('--prepare-only', prepared_status='environment-failure')

    def test_native_readiness_rejects_missing_or_stale_artifacts(self):
        from unittest.mock import Mock, patch
        from nightly_native_tests import verify_ready
        remote = Mock(); expected = {'source': 'fixed'}
        saved = {'signature': expected, 'tests': ['test'], 'artifacts': ['/work/source/build/test'], 'files': {'binary': 'old'}}
        with patch('nightly_native_tests.remote_json', return_value=saved), patch('nightly_native_tests.prepared_files', return_value={'binary': 'new'}):
            with self.assertRaisesRegex(ValueError, 'environment changed'):
                verify_ready(remote, '/workspace', expected, ['test'])
        for record in ({}, {**saved, 'signature': {'source': 'changed'}}, {**saved, 'tests': []}):
            with patch('nightly_native_tests.remote_json', return_value=record), patch('nightly_native_tests.prepared_files') as files:
                with self.assertRaisesRegex(ValueError, 'not prepared'):
                    verify_ready(remote, '/workspace', expected, ['test'])
                files.assert_not_called()

    def test_execute_setup_never_syncs_or_compiles(self):
        from unittest.mock import Mock, patch
        from nightly_native_tests import NativeTests
        from run_tests import parser
        with tempfile.TemporaryDirectory() as tmp:
            args = parser().parse_args([])
            site = {'remote_parent': '/owned', 'images': {'build': 'sha256:fixed'}, 'downloads_dir': '/downloads',
                    'pg_archive': '/pg.tar', '_build_cpu_affinity': '0-15', 'build_memory': '48g'}
            deployment = object.__new__(NativeTests)
            deployment.site = site; deployment.base = '/owned/run'; deployment.remote = Mock()
            deployment.remote.run.return_value = ''; deployment.launch = Mock(return_value='container')
            with patch('nightly_native_tests.snapshot_build_source') as sync, patch('nightly_native_tests.compiler_cache_settings', return_value=None):
                _, command = deployment.setup(Path(tmp), args, site, ['fixture'], False, Path(tmp))
            sync.assert_not_called(); deployment.remote.upload.assert_not_called()
            self.assertNotIn('--prepare-only', command)
            self.assertEqual(command[:2], ['python3', 'scripts/run_tests.py'])
            self.assertEqual(deployment.launch.call_args.args[3:5], ('0-15', '48g'))

    def test_publish_does_not_bless_environment_changed_during_prepare(self):
        from unittest.mock import Mock, patch
        from nightly_readiness import publish
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            with patch('nightly_readiness.capture', return_value={'files': 'changed'}):
                with self.assertRaisesRegex(ValueError, 'environment changed'):
                    publish(Mock(), root, {}, root, '/run', {'files': 'original'}, {})
            self.assertFalse((root / 'ready-environment.json').exists())

    def test_remote_budget_defaults_do_not_depend_on_local_available_memory(self):
        from unittest.mock import patch
        from run_tests import Runner, parser
        from nightly_remote import site_config
        root = Path(__file__).resolve().parents[1]
        with patch('run_tests.default_jobs', return_value=(1, 1)):
            args = parser().parse_args(['--nightly', '--nightly-check-tests', 'console_diagnostics'])
            Runner(root, args)
            self.assertEqual(args.build_jobs, 16)
            self.assertEqual(args.jobs, len(__import__('nightly_remote').cpu_list(site_config()['resources']['control_cpus'])))
            self.assertEqual(args.build_type, 'Release')
            args = parser().parse_args(['--nightly', '--nightly-check-tests', 'console_diagnostics', '--jobs', '2', '--build-jobs', '3', '--build-type', 'Debug', '--prepare-timeout', '42'])
            Runner(root, args)
            self.assertEqual((args.jobs, args.build_jobs, args.build_type, args.prepare_timeout), (2, 3, 'Debug', 42))
