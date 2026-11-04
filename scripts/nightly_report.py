"""Fixed full-TPCDS preview and explicit, immutable history publication."""
import hashlib
import html
import json
import math
import os
import re
from pathlib import Path
import shutil
import statistics
import tempfile
import fcntl


def read(path):
    return json.loads(Path(path).read_text())


def write(path, value):
    Path(path).write_text(json.dumps(value, ensure_ascii=False, indent=2) + '\n')


def validate_config(config):
    if config.get('queries') != list(range(1, 100)) or config.get('rounds') != [0, 1, 2, 3]:
        raise ValueError('nightly requires Q01–Q99, warmup R0 and formal R1–R3')
    if set(config.get('engines', [])) != {'cspark', 'spark'}:
        raise ValueError('nightly requires cspark and Spark SQL')
    metadata = config.get('nightly', {})
    for key in ('environment', 'resources', 'dataset', 'procedure', 'series', 'time'):
        if not metadata.get(key):
            raise ValueError('nightly configuration missing: ' + key)
    if metadata['dataset'].get('scale') != 10:
        raise ValueError('nightly requires SF10')
    # Cohorts are explicit lists, never inferred from a requested count.
    cohorts = metadata.get('cohorts', {})
    for size in (65, 91, 99):
        ids = cohorts.get(str(size), [])
        if len(ids) != size or len(set(ids)) != size or not set(ids) <= set(range(1, 100)):
            raise ValueError('nightly requires a fixed %d-query cohort' % size)
    return metadata


def preview(directory, config):
    metadata = validate_config(config)
    directory = Path(directory)
    raw = read(directory / 'comparison.json')
    if raw.get('status') != 'complete' or raw.get('main_commit') != config['main_commit']:
        raise ValueError('incomplete observation or wrong tested commit')
    items = raw['groups']['tpcds_sf10']
    if [i['query'] for i in items] != list(range(1, 100)):
        raise ValueError('nightly requires exactly 99 query records')
    normalized = []
    for item in items:
        row = {'query': item['query']}
        for engine in ('cspark', 'spark'):
            samples = item[engine]
            if len(samples) != 4 or {s['round'] for s in samples} != {0, 1, 2, 3}:
                raise ValueError('missing or duplicate engine rounds')
            for sample in samples:
                seconds = sample.get('seconds')
                if not isinstance(seconds, (int, float)) or not math.isfinite(seconds) or seconds < 0:
                    raise ValueError('invalid elapsed time')
            formal = [s for s in samples if s['round'] > 0]
            row[engine] = {'success': all(s['status'] == 'succeeded' for s in formal),
                           'seconds': statistics.mean(s['seconds'] for s in formal), 'samples': samples}
        for key in ('checks', 'oracle_checks', 'spark_oracle_checks'):
            checks = item.get(key, [])
            formal = [c for c in checks if c.get('round') in (1, 2, 3)]
            row[key] = (all(c.get('comparison_ok') is True for c in formal)
                        if len(formal) == 3 and {c['round'] for c in formal} == {1, 2, 3} else None)
        normalized.append(row)
    totals = []
    for size in (65, 91, 99):
        ids = metadata['cohorts'][str(size)]
        selected = [r for r in normalized if r['query'] in ids]
        totals.append({'count': size, 'queries': ids,
                       'cspark': sum(r['cspark']['seconds'] for r in selected),
                       'spark': sum(r['spark']['seconds'] for r in selected),
                       'failed_queries': sum(not(r['cspark']['success'] and r['spark']['success']) for r in selected),
                       'equal_queries': sum(r['checks'] is True for r in selected)})
    report = {'schema_version': 1, 'status': 'preview', 'main_commit': config['main_commit'],
              'source_sha256': config.get('source_sha256'), 'metadata': metadata, 'queries': normalized, 'totals': totals,
              'comparison_sha256': hashlib.sha256((directory / 'comparison.json').read_bytes()).hexdigest()}
    write(directory / 'nightly.json', report)
    (directory / 'nightly.html').write_text(render(report))
    print('Nightly preview (not archived): ' + str(directory / 'nightly.html'))
    return report


def render(report):
    esc = lambda value: html.escape(str(value))
    table = lambda headers, rows: '<table><tr>' + ''.join('<th>'+esc(h)+'</th>' for h in headers) + '</tr>' + ''.join('<tr>'+''.join('<td>'+str(c)+'</td>' for c in r)+'</tr>' for r in rows)+'</table>'
    rows = report['queries']
    summary = '<p>cspark 执行成功 <strong>%d/99</strong>，失败 <strong>%d</strong>；Spark 执行成功 <strong>%d/99</strong>，失败 <strong>%d</strong>；cspark 与 oracle 相同 <strong>%d/99</strong>。</p>' % (
        sum(r['cspark']['success'] for r in rows), sum(not r['cspark']['success'] for r in rows),
        sum(r['spark']['success'] for r in rows), sum(not r['spark']['success'] for r in rows),
        sum(r['oracle_checks'] is True for r in rows))
    totals_rows = []
    for t in report['totals']:
        selected = [r for r in rows if r['query'] in t['queries']]
        failed = [sum(not r[e]['success'] for r in selected) for e in ('cspark', 'spark')]
        totals_rows.append([t['count'], '%.3f'%t['cspark'], '%.3f'%t['spark'],
                            '%.3f×'%(t['cspark']/t['spark']) if t['spark'] else '—',
                            '%d / %d'%tuple(failed), t['equal_queries'],
                            '%d / %s'%(sum(r['oracle_checks'] is True for r in selected), str(sum(r.get('spark_oracle_checks') is True for r in selected)) if any(r.get('spark_oracle_checks') is not None for r in selected) else '—')])
    totals = table(['SQL 集合', 'cspark 秒', 'Spark SQL 秒', 'cspark / Spark',
                    '执行失败（cspark / Spark）', '双引擎结果一致', 'oracle 相同（cspark / Spark）'], totals_rows)
    result = lambda v: '一致' if v is True else '差异' if v is False else '未验证'
    functionality = table(['SQL', 'cspark 执行', 'Spark SQL 执行', 'cspark / oracle', 'Spark / oracle', 'Spark 结果'],
                          [[r['query'], '成功' if r['cspark']['success'] else '失败', '成功' if r['spark']['success'] else '失败', result(r['oracle_checks']), result(r.get('spark_oracle_checks')), result(r['checks'])] for r in rows])
    performance = table(['SQL', 'cspark 秒', 'Spark SQL 秒', '差值 秒', 'cspark / Spark', '比较资格'],
                        [[r['query'], '%.3f'%r['cspark']['seconds'], '%.3f'%r['spark']['seconds'], '%.3f'%(r['cspark']['seconds']-r['spark']['seconds']), '%.3f×'%(r['cspark']['seconds']/r['spark']['seconds']) if r['spark']['seconds'] else '—', ('复用基线参考' if report.get('spark_reused') else '可比') if r['checks'] is True and r['cspark']['success'] and r['spark']['success'] else '仅尝试耗时'] for r in rows])
    metadata = dict(report['metadata'])
    metadata['源码快照 SHA-256'] = report.get('source_sha256') or '未提供'
    info = table(['项目', '记录'], [[esc(k), '<pre>'+esc(json.dumps(v,ensure_ascii=False,indent=2))+'</pre>' if isinstance(v,(dict,list)) else esc(v)] for k,v in metadata.items() if k != 'cohorts'])
    sampling_note = report.get('sampling_note', '排除 R0，取 R1–R3 均值后求和；失败尝试和结果差异保留标记，不视为等价性能成绩。执行失败按 SQL 计数，R1–R3 任一轮失败即计入；失败和 oracle 相同列均按 cspark / Spark 顺序显示；— 表示未直接校验。oracle 不一致单列，不计入执行失败；缺少比较证据为未验证。65/91/99 是相互包含的固定集合，不可相加，也不表示通过数。')
    return '<!doctype html><html lang="zh-CN"><meta charset="utf-8"><title>Nightly 报告</title><style>body{max-width:1200px;margin:30px auto;padding:20px;background:#f5f7fa;color:#203044;font:14px/1.7 system-ui}section{background:white;padding:24px;margin:20px 0;border-radius:10px}table{width:100%;border-collapse:collapse}td,th{padding:10px;border-bottom:1px solid #ddd;text-align:left}pre{white-space:pre-wrap;overflow-wrap:anywhere}summary{cursor:pointer}</style><h1>Nightly · TPC-DS SF10 · 99 SQL</h1><p>状态：'+esc(report['status'])+' · 版本：'+esc(report['main_commit'])+'</p><section><h2>结论摘要</h2>'+summary+totals+'<p>'+esc(sampling_note)+'</p></section><section><details><summary>基本信息与测试过程</summary>'+info+'</details></section><section><h2>功能回归</h2><details><summary>展开 99 条结果</summary>'+functionality+'</details></section><section><h2>性能回归 · cspark vs Spark SQL</h2>'+performance+'</section></html>'


def retain(root, directory):
    root, directory = Path(root).resolve(), Path(directory).resolve()
    if not directory.is_relative_to(root / 'runs'):
        raise ValueError('preview must belong to this checkout runs/')
    report = read(directory / 'nightly.json')
    if report.get('status') != 'preview':
        raise ValueError('expected a nightly preview')
    # Regenerate and compare before publishing; never trust manually edited aggregates.
    config = read(directory / 'nightly-config.json')
    expected = preview(directory, config)
    if report != expected:
        raise ValueError('preview changed; review regenerated report before retaining')
    archive = root / 'docs/testing/nightly-history'
    archive.mkdir(parents=True, exist_ok=True)
    with (root / 'runs/.nightly-history.lock').open('a') as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        key = hashlib.sha256(json.dumps(report,sort_keys=True).encode()).hexdigest()
        target = archive / key
        if not target.exists():
            staging = Path(tempfile.mkdtemp(prefix='.pending-', dir=archive))
            try:
                saved = dict(report, status='archived')
                write(staging / 'nightly.json', saved)
                (staging / 'index.html').write_text(render(saved))
                shutil.copy2(directory / 'comparison.json', staging / 'comparison.json')
                shutil.copy2(directory / 'nightly-config.json', staging / 'nightly-config.json')
                staging.rename(target)
            finally:
                if staging.exists():
                    shutil.rmtree(staging)
        records = [(p.parent.name, read(p)) for p in sorted(archive.glob('*/nightly.json'))
                   if re.fullmatch(r'[0-9a-f]{64}', p.parent.name)]
        lines = ['# 已明确保留的 Nightly 测试', '', '| 测试时间 | 版本 | 系列 | 报告 |', '|---|---|---|---|']
        for ident, r in records:
            # Refresh presentation only; archived evidence remains immutable.
            (archive / ident / 'index.html').write_text(render(r))
            meta = r['metadata']
            safe = lambda v: str(v).replace('|','／').replace('\n',' ')
            lines.append('| %s | %s | %s | [报告](%s/index.html) |' % (safe(meta.get('time','未提供')),safe(r['main_commit']),safe(meta['series']),ident))
        (archive / 'README.md').write_text('\n'.join(lines)+'\n')
        write(archive / 'history.json', [dict(r, archive_id=i) for i,r in records])
        # Separate fixed cohorts and configured comparable series; no invented points.
        charts = []
        def series_key(r):
            meta = r['metadata']
            comparable = {k: meta[k] for k in ('series', 'environment', 'resources', 'dataset', 'procedure', 'cohorts')}
            return json.dumps(comparable, sort_keys=True, ensure_ascii=False)
        for identity in sorted({series_key(r) for _,r in records}):
            selected = [r for _,r in records if series_key(r)==identity]
            series = selected[0]['metadata']['series']
            selected.sort(key=lambda r:r['metadata'].get('time',''))
            charts.append('<h2>'+html.escape(series)+'</h2>')
            for size in (65,91,99):
                for engine in ('cspark','spark'):
                    values = [next(t[engine] for t in r['totals'] if t['count']==size) for r in selected]
                    maximum = max(values) or 1
                    points = ' '.join('%g,%g'%(40+i*700/max(1,len(values)-1),180-v/maximum*150) for i,v in enumerate(values))
                    charts.append('<p>%d SQL · %s（秒，按测试时间排序）</p><svg viewBox="0 0 800 210"><polyline fill="none" stroke="teal" stroke-width="2" points="%s"/>%s</svg>'%(size,engine,points,''.join('<circle cx="%g" cy="%g" r="4"><title>%s: %.3f 秒</title></circle>'%(40+i*700/max(1,len(values)-1),180-v/maximum*150,html.escape(str(selected[i]['metadata'].get('time','未提供'))),v) for i,v in enumerate(values))))
            charts.append('<h3>功能趋势（查询数）</h3>')
            for field in ('success','checks'):
                values = [sum((q['cspark']['success'] if field=='success' else q['checks'] is True) for q in r['queries']) for r in selected]
                points = ' '.join('%g,%g'%(40+i*700/max(1,len(values)-1),180-v/99*150) for i,v in enumerate(values))
                charts.append('<p>'+('执行成功' if field=='success' else 'Spark 对照一致')+'</p><svg viewBox="0 0 800 210"><polyline fill="none" stroke="steelblue" points="'+points+'"/>'+''.join('<circle cx="%g" cy="%g" r="4"><title>%s: %d / 99</title></circle>'%(40+i*700/max(1,len(values)-1),180-v/99*150,html.escape(str(selected[i]['metadata'].get('time','未提供'))),v) for i,v in enumerate(values))+'</svg>')
        (archive / 'index.html').write_text('<!doctype html><meta charset="utf-8"><title>Nightly 历史趋势</title><h1>已明确保留的测试</h1>'+''.join(charts))
    print('Archived: ' + str(target / 'index.html'))


def preview_cspark_once(directory, baseline):
    """Use the shared presentation with actual single-round and reused Spark evidence."""
    from nightly_compare import compare, normalize
    directory, baseline = Path(directory).resolve(), Path(baseline).resolve()
    config = read(directory/'nightly-config.json')
    single = read(directory/'cspark-single-round.json')
    previous = read(baseline/'nightly-config.json')
    validate_config(previous)
    if single.get('status') != 'complete' or single.get('main_commit') != config['main_commit']:
        raise ValueError('single-round observation is incomplete or its commit differs')
    if config.get('mode') != 'cspark-single-round' or config.get('rounds') != [0]:
        raise ValueError('expected one actual cspark round')
    for key in ('dataset', 'resources', 'cohorts'):
        if config['nightly'][key] != previous['nightly'][key]:
            raise ValueError('Spark baseline differs: '+key)
    for key in ('host', 'images'):
        if config['nightly']['environment'][key] != previous['nightly']['environment'][key]:
            raise ValueError('Spark baseline environment differs: '+key)
    current_manifest, old_manifest = read(directory/'source-manifest.json'), read(baseline/'source-manifest.json')
    if current_manifest.get('scripts/tpcds/query-manifest.json') != old_manifest.get('scripts/tpcds/query-manifest.json'):
        raise ValueError('Spark baseline SQL manifest differs')
    if [q['query'] for q in single['queries']] != list(range(1, 100)):
        raise ValueError('single-round observation requires 99 unique query records')
    evidence = directory/'spark-reuse'
    evidence.mkdir(exist_ok=True)
    files = {}
    def reuse(relative):
        source = baseline/relative
        payload = source.read_bytes()
        destination = evidence/relative
        destination.parent.mkdir(parents=True, exist_ok=True)
        destination.write_bytes(payload)
        files[str(relative)] = hashlib.sha256(payload).hexdigest()
        return json.loads(payload)
    reuse(Path('nightly-config.json'))
    rows = []
    for item in single['queries']:
        q = item['query']
        ref = read(directory/'oracle'/('q%d.json' % q))
        actual = read(directory/'results'/('q%d-r0-actual.json' % q))
        samples, checks, oracle_checks = [], [], []
        for round_id in (1, 2, 3):
            prefix = 'q%d-r%d' % (q, round_id)
            sample = reuse(Path('spark-results')/(prefix+'-timing.json'))
            seconds = sample.get('seconds')
            if sample.get('round') != round_id or sample.get('query') != q or not isinstance(seconds, (float, int)) or not math.isfinite(seconds) or seconds < 0:
                raise ValueError('invalid reused Spark timing')
            samples.append(sample)
            paired, oracle_check = None, None
            if sample['status'] == 'succeeded':
                spark_actual = reuse(Path('spark-results')/(prefix+'-actual.json'))
                schema = reuse(Path('spark-results')/(prefix+'-schema.json'))
                if item['cspark']['status'] == 'succeeded' and ref['status'] == 'succeeded':
                    types = [v['type'] for v in schema['fields']]
                    paired = compare(normalize(actual, types), normalize(spark_actual, types),
                        ref.get('ordered', True), ref.get('order_keys'))['comparison_ok']
                if ref['status'] == 'succeeded':
                    oracle_check = compare(normalize(spark_actual, ref['types'], True),
                        normalize(ref['rows'], ref['types'], True), ref.get('ordered', True),
                        ref.get('order_keys'))['comparison_ok']
            checks.append(paired)
            oracle_checks.append(oracle_check)
        aggregate = lambda values: all(values) if all(v is not None for v in values) else None
        rows.append({'query': q,
            'cspark': {'success': item['cspark']['status'] == 'succeeded', 'seconds': item['cspark']['seconds'], 'samples': [item['cspark']]},
            'spark': {'success': all(v['status'] == 'succeeded' for v in samples), 'seconds': statistics.mean(v['seconds'] for v in samples), 'samples': samples},
            'checks': aggregate(checks), 'oracle_checks': item['check']['comparison_ok'] if item['check']['status'] == 'compared' else None,
            'spark_oracle_checks': aggregate(oracle_checks)})
    provenance = {'directory': str(baseline), 'time': previous['nightly']['time'],
                  'main_commit': previous['main_commit'], 'rounds': [1, 2, 3], 'files': files}
    write(evidence/'manifest.json', provenance)
    metadata = dict(config['nightly'])
    metadata['sampling'] = {'cspark': '本次单轮 R0，无独立预热', 'spark': '复用原运行 R1–R3 均值，本次未运行 Spark'}
    metadata['spark_reuse'] = {k:v for k,v in provenance.items() if k != 'files'}
    metadata['procedure'] = ['cspark 本次执行 99 SQL 各一次，无独立预热；同文件 oracle 对照',
        'Spark 复用记录在 spark_reuse 的原始 R1–R3；按实际结果重新计算双引擎及 Spark/oracle 比较',
        '未运行新的 Spark SQL；不补造 cspark 其他轮次；非完整 nightly，不自动归档']
    totals = []
    for size in (65, 91, 99):
        ids = metadata['cohorts'][str(size)]
        selected = [r for r in rows if r['query'] in ids]
        totals.append({'count': size, 'queries': ids,
            'cspark': sum(r['cspark']['seconds'] for r in selected),
            'spark': sum(r['spark']['seconds'] for r in selected),
            'failed_queries': sum(not(r['cspark']['success'] and r['spark']['success']) for r in selected),
            'equal_queries': sum(r['checks'] is True for r in selected)})
    report = {'schema_version': 1, 'status': 'single-round-preview', 'main_commit': config['main_commit'],
        'source_sha256': config['source_sha256'], 'metadata': metadata, 'queries': rows,
        'totals': totals, 'spark_reused': True,
        'sampling_note': 'cspark 使用本次单轮 R0 耗时，无独立预热；Spark 使用标明来源的原运行 R1–R3 均值，本次未运行 Spark。轮次与冷热条件不同，性能比值仅作复用基线参考。失败尝试和结果差异保留标记，不视为等价性能成绩。65/91/99 为固定嵌套清单；缺少比较证据显示未验证。非完整 nightly，未归档。'}
    write(directory/'cspark-single-round-report.json', report)
    page = render(report)
    for name in ('nightly.html', 'report.html', 'cspark-single-round.html'):
        (directory/name).write_text(page)
    return report
