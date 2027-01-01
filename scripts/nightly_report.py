"""Fixed full-TPCDS preview and explicit, immutable history publication."""
from datetime import datetime, timedelta, timezone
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
    if set(config.get('engines', [])) != {'lemo', 'spark'}:
        raise ValueError('nightly requires lemo and Spark SQL')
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


def resource_signature(resources):
    """Compare workload allocation, not process identities or admission bookkeeping."""
    result=dict(resources)
    allocation=result.pop('allocation',None)
    if allocation is not None:
        result['admission']={k:allocation[k] for k in ('exclusive','cpus')}
    return result


def cpu_affinity_signature(resources):
    from nightly_resources import cpu_list
    result = resource_signature(resources)
    groups = [cpu_list(resources['control_cpus']),
              *[cpu_list(value) for value in resources['worker_cpus']],
              cpu_list(resources['spark_worker_cpus'])]
    admission = result.get('admission')
    all_cpus = sorted({cpu for group in groups for cpu in group}
                      | set(admission['cpus'] if admission else []))
    ordinal = {cpu: index for index, cpu in enumerate(all_cpus)}
    normalize = lambda group: [ordinal[cpu] for cpu in group]
    result['control_cpus'] = normalize(groups[0])
    result['worker_cpus'] = [normalize(group) for group in groups[1:-1]]
    result['spark_worker_cpus'] = normalize(groups[-1])
    if admission:
        result['admission'] = dict(admission, cpus=normalize(admission['cpus']))
    return result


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
        for engine in ('lemo', 'spark'):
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
                       'lemo': sum(r['lemo']['seconds'] for r in selected),
                       'spark': sum(r['spark']['seconds'] for r in selected),
                       'failed_queries': sum(not(r['lemo']['success'] and r['spark']['success']) for r in selected),
                       'equal_queries': sum(r['checks'] is True for r in selected)})
    report = {'schema_version': 1, 'status': 'preview', 'main_commit': config['main_commit'],
              'source_sha256': config.get('source_sha256'), 'metadata': metadata, 'queries': normalized, 'totals': totals,
              'comparison_sha256': hashlib.sha256((directory / 'comparison.json').read_bytes()).hexdigest()}
    write(directory / 'nightly.json', report)
    (directory / 'nightly.html').write_text(render(report))
    print('Nightly preview (not archived): ' + str(directory / 'nightly.html'))
    return report


def sql_time_window(report):
    """Cover all timed attempts in this run, including warmup and failed queries."""
    engines = ('lemo',) if report.get('spark_reused') else ('lemo', 'spark')
    first, last = math.inf, -math.inf
    for row in report['queries']:
        for engine in engines:
            samples = row[engine].get('samples')
            if not samples:
                return None
            for sample in samples:
                start = sample.get('begin_epoch' if engine == 'lemo' else 'begin_ms')
                seconds = sample.get('seconds')
                if not all(type(v) in (int, float) and math.isfinite(v) and v >= 0
                           for v in (start, seconds)):
                    return None
                if engine == 'spark':
                    start /= 1000
                first = min(first, start)
                last = max(last, start + seconds)
    if first > last:
        return None
    zone = timezone(timedelta(hours=8))
    try:
        start_time, end_time = (datetime.fromtimestamp(t, zone).strftime('%Y-%m-%d %H:%M:%S')
                                for t in (first, last))
    except (OverflowError, OSError, ValueError):
        return None
    minutes, seconds = divmod(round(last - first), 60)
    hours, minutes = divmod(minutes, 60)
    return start_time, end_time, f'{hours:02d}:{minutes:02d}:{seconds:02d}'


def render_run_info(report):
    metadata = report['metadata']
    build = metadata.get('build_configuration') or {}
    resources = metadata.get('resources') or {}
    workers = resources.get('worker_cpus')
    allocation = resources.get('allocation')
    mode = 'Lemo 单轮 · 复用 Spark' if report.get('spark_reused') else '双引擎 · R0–R3'
    if metadata.get('sequential_engines'):
        mode = '双引擎分批 · Lemo R0–R3 后运行 Spark R0–R3'
    fields = [
        ('编译方式', build.get('build_type') or '未记录'),
        ('优化等级', (build['optimization'] or '默认') if 'optimization' in build else '未记录'),
        ('测试模式', mode),
        ('资源模式', ('独占' if allocation['exclusive'] else '共享') if allocation else '未记录'),
    ]
    if metadata.get('frontend') == 'duckdb':
        fields.append(('Lemo 前端', 'DuckDB Frontend'))
    window = sql_time_window(report)
    start, end, elapsed = window or ('未记录',) * 3
    worker_info = f'{len(workers)} 个' if workers else '未记录'
    if workers and resources.get('worker_memory'):
        worker_info += f" × {resources['worker_memory']}"
    fields.extend([('测试开始', start), ('测试结束', end), ('测试耗时', elapsed),
                   ('Lemo Worker', worker_info)])
    entries = ''.join(f'<div><dt>{key}</dt><dd>{html.escape(str(value))}</dd></div>'
                      for key, value in fields)
    note = ('本次仅计 Lemo 单轮，排除历史 Spark。' if report.get('spark_reused')
            else '含两引擎的 R0 预热及 R1–R3 正式轮。')
    if not window:
        note = '本次 SQL 计时记录不完整。'
        if metadata.get('time'):
            note += '环境记录时间（原始值）为 ' + html.escape(str(metadata['time'])) + '。'
    return ('<section class="run-info"><h2>基本信息</h2><dl>' + entries + '</dl>'
            '<p>北京时间（UTC+8） · 耗时从首条 SQL 开始到末条 SQL 结束，包含轮次间隔。'
            + note + '</p></section>')


def render(report):
    esc = lambda value: html.escape(str(value))
    reference_only = report.get('historical_reference_only', False)
    seconds = lambda value: '%.3f' % value if value is not None else '—'
    ratio = lambda current, baseline: '%.3f×' % (current / baseline) if baseline and not reference_only else '—'
    table = lambda headers, rows: '<table><tr>' + ''.join('<th>'+esc(h)+'</th>' for h in headers) + '</tr>' + ''.join('<tr>'+''.join('<td>'+str(c)+'</td>' for c in r)+'</tr>' for r in rows)+'</table>'
    rows = report['queries']
    summary = '<p>lemo 执行成功 <strong>%d/99</strong>，失败 <strong>%d</strong>；Spark 执行成功 <strong>%d/99</strong>，失败 <strong>%d</strong>；lemo 与 oracle 相同 <strong>%d/99</strong>。</p>' % (
        sum(r['lemo']['success'] for r in rows), sum(not r['lemo']['success'] for r in rows),
        sum(r['spark']['success'] for r in rows), sum(not r['spark']['success'] for r in rows),
        sum(r['oracle_checks'] is True for r in rows))
    totals_rows = []
    for t in report['totals']:
        selected = [r for r in rows if r['query'] in t['queries']]
        failed = [sum(not r[e]['success'] for r in selected) for e in ('lemo', 'spark')]
        totals_rows.append([t['count'], seconds(t['lemo']), seconds(t['spark']),
                            ratio(t['lemo'], t['spark']),
                            '%d / %d'%tuple(failed), t['equal_queries'],
                            '%d / %s'%(sum(r['oracle_checks'] is True for r in selected), str(sum(r.get('spark_oracle_checks') is True for r in selected)) if any(r.get('spark_oracle_checks') is not None for r in selected) else '—')])
    totals = table(['SQL 集合', 'lemo 秒', 'Spark SQL 秒', 'lemo / Spark',
                    '执行失败（lemo / Spark）', '双引擎结果一致', 'oracle 相同（lemo / Spark）'], totals_rows)
    result = lambda v: '一致' if v is True else '差异' if v is False else '未验证'
    functionality = table(['SQL', 'lemo 执行', 'Spark SQL 执行', 'lemo / oracle', 'Spark / oracle', 'Spark 结果'],
                          [[r['query'], '成功' if r['lemo']['success'] else '失败', '成功' if r['spark']['success'] else '失败', result(r['oracle_checks']), result(r.get('spark_oracle_checks')), result(r['checks'])] for r in rows])
    allocation=report['metadata'].get('resources',{}).get('allocation')
    shared=allocation is not None and not allocation['exclusive']
    performance_rows = []
    for r in rows:
        current, baseline = r['lemo']['seconds'], r['spark']['seconds']
        eligibility = '仅尝试耗时'
        if reference_only:
            eligibility = '历史参考' if baseline is not None else '历史轮次未全部成功'
        elif r['checks'] is True and r['lemo']['success'] and r['spark']['success']:
            eligibility = '共享环境参考' if shared else '复用基线参考' if report.get('spark_reused') else '可比'
        delta = seconds(current - baseline) if baseline is not None and not reference_only else '—'
        performance_rows.append([r['query'], seconds(current), seconds(baseline), delta,
                                 ratio(current, baseline), eligibility])
    performance = table(['SQL', 'lemo 秒', 'Spark SQL 秒', '差值 秒', 'lemo / Spark', '比较资格'],
                        performance_rows)
    if shared:
        performance='<p>共享资源验证：耗时仅供参考，不作为性能提升或退化证据。</p>'+performance
    metadata = dict(report['metadata'])
    metadata['源码快照 SHA-256'] = report.get('source_sha256') or '未提供'
    info = table(['项目', '记录'], [[esc(k), '<pre>'+esc(json.dumps(v,ensure_ascii=False,indent=2))+'</pre>' if isinstance(v,(dict,list)) else esc(v)] for k,v in metadata.items() if k != 'cohorts'])
    sampling_note = report.get('sampling_note', '排除 R0，取 R1–R3 均值后求和；失败尝试和结果差异保留标记，不视为等价性能成绩。执行失败按 SQL 计数，R1–R3 任一轮失败即计入；失败和 oracle 相同列均按 lemo / Spark 顺序显示；— 表示未直接校验。oracle 不一致单列，不计入执行失败；缺少比较证据为未验证。65/91/99 是相互包含的固定集合，不可相加，也不表示通过数。')
    layout = report.get('lemo_layout_comparison')
    layout_html = render_lemo_layout(layout, table, seconds) if layout else ''
    return (
        '<!doctype html><html lang="zh-CN"><meta charset="utf-8">'
        '<meta name="viewport" content="width=device-width, initial-scale=1">'
        '<title>Nightly 报告</title><style>'
        'body{max-width:1200px;margin:30px auto;padding:20px;background:#f5f7fa;'
        'color:#203044;font:14px/1.7 system-ui;overflow-wrap:anywhere}'
        'section{background:white;padding:24px;margin:20px 0;border-radius:10px;overflow-x:auto}'
        'h2{font-size:19px;margin:0 0 14px}table{width:100%;border-collapse:collapse}'
        'td,th{padding:10px;border-bottom:1px solid #ddd;text-align:left}'
        'pre{white-space:pre-wrap}summary{cursor:pointer}'
        '.run-info dl{display:grid;grid-template-columns:repeat(4,minmax(0,1fr));'
        'gap:16px 24px;margin:0}.run-info dt{font-size:13px;color:#53677d}'
        '.run-info dd{font-size:17px;font-weight:600;font-variant-numeric:tabular-nums;margin:2px 0 0}'
        '.run-info p{border-top:1px solid #e3e9ef;padding-top:12px;margin:18px 0 0;color:#53677d}'
        '@media(max-width:960px){.run-info dl{grid-template-columns:repeat(2,minmax(0,1fr))}}'
        '@media(max-width:720px){body{margin:0 auto;padding:12px}section{padding:16px}'
        'h1{font-size:20px}.run-info dl{gap:12px}.run-info dd{font-size:14px}'
        'table{min-width:650px}td,th{padding:8px}}'
        '@media(max-width:359px){.run-info dl{grid-template-columns:1fr}}'
        '</style><h1>Nightly · TPC-DS SF10 · 99 SQL</h1>'
        f'<p>状态：{esc(report["status"])} · 版本：{esc(report["main_commit"])}</p>'
        + render_run_info(report)
        + '<section><h2>结论摘要</h2>' + summary + totals + '<p>' + esc(sampling_note) + '</p></section>'
        + layout_html + '<section><details><summary>基本信息与测试过程</summary>' + info + '</details></section>'
        '<section><h2>功能回归</h2><details><summary>展开 99 条结果</summary>' + functionality + '</details></section>'
        '<section><h2>性能回归 · lemo vs Spark SQL</h2>' + performance + '</section></html>')


def render_lemo_layout(layout, table, seconds):
    totals = table(['SQL 集合', '历史无分区秒', '本轮月分区秒', 'oracle 相同（历史 / 本轮）'],
                   [[r['count'], seconds(r['plain_seconds']), seconds(r['partition_seconds']),
                     f"{r['plain_oracle']} / {r['partition_oracle']}"] for r in layout['totals']])
    result = lambda value: '一致' if value is True else '差异' if value is False else '未验证'
    details = table(['SQL', '历史无分区秒', '本轮月分区秒', '历史 oracle', '本轮 oracle'],
                    [[f"Q{r['query']:02}", seconds(r['plain_seconds']), seconds(r['partition_seconds']),
                      result(r['plain_oracle']), result(r['partition_oracle'])] for r in layout['rows']])
    cases = []
    for row in layout['cases']:
        evidence = row['profile']
        max_tasks = evidence['largest_stage_tasks']
        largest = [s for s in evidence['stages'] if s['tasks'] == max_tasks]
        scanned = row['store_sales_files']
        description = '未读 store_sales'
        if scanned:
            description = (f"选中 {scanned[0]} 个文件，{len(largest)} 个 Stage 各有 {max_tasks} 个任务，"
                           f"最长一个耗时 {seconds(max(s['ms'] for s in largest) / 1000)} 秒。")
        cases.append([f"Q{row['query']:02}", seconds(row['plain_seconds']), seconds(row['partition_seconds']),
                      seconds(evidence['file_planning_ms']) if scanned else '—', description])
    observations = table(['SQL', '历史无分区秒', '本轮月分区秒', '本轮 Iceberg 文件规划毫秒', '本轮日志'],
                         cases)
    return ('<section><h2>lemo · 历史无分区与本轮月分区</h2>'
            '<p>无分区取 11 月 6 日 nightly 正式轮 R1–R3 均值，月分区取本机单轮。'
            '机器、制品、资源和预热条件不同，耗时仅作历史参考。</p>'
            + totals + '<details><summary>展开 99 条 lemo 对照</summary>' + details + '</details>'
            '<h3>代表查询的现有日志</h3>' + observations + '</section>')


HISTORY_STYLE = '*{box-sizing:border-box}body{margin:0;background:#f4f6f8;color:#203044;font:14px/1.65 -apple-system,BlinkMacSystemFont,"Segoe UI",sans-serif}aside{position:fixed;width:220px;height:100vh;background:#142738;color:#c6d3df;padding:32px 22px}aside strong{color:white;font-size:25px}aside small{display:block;color:#8ba2b5;margin-bottom:42px}aside button{display:block;width:100%;text-align:left;border:0;background:transparent;color:inherit;padding:12px;border-radius:6px;margin:6px 0;cursor:pointer}aside button.active{background:#294356;color:white}main{margin-left:220px;padding:32px 42px;max-width:1600px}.top{display:flex;justify-content:space-between;align-items:center}.eyebrow{font-size:12px;letter-spacing:2px;color:#678093}h1{font-size:29px;margin:6px 0}h2{font-size:19px;margin:0 0 15px}h3{font-size:15px}.muted{color:#718094}.badge{display:inline-block;border-radius:4px;padding:3px 9px;font-size:12px;background:#e6edf3;color:#486177}.green{background:#e2f2eb;color:#207754}.amber{background:#fff0d5;color:#92601a}.panel{background:white;border:1px solid #e0e6eb;border-radius:10px;padding:24px;margin:22px 0}.notice{padding:12px 16px;border-left:3px solid #d9a34a;background:#fff7e8;margin-top:20px}.cards{display:grid;grid-template-columns:repeat(4,1fr);gap:16px;margin:20px 0}.card{background:white;border:1px solid #e0e6eb;border-radius:8px;padding:19px}.card b{display:block;font-size:28px;margin:4px 0}.card small{color:#718094}table{width:100%;border-collapse:collapse;text-align:left}th{font-size:12px;color:#718094;background:#f6f8fa}td,th{padding:13px 12px;border-bottom:1px solid #e9edf1;vertical-align:top}td small{display:block;color:#718094}.link,a{color:#267e88;cursor:pointer;text-decoration:none}.timeline{display:flex;gap:0;margin-top:18px}.step{flex:1;border-top:3px solid #3c8b80;padding:14px 14px 0 0}.step.pending{border-color:#d8e0e7;color:#8b98a4}.step b,.step small{display:block}.toolbar{display:flex;gap:10px;margin-bottom:18px}input,select,button.action{font:inherit;border:1px solid #d6dfe6;border-radius:5px;background:white;padding:8px 12px}input{min-width:220px}.meta{display:grid;grid-template-columns:repeat(3,1fr);gap:18px}.meta small{display:block;color:#718094}details{margin-top:14px}summary{cursor:pointer;color:#267e88}.hidden{display:none}.scroll{overflow:auto}.selected{background:#f0f8f7}.footer{color:#718094;font-size:12px;margin:28px 0}.sample{border:1px dashed #c6d2dd;padding:16px;margin-top:18px}.metric{font-variant-numeric:tabular-nums}@media(max-width:900px){aside{position:static;width:auto;height:auto;padding:15px}aside small,aside button{display:none}main{margin:0;padding:20px}.cards,.meta{grid-template-columns:repeat(2,1fr)}}\n.button{display:inline-block;border-radius:5px;padding:9px 15px;background:#267e88;color:white;font-weight:600}.top{gap:16px;flex-wrap:wrap}.card b{font-variant-numeric:tabular-nums}.empty{text-align:center;padding:60px 24px}.empty h2{font-size:23px}.legend{display:flex;gap:24px}.chart svg{display:block;width:100%;max-height:260px}.top h2{margin-bottom:0}.meta-time{font-variant-numeric:tabular-nums}button:focus-visible,a:focus-visible{outline:3px solid #69b6ac;outline-offset:3px}.card small{display:block}aside .nav-note{margin-top:60px;font-size:12px;color:#8ba2b5}@media(max-width:900px){aside .nav-note{display:none}aside button{display:inline-block;width:auto;margin:4px}aside strong{font-size:22px}.timeline{flex-direction:column;gap:14px}.meta{grid-template-columns:1fr}}@media(max-width:520px){main{padding:16px}.cards{grid-template-columns:1fr 1fr}.card{padding:14px}.card b{font-size:24px}.panel{padding:18px}h1{font-size:25px}}'


def history_time_key(item):
    ident, report = item
    raw = str(report.get('record_time', report['metadata'].get('time', '')))
    try:
        value = datetime.fromisoformat(raw.replace('Z', '+00:00'))
        if value.tzinfo is not None:
            return (True, value.timestamp(), ident)
    except ValueError:
        pass
    return (False, 0, ident)


def render_history(records):
    """Present immutable observations; group trends only by comparable configuration."""
    esc = lambda value: html.escape(str(value), quote=True)
    def timestamp(report):
        raw = str(report.get('record_time', report['metadata'].get('time', '未提供')))
        try:
            value = datetime.fromisoformat(raw.replace('Z', '+00:00'))
            if value.tzinfo is None:
                return raw
            return value.astimezone(timezone(timedelta(hours=8))).strftime('%Y-%m-%d %H:%M +08:00')
        except ValueError:
            return raw
    def counts(report, engine, field='success'):
        key = 'oracle_checks' if engine == 'lemo' else 'spark_oracle_checks'
        values = [q[engine]['success'] if field == 'success' else q.get(key) for q in report['queries']]
        if not any(v is not None for v in values):
            return '未验证'
        confirmed = str(sum(v is True for v in values)) + '/99'
        unknown = sum(v is None for v in values)
        return confirmed + (' · %d 条未验证' % unknown if unknown else '')
    def series_key(report):
        meta = report['metadata']
        comparable={k:meta[k] for k in ('series','environment','resources','dataset','procedure','cohorts')}
        comparable['resources']=resource_signature(comparable['resources'])
        return json.dumps(comparable,sort_keys=True,ensure_ascii=False)
    def report_url(ident, report):
        return esc(report.get('report_url', ident + '/index.html'))
    def sampling(report):
        return esc(report['status']) if report.get('record_kind') == 'baseline' else '完整 99 SQL · R0 + R1–R3'
    ordered = sorted(records, key=history_time_key, reverse=True)
    cards, latest, history = '', '', []
    if ordered:
        ident, report = ordered[0]
        cards = '<div class="cards">' + ''.join(
            '<div class="card">'+label+'<b>'+esc(value)+'</b><small>'+note+'</small></div>'
            for label, value, note in [
                ('lemo 执行成功', counts(report, 'lemo'), '按该次报告实际采样统计'),
                ('lemo / oracle', counts(report, 'lemo', 'oracle'), '严格结果比较'),
                ('Spark 执行成功', counts(report, 'spark'), '按该次报告实际采样统计'),
                ('已归档测试', str(len(ordered)), '包含首条基线与后续明确保留记录')]) + '</div>'
        latest = '<div class="panel"><div class="top"><div><h2>最新结果</h2><p class="muted">'+esc(timestamp(report))+' · '+esc(report['main_commit'][:8])+'</p></div><a class="button" href="'+report_url(ident, report)+'">查看完整报告 →</a></div><div class="toolbar"><span class="badge">TPC-DS · SF10</span><span class="badge">'+sampling(report)+'</span><span class="badge">'+esc(report['metadata']['series'])+'</span></div><p>lemo 与 oracle 严格一致 '+counts(report, 'lemo', 'oracle')+'；Spark 与 oracle 严格一致 '+counts(report, 'spark', 'oracle')+'。</p></div>'
    numbers = {ident: number for number, (ident, _) in enumerate(records, 1)}
    for ident, report in ordered:
        number = numbers[ident]
        name = report.get('record_name', 'Nightly')
        history.append('<tr><td class="meta-time">第 '+str(number)+' 次 · '+esc(name)+'<small>'+esc(timestamp(report))+'</small></td><td><code>'+esc(report['main_commit'][:8])+'</code></td><td>'+sampling(report)+'</td><td>'+counts(report, 'lemo')+'<small>oracle 一致 '+counts(report, 'lemo', 'oracle')+'</small></td><td>'+counts(report, 'spark')+'<small>oracle 一致 '+counts(report, 'spark', 'oracle')+'</small></td><td><a href="'+report_url(ident, report)+'">查看报告 →</a></td></tr>')
    table = '<div class="panel"><div class="top"><h2>历史测试</h2><span class="muted">'+str(len(records))+' 次已归档 · 按测试时间倒序，最新在前</span></div><div class="scroll"><table><thead><tr><th>归档序号 / 测试时间</th><th>版本</th><th>范围与采样</th><th>lemo 执行</th><th>Spark 执行</th><th>详情</th></tr></thead><tbody>'+''.join(history)+'</tbody></table></div></div>'
    groups = {}
    for ident, report in reversed(ordered):
        groups.setdefault(report['metadata']['series'], []).append((ident, report))
    trends = []
    for series, selected in groups.items():
        def comparable(record):
            return (record.get('record_kind', 'nightly'), series_key(record))
        def chart(title, lines, ceiling=None):
            observed = [v for _, _, values in lines for v in values if v is not None]
            maximum = ceiling or (max(observed, default=0) * 1.12) or 1
            x = lambda i: 400 if len(selected) == 1 else 60 + i * 680 / (len(selected) - 1)
            y = lambda value: 180 - value / maximum * 150
            svg = '<svg viewBox="0 0 800 250" role="img" aria-label="'+esc(title)+'">'
            for i in range(4):
                value = maximum * i / 3
                svg += '<line x1="60" y1="%g" x2="740" y2="%g" stroke="#e7edf1"/><text x="50" y="%g" text-anchor="end" fill="#718094" font-size="12">%.0f</text>' % (y(value), y(value), y(value)+4, value)
            for line_index, (label, color, values) in enumerate(lines):
                for i, value in enumerate(values):
                    ident, record = selected[i]
                    description = timestamp(record)+' · '+record['main_commit'][:8]+' · '+str(record['status'] if record.get('record_kind') == 'baseline' else '完整 nightly · R0 + R1–R3')+' · '+label
                    if value is None:
                        svg += '<a href="'+report_url(ident, record)+'"><text x="%g" y="%g" text-anchor="middle" fill="%s"><title>%s</title>未验证</text></a>' % (x(i), 230 + line_index * 15, color, esc(description))
                        continue
                    if i and values[i-1] is not None and comparable(selected[i-1][1]) == comparable(record):
                        svg += '<line data-trend-segment="true" x1="%g" y1="%g" x2="%g" y2="%g" stroke="%s" stroke-width="3"/>' % (x(i-1), y(values[i-1]), x(i), y(value), color)
                    svg += '<a href="'+report_url(ident, record)+'"><circle data-record="'+esc(ident)+'" data-metric="'+esc(label)+'" data-value="%g" cx="%g" cy="%g" r="5" fill="%s"><title>%s: %.3f</title></circle></a>' % (value, x(i), y(value), color, esc(description), value)
            for i in sorted({0, len(selected)-1}):
                svg += '<text x="%g" y="210" text-anchor="middle" fill="#718094" font-size="12">%s</text>' % (x(i), esc(timestamp(selected[i][1])[:16]))
            legend = '<div class="legend">'+''.join('<span style="color:'+color+'">● '+esc(label)+'</span>' for label, color, _ in lines)+'</div>'
            return '<div class="panel chart"><h3>'+esc(title)+'</h3>'+svg+'</svg>'+legend+'</div>'
        content = '<div class="panel"><h2>'+esc(series)+'</h2><p class="muted">'+str(len(selected))+' 次归档观测 · 横轴按测试时间从旧到新 · 仅同配置、同采样的相邻观测连线</p>'
        if len(selected) == 1:
            content += '<p>趋势正在积累，当前展示真实单次观测。</p>'
        content += '<div class="scroll"><table><thead><tr><th>观测</th><th>时间 / 版本</th><th>采样说明</th></tr></thead><tbody>'
        for ident, record in selected:
            content += '<tr><td><a href="'+report_url(ident, record)+'">第 '+str(numbers[ident])+' 次 · '+esc(record.get('record_name', 'Nightly'))+'</a></td><td>'+esc(timestamp(record))+'<small>'+esc(record['main_commit'][:8])+'</small></td><td>'+sampling(record)+'</td></tr>'
        content += '</tbody></table></div></div>'
        for size in (65, 91, 99):
            lines = [(engine, color, [next(t[engine] for t in r['totals'] if t['count'] == size) for _, r in selected]) for engine, color in [('lemo', '#298878'), ('spark', '#527bc5')]]
            content += chart(str(size)+' SQL · 尝试耗时（秒）', lines)
        def verified_count(record, key, engine=None):
            values = [q[engine].get('success') if engine else q.get(key) for q in record['queries']]
            return sum(v is True for v in values) if all(v is not None for v in values) else None
        content += chart('执行成功（查询数）', [(engine, color, [verified_count(r, 'success', engine) for _, r in selected]) for engine, color in [('lemo', '#298878'), ('spark', '#527bc5')]], 99)
        content += chart('oracle 一致（查询数）', [(engine, color, [verified_count(r, key) for _, r in selected]) for engine, key, color in [('lemo', 'oracle_checks', '#298878'), ('spark', 'spark_oracle_checks', '#527bc5')]], 99)
        content += chart('双引擎结果一致（查询数）', [('双引擎一致', '#527bc5', [verified_count(r, 'checks') for _, r in selected])], 99)
        trends.append(content)
    empty = '<div class="panel empty"><h2>尚无归档记录</h2><p class="muted">完整测试明确保存后，会在这里展示。</p></div>'
    timeline = '<div class="panel"><h2>Nightly 测试 · 手动触发</h2><div class="timeline"><div class="step"><b>01 / 触发测试</b><small>固定 SF10 · 完整 99 SQL</small>R0 预热 + R1–R3 正式轮</div><div class="step"><b>02 / 查看结果</b><small>执行与结果比较分别报告</small>结论 / 环境 / 功能 / 耗时</div><div class="step"><b>03 / 明确保留</b><small>保存后才计入历史与趋势</small>原始结果和失败记录保持不变</div></div></div>'
    script = "document.querySelectorAll('[data-view]').forEach(b=>b.addEventListener('click',()=>{document.querySelectorAll('[data-panel]').forEach(p=>p.hidden=p.dataset.panel!==b.dataset.view);document.querySelectorAll('[data-view]').forEach(n=>n.classList.toggle('active',n===b));document.getElementById('title').textContent=b.textContent;window.scrollTo(0,0)}));"
    return '<!doctype html><html lang="zh-CN"><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"><title>lemo · Nightly 测试报告</title><style>'+HISTORY_STYLE+'</style><aside><strong>lemo<span style="color:#69b6ac">.</span></strong><small>集成测试 · 统一报告</small><button type="button" class="active" data-view="list">测试与结果</button><button type="button" data-view="trends">趋势汇总</button><div class="nav-note">TPC-DS SF10 · 99 SQL<br>仅展示明确保留的测试</div></aside><main><header class="top"><div><div class="eyebrow">ENGINEERING / TEST REPORTS</div><h1 id="title">测试与结果</h1><span class="muted">固定流程运行 → 结果预览 → 明确保留后归档。</span></div><span class="badge green">真实归档 · '+str(len(ordered))+' 次</span></header><div data-panel="list">'+timeline+cards+latest+(table if ordered else empty)+'</div><div data-panel="trends" hidden><div class="notice">所有归档均展示观测点；只有数据、资源、配置、SQL 清单及采样方式相同的相邻观测连线。未验证显示缺失标记，不计作 0。不跨采样计算性能提升。65 / 91 / 99 为相互包含的固定集合；失败尝试和结果差异保留，不视为等价性能成绩。</div>'+(''.join(trends) or empty)+'</div><footer class="footer">时间统一显示为 UTC+08:00。执行成功、oracle 一致与双引擎一致分别统计；缺少比较证据显示未验证。完整环境和原始结论见单次报告。</footer></main><script>'+script+'</script></html>'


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
        # The index is an append-only registry; evidence files remain immutable.
        existing = read(archive / 'history.json') if (archive / 'history.json').exists() else []
        known = {r['archive_id'] for r in existing}
        baselines = []
        for provenance in sorted((root / 'docs/testing/baselines').glob('*/baseline-provenance.json')):
            baseline, origin = read(provenance.parent / 'report.json'), read(provenance)
            if not (provenance.parent / 'report.html').is_file():
                raise ValueError('retained baseline report is missing: ' + str(provenance.parent))
            ident = 'baseline-' + provenance.parent.name
            if ident not in known:
                relative = '../baselines/' + provenance.parent.name + '/'
                baselines.append(dict(baseline, archive_id=ident, record_kind='baseline',
                    record_name=origin.get('baseline', provenance.parent.name),
                    record_time=origin.get('time', {}).get('start', '未提供'),
                    report_url=relative + 'report.html', provenance_url=relative + 'baseline-provenance.json'))
        # Import the already retained first baseline ahead of the old native-only index once.
        registry = baselines + existing if not any(r.get('record_kind') == 'baseline' for r in existing) else existing + baselines
        for ident, r in records:
            (archive / ident / 'index.html').write_text(render(r))
            if ident not in known:
                registry.append(dict(r, archive_id=ident))
        records = [(r['archive_id'], r) for r in registry]
        lines = ['# 已明确保留的 Nightly 测试', '', '基线为第一条；后续明确保留的结果依次追加，重复归档不新增记录。列表按测试时间倒序展示，归档序号保持不变。采样差异只影响趋势比较，不影响历史保留。', '',
                 '| 序号 | 测试时间 | 版本 | 采样 | 报告 |', '|---|---|---|---|---|']
        safe = lambda v: str(v).replace('|', '／').replace('\n', ' ')
        numbers = {ident: number for number, (ident, _) in enumerate(records, 1)}
        for ident, r in sorted(records, key=history_time_key, reverse=True):
            number = numbers[ident]
            lines.append('| %s | %s | %s | %s | [报告](%s) |' % (number,
                safe(r.get('record_time', r['metadata'].get('time', '未提供'))), safe(r['main_commit']),
                safe(r['status'] if r.get('record_kind') == 'baseline' else '完整 nightly · R0 + R1–R3'),
                r.get('report_url', ident + '/index.html')))
        (archive / 'README.md').write_text('\n'.join(lines)+'\n')
        write(archive / 'history.json', registry)
        (archive / 'index.html').write_text(render_history(records))
    print('Archived: ' + str(target / 'index.html'))


def preview_lemo_once(directory, baseline):
    """Use the shared presentation with actual single-round and reused Spark evidence."""
    from nightly_compare import check_duckdb_binding, compare, historical_match, normalize
    directory, baseline = Path(directory).resolve(), Path(baseline).resolve()
    config = read(directory/'nightly-config.json')
    single = read(directory/'lemo-single-round.json')
    skipped = config.get('skip_oracle', False)
    previous = read(baseline/'nightly-config.json')
    validate_config(previous)
    if single.get('status') != 'complete' or single.get('main_commit') != config['main_commit']:
        raise ValueError('single-round observation is incomplete or its commit differs')
    if config.get('mode') != 'lemo-single-round' or config.get('rounds') != [0]:
        raise ValueError('expected one actual lemo round')
    environment_differences = {}
    for key in ('dataset', 'cohorts'):
        if config['nightly'][key] != previous['nightly'][key]:
            raise ValueError('Spark baseline differs: '+key)
    if resource_signature(config['nightly']['resources']) != resource_signature(previous['nightly']['resources']):
        current_resources, old_resources = config['nightly']['resources'], previous['nightly']['resources']
        if (config.get('spark_baseline_allow_cpu_affinity_difference') is not True
                or cpu_affinity_signature(current_resources) != cpu_affinity_signature(old_resources)):
            raise ValueError('Spark baseline differs: resources')
        fields = ('control_cpus', 'worker_cpus', 'spark_worker_cpus')
        environment_differences['cpu_affinity'] = {
            'current': {key: current_resources[key] for key in fields},
            'spark_baseline': {key: old_resources[key] for key in fields},
            'approval': 'explicit per-run exception; identical allocation shape; historical reference only'}
    environment, old_environment = config['nightly']['environment'], previous['nightly']['environment']
    if environment['host'] != old_environment['host']:
        raise ValueError('Spark baseline environment differs: host')
    images, old_images = environment['images'], old_environment['images']
    if images != old_images:
        allowed = (config.get('spark_baseline_allow_build_image_difference') is True
                   and set(images) == set(old_images) and 'build' in images
                   and all(images[key] == old_images[key] for key in images if key != 'build'))
        if not allowed:
            raise ValueError('Spark baseline environment differs: images')
        environment_differences['build_image'] = {'current': images['build'], 'spark_baseline': old_images['build'],
                                                 'approval': 'explicit per-run exception; historical reference only'}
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
        ref = {'status': 'skipped'} if skipped else read(directory/'oracle'/('q%d.json' % q))
        actual = None if skipped else read(directory/'results'/('q%d-r0-actual.json' % q))
        samples, comparisons = [], []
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
                if item['lemo']['status'] == 'succeeded' and ref['status'] == 'succeeded':
                    types = [v['type'] for v in schema['fields']]
                    try:
                        if config['nightly'].get('frontend') == 'duckdb':
                            check_duckdb_binding(item['lemo'], types)
                        paired = compare(normalize(actual, types), normalize(spark_actual, types),
                            ref.get('ordered', True), ref.get('order_keys'), types)
                    except (ValueError, ArithmeticError) as error:
                        paired = dict(comparison_ok=False, status='comparison_error', error=str(error))
                if ref['status'] == 'succeeded':
                    oracle_check = compare(normalize(spark_actual, ref['types'], True),
                        normalize(ref['rows'], ref['types'], True), ref.get('ordered', True),
                        ref.get('order_keys'), ref['types'])
            comparisons.append({'round': round_id, 'lemo_spark': paired, 'spark_oracle': oracle_check})
        rows.append({'query': q,
            'lemo': {'success': item['lemo']['status'] == 'succeeded', 'seconds': item['lemo']['seconds'], 'samples': [item['lemo']]},
            'spark': {'success': all(v['status'] == 'succeeded' for v in samples), 'seconds': statistics.mean(v['seconds'] for v in samples), 'samples': samples},
            'spark_comparisons': comparisons,
            'checks': historical_match(comparisons, 'lemo_spark'),
            'oracle_checks': item['check']['comparison_ok'] if not skipped and item['check']['status'] == 'compared' else None,
            'spark_oracle_checks': historical_match(comparisons, 'spark_oracle')})
    provenance = {'directory': str(baseline), 'time': previous['nightly']['time'],
                  'main_commit': previous['main_commit'], 'rounds': [1, 2, 3], 'files': files}
    if environment_differences:
        provenance['environment_differences'] = environment_differences
    write(evidence/'manifest.json', provenance)
    metadata = dict(config['nightly'])
    metadata['sampling'] = {'lemo': '本次单轮 R0，无独立预热', 'spark': '复用原运行 R1–R3 均值，本次未运行 Spark'}
    metadata['spark_reuse'] = {k:v for k,v in provenance.items() if k != 'files'}
    metadata['procedure'] = ['lemo 本次执行 99 SQL 各一次，无独立预热；同文件 oracle 对照',
        'Spark 复用记录在 spark_reuse 的原始 R1–R3；按实际结果重新计算双引擎及 Spark/oracle 比较',
        '未运行新的 Spark SQL；不补造 lemo 其他轮次；非完整 nightly，不自动归档']
    if skipped:
        metadata['procedure'] = ['lemo 本次执行 99 SQL 各一次，无独立预热；按要求跳过 oracle',
            'Spark 复用原始 R1–R3；oracle 与双引擎结果比较均未验证（缺少本轮顺序语义证据）',
            '未运行新的 Spark SQL；非完整 nightly，不自动归档']
    totals = []
    for size in (65, 91, 99):
        ids = metadata['cohorts'][str(size)]
        selected = [r for r in rows if r['query'] in ids]
        totals.append({'count': size, 'queries': ids,
            'lemo': sum(r['lemo']['seconds'] for r in selected),
            'spark': sum(r['spark']['seconds'] for r in selected),
            'failed_queries': sum(not(r['lemo']['success'] and r['spark']['success']) for r in selected),
            'equal_queries': sum(r['checks'] is True for r in selected)})
    report = {'schema_version': 1, 'status': 'single-round-preview', 'main_commit': config['main_commit'],
        'source_sha256': config['source_sha256'], 'metadata': metadata, 'queries': rows,
        'totals': totals, 'spark_reused': True,
        'sampling_note': 'lemo 使用本次单轮 R0 耗时，无独立预热；Spark 使用标明来源的原运行 R1–R3 均值，本次未运行 Spark。轮次与冷热条件不同，性能比值仅作复用基线参考。失败尝试和结果差异保留标记，不视为等价性能成绩。65/91/99 为固定嵌套清单；缺少比较证据显示未验证。非完整 nightly，未归档。'}
    if 'build_image' in environment_differences:
        report['sampling_note'] += (' 本次经明确允许复用构建镜像不同的历史 Spark 数据：本次构建镜像 '
            + images['build'] + '；Spark 基线构建镜像 ' + old_images['build']
            + '。运行镜像及其余来源仍按原规则校验，仅作历史参考。')
    if 'cpu_affinity' in environment_differences:
        report['sampling_note'] += (' 本次经明确允许复用 CPU 亲和性不同的历史 Spark 数据，核数及分组等配置保持一致；'
            '具体绑定差异：' + json.dumps(environment_differences['cpu_affinity'], ensure_ascii=False)
            + '。不能据此判断同期或稳定性能提升。')
    write(directory/'lemo-single-round-report.json', report)
    page = render(report)
    for name in ('nightly.html', 'report.html', 'lemo-single-round.html'):
        (directory/name).write_text(page)
    return report
