#!/usr/bin/env python3
"""Render retained Spark/cspark comparison evidence; does not execute SQL."""
import argparse
from decimal import Decimal
import html
import json
from pathlib import Path


def escape(value):
    return html.escape(str(value), quote=True)


def table(headers, rows):
    return ('<div class="scroll"><table><thead><tr>' +
            ''.join('<th>' + escape(h) + '</th>' for h in headers) +
            '</tr></thead><tbody>' + ''.join(rows) + '</tbody></table></div>')


def cells(values):
    return '<tr>' + ''.join('<td>' + escape(v) + '</td>' for v in values) + '</tr>'


def cards(values):
    return '<div class="cards">' + ''.join(
        '<div class="card"><span>' + escape(label) + '</span><strong>' +
        escape(value) + '</strong></div>' for label, value in values) + '</div>'


def render(report, dataset_label, include_supplemental=False, context=None, datasets=None, notice=None, resources=None):
    sections = []
    stopped = report.get('status') == 'stopped_by_user'
    first_only = report.get('measurement_view') == 'first_attempt'
    datasets = datasets if datasets is not None else report.get('datasets', {})
    for group, items in report['groups'].items():
        if not group.startswith('tpcds') and not include_supplemental:
            continue
        rows, first_rows, differences = [], [], []
        matched = changed = incomplete = failed = pending = cancelled = single = cpp_wins = spark_wins = covered = 0
        for item in items:
            cpp, spark, checks = item['cspark'], item['spark'], item['checks']
            errors = any(row.get('errors') for row in cpp + spark)
            if any(row.get('executed', True) for row in cpp) and any(row.get('executed', True) for row in spark):
                covered += 1
            complete = all(set(report.get('required_rounds', range(4))).issubset({row['round'] for row in values})
                           for values in (cpp, spark, checks))
            same = bool(checks) and all(row.get('comparison_ok', row['numeric_normalized_bag']) for row in checks)
            if any(row.get('status') == 'cancelled_by_user' for row in cpp + spark):
                cancelled += 1
                status, css = '用户中止', 'warn'
            elif errors:
                failed += 1
                status, css = ('超时' if any(row.get('status') == 'timeout' for row in cpp + spark)
                               else '不支持/拒绝' if any(
                                   isinstance(error, dict) and error.get('C') == '0A000'
                                   for row in cpp + spark for error in row.get('errors', []))
                               else '执行错误'), 'bad'
            elif not cpp and not spark:
                pending += 1
                status, css = ('未运行' if stopped else '待运行'), 'warn'
            elif stopped and cpp and not spark:
                single += 1
                status, css = '仅 cspark 完成', 'warn'
            elif not complete:
                incomplete += 1
                status, css = '证据不完整', 'warn'
            elif same:
                matched += 1
                status, css = '数值一致', 'ok'
            else:
                changed += 1
                status, css = ('顺序差异' if all(row['numeric_normalized_bag'] for row in checks)
                               else '数值差异'), 'warn'
            finding = report.get('findings', {}).get(str(item['query']))
            if finding and (errors or not same):
                status = finding['label']
            if same and complete and cpp and spark and cpp[0].get('rows') == spark[0].get('rows') == 0:
                status = '一致 · 空结果'

            def first(values):
                entry = next((row for row in values if row['round'] == 0), None)
                return f"{entry['seconds']:.3f}" if entry and entry.get('seconds') is not None else '—'

            def median(key):
                value = item.get(key)
                return f'{value:.3f}' if value is not None else '—'

            ratio = item.get('cspark_first_over_spark') if first_only else item.get('cspark_over_spark')
            comparable = complete and same and not errors and ratio is not None
            if comparable:
                cpp_wins += int(ratio < 1)
                spark_wins += int(ratio > 1)
            ratio_text = f'{ratio:.2f}×' if ratio is not None else '—'
            if ratio is not None and not comparable:
                ratio_text += ' *'
            name = f"Q{item['query']}" if isinstance(item['query'], int) else str(item['query'])
            cpp_value = first(cpp) if first_only else median('cspark_warm_median')
            spark_value = first(spark) if first_only else median('spark_warm_median')
            rows.append('<tr><td class="query">' + escape(name) +
                        f'<span class="mobile badge {css}">{escape(status)}</span></td>' +
                        '<td>' + cpp_value + '<span class="mobile ratio">' +
                        escape(ratio_text) + '</span></td><td>' + spark_value +
                        '</td><td>' + escape(ratio_text) +
                        f'</td><td><span class="badge {css}">{escape(status)}</span></td></tr>')
            first_rows.append(cells((name, first(cpp), first(spark))))
            deltas = [check['numeric_differences']['maximum'] for check in checks
                      if check.get('numeric_differences')]
            if not same and deltas and any(not check['numeric_normalized_bag'] for check in checks):
                delta = max(deltas, key=lambda row: Decimal(row['abs_difference']))
                differences.append(cells((name, delta['abs_difference'], delta['cspark'], delta['spark'])))

        title = 'TPC-DS' if group.startswith('tpcds') else '补充诊断 · ' + group
        data = datasets.get(group)
        overview = cards((('SQL 覆盖 · 双方', f"{covered} / {data.get('queries_selected', data.get('queries_available', '未记录'))}"),
                          ('Parquet · 一份', f"{data['parquet_bytes'] / 1048576:.2f} MiB"),
                          ('总行数', f"{data['rows']:,}"), ('表 / 文件', f"{data['table_count']} / {data['file_count']}"))) if data else '<p class="notice">数据清单未提供，规模未知。</p>'
        data_details = ''
        if data:
            data_rows = [cells((t['name'], f"{t['rows']:,}", t['file_count'], f"{t['parquet_bytes']:,}",
                                ', '.join(t.get('compression', [])) or '未采集', t.get('row_groups', '未采集')))
                         for t in data['tables']]
            replicas = data.get('replica_count')
            info = [('格式', data['format']), ('SF', data.get('scale_factor', '不适用')),
                    ('实际字节 · 一份', f"{data['parquet_bytes']:,}"),
                    ('压缩', ', '.join(data.get('compression', [])) or '未采集'),
                    ('Row groups', data.get('row_groups', '未采集')), ('副本数', replicas or '未记录')]
            if data.get('queries_selected') is not None:
                info.extend((('原始 SQL 数', data['queries_available']), ('本次选定 SQL 数', data['queries_selected'])))
            if replicas:
                info.append(('副本文件字节合计', f"{replicas * data['parquet_bytes']:,}"))
            data_details = ('<details><summary>数据明细 · 各表行数、文件与字节</summary>' +
                            table(('项目', '值'), [cells(v) for v in info]) +
                            table(('表', '行数', '文件', 'Parquet bytes', '压缩', 'Row groups'), data_rows) +
                            '<p class="muted">' + escape(data.get('scope', '')) + '</p></details>')
        counts = f'{matched} 条数值一致 · {changed} 条差异'
        if failed:
            counts += f' · {failed} 条错误'
        if incomplete:
            counts += f' · {incomplete} 条证据不完整'
        if pending:
            counts += f' · {pending} 条待运行'
        if stopped:
            counts = f'{single} 条仅 cspark 完成 · {failed} 条错误/超时 · {cancelled} 条中止 · {pending} 条未运行'
        verdict = f'在结果数值一致且样本完整的查询中，Spark 更快 {spark_wins} 条，cspark 更快 {cpp_wins} 条。'
        if not cpp_wins and not spark_wins and not matched:
            verdict = '尚无符合比较契约的双边样本，不能给出性能或正确性对比结论。'
        caption = (('首次观测耗时 · 用户提前停止，未完成预热和双边比较。' if stopped else
                    '首次单次 · 耗时比 = cspark ÷ Spark（>1 为 Spark 更快）· 未预热，差异项仅供观察。') if first_only else
                   '预热 3 次中位数 · 耗时比 = cspark ÷ Spark，>1 表示 Spark 更快。 * 结果有差异或证据不足，仅列观测耗时。')
        diff_html = ('<div class="difference"><h3>需要关注的结果差异</h3>' +
                     table(('SQL', '最大绝对差', 'cspark 示例', 'Spark 示例'), differences) +
                     '</div>') if differences else ''
        finding_rows = [cells((f"Q{item['query']}", report['findings'][str(item['query'])]['label'],
                               report['findings'][str(item['query'])]['reason']))
                        for item in items if str(item['query']) in report.get('findings', {})]
        reviewed_html = ('<details><summary>差异与拒绝说明</summary>' +
                         table(('SQL', '类别', '说明'), finding_rows) + '</details>') if finding_rows else ''
        sections.append(
            '<section><div class="section-heading"><h2>' + escape(title) + '</h2><span class="muted">' +
            escape(counts) + '</span></div>' + overview + '<p class="verdict">' + escape(verdict) + '</p>' +
            table(('SQL', 'cspark / s', 'Spark / s', '耗时比', '结果'), rows).replace('<table>', '<table class="performance">', 1) +
            '<p class="caption">' + escape(caption) + '</p>' + diff_html +
            '<div class="appendix">' + reviewed_html + data_details +
            '<details><summary>首次执行耗时</summary>' + table(('SQL', 'cspark / s', 'Spark / s'), first_rows) +
            '<p class="muted">没有清空 OS 缓存，首次样本不代表冷盘测试。</p></details></div></section>')
    if not sections:
        raise ValueError('No selected TPC-DS comparison group in input')
    resources = resources if resources is not None else report.get('resources')
    if resources:
        resource_rows = []
        for engine in resources['engines']:
            resource_rows.append(cells((engine['name'], engine['workers'],
                                       engine['cpus_per_worker'],
                                       f"{engine['engine_memory_gib']} GiB",
                                       f"{engine['worker_container_gib']} GiB")))
        totals = {(e['workers'], e['workers'] * e['cpus_per_worker'],
                   e['workers'] * e['engine_memory_gib'],
                   e['workers'] * e['worker_container_gib']) for e in resources['engines']}
        total_cards = ''
        if len(totals) == 1:
            nodes, cpus, memory, limit = next(iter(totals))
            total_cards = cards((('每套计算节点', f'{nodes} 台'), ('计算 CPU 合计', f'{cpus} 逻辑核'),
                                 ('引擎预算合计', f'{memory} GiB'), ('计算容器上限合计', f'{limit} GiB')))
        controls = [cells((e['name'], e['control_roles'], e['control_host'],
                           e['control_cpus'], f"{e['control_container_gib']} GiB"))
                    for e in resources['engines']]
        resource_html = ('<section><h2>投入资源 · 每套引擎</h2>' + total_cards +
                         '<h3>计算资源</h3>' + table(('引擎', '节点数', '逻辑核/节点', '引擎预算/节点', '容器上限/节点'), resource_rows) +
                         '<h3>控制资源 · 另计</h3>' + table(('引擎', '角色', '远程节点', '逻辑核', '容器上限'), controls) +
                         '<p class="caption">远程计算节点：' + escape(' / '.join(resources['hosts'])) +
                         '<br>' + escape(resources['execution']) + '</p>' +
                         '<details><summary>CPU 绑定与内存口径</summary><p>计算 CPU：' +
                         escape(resources['worker_cpu_ids']) + '；控制 CPU：' +
                         escape(resources['control_cpu_ids']) + '。</p>' +
                         ''.join('<p>' + escape(e['name'] + '：' + e['memory_semantics']) + '</p>' for e in resources['engines']) +
                         '<p>' + escape(resources['note']) + '</p></details></section>')
    else:
        resource_html = '<p class="notice">投入资源清单未提供。</p>'
    raw = escape(json.dumps(dict(report, datasets=datasets, resources=resources), ensure_ascii=False, indent=2))
    context_html = '<details><summary>测试配置、环境与已知限制</summary><pre>' + escape(
        context or '未附环境说明，条件是否等价尚未确认。') + '</pre></details>'
    timing_method = ('表中为每条 SQL 的一次首次请求；未做预热或稳定性统计。' if first_only else
                     '表中使用预热中位数，首次耗时单列。')
    notice_html = '<p class="notice">' + escape(notice) + '</p>' if notice else ''
    progress = report.get('execution_summary')
    progress_html = ''
    if progress and report.get('status') != 'complete':
        planned = report.get('selected_query_count', 99)
        progress_html = '<p class="muted">首轮覆盖：' + escape(
            f"cspark {progress['cspark']['first_queries_attempted']}/{planned} · "
            f"Spark {progress['spark']['first_queries_attempted']}/{planned}") + '</p>'
    return f'''<!doctype html>
<html lang="zh-CN"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>TPC-DS · cspark 与 Spark SQL</title>
<style>
:root{{color-scheme:light;font-family:system-ui,-apple-system,sans-serif;color:#24354b;background:#f5f7fb}}
*{{box-sizing:border-box}}body{{max-width:1100px;margin:40px auto;padding:0 24px;line-height:1.55}}
header{{margin-bottom:26px}}h1{{font-size:30px;letter-spacing:-.8px;margin:4px 0 8px}}h2{{font-size:21px;margin:0}}h3{{font-size:15px;margin:18px 0 8px}}
.eyebrow{{font-size:12px;font-weight:700;letter-spacing:1.5px;color:#546c90}}.muted,.caption{{color:#68778c;font-size:12px}}
section{{background:#fff;border:1px solid #e1e7f0;border-radius:14px;padding:24px;margin:20px 0}}
.section-heading{{display:flex;justify-content:space-between;gap:12px;align-items:center;flex-wrap:wrap}}
.cards{{display:grid;grid-template-columns:repeat(4,1fr);gap:12px;margin:20px 0}}
.card{{background:#f4f7fb;border-radius:9px;padding:14px 16px}}.card span{{display:block;font-size:12px;color:#64758c}}.card strong{{font-size:23px;font-weight:650;display:block;margin-top:5px}}
.verdict{{font-size:14px;margin:18px 0;color:#334b6c}}.scroll{{overflow-x:auto}}
table{{width:100%;border-collapse:collapse;white-space:nowrap;font-size:14px;font-variant-numeric:tabular-nums}}
th,td{{padding:11px 12px;text-align:right;border-bottom:1px solid #edf0f5}}th{{font-size:12px;color:#6d7c90;font-weight:600;background:#fafbfd}}
th:first-child,td:first-child{{text-align:left}}.query{{font-weight:650}}tbody tr:hover{{background:#f8faff}}
.mobile{{display:none}}.badge{{font-size:11px;padding:4px 8px;border-radius:5px;white-space:nowrap}}.ok{{color:#196b4c;background:#eaf7f0}}.warn{{color:#9a5d10;background:#fff3dc}}.bad{{color:#ac3030;background:#fcecec}}
.caption{{margin:10px 0 0}}.difference{{margin-top:22px}}.difference table{{font-size:12px}}
.appendix{{margin-top:20px;border-top:1px solid #edf0f5}}details{{padding:14px 0;border-bottom:1px solid #edf0f5}}summary{{cursor:pointer;font-size:13px;font-weight:600;color:#526782}}
details[open]>summary{{margin-bottom:16px}}pre{{white-space:pre-wrap;overflow-wrap:anywhere;font-size:12px;line-height:1.8;background:#f7f9fc;padding:16px;border-radius:8px}}
.notice{{padding:10px 14px;border-left:3px solid #d69b36;background:#fff8e9;font-size:12px;color:#795e2c}}footer{{font-size:11px;color:#78869a;margin:22px 0}}code{{overflow-wrap:anywhere}}
@media(max-width:640px){{body{{margin:22px auto;padding:0 14px}}section{{padding:16px}}.cards{{grid-template-columns:repeat(2,1fr)}}h1{{font-size:25px}}.card strong{{font-size:21px}}.performance{{font-size:13px}}.performance th,.performance td{{padding:11px 8px}}.performance th:nth-child(4),.performance th:nth-child(5),.performance td:nth-child(4),.performance td:nth-child(5){{display:none}}.mobile{{display:block;width:fit-content;margin-top:4px;font-size:9px}}.ratio{{margin-left:auto;color:#7b8798;font-weight:400}}}}
</style></head><body>
<header><span class="eyebrow">BENCHMARK REPORT</span><h1>cspark 与 Spark SQL</h1><div class="muted">{escape(dataset_label)}</div></header>
{progress_html}
{resource_html}
{notice_html}
{''.join(sections)}
<section><h2>配置与证据</h2>{context_html}<details><summary>比较方法与版本</summary><p>cspark 提交：<code>{escape(report['main_commit'])}</code></p>
<ul><li>{escape(timing_method)}</li><li>数值一致不代表返回类型或全部 SQL 语义兼容；差异不以宽松容差改判为通过。</li><li>页面仅渲染已有证据，不执行 SQL；完整记录见同目录 REPORT.md。</li></ul></details>
<details><summary>原始逐轮 JSON</summary><pre>{raw}</pre></details></section>
<footer>数据、结果和证据保留；页面调整不改变原始测试记录。</footer>
</body></html>'''


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--input', required=True, type=Path)
    parser.add_argument('--output', required=True, type=Path)
    parser.add_argument('--dataset-label', required=True)
    parser.add_argument('--include-supplemental', action='store_true')
    parser.add_argument('--notice', help='brief material limitation displayed above the results')
    parser.add_argument('--context-file', type=Path, help='retained environment, limitations and failure notes')
    parser.add_argument('--dataset-summary', type=Path, help='per-group measured table rows, file counts and bytes')
    parser.add_argument('--resources', type=Path, help='measured worker and control resource allocations')
    args = parser.parse_args()
    if args.input.resolve() == args.output.resolve():
        parser.error('output must differ from input')
    report = json.loads(args.input.read_text())
    content = render(report, args.dataset_label, args.include_supplemental,
                     args.context_file.read_text() if args.context_file else None,
                     json.loads(args.dataset_summary.read_text()) if args.dataset_summary else None, args.notice,
                     json.loads(args.resources.read_text()) if args.resources else None)
    args.output.write_text(content, encoding='utf-8')
    print(args.output.resolve())


if __name__ == '__main__':
    main()
