"""Render a standalone summary of the evidence collected by the ordinary runner."""
from html import escape
import json
import os
from pathlib import Path
from urllib.parse import quote

LAYERS = ('ut', 'it', 'e2e', 'check', 'engineering')
STATES = {
    'passed': '通过', 'failed': '失败', 'skipped': '跳过', 'not-run': '未执行',
}


def totals(cases):
    counts = {status: sum(case['status'] == status for case in cases) for status in STATES}
    return (f"已记录 {len(cases)} · 实跑 {counts['passed'] + counts['failed']} · "
            + ' · '.join(f'{label} {counts[status]}' for status, label in STATES.items()))


def duration(seconds):
    return f'{seconds:.3f} 秒' if isinstance(seconds, (int, float)) else '—'


def render(report, output):
    def link(path, label):
        target = quote(os.path.relpath(path, output))
        return f'<a href="{target}">{escape(label)}</a>'

    entries = {(item['namespace'], item['name']): item for item in report['results']}
    selected = report.get('selection', {})
    layers = report.get('layers', {})
    heading = {'ut': 'UT', 'it': 'IT', 'e2e': 'E2E', 'check': '检查', 'engineering': '工程检查（历史分类）'}
    summary = []
    sections = []
    failures = []
    missing_details = []
    for layer in LAYERS:
        groups = [(namespace, name) for namespace, names in selected.items()
                  for name in names if layers.get(name) == layer]
        if not groups:
            continue
        layer_cases = []
        blocks = []
        durations = []
        entry_counts = {state: 0 for state in STATES}
        for namespace, name in groups:
            result = entries.get((namespace, name), {})
            status = result.get('status', 'not-run')
            entry_counts[status] += 1
            cases = result.get('case_results', [])
            if result.get('case') and not cases:
                cases = [dict(name=result['case'], status=status)]
            layer_cases.extend(cases)
            if not cases:
                missing_details.append(f'{name}（{STATES[status]}，缺少用例明细）')
            elif status == 'failed' and not any(case['status'] == 'failed' for case in cases):
                missing_details.append(f'{name}（入口失败，缺少失败用例明细）')
            if isinstance(result.get('seconds'), (int, float)):
                durations.append(result['seconds'])
            rows = {'passed': [], 'other': []}
            for case in cases:
                case_status = case['status']
                bucket = 'passed' if case_status == 'passed' else 'other'
                detail = case.get('detail', '')
                case_duration = duration(case.get('seconds'))
                message = f"<pre>{escape(detail)}</pre>" if detail else ''
                if case_status == 'failed':
                    error_summary = ' '.join(detail.split())
                    if len(error_summary) > 160:
                        error_summary = error_summary[:160] + '…'
                    error_cell = f'<div class="error-summary">{escape(error_summary)}</div>' if detail else '未记录错误详情'
                    if detail:
                        error_cell += f'<details><summary>展开错误详情</summary>{message}</details>'
                    evidence = ' '.join(link(result[key], label) for key, label in
                        (('case_log', '用例结果'), ('log', '命令日志'), ('junit', 'JUnit XML'))
                        if result.get(key))
                    failures.append('<tr>' + ''.join(f'<td>{value}</td>' for value in
                        (heading[layer], escape(name), escape(case['name']), case_duration,
                         error_cell, evidence or '—')) + '</tr>')
                properties = case.get('properties', {})
                if properties.get('environment'):
                    message += ' ' + link(properties['environment'], '共享环境与启动耗时')
                timing_path = Path(properties['fixture']) / 'timing.json' if properties.get('fixture') else None
                if timing_path and timing_path.is_file():
                    message += ' ' + link(timing_path, '环境阶段耗时')
                try:
                    phases = json.loads(properties.get('seconds_by_phase', '{}'))
                except (ValueError, TypeError):
                    phases = {}
                if isinstance(phases, dict):
                    for phase, seconds in phases.items():
                        if isinstance(seconds, (int, float)):
                            message += f'<div>{escape(phase)}: {seconds:.3f} 秒</div>'
                rows[bucket].append(f"<li>{escape(case['name'])} · {STATES[case_status]} · {case_duration}{message}</li>")
            details = '<ul>' + ''.join(rows['other']) + '</ul>' if rows['other'] else ''
            if rows['passed']:
                details += (f"<details><summary>展开 {len(rows['passed'])} 个通过用例</summary>"
                            f"<ul>{''.join(rows['passed'])}</ul></details>")
            if result.get('case_error'):
                details += '<p>' + escape(result['case_error']) + '</p>'
            if result.get('case_log'):
                details += link(result['case_log'], result.get('case_log_label', 'GoogleTest XML')) + ' '
            evidence = result.get('log')
            xml = Path(result['junit']) if result.get('junit') else output / f'{namespace}-results.xml'
            if evidence:
                details += link(evidence, '命令日志')
            elif xml.is_file():
                details += link(xml, 'JUnit XML')
            count = totals(cases) if cases else '无用例明细'
            opened = ' open' if status != 'passed' or rows['other'] else ''
            area = ' · 工程工具' if 'tooling' in report.get('areas', {}).get(name, []) else ''
            blocks.append(f'<details{opened}><summary>{escape(name)}{area} · {STATES[status]} · '
                          f"{count} · 执行耗时 {duration(result.get('seconds'))}</summary>{details}</details>")
        case_counts = {state: sum(case['status'] == state for case in layer_cases) for state in STATES}
        # Entry durations include wrapper/setup/cleanup work and can overlap in
        # parallel runs. Do not substitute case sums or call this wall time.
        elapsed = duration(sum(durations)) if durations else '—'
        if durations and len(durations) < len(groups):
            elapsed += f'（{len(durations)}/{len(groups)} 入口有耗时记录）'
        for index, (state, label) in enumerate((('passed', '成功'), ('failed', '失败'), ('skipped', '跳过'), ('not-run', '未执行'))):
            row = f'<td rowspan="4">{heading[layer]}</td>' if index == 0 else ''
            row += f'<td>{label}</td><td>{entry_counts[state]}</td><td>{case_counts[state]}</td>'
            if index == 0:
                row += f'<td rowspan="4">{elapsed}</td>'
            summary.append(f'<tr>{row}</tr>')
        sections.append(f"<section><h2>{heading[layer]}</h2>{''.join(blocks)}</section>")
    headers = ['层级', '结果', '测试入口', '测试用例', '累计执行耗时']
    columns = ''.join(f'<th scope="col">{label}</th>' for label in headers)
    failure_columns = ''.join(f'<th scope="col">{label}</th>' for label in
                              ('层级', '测试入口', '失败用例', '执行耗时', '错误信息', '证据'))
    failure_table = (f'<table><thead><tr>{failure_columns}</tr></thead><tbody>{"".join(failures)}</tbody></table>'
                     if failures else '<p>没有已记录的失败用例。</p>')
    if missing_details:
        failure_table += '<p>未列出的用例：以下入口缺少具体用例信息：' + escape('、'.join(missing_details)) + '。缺失的明细不计入用例汇总，请查看下方入口详情与证据。</p>'
    metadata = {key: value for key, value in report.items() if key not in
                {'commands', 'results', 'layers', 'selection'}}
    logs = ''.join(f"<li>{link(command['log'], Path(command['log']).name)}"
                   f" · 退出码 {escape(str(command.get('returncode', '未结束')))}</li>"
                   for command in report['commands'] if command.get('log'))
    return f"""<!doctype html>
<html lang="zh-CN"><meta charset="utf-8"><meta name="viewport" content="width=device-width">
<title>Lemo 测试报告</title>
<style>
body {{ font: 16px/1.6 system-ui,sans-serif; max-width: 72rem; margin: 2rem auto; padding: 0 1rem; }}
details {{ margin: .5rem 0; padding: .4rem .7rem; border: 1px solid #ccc; border-radius: .3rem; }}
table {{ width: 100%; border-collapse: collapse; }}
th, td {{ border: 1px solid #8794a5; padding: .5rem .75rem; text-align: left; }}
th {{ background: #eaf0f7; color: #172b42; }}
summary {{ cursor: pointer; }} pre {{ white-space: pre-wrap; overflow-wrap: anywhere; }}
.error-summary {{ max-width: 26rem; white-space: nowrap; overflow: hidden; text-overflow: ellipsis; }}
</style>
<h1>Lemo 测试报告</h1>
<p><strong>{escape(report['status'])}</strong> · 套件 {escape(report['suite'])}
 · 总耗时 {report.get('elapsed_seconds', 0)} 秒 · <a href="report.json">原始 JSON</a></p>
<h2>结果汇总</h2>
<table><thead><tr>{columns}</tr></thead><tbody>{''.join(summary)}</tbody></table>
<p>累计执行耗时为各入口耗时之和，包含入口内准备与清理，并行时不等于整轮耗时；— 表示没有耗时记录。</p>
<h2>失败用例</h2>
{failure_table}
<h2>所有明细</h2>
<details><summary>运行信息与阶段耗时</summary><pre>{escape(json.dumps(metadata, ensure_ascii=False, indent=2))}</pre></details>
{''.join(sections)}
<h2>命令日志</h2><ul>{logs}</ul>
</html>
"""
