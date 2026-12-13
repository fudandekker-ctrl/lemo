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
    for layer in LAYERS:
        groups = [(namespace, name) for namespace, names in selected.items()
                  for name in names if layers.get(name) == layer]
        if not groups:
            continue
        layer_cases = []
        reported_groups = 0
        blocks = []
        for namespace, name in groups:
            result = entries.get((namespace, name), {})
            status = result.get('status', 'not-run')
            cases = result.get('case_results', [])
            if result.get('case') and not cases:
                cases = [dict(name=result['case'], status=status)]
            layer_cases.extend(cases)
            reported_groups += bool(cases)
            rows = {'passed': [], 'other': []}
            for case in cases:
                case_status = case['status']
                bucket = 'passed' if case_status == 'passed' else 'other'
                detail = case.get('detail', '')
                duration = f" · {case['seconds']:.2f} 秒" if 'seconds' in case else ''
                message = f"<pre>{escape(detail)}</pre>" if detail else ''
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
                rows[bucket].append(f"<li>{escape(case['name'])} · {STATES[case_status]}{duration}{message}</li>")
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
            count = totals(cases) if cases else '具体用例未采集'
            opened = ' open' if status != 'passed' or rows['other'] else ''
            area = ' · 工程工具' if 'tooling' in report.get('areas', {}).get(name, []) else ''
            blocks.append(f'<details{opened}><summary>{escape(name)}{area} · {STATES[status]} · '
                          f'{count}</summary>{details}</details>')
        counts = [sum(case['status'] == state for case in layer_cases) for state in STATES]
        cells = [heading[layer], len(groups), len(groups) - reported_groups, len(layer_cases), *counts]
        summary.append('<tr>' + ''.join(f'<td>{cell}</td>' for cell in cells) + '</tr>')
        sections.append(f"<section><h2>{heading[layer]}</h2>{''.join(blocks)}</section>")
    headers = ['层级', '测试入口', '未采集用例的入口', '已采集用例', *STATES.values()]
    columns = ''.join(f'<th scope="col">{label}</th>' for label in headers)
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
</style>
<h1>Lemo 测试报告</h1>
<p><strong>{escape(report['status'])}</strong> · 套件 {escape(report['suite'])}
 · 总耗时 {report.get('elapsed_seconds', 0)} 秒 · <a href="report.json">原始 JSON</a></p>
<h2>结果汇总</h2>
<table><thead><tr>{columns}</tr></thead><tbody>{''.join(summary)}</tbody></table>
<details><summary>运行信息与阶段耗时</summary><pre>{escape(json.dumps(metadata, ensure_ascii=False, indent=2))}</pre></details>
{''.join(sections)}
<h2>命令日志</h2><ul>{logs}</ul>
</html>
"""
