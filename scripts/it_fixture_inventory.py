#!/usr/bin/env python3
"""Refresh the source-only IT fixture ledger; never prepare or execute tests."""
import sys
sys.dont_write_bytecode = True
import argparse
import hashlib
import json
from pathlib import Path
import re
import subprocess

import run_tests as runner

LEDGER = runner.ROOT / 'docs/testing/it-fixture-reuse.json'


def summary(items):
    reviewed = [item for item in items if item['review_state'] == 'reviewed']
    return {'total': len(items), 'reviewed': len(reviewed),
            'implemented': sum(item['implementation_state'] in ('implemented_static_reviewed', 'implemented_pending_review') for item in reviewed),
            'keep_independent_or_no_merge': sum(item['decision'] in
                ('independent', 'already_shared', 'no_repeated_setup') for item in reviewed),
            'remaining_review': len(items) - len(reviewed),
            'static_review_pending': sum(item['implementation_state'] == 'implemented_pending_review' for item in reviewed),
            'share_pending_implementation': sum(item['decision'] == 'share' and
                item['implementation_state'] not in ('implemented_static_reviewed', 'implemented_pending_review') for item in reviewed)}


def inventory():
    commands, tiers = runner.source_tests(runner.ROOT)
    text = runner.cmake_test_sources.source_text(runner.ROOT)
    metadata = runner.ROOT / 'modules/catalog/service/CMakeLists.txt'
    metadata_text = runner.cmake_test_sources.source_text(runner.ROOT, metadata.relative_to(runner.ROOT))
    metadata_commands = {}
    for name, command in re.findall(r'add_test\(NAME\s+(\w+)\s+COMMAND\s+(.*?)\)\s*', metadata_text, re.S):
        metadata_commands.setdefault(name, command)
    metadata_text = re.sub(r'(?<!\S)(\.\./[^\s)]+\.(?:cpp|cc|c))',
        lambda match: str((metadata.parent/match[1]).resolve().relative_to(runner.ROOT)), metadata_text)
    text += '\n' + metadata_text
    def sources(command):
        targets = re.findall(r'\$<TARGET_FILE:([^>]+)>', command)
        if not targets and command:
            targets = command.split()[:1]
        paths = []
        for target in targets:
            match = re.search(r'add_executable\(\s*'+re.escape(target)+r'\s+([^)]*)\)', text, re.S)
            if match:
                paths.extend(p for p in match[1].split() if p.endswith(('.cpp', '.cc', '.c'))
                             and (runner.ROOT / p).is_file())
        paths.extend(re.findall(r'\$\{CMAKE_SOURCE_DIR\}/(scripts/[^"\s]+\.py)', command))
        return sorted(set(paths))
    admission_path = runner.ROOT / 'tests/support/it_shared_cases.def'
    admission = {}
    group_rows = {}
    for line in admission_path.read_text().splitlines():
        match = re.fullmatch(r'LEMO_IT_SHARED_CASE\((\w+), \w+, "[^"]+", (\w+), "[^"]*"\)', line)
        if match:
            group_rows.setdefault(match[1], []).append(line)
            admission[match[2]] = match[1]
    group_sha = {group: hashlib.sha256('\n'.join(rows).encode()).hexdigest()
                 for group, rows in group_rows.items()}
    entries = []
    for name, tier in sorted(tiers.items()):
        if tier != 'it':
            continue
        command = commands.get(name, metadata_commands.get(name, ''))
        entries.append({'name': name, 'namespace': 'main' if name in commands else 'metadata',
                        'command': command, 'sources': sources(command)})
    for name, (tier, module) in sorted(runner.AUXILIARY.items()):
        if tier == 'it':
            entries.append({'name': name, 'namespace': 'auxiliary',
                'command': 'run_e2e_pytest.py --pytest scripts/' + module, 'sources': ['scripts/'+module]})
    for entry in entries:
        entry['admission_sha256'] = group_sha.get(admission.get(entry['name']))
        entry['source_sha256'] = {p: hashlib.sha256((runner.ROOT/p).read_bytes()).hexdigest()
                                  for p in entry['sources']}
    return entries


def refresh():
    old = json.loads(LEDGER.read_text()) if LEDGER.exists() else {}
    previous = {(item['namespace'], item['name']): item for item in old.get('items', [])}
    items = []
    for source in inventory():
        key = source['namespace'], source['name']
        item = previous.get(key, dict(review_state='pending', decision=None, reason=None,
            evidence=[], implementation_state='unchanged', validation='not_run_by_user_instruction'))
        for dependency in item.get('dependencies', []):
            # Admission is fingerprinted per family below, not as a whole file.
            if dependency == 'tests/support/it_shared_cases.def':
                continue
            source['source_sha256'][dependency] = hashlib.sha256((runner.ROOT/dependency).read_bytes()).hexdigest()
        if key in previous and any(item.get(field) != source[field]
                                   for field in ('command', 'source_sha256', 'admission_sha256')):
            item['review_state'] = 'needs_recheck'
        item.update(source)
        items.append(item)
    old.update(version=1, baseline=subprocess.check_output(['git', 'rev-parse', 'HEAD'],
        cwd=runner.ROOT, text=True).strip(),
        scope='全部源码注册IT（含显式专项和辅助工具IT）；不含UT/E2E/check，不重分类测试',
        constraints=['no_build', 'no_test_execution', 'no_e2e_changes', 'no_other_worktree_changes'],
        counting='每个namespace+name计一项；reviewed与实施完成分开。independent/already_shared/no_repeated_setup计保留独立或无需合并。',
        completion='逐项有源码依据、决策和理由；share项完成代码及独立静态审查；不表示运行验收或已证明提速。',
        items=items, progress=summary(items))
    removed = set(previous) - {(item['namespace'], item['name']) for item in items}
    if removed:
        raise ValueError('IT registrations disappeared; reconcile explicitly: '+repr(sorted(removed)))
    LEDGER.write_text(json.dumps(old, ensure_ascii=False, indent=2)+'\n')
    return old


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--refresh', action='store_true', help='Refresh source identities; preserve decisions and flag changed entries')
    args = parser.parse_args()
    report = refresh() if args.refresh else json.loads(LEDGER.read_text())
    print(json.dumps(summary(report['items']), ensure_ascii=False, indent=2))


if __name__ == '__main__':
    main()
