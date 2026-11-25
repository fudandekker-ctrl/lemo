"""Dependency-free checks for repository Markdown; executed by the test runner."""
from collections import defaultdict
from pathlib import Path
import re
import subprocess
import unicodedata
from urllib.parse import unquote, urlsplit

ROOT = Path(__file__).resolve().parents[1]
LINK = re.compile(r'!?\[[^\]\n]*\]\(\s*(<[^>\n]+>|[^\s)]+)(?:\s+["\'][^\n]*["\'])?\s*\)')
DEFINITION = re.compile(r'^\s{0,3}\[([^\]]+)\]:\s*(<[^>]+>|\S+)', re.M)
REFERENCE = re.compile(r'!?\[([^\]\n]+)\]\[([^\]\n]*)\]')
PROCESS = re.compile(r'当前分支|本次合并|本轮(?:新增|完成|验收|按用户)|本批(?:只|仅|未)|未合回\s*main')


def prose(text):
    """Remove fenced blocks, retaining line numbers for diagnostics."""
    output, fence = [], None
    for line in text.splitlines():
        marker = re.match(r'^\s{0,3}(`{3,}|~{3,})', line)
        if marker:
            token = marker[1]
            if fence is None:
                fence = token
            elif token[0] == fence[0] and len(token) >= len(fence):
                fence = None
            output.append('')
        else:
            output.append(line if fence is None else '')
    return '\n'.join(output)


def slug(heading):
    heading = re.sub(r'\[([^]]+)\]\([^)]+\)', r'\1', heading)
    heading = re.sub(r'<[^>]+>', '', heading).replace('`', '').replace('*', '').lower()
    return ''.join(c for c in heading if c in '-_ ' or unicodedata.category(c)[0] in 'LN').replace(' ', '-')


def anchors(text):
    text = prose(text)
    result = set(re.findall(r'<(?:a|span)\s+[^>]*\bid=["\']([^"\']+)["\']', text))
    seen = defaultdict(int)
    for heading in re.findall(r'^#{1,6}\s+(.+?)\s*#*\s*$', text, re.M):
        base = slug(heading)
        result.add(base if not seen[base] else base + '-' + str(seen[base]))
        seen[base] += 1
    return result


def links(text):
    text = re.sub(r'`[^`\n]*`', lambda m: ' ' * len(m[0]), prose(text))
    definitions = {key.casefold(): value for key, value in DEFINITION.findall(text)}
    for match in LINK.finditer(text):
        yield text.count('\n', 0, match.start()) + 1, match[1].strip('<>')
    for match in REFERENCE.finditer(text):
        key = (match[2] or match[1]).casefold()
        if key in definitions:
            yield text.count('\n', 0, match.start()) + 1, definitions[key].strip('<>')
    # Validate unused definitions too: they may be used by shortcut reference links.
    for match in DEFINITION.finditer(text):
        yield text.count('\n', 0, match.start()) + 1, match[2].strip('<>')


def changed_documents(root):
    commands = [['git', 'diff', '--name-only', '--diff-filter=AM', 'HEAD', '--', '*.md'],
                ['git', 'ls-files', '--others', '--exclude-standard', '--', '*.md']]
    result = set()
    for command in commands:
        run = subprocess.run(command, cwd=root, capture_output=True, text=True)
        if run.returncode:
            continue
        result.update(Path(name) for name in run.stdout.splitlines())
    return result


def delivered_targets(root):
    """Git index is the delivery boundary, not files present in this checkout."""
    repository = subprocess.run(['git', '-C', str(root), 'rev-parse', '--show-toplevel'],
                                capture_output=True, text=True)
    if repository.returncode or Path(repository.stdout.strip()).resolve() != root:
        return None  # Standalone document fixtures/source snapshots have no Git index.
    tracked = subprocess.run(['git', '-C', str(root), 'ls-files', '--cached', '-z'],
                             capture_output=True, text=True, check=True)
    files, directories = set(), set()
    for name in tracked.stdout.split('\0'):
        if not name:
            continue
        path = Path(name)
        files.add(path)
        directories.update(path.parents)
    return files, directories


def check_documents(root=ROOT, changed=None):
    root = Path(root).resolve()
    files = sorted({p.resolve() for p in (root / 'docs').rglob('*.md')} |
                   {p for p in [root / 'README.md', root / 'AGENTS.md'] if p.is_file()})
    texts = {p: p.read_text(encoding='utf-8') for p in files}
    ids = {p: anchors(text) for p, text in texts.items()}
    delivered = delivered_targets(root)
    errors, warnings = [], []
    edges = defaultdict(set)
    for path, text in texts.items():
        name = path.relative_to(root)
        seen_links = set()
        for line, link in links(text):
            if link in seen_links:
                continue
            seen_links.add(link)
            url = urlsplit(link)
            if url.scheme == 'file':
                errors.append(f'{name}:{line}: non-portable local file URL: {link}')
                continue
            if url.scheme or url.netloc:
                continue
            target = ((root if url.path.startswith('/') else path.parent) / unquote(url.path).lstrip('/')).resolve() if url.path else path
            if not target.exists():
                errors.append(f'{name}:{line}: missing target: {link}')
                continue
            if delivered is not None:
                allowed = (target.is_relative_to(root) and
                           target.relative_to(root) in delivered[1 if target.is_dir() else 0])
                if not allowed:
                    errors.append(f'{name}:{line}: target not delivered by Git: {link}')
                    continue
            if target in texts:
                edges[path].add(target)
                if url.fragment and unquote(url.fragment) not in ids[target]:
                    errors.append(f'{name}:{line}: missing anchor: {link}')
    reachable, pending = set(), [root / 'README.md', root / 'AGENTS.md', root / 'docs/README.md']
    while pending:
        path = pending.pop()
        if path in reachable:
            continue
        reachable.add(path)
        pending.extend(edges[path] - reachable)
    changed = changed_documents(root) if changed is None else set(map(Path, changed))
    duplicates = defaultdict(set)
    for path, text in texts.items():
        relative = path.relative_to(root)
        if 'history' in relative.parts or 'work-items' in relative.parts:
            continue
        body = prose(text)
        for paragraph in body.split('\n\n'):
            paragraph = ' '.join(paragraph.split())
            if len(paragraph) >= 160 and not paragraph.startswith(('|', '#', '<', '- ', '1.')):
                duplicates[paragraph].add(relative)
        if relative not in changed:
            continue
        if path not in reachable:
            warnings.append(f'{relative}: no navigation path from README/AGENTS/docs index')
        for number, line in enumerate(body.splitlines(), 1):
            line = re.sub(r'`[^`]*`|[“"].*?[”"]', '', line)
            if PROCESS.search(line):
                warnings.append(f'{relative}:{number}: review development-process wording')
    for paths in duplicates.values():
        if len(paths) > 1 and paths & changed:
            warnings.append('review duplicated paragraph/ownership: ' + ', '.join(map(str, sorted(paths))))
    return {'files': len(files), 'errors': sorted(set(errors)), 'warnings': sorted(set(warnings))}
