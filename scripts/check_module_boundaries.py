#!/usr/bin/env python3
"""Check source ownership without allowing shared code to depend on service roles."""
import re
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
ALLOWED = {
    "common": {"common"},
    "transport": {"transport", "common"},
    "protocol": {"protocol", "common", "transport", "storage"},
    "plan": {"plan", "common", "protocol", "storage"},
    "executor": {"executor", "common"},
    "storage": {"storage", "common", "executor"},
    "frontend": {"frontend", "plan", "common", "protocol", "transport"},
    "master": {"master", "plan", "common", "protocol", "storage", "transport", "executor"},
    "worker": {"worker", "common", "protocol", "storage", "transport", "executor"},
    "catalog": {"catalog", "common", "storage", "transport"},
    "table": {"table", "catalog", "common", "storage", "executor", "plan", "protocol", "transport"},
    "transaction": {"transaction", "table", "catalog", "common", "storage", "executor", "plan", "protocol", "transport"},
    "cli": set(),  # The entry layer composes roles explicitly.
}
INCLUDE = re.compile(r'^\s*#\s*include\s*"([^"]+)"', re.MULTILINE)


def owner(path):
    relative = path.relative_to(ROOT)
    if relative.parts[0] == "include":
        return relative.parts[2]
    return relative.parts[1]


def main():
    errors = []
    count = 0
    for base in (ROOT / "src", ROOT / "include" / "cspark"):
        for source in sorted(base.rglob("*")):
            if source.suffix not in {".cpp", ".hpp", ".c", ".h"}:
                continue
            count += 1
            source_owner = owner(source)
            if source_owner not in ALLOWED:
                errors.append(f"{source.relative_to(ROOT)}: unknown module {source_owner}")
                continue
            for name in INCLUDE.findall(source.read_text()):
                target = (ROOT / "include" / name) if name.startswith("cspark/") else source.parent / name
                target = target.resolve()
                if not target.is_file():
                    errors.append(f"{source.relative_to(ROOT)}: missing include {name}")
                    continue
                try:
                    target_owner = owner(target)
                except ValueError:
                    errors.append(f"{source.relative_to(ROOT)}: include escapes source tree: {name}")
                    continue
                # The master uses the remote Worker client, never the Worker implementation.
                client_api = source_owner == "master" and target == ROOT / "include/cspark/worker/client.hpp"
                if source_owner != "cli" and target_owner not in ALLOWED[source_owner] and not client_api:
                    errors.append(f"{source.relative_to(ROOT)}: {source_owner} must not include {name}")
    # Each implementation has one build owner; moving a file must not silently
    # leave it unbuilt or compile it into two role libraries.
    references = re.findall(r"\bsrc/[\w/.-]+\.(?:cpp|c)\b", (ROOT / "CMakeLists.txt").read_text())
    sources = {str(path.relative_to(ROOT)) for path in (ROOT / "src").rglob("*") if path.suffix in {".cpp", ".c"}}
    for source in sorted(sources | set(references)):
        occurrences = references.count(source)
        if source not in sources or occurrences != 1:
            errors.append(f"{source}: expected one existing CMake owner, found {occurrences}")
    if errors:
        print("\n".join(errors), file=sys.stderr)
        return 1
    print(f"PASS module ownership and include boundaries ({count} source/header files)")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
