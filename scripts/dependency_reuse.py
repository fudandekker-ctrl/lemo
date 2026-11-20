"""Discover verified, read-only dependency installations in sibling worktrees."""
import json
from pathlib import Path
import subprocess

import build_cache


def checkouts(root):
    root = Path(root).resolve()
    try:
        output = subprocess.check_output(
            ['git', '-C', str(root), 'worktree', 'list', '--porcelain', '-z'],
            text=True, stderr=subprocess.DEVNULL)
        paths = [Path(field[len('worktree '):]).resolve() for field in output.split('\0')
                 if field.startswith('worktree ')]
    except (OSError, subprocess.CalledProcessError):
        paths = []
    return list(dict.fromkeys([root, *paths]))


def find_install(roots, patterns, verify):
    for root in roots:
        for pattern in patterns:
            for candidate in sorted(Path(root).glob(pattern)):
                if candidate.is_dir() and verify(candidate):
                    return candidate.resolve()
    return None


def grpc_install(root, roots, build_type, explicit=None):
    expected = build_cache.identity(root, build_type)
    if explicit:
        prefix = Path(explicit).resolve()
        if not build_cache.verified(prefix, expected):
            raise build_cache.BuildCacheError('Read-only gRPC install failed provenance/integrity checks: ' + str(prefix))
        return prefix
    # Compare the small identity first, before hashing large static libraries.
    def verify(prefix):
        try:
            receipt = json.loads((prefix / 'cspark-build-receipt.json').read_text())
            return build_cache.matching_identity(receipt.get('identity'), expected) and build_cache.verified(prefix, expected)
        except (OSError, ValueError):
            return False
    return find_install(roots, ['.deps/test-runner/grpc-builds/*/install'], verify)
