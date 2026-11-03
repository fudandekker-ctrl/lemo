#!/usr/bin/env python3
"""Prepare the daily C++/PG development artifacts through the supported runner."""
import sys
sys.dont_write_bytecode = True

import argparse
import json
from pathlib import Path
import subprocess
import time
import uuid

from run_tests import positive
from test_environment import default_jobs


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--build-jobs', type=positive, default=default_jobs()[1])
    parser.add_argument('--build-type', choices=['Debug', 'Release', 'RelWithDebInfo'], default='Debug')
    parser.add_argument('--dependency-reuse', choices=['auto', 'off'], default='auto')
    parser.add_argument('--dependency-cache', type=Path)
    parser.add_argument('--dependency-archive', type=Path)
    parser.add_argument('--dependencies-only', action='store_true', help='Prepare the independent dependency kit without compiling cspark')
    args = parser.parse_args()
    root = Path(__file__).resolve().parents[1]
    report = Path('runs/dev-prepare') / uuid.uuid4().hex[:12]
    command = [sys.executable, str(root / 'scripts/run_tests.py'),
               '--tests', 'module_boundaries', '--prepare-target', 'cspark',
               '--prepare-target', 'cspark_pg', '--build-jobs', str(args.build_jobs),
               '--build-type', args.build_type, '--dependency-reuse', args.dependency_reuse,
               '--report-dir', str(report)]
    for name in ('dependency_cache', 'dependency_archive'):
        if getattr(args, name):
            command += ['--' + name.replace('_', '-'), str(getattr(args, name))]
    if args.dependencies_only:
        command += ['--native-package-only']
    # Preview and prepare the same explicit artifact set. No engine tests or
    # Python/Java oracle packages are pulled into daily development setup.
    started = time.monotonic()
    for mode in ('--list', '--prepare-only'):
        result = subprocess.run([*command, mode], cwd=root)
        if result.returncode:
            return result.returncode
    scope = 'Native dependencies' if args.dependencies_only else 'Daily C++/PG artifacts'
    print('%s ready in %.1fs' % (scope, time.monotonic() - started), flush=True)
    path = root / report / 'report.json'
    if path.is_file():
        result = json.loads(path.read_text())
        package = result.get('native_package', {})
        print('Dependency package: %s %.2fs; report: %s' %
              (package.get('status', 'disabled'), package.get('seconds', 0), path), flush=True)
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
