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


def main(argv=None):
    jobs, build_jobs = default_jobs()
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--offline', action='store_true', help='Use only existing repository materials during preparation')
    parser.add_argument('--downloads-dir', type=Path, help='Read fixed materials here; default: project downloads/')
    parser.add_argument('--build-jobs', type=positive, default=build_jobs)
    parser.add_argument('--build-keep-going', action='store_true', help='Continue independent main-project Ninja build edges after errors; failures still fail preparation')
    parser.add_argument('--duckdb-parquet-diagnostics', action='store_true')
    parser.add_argument('--build-type', choices=['Debug', 'Release', 'RelWithDebInfo'], default='Debug')
    parser.add_argument('--optimization', choices=['O0', 'O1', 'O2', 'O3', 'Og', 'Os'])
    parser.add_argument('--compiler-cache', choices=['auto', 'off', 'ccache'], default='auto')
    parser.add_argument('--dependency-reuse', choices=['auto', 'off'], default='auto')
    parser.add_argument('--duckdb-dependency-cache', type=Path)
    parser.add_argument('--dependency-cache', type=Path)
    parser.add_argument('--metadata-dependency-cache', type=Path)
    parser.add_argument('--metadata-compiler')
    parser.add_argument('--standalone-host',action='store_true',help='Compose the same-process metastore/Master using the metadata toolchain')
    parser.add_argument('--with-metadata', action='store_true', help='Prepare the independent metastore artifact for common deployments')
    parser.add_argument('--dependency-archive', type=Path)
    parser.add_argument('--with-cppgc', action='store_true', help='Compatibility flag; daily native builds always include the planning heap dependency')
    parser.add_argument('--cppgc-root', type=Path)
    parser.add_argument('--cppgc-dependency-cache', type=Path)
    parser.add_argument('--with-hdfs-writer', action='store_true')
    parser.add_argument('--hdfs-writer-git-bundle', type=Path)
    parser.add_argument('--hdfs-writer-root', type=Path)
    parser.add_argument('--with-hdfspp', action='store_true')
    parser.add_argument('--hdfspp-root', type=Path)
    parser.add_argument('--hdfspp-archive-cache', type=Path)
    parser.add_argument('--dependencies-only', action='store_true', help='Prepare the independent dependency kit without compiling lemo')
    parser.add_argument('--debug-link-mode', choices=['standard', 'fast'], default='fast')
    modes = parser.add_mutually_exclusive_group()
    modes.add_argument('--preflight-only', action='store_true')
    modes.add_argument('--prepare-materials-only', action='store_true')
    modes.add_argument('--export-cppgc-package-only', action='store_true')
    parser.add_argument('--phase', choices=['all', 'environment', 'build'], default='all')
    parser.add_argument('--jobs', type=positive, default=jobs)
    parser.add_argument('--report-dir', type=Path, help='Exact report directory for the requested phase/composition')
    parser.add_argument('--prepare-timeout', type=positive, default=7200)
    for name in ('duckdb-root', 'pg-deps', 'grpc-prefix', 'pg-source-archive'):
        parser.add_argument('--' + name, type=Path)
    parser.add_argument('--cache-from', type=Path, action='append')
    args = parser.parse_args(argv)
    if (args.preflight_only or args.prepare_materials_only or args.export_cppgc_package_only) and (args.phase != 'all' or args.dependencies_only):
        parser.error('preflight/material modes cannot be combined with --phase or --dependencies-only')
    root = Path(__file__).resolve().parents[1]
    report = Path('runs/dev-prepare') / uuid.uuid4().hex[:12]
    command = [sys.executable, str(root / 'scripts/run_tests.py'),
               '--tests', 'module_boundaries', '--with-cppgc', '--prepare-target', 'lemo',
               '--prepare-target', 'lemo_pg', '--build-jobs', str(args.build_jobs),
               '--build-type', args.build_type, '--compiler-cache', args.compiler_cache, '--dependency-reuse', args.dependency_reuse,
               '--report-dir', str(report), '--jobs', str(args.jobs),
               '--prepare-timeout', str(args.prepare_timeout), '--debug-link-mode', args.debug_link_mode]
    if args.offline:
        command.append('--offline')
    if args.metadata_compiler:
        command += ['--metadata-compiler',args.metadata_compiler]
    if args.standalone_host:
        command.append('--standalone-host')
    if args.with_metadata or args.standalone_host:
        command.insert(command.index('--with-cppgc'), 'metadata_runtime')
    if args.build_keep_going:
        command += ['--build-keep-going']
    if args.optimization:
        command += ['--optimization', args.optimization]
    if args.with_hdfs_writer:
        command += ['--with-hdfs-writer']
    if args.with_hdfspp:
        command += ['--with-hdfspp']
    if args.duckdb_parquet_diagnostics:
        command += ['--duckdb-parquet-diagnostics']
    for name in ('downloads_dir', 'cppgc_root', 'cppgc_dependency_cache', 'hdfs_writer_root', 'hdfs_writer_git_bundle', 'hdfspp_root', 'hdfspp_archive_cache', 'dependency_cache', 'metadata_dependency_cache', 'dependency_archive', 'duckdb_dependency_cache', 'duckdb_root', 'pg_deps',
                 'grpc_prefix', 'cache_from', 'pg_source_archive'):
        if getattr(args, name):
            value = getattr(args, name)
            for item in value if isinstance(value, list) else [value]:
                command += ['--' + name.replace('_', '-'), str(item.expanduser().resolve() if name == 'downloads_dir' else item)]
    if args.dependencies_only:
        if args.phase == 'build':
            parser.error('--dependencies-only cannot be combined with --phase build')
    # Preview and prepare the same explicit artifact set. No engine tests or
    # Python/Java oracle packages are pulled into daily development setup.
    started = time.monotonic()
    phase = 'environment' if args.dependencies_only else args.phase
    modes = (['--preflight-only'] if args.preflight_only else ['--prepare-materials-only'] if args.prepare_materials_only else ['--export-cppgc-package-only'] if args.export_cppgc_package_only else
             {'all': ['--prepare-only'],
             'environment': ['--environment-only'], 'build': ['--build-only']}[phase])
    for mode in ['--list', *modes]:
        invocation = list(command)
        invocation[invocation.index('--report-dir') + 1] = (str(args.report_dir)
            if args.report_dir and mode != '--list' else str(report) + '-' + mode[2:])
        result = subprocess.run([*invocation, mode], cwd=root)
        if result.returncode:
            return result.returncode
    scope = 'cppgc package export' if args.export_cppgc_package_only else 'Native input preflight' if args.preflight_only else 'Source materials' if args.prepare_materials_only else 'Native dependencies' if phase == 'environment' else 'Daily C++/PG artifacts'
    print('%s ready in %.1fs' % (scope, time.monotonic() - started), flush=True)
    path = root / (args.report_dir or (str(report) + '-' + modes[-1][2:])) / 'report.json'
    if path.is_file():
        result = json.loads(path.read_text())
        for name, info in result.get('native_components', {}).items():
            print('Dependency %s: %s %.2fs' % (name, info['status'], info['seconds']))
        if 'native_package' in result:
            package = result['native_package']
            print('Dependency package: %s %.2fs; report: %s' %
                  (package['status'], package['seconds'], path), flush=True)
        else:
            print('Report: ' + str(path), flush=True)
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
