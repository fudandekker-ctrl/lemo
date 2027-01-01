#!/usr/bin/env python3
"""The supported entry point for lemo test preparation, selection and execution."""
import sys
sys.dont_write_bytecode = True

import argparse
import time
import build_cache
import cmake_test_sources
import ast
from datetime import datetime, timezone
import fcntl
import json
import os
from pathlib import Path
import re
import shutil
import shlex
import signal
import subprocess
import uuid
import xml.etree.ElementTree as ET

from bootstrap_provenance import fingerprint
from e2e_case_selection import declared_workflow_cases, workflow_commands
from test_environment import Environment, EnvironmentError, default_jobs, digest, local_path

ROOT = Path(__file__).resolve().parents[1]
TIERS = {'ut': 'ut', 'it': 'it', 'e2e': 'e2e', 'check': 'check'}
EXECUTION_LAYERS = ('ut', 'it', 'e2e', 'check')
# Compatibility scope for --suite tooling; it is an area selection, not a layer.
TOOLING_AUXILIARY = {
    'e2e_shared_environment',
    'boost_headers',
    'build_cache',
    'compiler_cache_remote',
    'cppgc_package',
    'deployment',
    'documentation',
    'duckdb_initialization',
    'fixture_cleanup',
    'local_cleanup',
    'shared_test_environment',
    'http_observer',
    'hudi_oracle_session',
    'native_preflight',
    'native_query_oracle',
    'nightly_report',
    'nightly_stages',
    'profile_summary',
    'shuffle_estimate_comparison',
    'repository_downloads',
    'repository_downloads_python',
    'resident_binding',
    'runner',
    'sdk_packages',
    'trace_context',
}
TOOLING_BEHAVIOR_MAIN = {
    'compilation_contracts_api',
    'file_io_contracts',
    'lemo_identity',
    'metadata_model',
    'native_adaptive_api',
    'rdd_columns_api',
}
SCRIPT_ONLY_MAIN = {'module_boundaries', 'console_diagnostics'}
FOUNDATION_MAIN = {'catalyst_trees', 'planning_heap', 'planning_collector'}

def foundation_only(selection, prepare_targets=()):
    main = set(selection['main'])
    return bool(main & FOUNDATION_MAIN) and not prepare_targets and main <= FOUNDATION_MAIN | SCRIPT_ONLY_MAIN

AREAS = {'master', 'worker', 'frontend', 'table', 'storage', 'plan', 'protocol', 'console', 'tooling'}
AUXILIARY = {
    'e2e_shared_environment': ('ut', 'test_e2e_shared_environment.py'),

    'application_contracts': ('ut', 'test_application_contracts.py'),
    'pg_frontend_contracts': ('ut', 'test_pg_frontend_contracts.py'),
    'hdfspp_contract': ('it', 'test_hdfspp_contract.py'),
    'hdfs_writer_contract': ('it', 'test_hdfs_writer_contract.py'),
    'duckdb_initialization': ('check', 'test_duckdb_initialization.py'),
    'tpcds_remote': ('e2e', 'test_tpcds_remote.py'),
    'hdfs_results_remote': ('e2e', 'test_hdfs_results_remote.py'),
    'hdfs_results_performance': ('e2e', 'test_hdfs_results_performance.py'),
    's3_cancel_remote': ('e2e', 'test_s3_cancel_remote.py'),
    'membership_remote': ('it', 'test_membership_remote.py'),
    'membership_process_remote': ('it', 'test_membership_process_remote.py'),
    'scheduler_process_remote': ('it', 'test_scheduler_process_remote.py'),
    'scheduler_remote': ('it', 'test_scheduler_remote.py'),
    'deployment': ('ut', 'test_deploy_cluster.py'),
    'runner': ('it', 'test_test_runner.py'),
    'boost_headers': ('ut', 'test_bootstrap_boost.py'),
    'native_preflight': ('ut', 'test_native_preflight.py'),
    'cppgc_package': ('it', 'test_cppgc_package.py'),
    'build_cache': ('it', 'test_build_cache.py'),
    'sdk_packages': ('it', 'test_sdk_package.py'),
    'trace_context': ('check', 'test_trace_context.py'),
    'repository_downloads': ('check', 'test_repository_downloads.py'),
    'repository_downloads_python': ('check', 'test_repository_downloads_python.py'),
    'compiler_cache_remote': ('it', 'test_compiler_cache_remote.py'),
    'nightly_report': ('it', 'test_nightly_report.py'),
    'nightly_stages': ('it', 'test_nightly_stages.py'),
    'fixture_cleanup': ('ut', 'test_fixture_cleanup_contracts.py'),
    'local_cleanup': ('ut', 'test_cleanup_local.py'),
    'shared_test_environment': ('ut', 'test_shared_test_environment.py'),
    'documentation': ('check', 'test_documentation.py'),
    'native_query_oracle': ('ut', 'test_native_query_oracle.py'),
    'console_ui': ('ut', 'test_console_ui.py'),
    'http_observer': ('ut', 'test_http_observer.py'),
    'profile_summary': ('ut', 'test_profile_summary.py'),
    'shuffle_estimate_comparison': ('ut', 'test_shuffle_estimate_comparison.py'),
    'hudi_oracle_session': ('ut', 'test_hudi_oracle_session.py'),
    'resident_binding': ('ut', 'test_resident_binding.py'),
}


# Python UTs use pytest; C++ UT/IT entries must register GoogleTest.
PYTEST_UT = {'console_diagnostics', 'hudi_adapter_unit'}


def require_test_framework(name, tier, *, googletest, pytest):
    if tier in ('e2e', 'check') or (tier == 'ut' and name in PYTEST_UT):
        if not pytest:
            raise EnvironmentError(f'{tier.upper()} entry {name} must use run_e2e_pytest.py')
    elif tier in ('ut', 'it') and not googletest:
        raise EnvironmentError(f'{tier.upper()} entry {name} must register GoogleTest')


def source_tests(root):
    """The CMake source owns expected names; optional dependencies cannot hide them."""
    text = cmake_test_sources.source_text(root)
    labels = (root / 'cmake/TestLabels.cmake').read_text()
    tiers = {}
    for tier in TIERS.values():
        match = re.search(r'lemo_label_tests\(' + tier + r'\s+(.*?)\)', labels, re.S)
        if not match:
            raise EnvironmentError('Missing CMake tier declaration: ' + tier)
        for name in re.sub(r'#[^\n]*', '', match[1]).split():
            if name in tiers:
                raise EnvironmentError('Duplicate tier for ' + name)
            tiers[name] = tier
    commands = dict(re.findall(r'add_test\(NAME\s+(\w+)\s+COMMAND\s+(.*?)\)\s*', text, re.S))
    workflows = re.findall(r'lemo_add_e2e_workflows\(\s*(\w+)\s+(--[\w-]+)\s+(.*?)\)', text, re.S)
    for name, mode, arguments in workflows:
        if name in commands:
            raise EnvironmentError('Duplicate source test: ' + name)
        try:
            declaration = shlex.split(arguments)
            if mode == '--fallback-workflow':
                fallback_id, expanded_mode, *declaration = declaration
                if not fallback_id or expanded_mode != '--cases':
                    raise ValueError('A master scan replay fallback requires --cases')
                workflow_commands(name, '--cases', declaration)
            else:
                workflow_commands(name, mode, declaration)
        except ValueError as error:
            raise EnvironmentError(f'Invalid E2E case declaration for {name}: {error}') from error
        commands[name] = (
            '"${LEMO_PYTEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/run_e2e_pytest.py" '
            f'{name} {mode} {arguments}'
        )
    for name in commands:
        if name not in tiers:
            raise EnvironmentError('Unclassified source test: ' + name)
    service = root / 'modules/catalog/service/CMakeLists.txt'
    metadata_text = cmake_test_sources.source_text(root, service.relative_to(root)) if service.exists() else ''
    metadata_names = set(re.findall(r'add_test\(NAME\s+(\w+)', metadata_text))
    unknown = set(tiers) - set(commands) - metadata_names
    if unknown:
        raise EnvironmentError('Layer entries without source tests: ' + ', '.join(sorted(unknown)))
    for name in metadata_names:
        if name not in tiers:
            raise EnvironmentError('Unclassified metadata test: ' + name)
    googletest_names = set()
    for helper, arguments in re.findall(
        r'(?m)^\s*(lemo_use_googletest|lemo_label_googletest)\(([^()]*)\)', text + '\n' + metadata_text
    ):
        registered = arguments.split()
        googletest_names.update(registered[1:] if helper == 'lemo_use_googletest' else registered)
    for name, tier in tiers.items():
        command = commands.get(name, '')
        pytest = bool(re.match(r'\S+\s+"?\$\{CMAKE_SOURCE_DIR\}/scripts/run_e2e_pytest\.py"?\s', command))
        require_test_framework(name, tier, googletest=name in googletest_names, pytest=pytest)
    return commands, tiers


def select_tests(commands, tiers, suite, names, metadata_names=None):
    metadata_names = set(metadata_names if metadata_names is not None else ['iceberg_store', 'metadata_runtime'])
    main = {name for name in commands if suite == 'all' or TIERS.get(suite) == tiers[name]
            or (suite == 'tooling' and (tiers[name] == 'check' or name in TOOLING_BEHAVIOR_MAIN))}
    for optional in ('pg_iceberg_dpp_cost', 'pg_aggregate_stages', 'pg_scan_runtime_filter', 'pg_adaptive_broadcast', 'pg_initial_broadcast', 'pg_small_file_packing', 'pg_row_group_targets', 'pg_shuffle_coalescing', 'pg_initial_shuffle_partitions', 'duckdb_frontend_tpcds_local', 'pg_resident_tpcds_local', 'pg_iceberg_tpcds_partition', 'pg_iceberg_tpcds_nightly_partition',
                     'pg_hdfs_iceberg_master_scan_real', 'pg_hdfs_iceberg_master_scan_typed_partitions_real',
                     'pg_hdfs_iceberg_master_scan_join_pruning_real',
                     'pg_hdfs_iceberg_sql_ddl_partition_identity_real', 'pg_hdfs_iceberg_sql_ddl_partition_typed_real',
                     'pg_hdfs_iceberg_sql_ddl_partition_recovery_real', 'transport_channel_reuse_scale',
                     'cluster_membership_gc', 'deployment_standalone'):
        if optional not in names:
            main.discard(optional)
    auxiliary = {name for name, (tier, _) in AUXILIARY.items() if suite == 'all' or suite == tier or (suite == 'tooling' and name in TOOLING_AUXILIARY)}
    for optional in ('pg_external_iceberg_hdfs_real', 'iceberg_partition_overwrite_hdfs_real', 'iceberg_upload_inode_hdfs_real', 'pg_hdfs_iceberg_real', 'pg_hdfs_iceberg_partition_overwrite_real', 'pg_hdfs_iceberg_partition_overwrite_types_real', 'pg_iceberg_partition_overwrite_types', 'pg_iceberg_rewrite_partition_types', 'pg_hdfs_iceberg_rewrite_files_real', 'pg_hdfs_iceberg_rewrite_partition_files_real', 'pg_hdfs_iceberg_auto_rewrite_real', 'pg_hdfs_iceberg_auto_rewrite_unsealed_real', 'pg_hdfs_iceberg_auto_rewrite_before_handoff_real', 'pg_hdfs_iceberg_auto_rewrite_before_begin_real', 'pg_hdfs_iceberg_auto_rewrite_worker_proof_real', 'pg_hdfs_iceberg_native_crash_real', 'pg_hdfs_iceberg_native_unpartitioned_crash_real', 'pg_hdfs_iceberg_sql_ddl_real'):
        if not names or optional not in names:
            main.discard(optional)
    for remote in ('compiler_cache_remote', 'membership_remote', 'membership_process_remote', 'scheduler_process_remote', 'scheduler_remote', 'tpcds_remote', 'duckdb_initialization', 's3_cancel_remote', 'hdfs_results_remote', 'hdfs_results_performance', 'hdfspp_contract', 'hdfs_writer_contract'):
        if remote not in names:
            auxiliary.discard(remote)
    metadata = {name for name in metadata_names if suite == 'all' or TIERS.get(suite) == tiers.get(name)}
    if names:
        allowed = set(commands) | set(AUXILIARY) | metadata_names
        unknown = set(names) - allowed
        if unknown:
            raise EnvironmentError('Unknown test names: ' + ', '.join(sorted(unknown)))
        main &= set(names)
        auxiliary &= set(names)
        metadata &= set(names)
        excluded = set(names) - main - auxiliary - metadata
        if excluded:
            raise EnvironmentError('Tests outside suite ' + suite + ': ' + ', '.join(sorted(excluded)))
    if not (main or auxiliary or metadata):
        raise EnvironmentError('Selection is empty; no tests were run')
    return {'main': sorted(main), 'auxiliary': sorted(auxiliary), 'metadata': sorted(metadata)}


def features_for(selection, commands, prepare_targets=()):
    # A full main configuration contains the production planning entry and its
    # one heap owner, even when the selected test itself uses a smaller target.
    # Auxiliary SDK contracts, script-only and independent metadata builds do
    # not configure this graph and must not acquire cppgc incidentally.
    features = ({'cppgc'} if foundation_only(selection, prepare_targets) else
                {'native', 'cppgc'} if set(selection['main']) - SCRIPT_ONLY_MAIN or prepare_targets else set())
    for name in selection['main']:
        body = commands[name]
        for marker, feature in [('LEMO_S3_TEST_PYTHON', 'python'), ('LEMO_PYTEST_PYTHON', 'pytest'),
                                ('LEMO_DUCKDB_EXTENSIONS', 'extensions'),
                                ('LEMO_HUDI', 'hudi'), ('LEMO_METADATA_ORACLE', 'oracle'),
                                ('LEMO_METADATA_BINARY', 'metadata'), ('LEMO_ICEBERG_FIXTURE', 'fixture')]:
            if marker in body:
                features.add(feature)
        if name.startswith('pg_hdfs_iceberg_') and name.endswith('_real') and '--webhdfs-read' not in body:
            features.update({'hdfspp', 'hdfs_writer', 'metadata_hdfs'})
    if {'iceberg_upload_inode_hdfs_real', 'pg_hdfs_iceberg_native_crash_real'} & set(selection['main']):
        features.update({'native', 'hdfs_writer'})
    if 'hdfs_writer_contract' in selection['auxiliary']:
        features.update({'native', 'hdfs_writer'})
    if 'hdfspp_contract' in selection['auxiliary']:
        features.update({'native', 'hdfspp'})
    if selection['metadata']:
        features.add('metadata')
    if selection['auxiliary']:
        features.add('pytest')
    if {'resident_binding', 'membership_remote', 'scheduler_remote', 'repository_downloads_python'} & set(selection['auxiliary']):
        features.add('python')
    if features & {'extensions', 'fixture'}:
        features.add('python')
    return features


def validate_registration(tests, expected, jobs, labelled=True, complete=False, expected_tiers=None):
    by_name = {test['name']: test for test in tests}
    missing = set(expected) - set(by_name)
    if missing:
        raise EnvironmentError('Tests missing from CTest registration: ' + ', '.join(sorted(missing)))
    if complete and set(by_name) - set(expected):
        raise EnvironmentError('Registered tests missing from the source selection manifest: ' + ', '.join(sorted(set(by_name) - set(expected))))
    if len(by_name) != len(tests):
        raise EnvironmentError('Duplicate CTest registration')
    for name in expected:
        test = by_name[name]
        properties = {p['name']: p['value'] for p in test.get('properties', [])}
        if labelled:
            labels = set(properties.get('LABELS', []))
            if len(labels & set(TIERS.values())) != 1 or not labels & AREAS:
                raise EnvironmentError('Invalid test labels: ' + name)
            if expected_tiers is not None and expected_tiers.get(name) not in labels:
                raise EnvironmentError('Registered layer differs from source: ' + name)
            if not 1 <= int(properties.get('PROCESSORS', 1)) <= jobs:
                raise EnvironmentError('Invalid resource slots: ' + name)
        # Executable presence is checked after the selected build targets finish.
        command = test.get('command', [])
        if not command or not Path(command[0]).is_file():
            raise EnvironmentError('Unbuilt test executable: ' + name)
        if labelled:
            tier = next(iter(labels & set(TIERS.values())))
            require_test_framework(
                name, tier, googletest='googletest' in labels,
                pytest=len(command) > 1 and Path(command[1]).name == 'run_e2e_pytest.py',
            )
    return [by_name[name] for name in expected]


def selected_targets(root, commands, names):
    text = cmake_test_sources.source_text(root)
    executables = set(re.findall(r'add_executable\((\w+)', text))
    targets = set()
    for name in names:
        body = commands[name]
        targets.update(re.findall(r'\$<TARGET_FILE:(\w+)>', body))
        first = body.split()[0].strip('"')
        if first in executables:
            targets.add(first)
    return sorted(targets)


def source_fingerprint(root):
    names = ['CMakeLists.txt', 'cmake', 'modules', 'tests', 'scripts', 'tools', 'patches']
    return fingerprint(root, [name for name in names if (root / name).exists()])


def require_tools(metadata=False):
    tools = {}
    missing = [name for name in ('cmake', 'ctest', 'ninja') if not shutil.which(name)]
    if missing:
        raise EnvironmentError('Required tools missing: ' + ', '.join(missing))
    for name in ('cmake', 'ctest', 'ninja'):
        executable = shutil.which(name)
        if executable is None:
            raise EnvironmentError('Required tool missing: ' + name)
        version = subprocess.check_output([executable, '--version'], text=True).splitlines()[0]
        if name != 'ninja':
            match = re.search(r'(\d+)\.(\d+)\.(\d+)', version)
            minimum = (3, 25, 0) if metadata and name == 'cmake' else (3, 21, 0)
            if not match or tuple(map(int, match.groups())) < minimum:
                raise EnvironmentError(name + ' version is too old: ' + version)
        tools[name] = {'path': executable, 'version': version}
    return tools


def test_environment(base, extensions):
    env = dict(base)
    for key in list(env):
        if key.lower() in ('http_proxy', 'https_proxy', 'all_proxy'):
            env.pop(key)
    env.pop('LEMO_PRIVATE_PG_DEBUG', None)
    env.pop('LEMO_PRIVATE_PG_DEBUG', None)
    env['NO_PROXY'] = env['no_proxy'] = 'localhost,127.0.0.1,::1'
    env['LEMO_EXTENSION_DIRECTORY'] = str(extensions)
    return env


def junit_results(path, namespace, expected):
    if not path.is_file():
        return [{'name': name, 'namespace': namespace, 'status': 'not-run'} for name in expected]
    try:
        cases = {case.attrib['name']: case for case in ET.parse(path).iter('testcase')}
    except ET.ParseError:
        cases = {}
    results = []
    for name in expected:
        case = cases.get(name)
        status = ('not-run' if case is None or case.get('status') == 'notrun' else 'failed' if case.find('failure') is not None
                  or case.find('error') is not None else 'skipped' if case.find('skipped') is not None else 'passed')
        results.append({'name': name, 'namespace': namespace, 'status': status,
                        'seconds': float(case.get('time', 0)) if case is not None else 0})
    return results


def googletest_cases(path):
    if not path.is_file():
        return []
    try:
        cases = ET.parse(path).iter('testcase')
        results = []
        for case in cases:
            failures = case.findall('failure')
            status = ('not-run' if case.get('status') == 'notrun'
                      else 'failed' if failures else 'skipped'
                      if case.find('skipped') is not None or case.get('result') == 'skipped'
                      else 'passed')
            result = {
                'name': case.attrib['classname'] + '.' + case.attrib['name'],
                'status': status,
                'detail': '\n'.join(failure.text or failure.get('message', '') for failure in failures),
            }
            if case.get('time') is not None:
                try:
                    result['seconds'] = float(case.get('time'))
                except ValueError:
                    pass
            results.append(result)
        return results
    except (ET.ParseError, KeyError):
        return []


def pytest_suite_seconds(path):
    """Read pytest session time, never substitute the sum of testcase times."""
    import math
    try:
        root = ET.parse(path).getroot()
        suites = [root] if root.tag == 'testsuite' else list(root.findall('testsuite'))
        if not suites:
            return None
        values = [float(suite.attrib['time']) for suite in suites]
        total = sum(values)
        return total if all(math.isfinite(value) and value >= 0 for value in values) and math.isfinite(total) else None
    except (OSError, ET.ParseError, KeyError, ValueError):
        return None


def attach_pytest_cases(result, output):
    directory = output / 'pytest'
    checkpoint = directory / (result['name'] + '.json')
    case_xml = directory / (result['name'] + '.xml')
    if 'seconds' not in result:
        seconds = pytest_suite_seconds(case_xml)
        if seconds is not None:
            result['seconds'] = seconds
    try:
        cases = json.loads(checkpoint.read_text())
    except (OSError, ValueError):
        cases = []
    # JUnit contains terminal outcomes, including aggregated teardown errors.
    # The checkpoint keeps collection and progress when XML cannot be finalized.
    try:
        xml_cases = list(ET.parse(case_xml).iter('testcase'))
    except (OSError, ET.ParseError):
        xml_cases = []
    if not cases:
        for item in xml_cases:
            failure = next((node for node in item if node.tag in ('failure', 'error')), None)
            skipped = item.find('skipped')
            case = {'name': item.get('name', ''),
                    'status': 'failed' if failure is not None else 'skipped' if skipped is not None else 'passed',
                    'seconds': float(item.get('time', '0'))}
            if failure is not None:
                case['detail'] = failure.text or failure.get('message', '')
            properties = {node.get('name'): node.get('value', '') for node in item.findall('properties/property')}
            if properties:
                case['properties'] = properties
            cases.append(case)
    for case in cases:
        if case['status'] == 'running':
            case['status'] = 'failed'
            case['detail'] = 'Execution ended before pytest recorded case completion'
    result['case_results'] = cases
    if case_xml.is_file():
        result['case_log'] = str(case_xml)
        result['case_log_label'] = 'pytest JUnit XML'
    elif checkpoint.is_file():
        result['case_log'] = str(checkpoint)
        result['case_log_label'] = 'pytest checkpoint'
    if result['status'] == 'passed' and (not cases or any(
        case['status'] in ('failed', 'not-run') for case in cases
    )):
        result['status'] = 'failed'
        result['case_error'] = 'pytest case results are missing or incomplete'


def auxiliary_timeout(name, env, default):
    """Only an explicit remote-observation config may opt out of its process deadline."""
    path = env.get('LEMO_TPCDS_REMOTE_CONFIG') if name == 'tpcds_remote' else None
    if not path:
        return default
    value = json.loads(Path(path).read_text()).get('observation_timeout_seconds', default)
    if type(value) is not int or value < 0:
        raise ValueError('observation_timeout_seconds must be a non-negative integer; 0 disables it')
    return value or None


def positive(value):
    number = int(value)
    if number < 1:
        raise argparse.ArgumentTypeError('must be positive')
    return number


class ExplicitBuildJobs(argparse.Action):
    def __call__(self, parser, namespace, values, option_string=None):
        setattr(namespace, self.dest, values)
        setattr(namespace, self.dest + '_explicit', True)


def parser():
    jobs, build_jobs = default_jobs()
    result = argparse.ArgumentParser(description=__doc__)
    result.add_argument('--render-lemo-once', dest='render_lemo_once', type=Path, help='Render existing lemo single-round evidence with the nightly template; no SQL')
    result.add_argument('--spark-baseline', type=Path, help='Existing complete nightly evidence directory supplying reused Spark samples')
    result.add_argument('--tpcds-trace', type=int, nargs='+', metavar='Q', help='Trace selected SF10 queries on lemo with oracle; default one round, no Spark or archive')
    result.add_argument('--trace-rounds', type=int, help='Run this many consecutive traced rounds in one installed session; default 1')
    result.add_argument('--trace-skip-oracle', action='store_true', help='Collect selected SQL execution and trace without running the DuckDB oracle')
    result.add_argument('--trace-cpu-profile', action='store_true', help='Sample the owned Master CPU stacks at 99 Hz for one selected trace SQL')
    result.add_argument('--skip-oracle', action='store_true', help='Run the lemo single round without oracle; result comparisons remain unverified')
    result.add_argument('--trace-runtime-filter', choices=['on','off'], help='Trace-only runtime filter comparison; fixes AQE off in both groups')
    result.add_argument('--trace-cbo', choices=['on', 'off'], help='Set base CBO at selected SQL trace installation')
    result.add_argument('--trace-shuffle-parquet', choices=['baseline','no-bloom','no-dictionary','no-statistics'], help='Trace-only partitioned Shuffle Parquet experiment; defaults remain unchanged')
    result.add_argument('--trace-hdfs-scan-ranges', type=int, choices=(1, 2, 4),
                        help='Diagnostic trace only: in-flight native HDFS reads per scan session')
    result.add_argument('--trace-native-hdfs-results', action='store_true',
                        help='Diagnostic HDFS trace only: store SELECT results under this run-specific HDFS root')
    result.add_argument('--trace-shuffle-memory-bytes', type=int, help='Trace-only output block memory budget; 0 keeps the file baseline')
    result.add_argument('--trace-shuffle-disk-bytes', type=int, help='Trace-only output block spill budget')
    result.add_argument('--tpcds-lemo-once', dest='tpcds_lemo_once', action='store_true', help='SF10 Q01-Q99 once on lemo with oracle; no Spark, no nightly archive')
    result.add_argument('--nightly', action='store_true', help='Fixed SF10 Q01-Q99 preview via tpcds_remote; never archives')
    result.add_argument('--nightly-exclusive', action='store_true', help='Request exclusive remote resources for performance measurement; default shared')
    result.add_argument('--nightly-sequential-engines', action='store_true',
                        help='Install a distinct full benchmark running all Lemo rounds before starting Spark')
    result.add_argument('--nightly-cbo-join-reorder', choices=['on', 'off'],
                        help='Set Master cost-based join reordering when installing a full nightly deployment')
    result.add_argument('--nightly-prepared', type=Path, help='Use an explicitly prepared nightly directory without compilation')
    result.add_argument('--nightly-deployment', type=Path, help='Installed environment returned by install_deploy.py; test without building or deploying')
    result.add_argument('--nightly-site', type=Path, help='Site configuration shared by build/package and installation')
    result.add_argument('--worker-count', type=positive, help='Number of Workers to install; defaults to the site configuration')
    result.add_argument('--cleanup-deployment', action='store_true', help='Release the selected installed environment without executing SQL')
    result.add_argument('--update-deployment', type=Path, help='Replace the package of an idle reusable trace without importing tables')
    result.add_argument('--reuse-deployment', action='store_true',
                        help='Keep the installed trace services and tables for repeated submissions')
    result.add_argument('--submit-only', action='store_true', help='Submit to an existing deployment and leave cleanup to cleanup_deployment.py')
    result.add_argument('--nightly-pipeline', action='store_true', help='Run the built-in nightly stages in sequence')
    result.add_argument('--nightly-check-tests', nargs='+', metavar='TEST', help='Select remote native tests: prepare-only builds; execute-only runs; check-only validates readiness without compilation')
    result.add_argument('--duckdb-parquet-diagnostics', action='store_true', help='Prepare/use isolated timing-only DuckDB source build')
    result.add_argument('--retain-nightly', type=Path, help='Explicitly archive a reviewed nightly preview directory; does not execute tests')
    result.add_argument('--pg-coverage', action='store_true', help='Collect LLVM coverage for PostgreSQL frontend owners; use a dedicated --build-dir')
    result.add_argument('--core-coverage', action='store_true', help='Instrument core control-plane owners and collect LLVM coverage; use a dedicated --build-dir')
    result.add_argument('--suite', choices=['ut', 'it', 'e2e', 'check', 'tooling', 'all'], default='all')
    result.add_argument('--tests', nargs='+', default=[], help='Exact names within the chosen suite')
    result.add_argument('--case', help='Select one case from pg_resident or a migrated Spark SQL entry')
    result.add_argument('--spark-sql-regression-manifest', type=Path,
                        help='Replay a pinned Spark SQL input with spark_sql_grouping')
    result.add_argument('--spark-sql-regression-input',
                        help='Relative input name in the pinned manifest (default: linear-regression.sql)')
    result.add_argument('--sample-test-resources', action='store_true', help='Sample local test-phase descendant CPU/RSS; no resource limits')
    result.add_argument('--jobs', type=positive, default=jobs, action=ExplicitBuildJobs, help='CTest resource slots (default %(default)s)')
    result.set_defaults(build_jobs_explicit=False, jobs_explicit=False, build_type_explicit=False, prepare_timeout_explicit=False)
    result.add_argument('--build-jobs', type=positive, default=build_jobs, action=ExplicitBuildJobs,
                        help='Build parallelism (local default %(default)s; built-in nightly uses site build_jobs)')
    result.add_argument('--build-keep-going', action='store_true', help='Continue independent main-project Ninja build edges after errors; failures still fail preparation')
    modes = result.add_mutually_exclusive_group()
    modes.add_argument('--list', action='store_true', help='Read-only source selection; no preparation or execution')
    modes.add_argument('--check-only', action='store_true', help='Read-only dependency and prepared-build checks')
    modes.add_argument('--prepare-only', action='store_true', help='Prepare, build and validate registration without running tests')
    modes.add_argument('--deploy-only', action='store_true', help='Install a nightly package, start services and leave the ready environment for testing')
    modes.add_argument('--environment-only', action='store_true', help='Prepare selected dependencies without configuring or building project targets')
    modes.add_argument('--build-only', action='store_true', help='Build selected targets using verified existing dependencies')
    modes.add_argument('--preflight-only', action='store_true', help='Validate all selected native inputs without preparing or compiling')
    modes.add_argument('--export-cppgc-package-only', action='store_true', help='Export a verified cppgc install to downloads without compiling')
    modes.add_argument('--prepare-materials-only', action='store_true', help='Explicitly fetch and register fixed cppgc source materials; never compile')
    modes.add_argument('--execute-only', action='store_true', help='Execute tests using verified existing dependencies and build')
    result.add_argument('--pg-source-archive', type=Path, help='Read-only PostgreSQL source archive for offline preparation')
    result.add_argument('--prepare-target', action='append', choices=['lemo', 'lemo_pg', 'cluster_membership_server_fixture', 'cluster_service_fixture', 'output_benchmark', 'native_allocation_probe'], default=[],
                        help='Additional runtime artifact for prepare-only (no extra test dependencies)')
    result.add_argument('--build-dir', type=Path, default=Path('build/test-runner'))
    result.add_argument('--debug-link-mode', choices=['standard', 'fast'], default='fast', help='Apple Debug identical-function folding policy; full debug info is retained')
    result.add_argument('--offline', action='store_true', help='Use only existing repository materials during local preparation')
    result.add_argument('--initialize-downloads', action='store_true',
                        help='Package stage only: initialize a missing default remote materials directory once')
    result.add_argument('--downloads-dir', type=Path, help='Fixed materials directory; nightly uses a remote host path')
    result.add_argument('--compiler-cache', choices=['auto', 'off', 'ccache'], default='auto', help='Use installed ccache without unsafe cache options')
    result.add_argument('--grpc-build', choices=['cached', 'embedded'], default='cached', help='Reuse verified checkout-owned dependency install across build directories')
    result.add_argument('--dependency-reuse', choices=['auto', 'off'], default='auto', help='Use independent native package cache; off keeps checkout-local preparation')
    result.add_argument('--with-cppgc', action='store_true', help='Prepare standalone cppgc for planning heap consumers')
    result.add_argument('--cppgc-root', type=Path, help='Read-only verified standalone cppgc package')
    result.add_argument('--cppgc-dependency-cache', type=Path, help='Immutable standalone cppgc cache outside worktrees')
    result.add_argument('--duckdb-dependency-cache', type=Path, help='Shared immutable DuckDB install cache')
    result.add_argument('--dependency-cache', type=Path, help='Independent native package cache (default ~/.cache/lemo/native-v1)')
    result.add_argument('--dependency-archive', type=Path, help='Import a matching relocatable dependency archive on a cache miss')
    result.add_argument('--metadata-dependency-cache', type=Path, help='Independent C++23 dependency cache')
    result.add_argument('--metadata-dependency-archive', type=Path, help='Import a matching C++23 dependency archive')
    result.add_argument('--native-package-only', action='store_true', help='Prepare native dependency kit without compiling project targets; requires --prepare-only')
    result.add_argument('--hdfs-writer-git-bundle', type=Path, help='Read-only fixed native Git object cache')
    result.add_argument('--hdfs-writer-root', type=Path, help='Read-only verified HDFS writer bridge')
    result.add_argument('--with-hdfs-writer', action='store_true', help='Prepare the pinned native HDFS result writer')
    result.add_argument('--with-hdfspp', action='store_true', help='Prepare and build the optional native HDFS read backend')
    result.add_argument('--hdfspp-root', type=Path, help='Read-only native HDFS SDK with pinned provenance')
    result.add_argument('--hdfspp-archive-cache', type=Path, help='Read-only pinned source archives for optional HDFS SDK')
    result.add_argument('--grpc-prefix', type=Path, help='Read-only gRPC install with matching build identity and artifact checksums')
    result.add_argument('--build-type', choices=['Debug', 'Release', 'RelWithDebInfo'], default='Debug', action=ExplicitBuildJobs)
    result.add_argument('--optimization', choices=['O0', 'O1', 'O2', 'O3', 'Og', 'Os'], help='Main-project optimization; dependencies retain their pinned build recipes')
    result.add_argument('--prepare-timeout', type=positive, default=7200, action=ExplicitBuildJobs, help='Per preparation command deadline in seconds; never changes CTest timeouts')
    result.add_argument('--report-dir', type=Path, help='New report directory inside this checkout')
    result.add_argument('--rerun-failed', type=Path, help='Rerun failed/not-run names from a prior report.json')
    result.add_argument('--cache-from', type=Path, action='append', help='Read-only archive cache (.deps from another checkout)')
    python_options = result.add_mutually_exclusive_group()
    python_options.add_argument('--test-python', type=Path, help='Read-only pre-existing Python; pinned packages are required')
    python_options.add_argument('--venv-python', type=Path, help='Python >=3.11 used to create an isolated test venv')
    result.add_argument('--duckdb-root', type=Path, help='Read-only existing DuckDB, verified against pinned archives')
    result.add_argument('--pg-deps', type=Path, help='Read-only existing PG, verified against version and patch provenance')
    result.add_argument('--extensions-dir', type=Path, help='Read-only existing extensions, verified against pinned archives')
    result.add_argument('--java-home', type=Path)
    result.add_argument('--metadata-compiler')
    result.add_argument('--standalone-host',action='store_true',help='Build the same-process metastore/Master with one metadata-compatible toolchain')
    result.add_argument('--metadata-build-dir', type=Path, help='Checkout-owned service build directory; dependency packages stay independent')
    return result


def optimization_arguments(args):
    suffix = args.build_type.upper()
    if getattr(args, 'optimization', None) is None:
        # Do not leave an earlier explicit override in the incremental cache.
        return ['-UCMAKE_CXX_FLAGS_' + suffix, '-UCMAKE_C_FLAGS_' + suffix]
    extras = {'Debug': ' -g', 'Release': ' -DNDEBUG', 'RelWithDebInfo': ' -g -DNDEBUG'}[args.build_type]
    return ['-DCMAKE_' + language + '_FLAGS_' + suffix + '=-' + args.optimization + extras
            for language in ('C', 'CXX')]


def console_ui_tool():
    executable=shutil.which('node')
    if executable is None:
        raise EnvironmentError('console_ui requires Node.js 18+ on PATH (test-only tool)')
    try:
        result=subprocess.run([executable,'--version'],capture_output=True,text=True,check=True,timeout=5)
    except (OSError,subprocess.SubprocessError) as error:
        raise EnvironmentError('Cannot verify console_ui Node.js test tool: '+str(error)) from error
    version=result.stdout.strip()
    match=re.fullmatch(r'v(\d+)\.\d+\.\d+',version)
    if not match or int(match[1])<18:
        raise EnvironmentError('console_ui requires Node.js 18+; found '+repr(version))
    return {'path':str(Path(executable).resolve()),'version':version}


class Runner:
    def __init__(self, root, args):
        self.root, self.args = Path(root).resolve(), args
        built_in_remote = (args.tpcds_lemo_once or args.tpcds_trace or
                           (args.nightly and not os.environ.get('LEMO_TPCDS_REMOTE_CONFIG')))
        if built_in_remote and (args.nightly_check_tests or args.prepare_only or args.deploy_only or args.list) and not getattr(args, 'build_jobs_explicit', False):
            from nightly_remote import site_config, build_parallelism
            args.build_jobs = build_parallelism(site_config(args.nightly_site))
        if built_in_remote and not getattr(args, 'build_type_explicit', False):
            args.build_type = 'Release'
        if built_in_remote and not getattr(args, 'prepare_timeout_explicit', False):
            args.prepare_timeout = 14400
        if args.nightly_check_tests:
            from nightly_remote import site_config, cpu_list
            if not getattr(args, 'jobs_explicit', False):
                args.jobs = len(cpu_list(site_config()['resources']['control_cpus']))
            if not getattr(args, 'build_type_explicit', False):
                args.build_type = 'Release'
            if not getattr(args, 'prepare_timeout_explicit', False):
                args.prepare_timeout = 14400
        self.build = local_path(self.root, self.root / args.build_dir)
        self.output = None
        self.started = time.monotonic()
        self.report = {'version': 1, 'root': str(self.root), 'suite': args.suite,
                       'jobs': args.jobs, 'build_jobs': args.build_jobs,
                       'status': 'preparing', 'commands': [], 'results': []}
        if not (args.nightly or args.tpcds_lemo_once or args.tpcds_trace):
            from repository_downloads import directory
            self.report['downloads_dir'] = str(directory(self.root))

    def save_report(self):
        if self.output:
            self.report['elapsed_seconds'] = round(time.monotonic() - self.started, 3)
            temporary = self.output / 'report.json.tmp'
            temporary.write_text(json.dumps(self.report, indent=2) + '\n')
            temporary.replace(self.output / 'report.json')

    def command(self, args, env=None, capture=False, allow_failure=False, timeout=None):
        args = list(map(str, args))
        env = dict(os.environ if env is None else env, PYTHONDONTWRITEBYTECODE='1',
                   LEMO_FAST_DEBUG_LINK='ON' if self.args.debug_link_mode == 'fast' else 'OFF')
        log = self.output / ('command-%03d.log' % (len(self.report['commands']) + 1)) if self.output else None
        started = time.monotonic()
        record = {'argv': args, 'log': str(log) if log else None}
        self.report['commands'].append(record)
        self.save_report()
        if timeout is None and not allow_failure:
            timeout = self.args.prepare_timeout
        label = Path(args[1]).name if len(args) > 1 and args[1].endswith('.py') else ' '.join(args[:2])
        print('Preparing/checking: ' + label + ('; log: ' + str(log) if log else ''), flush=True)
        # A private process group lets interruption stop only this runner's children.
        with (log.open('w') if log else open(os.devnull, 'w')) as stream:
            process = subprocess.Popen(args, cwd=self.root, env=env, start_new_session=True,
                                       stdout=subprocess.PIPE if capture else stream,
                                       stderr=stream, text=True)
            try:
                stdout, _ = process.communicate(timeout=timeout)
            except subprocess.TimeoutExpired:
                try:
                    os.killpg(process.pid, signal.SIGTERM)
                except ProcessLookupError:
                    pass
                try:
                    stdout, _ = process.communicate(timeout=5)
                except subprocess.TimeoutExpired:
                    os.killpg(process.pid, signal.SIGKILL)
                    stdout, _ = process.communicate()
                record['timed_out'] = True
                process.returncode = 124
            except BaseException:
                try:
                    os.killpg(process.pid, signal.SIGTERM)
                except ProcessLookupError:
                    pass
                try:
                    process.wait(timeout=5)
                except subprocess.TimeoutExpired:
                    os.killpg(process.pid, signal.SIGKILL)
                    process.wait()
                raise
        record['seconds'] = round(time.monotonic() - started, 3)
        record['returncode'] = process.returncode
        self.save_report()
        if capture and log:
            with log.open('a') as stream:
                stream.write(stdout or '')
        if process.returncode and not allow_failure:
            reason = 'Preparation timed out; adjust --prepare-timeout' if record.get('timed_out') else 'Command failed (%s)' % process.returncode
            raise EnvironmentError('%s; inspect %s' % (reason, log or args[0]))
        return subprocess.CompletedProcess(args, process.returncode, stdout)

    def selection(self):
        commands, tiers = source_tests(self.root)
        service = self.root / 'modules/catalog/service/CMakeLists.txt'
        metadata_names = set(re.findall(r'add_test\(NAME\s+(\w+)', service.read_text())) if service.exists() else set()
        names = self.args.tests
        previous_manifest = None
        if self.args.rerun_failed:
            if names:
                raise EnvironmentError('--tests and --rerun-failed cannot be combined')
            previous = json.loads(self.args.rerun_failed.read_text())
            if Path(previous['root']).resolve() != self.root:
                raise EnvironmentError('Failure report belongs to another checkout')
            names = [r['name'] for r in previous['results'] if r['status'] in ('failed', 'not-run', 'skipped')]
            if not self.args.case:
                self.args.case = previous.get('case')
            previous_manifest = previous.get('spark_sql_regression_manifest')
            if previous_manifest and 'spark_sql_grouping' in names and not self.args.spark_sql_regression_manifest:
                self.args.spark_sql_regression_manifest = Path(previous_manifest['path'])
            if previous_manifest and 'spark_sql_grouping' in names and not self.args.spark_sql_regression_input:
                self.args.spark_sql_regression_input = previous_manifest.get('input', 'linear-regression.sql')
            if not names:
                raise EnvironmentError('No failed tests in the supplied report')
        selection = select_tests(commands, tiers, self.args.suite, names, metadata_names)
        if 'deployment_standalone' in selection['main'] and not self.args.standalone_host:
            raise EnvironmentError('deployment_standalone requires --standalone-host')
        for name in selection['auxiliary']:
            if not (self.root / 'scripts' / AUXILIARY[name][1]).is_file():
                raise EnvironmentError('Missing auxiliary test module: ' + name)
        if self.args.case:
            from spark_sql_grouping_cases import GROUPING_ENTRY_CASES
            from spark_sql_value_cases import VALUE_ENTRY_CASES
            from spark_sql_insert_cases import INSERT_ENTRY_CASES
            from spark_sql_range_cases import RANGE_CASE_IDS
            from spark_sql_select_cases import SPARK_SQL_CASES
            from spark_sql_session_cases import SESSION_ENTRY_CASES
            from spark_sql_temporal_cases import TEMPORAL_CASES

            spark_cases = {'spark_sql_range': RANGE_CASE_IDS, **INSERT_ENTRY_CASES}
            spark_cases.update((entry, tuple(case[0] for case in cases))
                               for entry, cases in SPARK_SQL_CASES.items())
            spark_cases.update((entry, tuple(case.__name__ for case in cases))
                               for entry, cases in SESSION_ENTRY_CASES.items())
            spark_cases.update((entry, tuple(case[0] for case in cases))
                               for entry, cases in TEMPORAL_CASES.items())
            spark_cases.update((entry, tuple(case.__name__ for case in cases))
                               for entry, cases in {**GROUPING_ENTRY_CASES, **VALUE_ENTRY_CASES}.items())
            if self.args.spark_sql_regression_manifest:
                if self.args.case != 'upstream_sql_replay':
                    raise EnvironmentError('With --case, a Spark SQL regression manifest requires upstream_sql_replay')
                spark_cases['spark_sql_grouping'] += ('upstream_sql_replay',)
            names = selection['main']
            entry = names[0] if len(names) == 1 and not selection['auxiliary'] and not selection['metadata'] else None
            workflow_cases = declared_workflow_cases(shlex.split(commands[entry])) if entry in commands else ()
            if workflow_cases:
                if self.args.case not in workflow_cases:
                    raise EnvironmentError(f'Unknown {entry} case: {self.args.case}')
            elif entry in spark_cases:
                if self.args.case not in spark_cases[entry]:
                    raise EnvironmentError(f'Unknown {entry} case: {self.args.case}')
            elif entry == 'pg_resident':
                choices = []
                for node in ast.walk(ast.parse((self.root / 'scripts/test_pg_resident.py').read_text())):
                    if (isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute)
                            and node.func.attr == 'add_argument' and node.args
                            and isinstance(node.args[0], ast.Constant) and node.args[0].value == '--case'):
                        choices = next(ast.literal_eval(k.value) for k in node.keywords if k.arg == 'choices')
                if self.args.case not in choices:
                    raise EnvironmentError('Unknown pg_resident case: ' + self.args.case)
            else:
                raise EnvironmentError('--case requires exactly one entry with selectable cases')
        self.report['layers'] = {name: tiers[name] for name in selection['main'] + selection['metadata']}
        if (not self.args.prepare_target and self.args.build_dir == Path('build/test-runner') and selection['main']
                and set(selection['main']) <= SCRIPT_ONLY_MAIN):
            self.build = local_path(self.root, self.root / 'build/test-runner-scripts')
        if (self.args.build_dir == Path('build/test-runner') and foundation_only(selection, self.args.prepare_target)):
            self.build = local_path(self.root, self.root / 'build/test-runner-foundations')
        self.report['layers'].update({name: TIERS[AUXILIARY[name][0]] for name in selection['auxiliary']})
        self.report['areas'] = {name: ['tooling'] for name in selection['auxiliary']
                                if name in TOOLING_AUXILIARY}
        self.report['selection'] = selection
        self.report['case'] = self.args.case
        if self.args.spark_sql_regression_input and not self.args.spark_sql_regression_manifest:
            raise EnvironmentError('--spark-sql-regression-input requires --spark-sql-regression-manifest')
        if self.args.spark_sql_regression_manifest:
            if 'spark_sql_grouping' not in selection['main']:
                raise EnvironmentError('--spark-sql-regression-manifest requires spark_sql_grouping')
            manifest = self.args.spark_sql_regression_manifest.expanduser().resolve()
            if not manifest.is_file():
                raise EnvironmentError('Spark SQL regression manifest is missing: ' + str(manifest))
            receipt = {'path': str(manifest), 'sha256': digest(manifest),
                       'input': self.args.spark_sql_regression_input or 'linear-regression.sql'}
            try:
                manifest_data = json.loads(manifest.read_text(encoding='utf-8'))
                inputs = {entry['input'] for entry in manifest_data['inputs']}
            except (OSError, ValueError, KeyError, TypeError) as error:
                raise EnvironmentError(f'invalid Spark SQL regression manifest: {error}') from error
            if receipt['input'] not in inputs:
                raise EnvironmentError(f"Spark SQL regression input is absent from the manifest: {receipt['input']}")
            if previous_manifest and (receipt['sha256'] != previous_manifest['sha256']
                                      or receipt['input'] != previous_manifest.get('input', 'linear-regression.sql')):
                raise EnvironmentError('Spark SQL regression manifest or input changed since the previous report')
            self.report['spark_sql_regression_manifest'] = receipt
        return commands, selection

    def prepare_build(self, environment, features, commands, selection, prepare):
        if 'metadata' in features and prepare:
            environment.build_metadata()
        script_tests_only = (not self.args.prepare_target and bool(selection['main'])
                             and set(selection['main']) <= SCRIPT_ONLY_MAIN)
        foundation_tests_only = foundation_only(selection, self.args.prepare_target)
        cache_launcher = build_cache.launcher(self.args.compiler_cache)
        dependency_prefix = ''
        if 'native' in features and hasattr(environment, 'grpc') and not script_tests_only and self.args.grpc_build == 'cached':
            reused_prefix = getattr(environment, 'grpc_prefix', '')
            dependency_prefix = str(reused_prefix or build_cache.grpc_package(self.root, environment.grpc,
                self.args.build_type, self.args.build_jobs, cache_launcher, self.command, False))
            if prepare and not reused_prefix:
                # The verified install is the reusable artifact. Object files in
                # this dedicated staging tree are redundant after installation.
                staging = local_path(self.root, Path(dependency_prefix).parent / 'build')
                if staging.is_symlink():
                    raise EnvironmentError('Refusing symlinked dependency staging directory')
                if staging.is_dir():
                    shutil.rmtree(staging)
        if hasattr(environment, 'grpc'):
            environment.grpc_prefix = dependency_prefix
        compiler_arguments = []
        if dependency_prefix:
            toolchain = json.loads((Path(dependency_prefix) / 'lemo-build-receipt.json').read_text())['identity']['compilers']
            compiler_arguments = ['-DCMAKE_C_COMPILER=' + toolchain['CC'][0],
                                  '-DCMAKE_CXX_COMPILER=' + toolchain['CXX'][0]]
        cache_arguments = ['-DCMAKE_C_COMPILER_LAUNCHER=' + cache_launcher,
                           '-DCMAKE_CXX_COMPILER_LAUNCHER=' + cache_launcher,
                           '-DLEMO_GRPC_PREFIX=' + dependency_prefix,
                           '-DLEMO_FAST_DEBUG_LINK=' + ('ON' if self.args.debug_link_mode == 'fast' else 'OFF'),
                           *compiler_arguments]
        coverage = (getattr(self.args, 'core_coverage', False) or getattr(self.args, 'pg_coverage', False))
        if coverage and self.build == self.root / 'build/test-runner':
            raise EnvironmentError('--core-coverage requires a dedicated --build-dir')
        if self.args.pg_coverage and self.args.core_coverage:
            raise EnvironmentError('Select only one of --pg-coverage and --core-coverage')
        cache_arguments.append('-DLEMO_PG_COVERAGE=' + ('ON' if self.args.pg_coverage else 'OFF'))
        cache_arguments.append('-DLEMO_CORE_COVERAGE=' + ('ON' if self.args.core_coverage else 'OFF'))
        self.report['build_cache'] = {'compiler_launcher': cache_launcher, 'grpc_prefix': dependency_prefix}
        cache_status = ('enabled' if cache_launcher else
                        'disabled by request' if self.args.compiler_cache == 'off' else
                        'unavailable: ccache not found in PATH; compiling directly')
        self.report['build_cache']['compiler_cache_status'] = cache_status
        print('Compiler cache: ' + cache_status + (' (' + cache_launcher + ')' if cache_launcher else ''), flush=True)
        if prepare:
            if (self.build / 'CMakeCache.txt').exists() and not (self.build / 'test-runner.json').exists():
                raise EnvironmentError('Preserving unmanaged build directory; choose another --build-dir')
            cache = self.build / 'CMakeCache.txt'
            if cache.exists() and ('CMAKE_HOME_DIRECTORY:INTERNAL=' + str(self.root)) not in cache.read_text().splitlines():
                raise EnvironmentError('Build directory belongs to another source checkout')
            self.build.mkdir(parents=True, exist_ok=True)
            (self.build / 'test-runner.json').write_text(json.dumps({'root': str(self.root), 'status': 'configuring'}))
            if selection['main'] or self.args.prepare_target:
                configure = ['cmake', '-S', self.root, '-B', self.build, '-G', 'Ninja',
                              '-DLEMO_MANAGED_BUILD=ON',
                              '-DBUILD_TESTING=ON', '-DLEMO_FRONTEND_ONLY=OFF',
                              '-DLEMO_SCRIPT_TESTS_ONLY=' + ('ON' if script_tests_only else 'OFF'),
                              '-DLEMO_FOUNDATION_TESTS_ONLY=' + ('ON' if foundation_tests_only else 'OFF'),
                              '-DLEMO_TEST_PARALLEL_JOBS=' + str(self.args.jobs),
                              '-DCMAKE_BUILD_TYPE=' + self.args.build_type, *optimization_arguments(self.args),
                              *cache_arguments, *environment.cmake_arguments(features)]
                import project_build
                requested_configuration = project_build.signature(self.root, configure)
                if not project_build.matches(self.build, requested_configuration):
                    # CMake may reset all -D options while changing the compiler in an
                    # existing build tree. Replay the requested configuration once before
                    # building; never silently fall back to embedded dependencies.
                    expected_options = dict(option[2:].split('=', 1) for option in cache_arguments)
                    for attempt in range(2):
                        configured = self.command(configure, allow_failure=True, timeout=self.args.prepare_timeout)
                        values = {}
                        if cache.exists():
                            for line in cache.read_text().splitlines():
                                if '=' in line and ':' in line.split('=', 1)[0]:
                                    name, value = line.split('=', 1)
                                    values[name.split(':', 1)[0]] = value
                        matches = all(values.get(name) == value for name, value in expected_options.items())
                        if configured.returncode == 0 and matches:
                            break
                        if matches or attempt:
                            raise EnvironmentError('CMake configuration failed or discarded requested cache settings; inspect ' +
                                                   str(self.report['commands'][-1]['log']))
                else:
                    print('Main CMake configuration unchanged; Ninja checks tracked inputs', flush=True)
                targets = sorted(set(selected_targets(self.root, commands, selection['main'])) | set(self.args.prepare_target))
                if targets:
                    build_command = ['cmake', '--build', self.build, '-j', self.args.build_jobs, '--target', *targets]
                    if self.args.build_keep_going:
                        build_command += ['--', '-k', '0']
                    self.command(build_command)
                registrations = json.loads(self.command(['ctest', '--test-dir', self.build, '--show-only=json-v1'], capture=True).stdout)
                project_build.save(self.build, requested_configuration)
            else:
                registrations = {'tests': []}

        else:
            marker = self.build / 'test-runner.json'
            if not marker.is_file():
                raise EnvironmentError('Prepared build receipt missing; use --prepare-only')
            saved = json.loads(marker.read_text())
            desired = environment.identity(features)
            if (saved.get('debug_link_mode', 'standard') != self.args.debug_link_mode
                    or saved.get('compiler_cache', '') != cache_launcher
                    or saved.get('script_tests_only', False) != script_tests_only
                    or saved.get('core_coverage', False) != self.args.core_coverage
                    or saved.get('pg_coverage', False) != self.args.pg_coverage
                    or saved.get('foundation_tests_only', False) != foundation_tests_only
                    or saved.get('source_sha256') != source_fingerprint(self.root) or saved.get('jobs') != self.args.jobs
                    or saved.get('build_type') != self.args.build_type
                    or saved.get('optimization') != self.args.optimization
                    or ('metadata' in features and saved.get('metadata_configuration') != environment.metadata_configuration())
                    or any(saved.get('dependencies', {}).get(k) != v for k, v in desired.items())):
                raise EnvironmentError('Prepared build/configuration is stale; use --prepare-only')
            registrations = saved['registration']
        chosen = validate_registration(registrations['tests'], selection['main'], self.args.jobs,
                                       complete=set(selection['main']) == set(commands), expected_tiers=self.report['layers'])
        self.report['main_registration'] = chosen
        self.report['dependencies'] = environment.identity(features)
        if hasattr(environment, 'cppgc_package_info'):
            self.report['cppgc_package'] = environment.cppgc_package_info
        artifacts = {str(Path(arg).resolve()): digest(arg) for test in chosen for arg in test['command']
                     if Path(arg).is_file() and any(Path(arg).resolve().is_relative_to(directory.resolve())
                                                   for directory in (self.build, environment.metadata))}
        for target in self.args.prepare_target:
            path = self.build / ('lemo_pg.so' if target == 'lemo_pg' else target)
            if not path.is_file():
                raise EnvironmentError('Prepared runtime artifact missing: ' + str(path))
            artifacts[str(path.resolve())] = digest(path)
        if 'metadata' in features:
            binary = environment.metadata / 'lemo-metadata'
            if not binary.is_file():
                raise EnvironmentError('Prepared metadata binary missing; run the build phase')
            artifacts[str(binary.resolve())] = digest(binary)
        self.report['artifacts_sha256'] = artifacts
        if not prepare and any(saved.get('artifacts_sha256', {}).get(k) != v for k, v in artifacts.items()):
            raise EnvironmentError('Prepared binary changed; use --prepare-only')
        if prepare:
            (self.build / 'test-runner.json').write_text(json.dumps({
                'root': str(self.root),
                'dependencies': environment.identity(features),
                'artifacts_sha256': artifacts,
                'compiler_cache': cache_launcher, 'debug_link_mode': self.args.debug_link_mode,
                'source_sha256': source_fingerprint(self.root), 'jobs': self.args.jobs,
                'build_type': self.args.build_type, 'optimization': self.args.optimization, 'script_tests_only': script_tests_only,
                'foundation_tests_only': foundation_tests_only, 'core_coverage': self.args.core_coverage, 'pg_coverage': self.args.pg_coverage,
                'metadata_configuration': environment.metadata_configuration() if 'metadata' in features else None,
                'registration': registrations}, indent=2) + '\n')
        if selection['metadata']:
            if prepare:
                registered = json.loads(self.command(['ctest', '--test-dir', environment.metadata,
                                                     '--show-only=json-v1'], capture=True).stdout)
                (environment.metadata / 'test-runner-registration.json').write_text(json.dumps(registered))
            else:
                registered = json.loads((environment.metadata / 'test-runner-registration.json').read_text())
            source_names = set(re.findall(r'add_test\(NAME\s+(\w+)', cmake_test_sources.source_text(self.root, 'modules/catalog/service/CMakeLists.txt')))
            self.report['metadata_registration'] = validate_registration(registered['tests'], selection['metadata'], self.args.jobs,
                complete=set(selection['metadata']) == source_names, expected_tiers=self.report['layers'])
            metadata_artifacts = {str(Path(arg).resolve()): digest(arg)
                                  for test in self.report['metadata_registration'] for arg in test['command']
                                  if Path(arg).is_file() and Path(arg).resolve().is_relative_to(environment.metadata.resolve())}
            self.report['metadata_artifacts_sha256'] = metadata_artifacts
            if prepare:
                marker = self.build / 'test-runner.json'
                saved = json.loads(marker.read_text())
                saved['metadata_artifacts_sha256'] = metadata_artifacts
                marker.write_text(json.dumps(saved, indent=2) + '\n')
            elif any(saved.get('metadata_artifacts_sha256', {}).get(k) != v for k, v in metadata_artifacts.items()):
                raise EnvironmentError('Prepared metadata binary changed; use --prepare-only')

    def collect_core_coverage(self):
        directory = self.output / 'coverage'
        profiles = sorted((directory / 'profiles').glob('*.profraw'))
        if not profiles:
            raise EnvironmentError('Core coverage produced no raw profiles')
        def llvm_tool(name):
            path = shutil.which(name)
            if path:
                return path
            xcrun = shutil.which('xcrun')
            if xcrun:
                return self.command([xcrun, '--find', name], capture=True).stdout.strip()
            raise EnvironmentError('Core coverage requires ' + name)
        profdata = directory / 'core.profdata'
        self.command([llvm_tool('llvm-profdata'), 'merge', '-sparse', *profiles, '-o', profdata])
        binaries = set()
        for test in self.report['main_registration']:
            command = test['command']
            if Path(command[0]).name == 'lemo_it_scenario_test':
                # Coverage lives in the original native process, not its test adapter.
                command = command[command.index('--') + 1:]
                binaries.update(arg for arg in command if Path(arg).is_file()
                                and Path(arg).is_relative_to(self.build))
            elif Path(command[0]).is_file():
                binaries.add(command[0])
        binaries = sorted(binaries)
        if not binaries:
            raise EnvironmentError('Core coverage requires native main tests')
        sources = [self.root / path for path in
                   (self.root / ('cmake/pg_coverage_sources.txt' if self.args.pg_coverage else 'cmake/core_coverage_sources.txt')).read_text().splitlines() if path]
        objects = [arg for binary in binaries[1:] for arg in ('-object', binary)]
        result = self.command([llvm_tool('llvm-cov'), 'export', binaries[0], *objects,
                               '-instr-profile=' + str(profdata), *sources], capture=True)
        exported = directory / 'coverage.json'
        exported.write_text(result.stdout)
        data = json.loads(result.stdout)
        summaries = {item['filename']: item['summary'] for group in data['data']
                     for item in group['files']}
        self.report['pg_coverage' if self.args.pg_coverage else 'core_coverage'] = {
            'export': str(exported), 'profile': str(profdata),
            'sources_sha256': {str(path): digest(path) for path in sources},
            'files': summaries,
            'scope': 'Selected tests only; absent sources have no linked instrumentation',
            'unlinked_sources': [str(path) for path in sources if str(path) not in summaries]}

    def execute(self, environment, selection):
        env = test_environment(os.environ, environment.extensions)
        if (getattr(self.args, 'core_coverage', False) or getattr(self.args, 'pg_coverage', False)):
            profiles = self.output / 'coverage' / 'profiles'
            profiles.mkdir(parents=True, exist_ok=True)
            env['LLVM_PROFILE_FILE'] = str(profiles / '%m-%p.profraw')
        env.pop('LEMO_SPARK_SQL_REGRESSION_MANIFEST', None)
        env.pop('LEMO_SPARK_SQL_REGRESSION_INPUT', None)
        if self.args.spark_sql_regression_manifest:
            receipt = self.report['spark_sql_regression_manifest']
            env['LEMO_SPARK_SQL_REGRESSION_MANIFEST'] = receipt['path']
            env['LEMO_SPARK_SQL_REGRESSION_INPUT'] = receipt['input']
        env['LEMO_RPC_PYTHON_MODULE_DIRECTORY'] = str(self.build / 'generated')
        env['LEMO_WIRE_FIXTURE'] = str(self.build / 'protocol_wire_fixture')
        if 'hudi' in self.report['features']:
            env['LEMO_STORAGE_HUDI_BRIDGE_PATH'] = env['LEMO_STORAGE_HUDI_BRIDGE_PATH'] = str(environment.hudi / 'run')
        if 'pytest' in self.report['features']:
            env['LEMO_PYTEST_REPORT_DIR'] = str(self.output / 'pytest')
        unknown_layers = {self.report['layers'][name]
                          for names in selection.values() for name in names} - set(EXECUTION_LAYERS)
        if unknown_layers:
            raise EnvironmentError('Unsupported execution layers: ' + ', '.join(sorted(unknown_layers)))
        self.report['execution_phases'] = []
        for layer in EXECUTION_LAYERS:
            stage = {namespace: [name for name in names if self.report['layers'][name] == layer]
                     for namespace, names in selection.items()}
            if not any(stage.values()):
                continue
            phase = {'layer': layer, 'selection': stage, 'status': 'running'}
            self.report['execution_phases'].append(phase)
            start = len(self.report['results'])
            started = time.monotonic()
            print('Running layer: ' + layer.upper(), flush=True)
            self.save_report()
            sampler = None
            if getattr(self.args, 'sample_test_resources', False):
                from test_resource_sampling import ResourceSampling
                sampler = ResourceSampling(self.output / ('resources-' + layer + '.jsonl'))
                sampler.start()
            try:
                self._execute_stage(environment, stage, env, layer)
                phase['status'] = ('passed' if all(result['status'] == 'passed'
                                   for result in self.report['results'][start:]) else 'failed')
            except KeyboardInterrupt:
                phase['status'] = 'interrupted'
                raise
            except Exception:
                phase['status'] = 'error'
                raise
            finally:
                if sampler is not None:
                    phase['resources'] = sampler.finish()
                phase['seconds'] = round(time.monotonic() - started, 3)
                self.save_report()
        return all(result['status'] == 'passed' for result in self.report['results'])

    def _execute_stage(self, environment, selection, env, layer, share_it=True):
        if share_it and layer == 'it' and not self.args.case:
            from it_shared_environment import SharedITBatch, shared_selection
            tests = shared_selection(self.report.get('main_registration', []), selection['main'], env, self.args.jobs)
            if tests:
                names = [test['name'] for test in tests]
                group = {'main': names, 'metadata': [], 'auxiliary': []}
                start = len(self.report['results'])
                batch = SharedITBatch(tests, self.output / 'shared-environments', env)
                cleanup_error = None
                try:
                    with batch:
                        self._execute_stage(environment, group,
                            {**env, 'LEMO_IT_SHARED_SOCKET': batch.address,
                             'LEMO_IT_SHARED_CASES': '|' + '|'.join(names) + '|'}, layer, share_it=False)
                except RuntimeError as error:
                    if batch.host is None:
                        raise
                    cleanup_error = str(error)
                selected_results = self.report['results'][start:]
                if not selected_results:
                    raise EnvironmentError('Shared IT batch produced no CTest results')
                evidence = str(batch.host.directory / 'environment.json')
                history = {item['case']: item for item in batch.host.history}
                for result in selected_results:
                    record = history.get(result['name'], {})
                    result['environment'] = evidence
                    for case in result.get('case_results', []):
                        case.setdefault('properties', {}).update({
                            'environment': evidence,
                            'seconds_by_phase': json.dumps(record.get('seconds_by_phase', {})),
                        })
                if cleanup_error:
                    selected_results[-1]['status'] = 'failed'
                    selected_results[-1]['case_error'] = cleanup_error
                    for case in selected_results[-1].get('case_results', []):
                        case['status'] = 'failed'
                        case['detail'] = (case.get('detail', '') + '\nShared fixture teardown: ' + cleanup_error).strip()
                rest = {**selection, 'main': [name for name in selection['main'] if name not in names]}
                self._execute_stage(environment, rest, env, layer, share_it=cleanup_error is None)
                return
        for namespace, build in [('main', self.build), ('metadata', environment.metadata)]:
            names = selection[namespace]
            if not names:
                continue
            if namespace == 'main' and self.args.case:
                test = self.report['main_registration'][0]
                selector = '--select-case' if declared_workflow_cases(test['command']) else '--case'
                command = test['command'] + [selector, self.args.case]
                properties = {p['name']: p['value'] for p in test.get('properties', [])}
                case_env = env.copy()
                timeout = float(properties.get('TIMEOUT', 300))
                for assignment in properties.get('ENVIRONMENT', []):
                    key, _, value = assignment.partition('=')
                    if key == 'LEMO_E2E_CASE_TIMEOUT':
                        case_env[key] = value
                        case_budget = float(value)
                        timeout = case_budget + 10 if case_budget else None
                result = self.command(command, env=case_env, allow_failure=True, timeout=timeout)
                record = {'name': names[0], 'namespace': namespace, 'case': self.args.case,
                          'status': 'passed' if result.returncode == 0 else 'failed',
                          'log': self.report['commands'][-1]['log']}
                if (self.report['layers'][names[0]] in ('e2e', 'check') or names[0] in PYTEST_UT) and 'pytest' in self.report['features']:
                    attach_pytest_cases(record, self.output)
                self.report['results'].append(record)
                continue
            xml = self.output / (namespace + '-' + layer +
                ('-shared' if env.get('LEMO_IT_SHARED_SOCKET') else '') + '-results.xml')
            pattern = '^(' + '|'.join(re.escape(name) for name in names) + ')$'
            googletest_names = {
                test['name'] for test in self.report.get(namespace + '_registration', [])
                if any(prop['name'] == 'LABELS' and 'googletest' in prop['value']
                       for prop in test.get('properties', []))
            }
            test_env = env
            if googletest_names:
                test_env = {
                    **env, 'LEMO_GTEST_REPORT_DIR': str(self.output / 'googletest'),
                    'GTEST_FILTER': '*', 'GTEST_SHARD_INDEX': '0', 'GTEST_TOTAL_SHARDS': '1',
                }
            ctest_jobs = self.args.jobs
            if env.get('LEMO_IT_SHARED_SOCKET'):
                # One resident environment executes one scenario at a time. Give
                # CTest exactly its largest existing resource charge, so a waiting
                # second scenario cannot consume its timeout before admission.
                ctest_jobs = max((int(prop['value'])
                    for test in self.report['main_registration'] if test['name'] in names
                    for prop in test['properties'] if prop['name'] == 'PROCESSORS'), default=1)
            print('Running %s %s: %d tests, %d resource slots' % (layer.upper(), namespace, len(names), ctest_jobs), flush=True)
            self.command(['ctest', '--test-dir', build, '-j', ctest_jobs, '--no-tests=error',
                          '--output-on-failure', '--output-junit', xml, '-R', pattern],
                         env=test_env, allow_failure=True)
            results = junit_results(xml, namespace, names)
            for result in results:
                result['junit'] = str(xml)
                if 'pytest' in self.report['features'] and (self.report['layers'][result['name']] in ('e2e', 'check') or result['name'] in PYTEST_UT):
                    attach_pytest_cases(result, self.output)
                if result['name'] in googletest_names:
                    case_xml = self.output / 'googletest' / (result['name'] + '.xml')
                    result['case_results'] = googletest_cases(case_xml)
                    if case_xml.is_file():
                        result['case_log'] = str(case_xml)
                    if result['status'] == 'not-run' and result['case_results'] and all(
                        case['status'] == 'skipped' for case in result['case_results']
                    ):
                        result['status'] = 'skipped'
                    if result['status'] == 'passed' and not result['case_results']:
                        result['status'] = 'failed'
                        result['case_error'] = 'GoogleTest produced no readable case results'
            self.report['results'].extend(results)
        if 'hdfs_writer_contract' in selection['auxiliary']:
            env['LEMO_HDFS_WRITER_ROOT'] = str(environment.hdfs_writer)
        if 'hdfspp_contract' in selection['auxiliary']:
            env['LEMO_HDFSPP_ROOT'] = str(environment.hdfspp)
        for name in selection['auxiliary']:
            tier, module = AUXILIARY[name]
            if tier in ('ut', 'it', 'e2e', 'check'):
                case_env = {**env, 'LEMO_REMOTE_E2E_DRIVER_PYTHON': sys.executable}
                # Keep SDK-dependent drivers and interpreter-provenance checks in their
                # original managed environment, exposed as one pytest workflow case.
                if name in ('membership_remote', 'scheduler_remote', 'repository_downloads_python', 'resident_binding'):
                    pytest_command = [environment.pytest_python, self.root / 'scripts/run_e2e_pytest.py',
                                      name, '--', environment.python, '-m', 'unittest', 'discover',
                                      '-s', 'scripts', '-p', module, '-v']
                else:
                    pytest_command = [environment.pytest_python, self.root / 'scripts/run_e2e_pytest.py',
                                      name, '--pytest', self.root / 'scripts' / module]
                outcome = self.command(
                    pytest_command,
                    env=case_env, allow_failure=True,
                    timeout=auxiliary_timeout(name, env, self.args.prepare_timeout),
                )
                result = {'namespace': 'auxiliary', 'name': name,
                          'status': 'failed' if outcome.returncode else 'passed',
                          'log': self.report['commands'][-1]['log']}
                attach_pytest_cases(result, self.output)
                cases = result['case_results']
                result['cases'] = len(cases)
                result['skipped'] = sum(case['status'] == 'skipped' for case in cases)
                if result['status'] == 'passed' and cases and result['skipped'] == len(cases):
                    result['status'] = 'skipped'
                self.report['results'].append(result)
                continue

    def run(self):
        if self.args.offline and self.args.prepare_materials_only:
            raise EnvironmentError('--offline cannot be combined with --prepare-materials-only')
        if self.args.native_package_only and not (self.args.prepare_only or self.args.list or self.args.preflight_only):
            raise EnvironmentError('--native-package-only requires --prepare-only')
        if self.args.nightly and not self.args.nightly_check_tests and (self.args.environment_only or self.args.build_only or self.args.execute_only):
            raise EnvironmentError('nightly uses --prepare-only for explicit preparation and --nightly-prepared for execution')
        if self.args.prepare_target and not (self.args.prepare_only or self.args.build_only or self.args.environment_only or self.args.list or self.args.preflight_only or self.args.prepare_materials_only or self.args.export_cppgc_package_only):
            raise EnvironmentError('--prepare-target requires --prepare-only')
        commands, selection = self.selection()
        if self.args.prepare_target and not selection['main']:
            raise EnvironmentError('--prepare-target requires a main-build test selection')
        self.report['prepare_targets'] = self.args.prepare_target
        features = features_for(selection, commands, self.args.prepare_target)
        if getattr(self.args,'standalone_host',False):
            features.update({'native','cppgc','metadata'})
        if self.args.with_cppgc or self.args.cppgc_root:
            features.add('cppgc')
        if self.args.with_hdfs_writer:
            features.update({'native', 'hdfs_writer'})
        if self.args.with_hdfspp:
            features.update({'native', 'hdfspp'})
        if {'metadata', 'hdfspp', 'hdfs_writer'} <= features:
            features.add('metadata_hdfs')
        self.report['features'] = sorted(features)
        if self.args.tpcds_trace:
            self.report['trace_queries'] = self.args.tpcds_trace
            if self.args.trace_skip_oracle:
                self.report['trace_skip_oracle'] = True
        if self.args.list:
            print(json.dumps(self.report, indent=2))
            return 0
        if (self.args.preflight_only or self.args.prepare_materials_only or self.args.export_cppgc_package_only) and (self.args.nightly or self.args.tpcds_trace or self.args.tpcds_lemo_once):
            raise EnvironmentError('Native preflight/material modes cannot run remote SQL workflows')
        if self.args.nightly_check_tests:
            from nightly_native_tests import workflow
            return workflow(self.root, self.args, selection, features)
        if self.args.tpcds_trace or self.args.tpcds_lemo_once or (self.args.nightly and not os.environ.get('LEMO_TPCDS_REMOTE_CONFIG')):
            from nightly_stages import build_package, install_deploy, test_deployment, run_pipeline
            if self.args.check_only:
                raise EnvironmentError('No separate nightly precheck: build_package.py, install_deploy.py, then run_tests.py --nightly-deployment')
            builds = self.args.prepare_only or (self.args.nightly_pipeline and not self.args.nightly_prepared)
            if not builds and (self.args.optimization or self.args.build_type_explicit
                    or self.args.build_jobs_explicit or self.args.build_keep_going
                    or self.args.compiler_cache != 'auto' or self.args.dependency_reuse != 'auto'):
                raise EnvironmentError('Build/optimization/cache options belong to build_package.py; installation and testing never compile')
            if self.args.nightly_pipeline:
                run_pipeline(self.root, self.args)
                return 0
            stage = build_package if self.args.prepare_only else install_deploy if self.args.deploy_only else test_deployment
            stage(self.root, self.args)
            return 0
        if 'console_ui' in selection['auxiliary']:
            self.report['console_ui_node']=console_ui_tool()
        if (any(name == 'pg_resident' or name.startswith('pg_resident_') for name in selection['main'])
                and not (self.args.environment_only or self.args.prepare_only or self.args.build_only)):
            from pg_frontend import require_unprivileged_user
            try:
                require_unprivileged_user()
            except ValueError as error:
                raise EnvironmentError(str(error)) from error
        environment = Environment(self.root, self.args, self.command)
        needs_engine = bool(selection['main'] or selection['metadata'])
        if self.args.check_only:
            if needs_engine or 'runner' in selection['auxiliary']:
                self.report['tools'] = require_tools('metadata' in features)
            if features:
                environment.ensure(features, prepare=False)
            if needs_engine:
                self.prepare_build(environment, features, commands, selection, prepare=False)
            print('Environment and selected registration: OK (tests not executed)')
            return 0
        local_path(self.root, self.root / 'runs').mkdir(exist_ok=True)
        lock = (self.root / 'runs/.test-runner.lock').open('a')
        try:
            try:
                if (needs_engine or 'runner' in selection['auxiliary']) and not (self.args.prepare_materials_only or self.args.export_cppgc_package_only):
                    self.report['tools'] = require_tools('metadata' in features)
                fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError:
                raise EnvironmentError('Another test runner owns this checkout; use a separate worktree')
            name = datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%SZ') + '-' + uuid.uuid4().hex[:8]
            self.output = local_path(self.root, self.root / (self.args.report_dir or Path('runs/test-runner') / name))
            self.output.mkdir(parents=True, exist_ok=False)
            self.save_report()
            print('Report: ' + str(self.output / 'report.json'), flush=True)
            try:
                self.report['timings'] = {}
                phase_started = time.monotonic()
                if self.args.export_cppgc_package_only:
                    material_report = self.output / 'cppgc-package-export.json'
                    command = [sys.executable, self.root / 'scripts/cppgc_package.py', '--export-downloads',
                               '--build-type', self.args.build_type, '--result', material_report]
                    for name in ('cppgc_root', 'cppgc_dependency_cache'):
                        if getattr(self.args, name): command += ['--' + name.replace('_', '-'), getattr(self.args, name)]
                    self.command(command)
                    self.report['material_exports'] = json.loads(material_report.read_text())
                    self.report['status'] = 'materials-prepared'
                    return 0
                if self.args.prepare_materials_only:
                    material_report = self.output / 'material-exports.json'
                    self.command([sys.executable, self.root / 'scripts/cppgc_materials.py', '--result', material_report])
                    self.report['material_exports'] = json.loads(material_report.read_text())
                    self.report['status'] = 'materials-prepared'
                    return 0
                from repository_downloads import material_preparation
                preparing = not (self.args.build_only or self.args.execute_only or self.args.preflight_only)
                provision_lfs = preparing and not self.args.offline and not self.args.nightly
                with material_preparation(provision_lfs):
                    if 'repository_downloads' in selection['auxiliary'] and preparing:
                        # This check consumes the complete pinned bundle, rather
                        # than only archives needed by selected native targets.
                        from repository_downloads import verify
                        self.report['repository_materials'] = verify(self.root)
                    if (features & {'native', 'cppgc'}) and not (self.args.build_only or self.args.execute_only):
                        import native_preflight
                        self.report['dependency_preflight'] = native_preflight.inspect(environment, features)
                        native_preflight.require(self.report['dependency_preflight'])
                    if self.args.preflight_only:
                        if not (features & {'native', 'cppgc'}):
                            raise EnvironmentError('--preflight-only requires selected native artifacts')
                        self.report['status'] = 'preflighted'
                        return 0
                    if features:
                        environment.ensure(features, prepare=preparing)
                if features:
                    if ('native' in features and self.args.grpc_build == 'cached'
                            and hasattr(environment, 'grpc') and not getattr(environment, 'grpc_prefix', '')):
                        environment.grpc_prefix = str(build_cache.grpc_package(
                            self.root, environment.grpc, self.args.build_type, self.args.build_jobs,
                            build_cache.launcher(self.args.compiler_cache), self.command, preparing))
                        if preparing:
                            staging = local_path(self.root, Path(environment.grpc_prefix).parent / 'build')
                            if staging.is_symlink():
                                raise EnvironmentError('Refusing symlinked dependency staging directory')
                            if staging.is_dir():
                                shutil.rmtree(staging)
                    self.report['dependencies'] = environment.identity(features)
                    if hasattr(environment, 'metadata_package_info'):
                        self.report['metadata_package'] = environment.metadata_package_info
                    if hasattr(environment, 'duckdb_package_info'):
                        self.report['duckdb_package'] = environment.duckdb_package_info
                    if hasattr(environment, 'cppgc_package_info'):
                        self.report['cppgc_package'] = environment.cppgc_package_info
                    if hasattr(environment, 'component_package_info'):
                        self.report['native_components'] = environment.component_package_info
                    if hasattr(environment, 'package_info'):
                        self.report['native_package'] = environment.package_info
                self.report['timings']['environment_seconds'] = round(time.monotonic() - phase_started, 3)
                if self.args.environment_only:
                    self.report['dependencies'] = environment.identity(features)
                    self.report['prepared_scope'] = 'environment'
                    self.report['status'] = 'prepared'
                    return 0
                if self.args.native_package_only:
                    if not hasattr(environment, 'package_info'):
                        raise EnvironmentError('--native-package-only requires native selection and automatic package reuse without explicit dependency overrides')
                    self.report['prepared_scope'] = 'native-dependencies'
                    self.report['status'] = 'prepared'
                    return 0
                if needs_engine:
                    phase_started = time.monotonic()
                    self.prepare_build(environment, features, commands, selection, prepare=not self.args.execute_only)
                    self.report['timings']['build_or_validation_seconds'] = round(time.monotonic() - phase_started, 3)
                self.report['source_sha256'] = source_fingerprint(self.root)
                if self.args.prepare_only or self.args.build_only:
                    self.report['status'] = 'prepared'
                    return 0
                self.report['status'] = 'running'
                phase_started = time.monotonic()
                success = self.execute(environment, selection)
                if (getattr(self.args, 'core_coverage', False) or getattr(self.args, 'pg_coverage', False)):
                    self.collect_core_coverage()
                self.report['timings']['test_seconds'] = round(time.monotonic() - phase_started, 3)
                self.report['status'] = 'passed' if success else 'test-failure'
                return 0 if success else 1
            except KeyboardInterrupt:
                self.report['status'] = 'interrupted'
                raise
            except (EnvironmentError, build_cache.BuildCacheError, OSError, ValueError, subprocess.SubprocessError) as error:
                self.report['status'] = 'environment-failure'
                self.report['error'] = str(error)
                raise
            finally:
                if hasattr(environment, 'component_package_info'):
                    self.report['native_components'] = environment.component_package_info
                self.save_report()
                if set(EXECUTION_LAYERS).intersection(self.report.get('layers', {}).values()):
                    from html_test_report import render
                    temporary = self.output / 'report.html.tmp'
                    temporary.write_text(render(self.report, self.output), encoding='utf-8')
                    temporary.replace(self.output / 'report.html')
                    print('HTML report: ' + str(self.output / 'report.html'), flush=True)
                print('Result: ' + self.report['status'], flush=True)
        finally:
            lock.close()


def _main(args):
    if args.initialize_downloads and (not args.nightly or not args.prepare_only or args.downloads_dir):
        print('--initialize-downloads requires nightly packaging with the default downloads path', file=sys.stderr)
        return 2
    if args.standalone_host and (args.nightly or args.tpcds_lemo_once or args.tpcds_trace):
        print('--standalone-host is a local host build mode; packaged SQL workflows use common',file=sys.stderr)
        return 2
    if args.update_deployment and (not args.deploy_only or not args.nightly_prepared or not args.nightly
            or args.nightly_pipeline or args.nightly_site or args.worker_count or args.nightly_exclusive
            or args.nightly_check_tests or args.nightly_sequential_engines or args.nightly_cbo_join_reorder or args.duckdb_parquet_diagnostics
            or args.tpcds_trace or args.tpcds_lemo_once or os.environ.get('LEMO_TPCDS_REMOTE_CONFIG')):
        print('--update-deployment requires install_deploy.py --nightly-prepared and the original deployment settings', file=sys.stderr)
        return 2
    if args.reuse_deployment and not (args.deploy_only and args.tpcds_trace):
        print('--reuse-deployment requires install_deploy.py --tpcds-trace', file=sys.stderr)
        return 2
    if args.deploy_only and args.nightly_deployment:
        print('Installation creates a deployment. Use submit_tests.py for an existing deployment', file=sys.stderr)
        return 2
    if (args.submit_only or args.cleanup_deployment) and (args.nightly_check_tests or
            os.environ.get('LEMO_TPCDS_REMOTE_CONFIG')):
        print('Submission and cleanup require the built-in SQL runner', file=sys.stderr)
        return 2
    if args.submit_only and (not args.nightly_deployment or args.prepare_only or args.deploy_only or args.cleanup_deployment):
        print('--submit-only requires an installed deployment', file=sys.stderr)
        return 2
    if args.nightly_pipeline and (not args.deploy_only or args.reuse_deployment or args.nightly_deployment or args.prepare_only):
        print('run_nightly.py owns the deployment and cleanup', file=sys.stderr)
        return 2
    if args.deploy_only and args.spark_baseline and not args.tpcds_lemo_once:
        print('--spark-baseline is only for --tpcds-lemo-once installation', file=sys.stderr)
        return 2
    if args.cleanup_deployment and (not args.nightly_deployment or args.prepare_only or args.deploy_only):
        print('--cleanup-deployment requires a deployed environment and cannot build or deploy', file=sys.stderr)
        return 2
    if (args.nightly_site or args.nightly_deployment or args.worker_count) and not (
            args.nightly or args.tpcds_lemo_once or args.tpcds_trace):
        print('nightly site/deployment/planning/worker options require a built-in SQL workflow', file=sys.stderr)
        return 2
    if args.nightly_sequential_engines and not (args.deploy_only and args.nightly and
            not args.tpcds_lemo_once and not args.tpcds_trace):
        print('--nightly-sequential-engines is only for full nightly installation', file=sys.stderr)
        return 2
    if args.nightly_cbo_join_reorder and not (args.deploy_only and args.nightly and
            not args.tpcds_lemo_once and not args.tpcds_trace):
        print('--nightly-cbo-join-reorder is only for full nightly installation', file=sys.stderr)
        return 2
    if args.trace_cbo and not (args.deploy_only and args.tpcds_trace):
        print('--trace-cbo is only for --tpcds-trace installation', file=sys.stderr)
        return 2
    if args.deploy_only and (not (args.nightly or args.tpcds_lemo_once or args.tpcds_trace)
                             or args.nightly_check_tests or os.environ.get('LEMO_TPCDS_REMOTE_CONFIG')):
        print('--deploy-only requires the built-in SQL deployment workflow', file=sys.stderr)
        return 2
    if args.render_lemo_once and not args.spark_baseline:
        if args.nightly or args.tpcds_lemo_once or args.tpcds_trace or args.retain_nightly or args.tests or args.list or args.check_only or args.prepare_only or args.environment_only or args.build_only or args.execute_only:
            print('trace report rendering cannot execute tests or builds', file=sys.stderr)
            return 2
        try:
            target = args.render_lemo_once.resolve()
            if not target.is_relative_to(ROOT / 'runs'):
                raise ValueError('report evidence must belong to this checkout runs/')
            from nightly_remote import extract_evidence
            from nightly_compare import assemble_lemo_once
            from tpcds_trace import render_trace
            config = json.loads((target / 'nightly-config.json').read_text())
            if config.get('mode') != 'lemo-trace':
                raise ValueError('only an existing trace may render without Spark baseline')
            if (target / 'evidence.tar.gz').exists():
                extract_evidence(target / 'evidence.tar.gz', target)
            assemble_lemo_once(target, config, render_preview=False)
            render_trace(target)
            print('Report: ' + str(target / 'nightly.html'))
            print('Existing trace evidence rendered; no SQL executed')
            return 0
        except (OSError, ValueError, KeyError) as error:
            print('Report rendering error: ' + str(error), file=sys.stderr)
            return 2
    if args.render_lemo_once:
        if not args.spark_baseline or args.nightly or args.tpcds_lemo_once or args.tpcds_trace or args.retain_nightly or args.tests or args.list or args.check_only or args.prepare_only or args.environment_only or args.build_only or args.execute_only:
            print('report rendering requires --spark-baseline and cannot execute tests or builds', file=sys.stderr)
            return 2
        from nightly_report import preview_lemo_once
        try:
            target = args.render_lemo_once.resolve()
            if not target.is_relative_to(ROOT / 'runs'):
                raise ValueError('report evidence must belong to this checkout runs/')
            report = preview_lemo_once(target, args.spark_baseline)
            print('Report: ' + str(target / 'nightly.html'))
            print('lemo execution %d/99; oracle %d/99; Spark reused, no SQL executed' % (
                sum(q['lemo']['success'] for q in report['queries']), sum(q['oracle_checks'] is True for q in report['queries'])))
            return 0
        except (OSError, ValueError, KeyError) as error:
            print('Report rendering error: ' + str(error), file=sys.stderr)
            return 2
    if args.nightly_exclusive and (not (args.nightly or args.tpcds_lemo_once or args.tpcds_trace) or os.environ.get('LEMO_TPCDS_REMOTE_CONFIG')):
        print('--nightly-exclusive requires the built-in nightly/single-round/trace workflow', file=sys.stderr)
        return 2
    if args.retain_nightly:
        if args.nightly or args.tpcds_lemo_once or args.tpcds_trace or args.tests or args.list or args.check_only or args.prepare_only:
            print('retain-nightly cannot be combined with execution/selection modes', file=sys.stderr)
            return 2
        from nightly_report import retain
        try:
            retain(ROOT, args.retain_nightly)
            return 0
        except (OSError, ValueError, KeyError) as error:
            print(str(error), file=sys.stderr)
            return 2
    if args.trace_rounds is not None and (not args.tpcds_trace or args.trace_rounds < 1):
        print('--trace-rounds requires --tpcds-trace and a positive count', file=sys.stderr); return 2
    if args.trace_cpu_profile and (not args.tpcds_trace or len(args.tpcds_trace) != 1):
        print('CPU profiling requires exactly one --tpcds-trace query', file=sys.stderr)
        return 2
    if args.trace_runtime_filter and not args.tpcds_trace:
        print('Runtime filter comparison requires --tpcds-trace', file=sys.stderr); return 2
    if args.trace_skip_oracle and not args.tpcds_trace:
        print('--trace-skip-oracle requires --tpcds-trace', file=sys.stderr); return 2
    if args.skip_oracle and not args.tpcds_lemo_once:
        print('--skip-oracle requires --tpcds-lemo-once', file=sys.stderr); return 2
    if args.trace_native_hdfs_results and (not args.tpcds_trace or not args.duckdb_parquet_diagnostics):
        print('HDFS result experiments require --tpcds-trace and --duckdb-parquet-diagnostics', file=sys.stderr); return 2
    if args.trace_hdfs_scan_ranges is not None and (not args.tpcds_trace or not args.duckdb_parquet_diagnostics):
        print('HDFS range experiments require --tpcds-trace and --duckdb-parquet-diagnostics', file=sys.stderr); return 2
    if args.trace_shuffle_parquet and (not args.tpcds_trace or not args.duckdb_parquet_diagnostics):
        print('Shuffle Parquet experiments require --tpcds-trace and --duckdb-parquet-diagnostics', file=sys.stderr); return 2
    if args.trace_shuffle_memory_bytes is not None or args.trace_shuffle_disk_bytes is not None:
        if not args.tpcds_trace or any(value is not None and not 0 <= value <= 2**63-1
                for value in (args.trace_shuffle_memory_bytes, args.trace_shuffle_disk_bytes)):
            print('Shuffle experiment budgets require --tpcds-trace and values 0..INT64_MAX', file=sys.stderr)
            return 2
    if args.tpcds_trace:
        if (len(set(args.tpcds_trace)) != len(args.tpcds_trace) or any(q < 1 or q > 99 for q in args.tpcds_trace)
                or args.nightly or args.tpcds_lemo_once or args.spark_baseline or args.prepare_only
                or args.environment_only or args.build_only or args.execute_only
                or os.environ.get('LEMO_TPCDS_REMOTE_CONFIG')):
            print('trace requires unique query IDs 1..99 and prepared artifacts; cannot combine with nightly, single-round, Spark baseline, builds or external driver', file=sys.stderr)
            return 2
    if args.tpcds_lemo_once and (args.nightly or args.prepare_only or args.environment_only or args.build_only or args.execute_only or os.environ.get('LEMO_TPCDS_REMOTE_CONFIG')):
        print('lemo single-round mode consumes prepared artifacts and cannot be combined with nightly, build or an external driver', file=sys.stderr)
        return 2
    if args.nightly_check_tests:
        if (not args.nightly or args.tpcds_trace or args.tpcds_lemo_once or args.spark_baseline
                or args.tests or args.case or args.rerun_failed or args.prepare_target
                or args.environment_only or args.build_only or args.preflight_only
                or args.prepare_materials_only or args.export_cppgc_package_only
                or os.environ.get('LEMO_TPCDS_REMOTE_CONFIG')):
            print('--nightly-check-tests selects native remote tests; use --prepare-only or --execute-only, without SQL workflows or extra targets', file=sys.stderr)
            return 2
        args.tests = list(args.nightly_check_tests)
    if (args.nightly and not args.nightly_check_tests) or args.tpcds_lemo_once or args.tpcds_trace:
        if args.tests or args.case or args.rerun_failed or args.suite not in ('all', 'e2e'):
            print('nightly owns the full test selection', file=sys.stderr)
            return 2
        args.tests = ['tpcds_remote']
        if not args.list and os.environ.get('LEMO_TPCDS_REMOTE_CONFIG'):
            from nightly_report import read, validate_config
            try:
                validate_config(read(os.environ['LEMO_TPCDS_REMOTE_CONFIG']))
            except (OSError, ValueError, KeyError) as error:
                print('Nightly configuration error: ' + str(error), file=sys.stderr)
                return 2
        if args.nightly:
            os.environ['LEMO_NIGHTLY_PREVIEW'] = '1'
    signal.signal(signal.SIGTERM, lambda *_: (_ for _ in ()).throw(KeyboardInterrupt()))
    try:
        return Runner(ROOT, args).run()
    except (EnvironmentError, build_cache.BuildCacheError, OSError, ValueError, RuntimeError, KeyError, subprocess.SubprocessError) as error:
        print('Environment/selection error: ' + str(error), file=sys.stderr)
        return 2
    except KeyboardInterrupt:
        print('Interrupted; only this runner\'s process group was stopped', file=sys.stderr)
        return 130


def main(argv=None):
    args = parser().parse_args(argv)
    previous = {name: os.environ.get(name) for name in ('LEMO_DOWNLOADS_DIR','CXX')}
    if args.standalone_host:
        compiler=args.metadata_compiler or os.environ.get('CXX') or ('/opt/homebrew/opt/llvm/bin/clang++'
            if Path('/opt/homebrew/opt/llvm/bin/clang++').exists() else 'clang++')
        executable=shutil.which(compiler)
        args.metadata_compiler=str(Path(executable).absolute()) if executable else compiler
        os.environ['CXX']=args.metadata_compiler
        if args.build_dir==Path('build/test-runner'):
            args.build_dir=Path('build/standalone-host')
    local_override = args.downloads_dir and not (args.nightly or args.tpcds_lemo_once or args.tpcds_trace)
    if local_override:
        os.environ['LEMO_DOWNLOADS_DIR'] = str(args.downloads_dir.expanduser().resolve())
    try:
        return _main(args)
    finally:
        if local_override or args.standalone_host:
            for name, value in previous.items():
                if value is None:
                    os.environ.pop(name, None)
                else:
                    os.environ[name] = value


if __name__ == '__main__':
    sys.exit(main())
