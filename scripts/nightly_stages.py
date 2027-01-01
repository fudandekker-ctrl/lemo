"""Build/package, install/deploy and test using the existing nightly owners.

Installation hands off the existing resource reservation with the live containers.
Testing consumes that reservation; it never builds, installs or admits a new run.
"""
from contextlib import contextmanager
from copy import copy
from datetime import datetime, timezone
import fcntl
import hashlib
import inspect
import json
import re
from pathlib import Path
import shutil
import uuid

from nightly_remote import (Deployment, Progress, ResourceLease, build_parallelism,
                            make_config, prepared_input, read, site_config, snapshot_build_source, write)


def options(args):
    site = site_config(args.nightly_site)
    if args.tpcds_trace and site.get('object_source'):
        site.pop('hdfs_dataset', None)
    if args.worker_count is not None:
        # Preserve each Worker's configured CPU width; allocation remains dynamic.
        groups = site['resources']['worker_cpus']
        site['resources']['worker_cpus'] = [groups[i % len(groups)] for i in range(args.worker_count)]
        site['ports'] = {key: value for key, value in site['ports'].items() if not re.fullmatch(r'worker\d+', key)}
        for i in range(args.worker_count):
            site['ports'][f'worker{i}'] = 31000 + i
    if args.compiler_cache != 'auto':
        site['compiler_cache'] = args.compiler_cache == 'ccache'
    for key in ('dependency_cache', 'cppgc_dependency_cache', 'metadata_dependency_cache'):
        value = getattr(args, key)
        if value:
            if not re.fullmatch(r'/[A-Za-z0-9_./-]+', str(value)) or '..' in value.parts:
                raise ValueError(key + ' must be an absolute remote path')
            site[key] = str(value)
    if args.downloads_dir:
        site['downloads_dir'] = str(args.downloads_dir)
        if not re.fullmatch(r'/[A-Za-z0-9_./-]+', site['downloads_dir']) or '..' in Path(site['downloads_dir']).parts:
            raise ValueError('downloads-dir must be an absolute remote path')
    return site


def new_directory(root):
    run_id = datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%Sz').lower() + '-' + uuid.uuid4().hex[:8]
    directory = root / 'runs/nightly' / run_id
    directory.mkdir(parents=True, exist_ok=False)
    return run_id, directory


def initialize_downloads(root, site, remote, directory):
    """One-time operator action. Never merge, update, or replace an existing directory."""
    import tarfile
    import tempfile
    from repository_downloads import configured_directory, manifest, sha256, verify

    target = site['remote_parent'] + '/lemo-downloads'
    if site['downloads_dir'] != target or configured_directory():
        raise ValueError('initialization requires the default remote path and checkout downloads')
    remote.run(['sh', '-c', 'test ! -e "$1" && test ! -L "$1" || { echo "materials already exist" >&2; exit 1; }',
                'init-downloads', target])
    receipt = verify(root)
    materials = root / 'downloads'
    checksums = {str(Path(item['path']).relative_to('downloads')): item['sha256']
                 for item in manifest(root)['files']}
    for name in ('manifest.json', 'README.md', 'python/requirements-cp312.txt'):
        checksums[name] = sha256(materials / name)
    with tempfile.TemporaryDirectory(dir=directory) as temp:
        archive = Path(temp) / 'materials.tar'
        with tarfile.open(archive, 'w') as bundle:
            for name in checksums:
                path = materials / name
                if (not re.fullmatch('[A-Za-z0-9_./+-]+', name) or not path.is_file() or
                        '..' in Path(name).parts or path.resolve() != path):
                    raise ValueError('invalid material path: ' + name)
                bundle.add(path, arcname=name, recursive=False)
        staging = remote.run(['mktemp', '-d', target + '.XXXXXXXXXX']).strip()
        if not re.fullmatch(re.escape(target) + r'\.[A-Za-z0-9]{10}', staging):
            raise ValueError('invalid materials staging directory')
        try:
            remote.upload(archive, staging + '/materials.tar')
            source = staging + '/downloads'
            remote.run(['mkdir', source])
            remote.run(['tar', '-xf', staging + '/materials.tar', '-C', source], timeout=600)
            remote.run(['sha256sum', '-c', '-'], timeout=600,
                       input=''.join(sha + '  ' + source + '/' + name + '\n' for name, sha in checksums.items()))
            # GNU mv -n can succeed without moving anything. Check that our source disappeared.
            remote.run(['mv', '-nT', '--', source, target])
            remote.run(['test', '!', '-e', source])
            write(directory / 'downloads-initialized.json',
                  dict(receipt, directory=target, manifest_sha256=checksums['manifest.json']))
        finally:
            remote.run(['rm', '-r', '--', staging], timeout=300)


def run_pipeline(root, args):
    """Convenience entry. Keep all stage checks and the usual finally cleanup."""
    stages = copy(args)
    if not args.nightly_prepared:
        build = copy(args)
        build.nightly, build.prepare_only, build.deploy_only = True, True, False
        build.tpcds_trace, build.tpcds_lemo_once = None, False
        stages.nightly_prepared = build_package(root, build)
    stages.nightly_deployment = install_deploy(root, stages)
    stages.deploy_only = False
    try:
        return test_deployment(root, stages)
    except BaseException:
        # Validation can fail before test_deployment takes over the lease.
        # Only the combined entry owns the otherwise unconsumed installation.
        directory = stages.nightly_deployment
        try:
            if read(directory / 'deployment.json')['status'] == 'installed':
                from run_tests import parser
                cleanup = parser().parse_args(['--nightly', '--cleanup-deployment',
                                               '--nightly-deployment', str(directory)])
                test_deployment(root, cleanup)
        except Exception as error:
            print(f'Cleanup failed for {directory}: {error}', flush=True)
        raise


def build_package(root, args):
    site = options(args)
    run_id, directory = new_directory(root)
    deployment = Deployment(site, directory, run_id)
    lease = ResourceLease(deployment.remote, site, root, run_id, True, True, args.nightly_exclusive)
    with Progress(directory) as progress:
        deployment.progress = progress
        try:
            progress.update('编译打包：申请构建资源')
            deployment.site = lease.acquire(progress)
            write(directory / 'resource-allocation.json', deployment.site['_allocation'])
            config = {'phase': 'package', 'source_sha256': snapshot_build_source(root, directory, deployment.remote, deployment.site),
                      'build_type': args.build_type,
                      'optimization': args.optimization,
                      'dependency_reuse': args.dependency_reuse, 'prepare_timeout': args.prepare_timeout,
                      'duckdb_parquet_diagnostics': args.duckdb_parquet_diagnostics,
                      'build_keep_going': args.build_keep_going}
            write(directory / 'nightly-config.json', config)
            if args.initialize_downloads:
                progress.update('编译打包：首次核验并放置固定材料')
                initialize_downloads(root, site, deployment.remote, directory)
            progress.update('编译打包：核验构建挂载并同步源码')
            deployment.prepare(root, config, build_parallelism(site, args.build_jobs), {})
            write(directory / 'package.json', {'version': 1, 'host': site['host'],
                                             'remote': deployment.base, 'config': config})
        except BaseException as error:
            progress.update('编译打包失败：' + str(error), terminal=True)
            raise
        finally:
            cleanup_ok = deployment.cleanup()
            lease.close()
        if not cleanup_ok:
            progress.update('编译打包失败：构建容器清理失败，详见 cleanup.json', terminal=True)
            raise RuntimeError('build container cleanup failed; see cleanup.json')
        progress.update('基础包已完成；未部署、未执行 SQL', terminal=True)
        write(directory / 'state.json', {'status': 'prepared', 'phase': 'package',
                                        'remote': deployment.base, 'host': site['host'], 'sql_executed': False})
        write(root / 'runs/nightly/prepared.json', {'directory': str(directory)})
    print('Package: ' + str(directory), flush=True)
    return directory


def workload_config(root, site, directory, run_id, package, args, facts):
    if args.tpcds_lemo_once or args.tpcds_trace:
        site = dict(site, nightly_query_timeout_seconds=300)
    config = make_config(root, site, directory, run_id,
                         read(package / 'nightly-config.json')['source_sha256'], facts,
                         frontend='pg' if args.tpcds_trace else 'duckdb')
    if args.tpcds_lemo_once:
        if not args.spark_baseline:
            raise ValueError('single-round testing requires --spark-baseline; Spark will not be restarted')
        config.update(mode='lemo-single-round', engines=['lemo'], rounds=[0],
                      spark_baseline=str(args.spark_baseline.resolve()))
        config['nightly']['procedure'][2] = 'Lemo R0 only, no warmup; historical Spark R1–R3'
        config['skip_oracle'] = args.skip_oracle
        for suffix in ('build_image_difference', 'cpu_affinity_difference'):
            key = 'spark_baseline_allow_' + suffix
            config[key] = site.get(key, False)
    if args.tpcds_trace:
        config.update(mode='lemo-trace', engines=['lemo'], rounds=list(range(args.trace_rounds or 1)), queries=args.tpcds_trace, trace=True)
        config['cpu_profile'] = args.trace_cpu_profile
        config['shuffle_output_budgets'] = {
            key: value for key, value in [('memory', args.trace_shuffle_memory_bytes),
                                         ('disk', args.trace_shuffle_disk_bytes)] if value is not None}
        config['trace_skip_oracle'] = args.trace_skip_oracle
        if args.trace_runtime_filter:
            config['runtime_filter'] = args.trace_runtime_filter
        if args.trace_shuffle_parquet:
            config['parquet_experiment'] = args.trace_shuffle_parquet
        config['nightly']['procedure'] = [
            'selected SF10 SQL trace on lemo: %d consecutive rounds in one session; no Spark workload or nightly archive' % len(config['rounds']),
            'fixed read-only data and SQL pins; installed package; startup excluded from SQL timing',
            'AQE on' if not args.trace_runtime_filter else 'AQE off; runtime-filter=' + args.trace_runtime_filter,
            'DuckDB oracle skipped; result comparison not verified' if args.trace_skip_oracle else
            'DuckDB 2.0.0 same-file oracle; exact numeric and duplicate-sensitive comparison']
        if args.trace_cbo:
            config['trace_cbo'] = args.trace_cbo
            config['nightly']['series'] += '-trace-cbo-' + args.trace_cbo
            config['nightly']['procedure'].append('Master base CBO ' + args.trace_cbo)
    if args.nightly_sequential_engines:
        config['sequential_engines'] = True
        config['nightly']['sequential_engines'] = True
        config['nightly']['series'] += '-sequential-lemo-spark'
        config['nightly']['procedure'][2] = 'Lemo R0–R3 then Spark R0–R3 after Lemo shutdown; R0 warmup; no cache clearing'
    if args.nightly_cbo_join_reorder:
        reorder = args.nightly_cbo_join_reorder
        config['cbo_join_reorder'] = reorder
        config['nightly']['series'] += '-cbo-join-reorder-' + reorder
        config['nightly']['procedure'].append('lemo CBO on, AQE on, cost-based join reorder ' + reorder)
    config['nightly']['resources']['allocation'] = site['_allocation']
    package_config = read(package / 'nightly-config.json')
    config['nightly']['environment']['images'] = dict(site['images'],
        build=read(package / 'build-workspace.json')['image'])
    config['duckdb_parquet_diagnostics'] = package_config.get('duckdb_parquet_diagnostics', False)
    build_config = {key: package_config.get(key) for key in ('build_type', 'optimization')}
    config['nightly']['build_configuration'] = build_config
    if build_config['build_type'] != 'Release' or build_config['optimization'] is not None:
        config['nightly']['series'] += '-' + str(build_config['build_type']) + '-' + str(build_config['optimization'] or 'default')
    if args.duckdb_parquet_diagnostics and not config['duckdb_parquet_diagnostics']:
        raise ValueError('diagnostic trace requires a diagnostic package')
    if args.tpcds_trace and config['duckdb_parquet_diagnostics'] and site.get('hdfs_dataset') and not site.get('object_source'):
        config['hdfs_scan_ranges'] = args.trace_hdfs_scan_ranges or 1
        if args.trace_native_hdfs_results:
            config['native_hdfs_results'] = True
    elif args.trace_native_hdfs_results:
        raise ValueError('HDFS result experiments require a diagnostic trace on the native HDFS dataset')
    elif args.trace_hdfs_scan_ranges is not None:
        raise ValueError('HDFS range experiments require a diagnostic trace on the native HDFS dataset')
    config['nightly']['environment']['topology'] = 'single host, %d Workers%s' % (
        len(site['resources']['worker_cpus']), '' if config.get('mode') else ', two Spark Executors')
    return config


def verify_package(remote, package, base):
    from nightly_readiness import relative_file
    release = read(package / 'release-manifest.json')['files']
    expected = {base + '/release/' + relative_file(name): checksum for name, checksum in release.items()}
    expected[base + '/full-runner.jar'] = read(package / 'prepared-artifacts.json')['spark_jar_sha256']
    source = read(package / 'source-manifest.json')
    expected.update({base + '/source/' + relative_file(name): checksum for name, checksum in source.items()
                     if name.startswith('scripts/') or
                     (name.startswith('modules/') and name.endswith(('.py', '.json')))})
    # Verify the actual deployed bytes once, inside installation.
    remote.run(['sha256sum', '-c', '-'],
               input=''.join(checksum + '  ' + name + '\n' for name, checksum in expected.items()), timeout=600)


def update_deployment(root, args):
    from nightly.trace_update import replace_package
    directory = args.update_deployment.resolve()
    if directory.parent != root / 'runs/nightly':
        raise ValueError('deployment must belong to this checkout runs/nightly')
    with deployment_lock(directory):
        saved = read(directory / 'deployment.json')
        config = read(directory / 'nightly-config.json')
        if (saved.get('status') != 'installed' or saved['root'] != str(root)
                or directory.name != saved['run_id'] or not re.fullmatch(r'[a-zA-Z0-9_-]+', directory.name)
                or config.get('mode') != 'lemo-trace' or config.get('reusable_trace') is not True):
            raise ValueError('update requires an installed reusable trace in this checkout')
        package, state = prepared_input(root, args.nightly_prepared)
        site = saved['site']
        deployment = Deployment(site, directory, directory.name)
        lease = ResourceLease(deployment.remote, site, root, directory.name, False, True, saved['request']['exclusive'])
        lease.request = dict(saved['request'], resume=True)
        acquired = False
        with Progress(directory) as progress:
            try:
                progress.update('原地换包：核验新包、原部署配置与托管表')
                deployment.site = lease.acquire(progress)
                acquired = True
                count = replace_package(root, deployment, saved, config, package.resolve(), state, progress)
            except BaseException as error:
                progress.update('原地换包失败：' + str(error), terminal=True)
                raise
            finally:
                lease.close(handoff=acquired)
            progress.update(f'换包完成，{count} 张托管表元数据与快照一致，未重新导入', terminal=True)
    print('Deployment: ' + str(directory), flush=True)
    return directory


def install_deploy(root, args):
    if getattr(args, 'update_deployment', None):
        return update_deployment(root, args)
    site = options(args)
    package, state = prepared_input(root, args.nightly_prepared)
    if state['host'] != site['host']:
        raise ValueError('package belongs to another host')
    run_id, directory = new_directory(root)
    deployment = Deployment(site, directory, run_id)
    lease = ResourceLease(deployment.remote, site, root, run_id, False,
                          bool(args.tpcds_lemo_once or args.tpcds_trace), args.nightly_exclusive,
                          sequential=args.nightly_sequential_engines)
    if args.reuse_deployment and not args.trace_skip_oracle:
        # The timed workload is idle, but its memory is still reserved.
        lease.request['memory'] += 48 * 1024**3
    installed = False
    with Progress(directory) as progress:
        deployment.progress = progress
        try:
            progress.update('安装部署：申请运行资源并准备环境')
            site = deployment.site = lease.acquire(progress)
            write(directory / 'resource-allocation.json', site['_allocation'])
            # Full environment/data checks belong to installation, never to a
            # separately invoked precheck or the test stage.
            from nightly_remote import preflight
            verify_package(deployment.remote, package, state['remote'])
            deployment.prepared_base = state['remote']
            facts = preflight(site, args, deployment)
            if args.trace_cpu_profile:
                deployment.remote.run(['perf', '--version'])
            base = deployment.base
            remote = deployment.remote
            remote.run(['mkdir', base])
            remote.run(['mkdir', *[base + '/' + name for name in (
                'source', 'release', 'logs', 'results', 'results/telemetry', 'spark-results',
                'oracle', 'classes', 'events', 'conf', 'worker', 'spark-local', 'spark-work')]])
            remote.run(['cp', state['remote'] + '/full-runner.jar', base + '/full-runner.jar'])
            remote.run(['chmod', '777', base, *[base + '/' + name for name in ('results', 'results/telemetry', 'logs', 'worker')]])
            shutil.copyfile(package / 'source-manifest.json', directory / 'source-manifest.json')
            config = workload_config(root, site, directory, run_id, package, args, facts)
            if args.reuse_deployment:
                config['reusable_trace'] = True
                config['nightly']['procedure'].append('persistent trace session; explicit cleanup')
            write(directory / 'nightly-config.json', config)
            run = {'run_id': run_id, 'master_endpoint': site['host'] + ':' + str(site['ports']['master']),
                   'manifest': read(root / 'scripts/nightly/dataset.json'),
                   'oracle_module_sha256': site['oracle_module_sha256'], 'rounds': config['rounds'],
                   'query_timeout_seconds': config['query_timeout_seconds'],
                   'queries': config['queries'], 'trace': bool(args.tpcds_trace),
                   'frontend': config['nightly']['frontend'],
                   'cpu_profile': bool(args.trace_cpu_profile),
                   'worker_count': len(site['resources']['worker_cpus'])}
            if args.reuse_deployment:
                run['reusable_trace'] = True
            if site.get('hdfs_dataset'):
                from urllib.parse import urlsplit
                run['spark_parquet_prefix'] = 'hdfs://' + facts['hdfs_rpc_endpoint'] + urlsplit(site['hdfs_dataset']['prefix']).path
            write(directory / 'run.json', run)
            remote.upload(directory / 'run.json', base + '/run.json')
            runtime = deployment.install(config)
            verify_services(deployment, config, runtime)
            write(directory / 'deployment.json', {'version': 1, 'status': 'installed', 'root': str(root),
                  'run_id': run_id, 'site': site, 'package': str(package), 'prepared_base': state['remote'],
                  'runtime': runtime, 'owned': deployment.owned, 'request': lease.request})
            lease.close(handoff=True)
            installed = True
            progress.update('安装部署完成；服务已就绪，等待执行测试', terminal=True)
        except BaseException as error:
            progress.update('安装部署失败：' + str(error), terminal=True)
            raise
        finally:
            if not installed:
                deployment.cleanup()
                lease.close()
                record = directory / 'deployment.json'
                if record.exists():
                    failed = read(record)
                    failed['status'] = 'install-failed'
                    write(record, failed)
    print('Deployment: ' + str(directory), flush=True)
    return directory


@contextmanager
def deployment_lock(directory):
    with (directory / 'deployment.lock').open('a') as handle:
        try:
            fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            raise ValueError('another command is using this deployment') from None
        yield


def verify_services(deployment, config, runtime):
    pending = runtime.get('pending_spark')
    if bool(pending) != bool(config.get('sequential_engines')):
        raise ValueError('installed Spark lifecycle differs from workload')
    deferred = pending['containers'] if pending else []
    if pending and (len(set(deferred)) != 2 or set(deferred) & set(runtime['workload']) or
                    set(deferred + runtime['workload']) != set(deployment.owned)):
        raise ValueError('invalid sequential engine ownership')
    for name in deployment.owned:
        state = read_container(deployment, name)['State']
        if name in deferred:
            if state.get('Status') != 'created' or state['Running']:
                raise RuntimeError('Spark must remain stopped before its turn: ' + name)
        elif not state['Running']:
            raise RuntimeError('deployed service is no longer running: ' + name)


def read_container(deployment, name):
    import json
    if not name.startswith('lemo-nightly-' + deployment.run_id + '-'):
        raise ValueError('container does not belong to this deployment')
    info = json.loads(deployment.docker('inspect', name))[0]
    if info['Config']['Labels'].get('lemo.nightly') != deployment.run_id:
        raise ValueError('container ownership label differs')
    return info


def cleanup_build(root, args, directory):
    """Retry only an owned, abandoned and idle package container's cleanup."""
    from nightly_remote import resource_helper
    from nightly_resources import identity
    allocation = read(directory / 'resource-allocation.json')
    config = read(directory / 'nightly-config.json')
    run_id = directory.name
    if (not re.fullmatch(r'[a-zA-Z0-9_-]+', run_id) or config.get('phase') != 'package'
            or allocation.get('run_id') != run_id
            or allocation.get('build_key') != hashlib.sha256(str(root).encode()).hexdigest()):
        raise ValueError('build cleanup belongs to another checkout or phase')
    site = site_config(args.nightly_site)
    if any(allocation.get(key) != site[key] for key in ('host', 'remote_parent')):
        raise ValueError('build cleanup site differs from recorded allocation')
    names = read(directory / 'owned.json')
    if names != ['lemo-nightly-' + run_id + '-build']:
        raise ValueError('build cleanup requires its one exact owned container')
    deployment = Deployment(site, directory, run_id)
    deployment.owned = names
    probe = ('import os, sys, json\nfrom pathlib import Path\n' + inspect.getsource(identity)
             + '\nr=json.loads(sys.argv[1]); print("active" if identity(r["pid"]) == r["process_identity"] else "inactive")\n')
    owner = deployment.remote.run(resource_helper(site, probe, allocation), timeout=30).strip()
    if owner != 'inactive':
        raise RuntimeError('build resource owner is still active; refusing cleanup')
    # Inspect through the existing exact-name/label guard. A stopped or absent
    # container is also safe; Docker/SSH uncertainty is never treated as absence.
    present = deployment.docker('ps', '-a', '--filter', 'name=^/' + names[0] + '$', '--format', '{{.Names}}').splitlines()
    if present:
        info = read_container(deployment, names[0])
        if info['State']['Running']:
            processes = deployment.docker('top', names[0], '-eo', 'pid,ppid,args').splitlines()[1:]
            if len(processes) != 1 or processes[0].split(None, 2)[-1] != 'sleep infinity':
                raise RuntimeError('build container has active work; refusing cleanup')
    cleanup_directory = directory / ('build-cleanup-' + uuid.uuid4().hex[:8])
    cleanup_directory.mkdir()
    deployment.directory = cleanup_directory
    with Progress(cleanup_directory) as progress:
        progress.update('清理已失去资源 owner 的空闲构建容器')
        if not deployment.cleanup():
            progress.update('构建清理失败；资源状态仍未确认', terminal=True)
            raise RuntimeError('build cleanup failed; see cleanup.json')
        progress.update('构建容器已清理；未执行 SQL', terminal=True)
    # Registry reconciliation remains owned by nightly_resources.prune.
    write(directory / 'build-cleanup.json', {'status': 'complete', 'run_id': run_id, 'sql_executed': False,
          'report': str(cleanup_directory / 'nightly.html')})
    return directory


def trace_output(root, directory, config, queries):
    token, output = new_directory(root)
    config.update(output=str(output.relative_to(root)), queries=queries, submission=token)
    run = read(directory / 'run.json')
    run['queries'] = queries
    write(output / 'run.json', run)
    write(output / 'nightly-config.json', config)
    for filename in ('source-manifest.json', 'resource-allocation.json'):
        shutil.copyfile(directory / filename, output / filename)
    return output


def test_deployment(root, args):
    if not args.nightly_deployment:
        raise ValueError('No installed environment; run scripts/install_deploy.py first, then pass --nightly-deployment')
    directory = args.nightly_deployment.resolve()
    if not directory.is_relative_to(root / 'runs/nightly'):
        raise ValueError('deployment must belong to this checkout runs/nightly')
    with deployment_lock(directory):
        if args.cleanup_deployment and not (directory / 'deployment.json').exists():
            return cleanup_build(root, args, directory)
        saved = read(directory / 'deployment.json')
        cleanup_retry = args.cleanup_deployment and saved.get('status') in ('cleanup-failed', 'submitted', 'updating')
        if saved.get('root') != str(root) or (saved.get('status') != 'installed' and not cleanup_retry):
            raise ValueError('deployment belongs to another checkout or has already been consumed')
        site, run_id = saved['site'], saved['run_id']
        if not re.fullmatch(r'[a-zA-Z0-9_-]+', run_id) or directory.name != run_id:
            raise ValueError('invalid deployment identity')
        deployment = Deployment(site, directory, run_id)
        deployment.prepared_base = saved['prepared_base']
        deployment.owned, deployment.runtime = saved['owned'], saved['runtime']
        config = read(directory / 'nightly-config.json')
        deployment.trace = config.get('mode') == 'lemo-trace'
        reusable = deployment.trace and config.get('reusable_trace') is True
        if not args.cleanup_deployment:
            expected_mode = ('lemo-trace' if args.tpcds_trace else
                             'lemo-single-round' if args.tpcds_lemo_once else None)
            if config.get('mode') != expected_mode:
                raise ValueError('test mode differs from the installed workload; select the matching nightly/single-round/trace mode')
        if args.trace_cpu_profile and not config.get('cpu_profile'):
            raise ValueError('CPU profiling must be selected during installation')
        if args.worker_count is not None and args.worker_count != len(site['resources']['worker_cpus']):
            raise ValueError('worker-count is fixed by installation')
        if args.spark_baseline and str(args.spark_baseline.resolve()) != config.get('spark_baseline'):
            raise ValueError('Spark baseline differs from the installed workload')
        if args.trace_rounds is not None and list(range(args.trace_rounds)) != config.get('rounds'):
            raise ValueError('trace rounds are fixed by installation')
        if args.tpcds_trace and not reusable and args.tpcds_trace != config.get('queries'):
            raise ValueError('trace selection differs from the installed workload')
        if config.get('cpu_profile') and args.tpcds_trace and len(args.tpcds_trace) != 1:
            raise ValueError('installed CPU profile requires one trace query')
        if args.tpcds_lemo_once and config.get('mode') != 'lemo-single-round':
            raise ValueError('installed workload is not single-round')
        if args.trace_runtime_filter and args.trace_runtime_filter != config.get('runtime_filter'):
            raise ValueError('runtime-filter is fixed by installation')
        if args.trace_shuffle_parquet and args.trace_shuffle_parquet != config.get('parquet_experiment'):
            raise ValueError('Parquet experiment is fixed by installation')
        if args.trace_hdfs_scan_ranges is not None and args.trace_hdfs_scan_ranges != config.get('hdfs_scan_ranges'):
            raise ValueError('HDFS scan ranges are fixed by installation')
        if args.trace_native_hdfs_results and not config.get('native_hdfs_results'):
            raise ValueError('HDFS result backend is fixed by installation')
        for key, value in (('memory', args.trace_shuffle_memory_bytes), ('disk', args.trace_shuffle_disk_bytes)):
            if value is not None and value != config.get('shuffle_output_budgets', {}).get(key):
                raise ValueError('Shuffle budgets are fixed by installation')
        if args.trace_skip_oracle and not config.get('trace_skip_oracle'):
            raise ValueError('oracle selection is fixed by installation')
        if args.skip_oracle and not config.get('skip_oracle'):
            raise ValueError('oracle selection is fixed by installation')
        if args.nightly_exclusive and not saved['request']['exclusive']:
            raise ValueError('exclusive mode is fixed by installation')
        lease = ResourceLease(deployment.remote, site, root, run_id, False,
                              config.get('mode') in ('lemo-single-round', 'lemo-trace'),
                              saved['request']['exclusive'])
        lease.request = dict(saved['request'], resume=True)
        submit = reusable and not args.cleanup_deployment
        output = trace_output(root, directory, config, args.tpcds_trace) if submit else directory
        deployment.directory = output
        acquired = retained = False
        with Progress(output) as progress:
            deployment.progress = progress
            try:
                deployment.site = lease.acquire(progress)
                acquired = True
                saved['status'] = 'testing'
                write(directory / 'deployment.json', saved)
                progress.update('执行测试；不编译、不部署、不单独预检')
                if not args.cleanup_deployment:
                    verify_services(deployment, config, deployment.runtime)
                if args.cleanup_deployment:
                    saved['status'] = 'released'
                elif config.get('mode') == 'lemo-trace':
                    from nightly.resource_sampling import ResourceSampling
                    with ResourceSampling(site, output):
                        if submit:
                            deployment.submit_trace(config)
                        else:
                            deployment.execute(config)
                else:
                    deployment.execute(config)
                if (submit or args.submit_only) and not args.cleanup_deployment:
                    saved['status'] = 'installed' if submit else 'submitted'
                    if submit:
                        saved['last_submission'] = output.name
                    elif deployment.trace:
                        for name in deployment.owned:
                            (output / (name + '.log')).write_text(deployment.docker('logs', name))
                    retained = True
                elif not args.cleanup_deployment:
                    saved['status'] = 'complete'
                progress.update('部署已释放；未执行 SQL' if args.cleanup_deployment else
                                '测试完成，部署已保留，可继续提交' if submit else
                                '测试完成，等待显式清理' if retained else
                                '测试完成；请查看逐 SQL 结果，未归档', terminal=True)
            except BaseException as error:
                if acquired:
                    retained = False
                    saved['status'] = 'failed'
                progress.update('测试失败：' + str(error), terminal=True)
                raise
            finally:
                try:
                    if acquired:
                        if not retained:
                            saved['cleanup_ok'] = deployment.cleanup()
                            if not saved['cleanup_ok']:
                                saved['status'] = 'cleanup-failed'
                                progress.update('测试已结束，但容器清理失败；详见 cleanup.json', terminal=True)
                        write(directory / 'deployment.json', saved)
                finally:
                    if acquired and (retained or not saved.get('cleanup_ok')):
                        lease.close(handoff=True)
                    else:
                        lease.close()
        if config.get('mode') == 'lemo-trace' and not args.cleanup_deployment:
            from tpcds_trace import render_trace
            render_trace(output)
        if retained:
            print('Deployment: ' + str(directory), flush=True)
        print('Report: ' + str(output / 'nightly.html'), flush=True)
        if not retained and not saved.get('cleanup_ok'):
            raise RuntimeError('test containers could not be cleaned; see cleanup.json')
    return output
