"""Registered remote native tests: prepare once, then execute the ready build.

Called only by run_tests.py. Reuses nightly's admission, workspace ownership,
source synchronization and container cleanup; no SQL dataset or release package.
"""
from datetime import datetime, timezone
import fcntl
import hashlib
import inspect
import json
from pathlib import Path
import shlex
import subprocess
import time
import uuid

from nightly_remote import (Deployment, Progress, Remote, ResourceLease,
                            compiler_cache_settings, snapshot, sync_build_source,
                            site_config)
from nightly_report import read, write
from nightly_readiness import metadata, require_unchanged, relative_file
from run_tests import source_fingerprint


def workspace_path(root, site):
    return (site['remote_parent'] + '/cspark-nightly-build-' + site['images']['build'].split(':')[1]
            + '-' + hashlib.sha256(str(Path(root).resolve()).encode()).hexdigest()[:16])


def signature(root, args, site):
    return {'version': 1, 'root': str(Path(root).resolve()), 'host': site['host'],
            'image': site['images']['build'], 'source_sha256': source_fingerprint(root),
            'build_type': args.build_type, 'optimization': getattr(args, 'optimization', None), 'jobs': args.jobs,
            'options': {key: getattr(args, key) for key in ('debug_link_mode', 'compiler_cache', 'with_hdfspp', 'with_cppgc')},
            'site_inputs': {k: site.get(k) for k in ('downloads_dir', 'dependencies', 'grpc_archives',
                'pg_archive', 'duckdb_root', 'grpc_prefix', 'grpc_install', 'hdfspp_root',
                'hdfspp_archive_cache', 'dependency_cache', 'cppgc_dependency_cache', 'compiler_cache')}}


def require_ready(saved, expected, names):
    if not saved or saved.get('signature') != expected or not set(names) <= set(saved.get('tests', [])):
        raise ValueError('Remote tests are not prepared for these inputs/targets; run the same selection with --prepare-only. Check/execution never compiles.')


def prepared_files(remote, workspace, artifacts):
    manifest = remote_json(remote, workspace + '/source-manifest.json')
    paths = [workspace + '/source/' + relative_file(name) for name in manifest]
    for name in artifacts:
        if not name.startswith('/work/source/'):
            raise ValueError('Unexpected native artifact location: ' + name)
        paths.append(workspace + '/source/' + relative_file(name[len('/work/source/'):]))
    return metadata(remote, paths)


def verify_ready(remote, workspace, expected, names):
    saved = remote_json(remote, workspace + '/native-tests-ready.json')
    require_ready(saved, expected, names)
    require_unchanged(saved['files'], prepared_files(remote, workspace, saved['artifacts']))


def remote_json(remote, path):
    # Missing metadata is a cold workspace; malformed metadata is not silently trusted.
    value = remote.run(['sh', '-c', 'if test -f "$1"; then cat "$1"; fi', 'native-tests', path])
    return json.loads(value) if value.strip() else {}


class NativeTests(Deployment):
    def setup(self, root, args, site, names, preparing, directory):
        workspace = workspace_path(root, site)
        marker = json.dumps({'owner': 'cspark-nightly-build', 'version': 1})
        if preparing:
            setup = ('if mkdir ' + shlex.quote(workspace) + '; then printf %s ' + shlex.quote(marker)
                     + ' > ' + shlex.quote(workspace + '/nightly-build-owner.json')
                     + '; else test ! -L ' + shlex.quote(workspace) + ' && test "$(cat '
                     + shlex.quote(workspace + '/nightly-build-owner.json') + ')" = '
                     + shlex.quote(marker) + ' || exit 1; fi; mkdir -p ' + shlex.quote(workspace + '/source'))
            self.remote.run(['sh', '-c', setup])
        else:
            self.remote.run(['sh', '-c', 'test ! -L "$1" && test "$(cat "$1/nightly-build-owner.json")" = "$2"',
                             'native-tests', workspace, marker])
        self.remote.run(['mkdir', self.base])
        mounts = [(self.base, '/work', False), (self.base, '/snapshot', True), (workspace, '/build-cache', False),
                  (workspace + '/source', '/work/source', False),
                  (site['downloads_dir'], '/downloads', True), (site['pg_archive'], '/pg-source.tar.bz2', True)]
        for key, target, default in [('dependency_cache', '/native-cache', '/cspark-native-packages-v1'),
                                     ('cppgc_dependency_cache', '/cppgc-cache', '/cspark-cppgc-packages-v1')]:
            path = site.get(key, site['remote_parent'] + default)
            self.remote.run(['mkdir', '-p', path])
            mounts.append((path, target, False))
        configured = [(site.get(k), target, True) for k, target in (
            ('dependencies', '/deps'), ('grpc_archives', '/grpc-cache'), ('duckdb_root', '/duckdb-install'),
            ('hdfspp_root', '/hdfspp-install'), ('hdfspp_archive_cache', '/hdfspp-archives'))]
        configured.append((site.get('grpc_prefix') or site.get('grpc_install'), '/grpc-install', True))
        configured = [m for m in configured if m[0]]
        available = set(self.remote.run(['sh', '-c',
            'for path do if test -d "$path"; then printf "%s\\n" "$path"; fi; done',
            'native-tests', *(m[0] for m in configured)]).splitlines())
        mounts += [m for m in configured if m[0] in available]
        cache = compiler_cache_settings(site)
        if cache:
            self.remote.run(['mkdir', '-p', cache['root']]); mounts.append(cache['mount'])
        build = self.launch('native-tests', site['images']['build'], ['sleep', 'infinity'],
                            site['_build_cpu_affinity'], site['build_memory'], mounts,
                            env={**(cache['environment'] if cache else {}), 'CSPARK_DOWNLOADS_DIR': '/downloads'})
        if preparing:
            previous = remote_json(self.remote, workspace + '/source-manifest.json')
            head = subprocess.check_output(['git', 'rev-parse', 'HEAD'], cwd=root, text=True).strip()
            remote_head = self.remote.run(['git', '-C', workspace + '/source', 'rev-parse', 'HEAD'], check=False).strip()
            self.remote.run(['rm', '-f', workspace + '/native-tests-ready.json'])
            source_sha = snapshot(root, directory, previous=previous, include_bundle=head != remote_head)
            self.remote.run(['mkdir', '-p', self.base + '/source'])
            for name in ['source.tar.gz', 'source-manifest.json']:
                self.remote.upload(directory / name, self.base + '/' + name)
            self.remote.run(['tar', '-xzf', self.base + '/source.tar.gz', '-C', self.base + '/source'])
            sync = inspect.getsource(sync_build_source) + '\nsync_build_source(*__import__("sys").argv[1:])\n'
            self.docker('exec', build, 'python3', '-c', sync, '/snapshot', '/build-cache', '1', timeout=300)
            if head != remote_head:
                self.remote.upload(directory / 'source.bundle', self.base + '/source.bundle')
                self.docker('exec', '-w', '/work/source', build, 'sh', '-c',
                    'git init -q && git fetch -q /work/source.bundle HEAD && git reset --mixed -q FETCH_HEAD', timeout=300)
            if source_sha != signature(root, args, site)['source_sha256']:
                raise ValueError('Checkout changed during native test preparation')
        command = ['python3', 'scripts/run_tests.py', '--tests', *names,
                   '--downloads-dir', '/downloads', '--dependency-cache', '/native-cache',
                   '--cppgc-dependency-cache', '/cppgc-cache', '--dependency-reuse', 'auto',
                   '--pg-source-archive', '/pg-source.tar.bz2', '--build-type', args.build_type,
                   '--build-jobs', str(args.build_jobs), '--jobs', str(args.jobs),
                   '--prepare-timeout', str(args.prepare_timeout), '--debug-link-mode', args.debug_link_mode,
                   '--compiler-cache', 'ccache' if cache and args.compiler_cache == 'auto' else args.compiler_cache]
        for path, option, target in [(site.get('duckdb_root'), '--duckdb-root', '/duckdb-install'),
                (site.get('grpc_prefix') or site.get('grpc_install'), '--grpc-prefix', '/grpc-install'),
                (site.get('hdfspp_root'), '--hdfspp-root', '/hdfspp-install'),
                (site.get('hdfspp_archive_cache'), '--hdfspp-archive-cache', '/hdfspp-archives')]:
            if path: command += [option, target]
        if args.with_hdfspp: command += ['--with-hdfspp']
        if args.with_cppgc: command += ['--with-cppgc']
        if args.build_keep_going: command += ['--build-keep-going']
        if getattr(args, 'optimization', None): command += ['--optimization', args.optimization]
        return build, command

    def phase(self, build, command, mode, output):
        relative = 'runs/test-runner/native-' + self.run_id + '-' + mode[2:]
        failure = None
        try:
            text = self.docker('exec', '-w', '/work/source', build, *command, mode,
                               '--report-dir', relative, timeout=30000)
        except RuntimeError as error:
            failure = error; text = str(error)
        output.mkdir()
        (output / 'runner.log').write_text(text)
        for name in self.docker('exec', build, 'ls', '/work/source/' + relative).splitlines():
            if name in ('report.json', 'report.html') or name.startswith('command-') and name.endswith('.log'):
                (output / name).write_text(self.docker('exec', build, 'cat', '/work/source/' + relative + '/' + name))
        report = read(output / 'report.json')
        if failure and report['status'] != 'test-failure': raise failure
        return report


def workflow(root, args, selection, features):
    if selection['auxiliary'] or selection['metadata'] or not selection['main'] or any(
            name.startswith('pg_resident') for name in selection['main']):
        raise ValueError('Remote native checks require registered native main tests without a root PG frontend')
    if features - {'native', 'cppgc', 'hdfspp'}:
        raise ValueError('Unsupported remote native dependency features: ' + ', '.join(sorted(features)))
    if args.dependency_reuse != 'auto' or args.grpc_build != 'cached' or args.duckdb_parquet_diagnostics or args.with_hdfs_writer or args.native_package_only or args.build_dir != Path('build/test-runner') or any(getattr(args, k) for k in (
            'duckdb_root', 'pg_deps', 'grpc_prefix', 'cppgc_root', 'cache_from', 'dependency_archive',
            'hdfspp_root', 'hdfspp_archive_cache', 'cppgc_dependency_cache', 'duckdb_dependency_cache',
            'dependency_cache', 'metadata_dependency_cache', 'pg_source_archive', 'nightly_prepared')):
        raise ValueError('Remote native inputs come from the site; explicit local dependency overrides are not mounted')
    root = Path(root).resolve(); site = site_config(); names = selection['main']
    if args.downloads_dir:
        import re
        value = str(args.downloads_dir)
        if not re.fullmatch(r'/[A-Za-z0-9_./-]+', value) or '..' in Path(value).parts:
            raise ValueError('downloads-dir must be a safe absolute remote host path')
        site['downloads_dir'] = value
    expected = signature(root, args, site)
    remote = Remote(site); workspace = workspace_path(root, site)
    if args.check_only:
        verify_ready(remote, workspace, expected, names)
        print('Remote native tests ready; no synchronization, compilation, data scan or test execution')
        return 0
    (root / 'runs').mkdir(exist_ok=True)
    with (root / 'runs/.test-runner.lock').open('a') as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        run_id = datetime.now(timezone.utc).strftime('%Y%m%dt%H%M%Sz') + '-' + uuid.uuid4().hex[:8]
        directory = root / (args.report_dir or Path('runs/remote-tests') / run_id)
        if not directory.resolve().is_relative_to(root / 'runs'): raise ValueError('Remote report must belong to checkout runs/')
        directory.mkdir(parents=True, exist_ok=False)
        report = {'status': 'preparing', 'selection': names, 'workspace': workspace, 'signature': expected}
        lease = ResourceLease(remote, site, root, run_id, True, True, args.nightly_exclusive)
        lease.request['port_names'] = []  # Native fixtures use their own ephemeral ports.
        deployment = NativeTests(site, directory, run_id)
        with Progress(directory) as progress:
            try:
                site = lease.acquire(progress); deployment.site = site
                if args.execute_only:
                    verify_ready(remote, workspace, expected, names)
                build, command = deployment.setup(root, args, site, names, not args.execute_only, directory)
                if not args.execute_only:
                    progress.update('准备所选原生测试：同步增量并编译；不扫描 SF10、不打发布包')
                    prepared = deployment.phase(build, command, '--prepare-only', directory / 'prepare')
                    if prepared['status'] != 'prepared': raise ValueError('Native test preparation did not complete')
                    if expected != signature(root, args, site): raise ValueError('Checkout changed while preparing tests')
                    artifacts = prepared.get('artifacts_sha256', {})
                    ready = {'signature': expected, 'tests': names, 'artifacts': list(artifacts),
                             'files': prepared_files(deployment.remote, workspace, artifacts)}
                    deployment.remote.run(['sh', '-c', 'cat > "$1.tmp" && mv "$1.tmp" "$1"',
                                           'native-tests', workspace + '/native-tests-ready.json'], input=json.dumps(ready))
                    report['status'] = 'prepared'
                if not args.prepare_only:
                    progress.update('直接执行已准备测试；不编译、不重新准备')
                    executed = deployment.phase(build, command, '--execute-only', directory / 'execute')
                    report['status'] = executed['status']; report['results'] = executed.get('results', [])
                return 0 if report['status'] in ('prepared', 'passed') else 1
            except BaseException as error:
                report['status'] = 'interrupted' if isinstance(error, KeyboardInterrupt) else 'environment-failure'
                report['error'] = str(error); raise
            finally:
                report['cleanup_ok'] = deployment.cleanup(); lease.close()
                if not report['cleanup_ok']:
                    report['status'] = 'cleanup-failure'
                progress.update(report['status'], terminal=True)
                write(directory / 'report.json', report)
                print('Report: ' + str(directory / 'report.json'), flush=True)
                if not report['cleanup_ok']:
                    raise RuntimeError('Owned native test containers could not be cleaned; see report')
