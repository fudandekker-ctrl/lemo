"""Local cleanup contracts. All effects stay inside the fixture checkout."""
import fcntl
import json
import os
import shutil
import subprocess
import time

import pytest

import cleanup_local
import cleanup_common as cleanup
from cleanup_cache import TAG


@pytest.fixture
def root(tmp_path, monkeypatch):
    path = tmp_path.resolve()
    monkeypatch.setattr(cleanup, 'ROOT', path)
    monkeypatch.setattr(cleanup, 'CACHE', path / 'cache')
    monkeypatch.delenv('GIT_DIR', raising=False)
    monkeypatch.delenv('GIT_WORK_TREE', raising=False)
    monkeypatch.setattr(cleanup, 'check_idle', lambda path: None)
    return path


@pytest.fixture
def cache(root, monkeypatch):
    path = root / 'cache/ccache'
    bucket = path / 'a/b'
    bucket.mkdir(parents=True)
    (bucket.parent / 'CACHEDIR.TAG').write_bytes(TAG + b'\n')
    for name in ['1', '2']:
        (bucket / (name * 38)).write_bytes(b'object')
    old = bucket / ('1' * 38)
    age = time.time() - 4 * 86400
    os.utime(old, (age, age))
    for key in list(os.environ):
        if key.startswith('CCACHE_'):
            monkeypatch.delenv(key)
    monkeypatch.setenv('CCACHE_DIR', str(path))
    return path


def run(capsys, *args, code=0):
    assert cleanup_local.main(args) == code
    data = json.loads(capsys.readouterr().out)
    if '--apply' in args:
        with open(data['report']) as log:
            assert data == json.load(log)
    return data


def test_preview_is_read_only_and_age_is_configurable(cache, root, capsys):
    data = run(capsys, '--ccache-only')
    assert data['days'] == 3
    assert data['items'][0]['before']['estimated_old_entries'] == 1
    assert run(capsys, '--ccache-only', '--days', '5')['items'][0]['before']['estimated_old_entries'] == 0
    assert not (root / 'runs').exists()
    with pytest.raises(SystemExit):
        cleanup_local.main(['--apply', '--days', '0'])
    assert len(list((cache / 'a/b').iterdir())) == 2


def test_old_cache_only_and_idempotence(cache, capsys, monkeypatch):
    if not shutil.which('ccache') or '4.14.' not in cleanup.output('ccache', '--version'):
        # Isolate eviction on hosts without the matching on-disk cache format.
        monkeypatch.setattr(cleanup.shutil, 'which', lambda name: 'ccache')
        monkeypatch.setattr(cleanup, 'output', lambda *cmd: '--evict-older-than' if '--help' in cmd else str(cache))

        def evict(cmd, **kwargs):
            assert cmd == ['ccache', '--dir', str(cache), '--evict-older-than', '3d']
            (cache / 'a/b' / ('1' * 38)).unlink(missing_ok=True)

        monkeypatch.setattr(cleanup.subprocess, 'run', evict)
    sibling = cache.parent / 'native-v1'
    sibling.mkdir()
    marker = sibling / 'package.json'
    marker.write_text('protected')
    for removed in [1, 0]:
        data = run(capsys, '--apply', '--ccache-only')
        assert data['items'][0]['removed_entries'] == removed
        assert (cache / 'a/b' / ('2' * 38)).read_bytes() == b'object'
        assert marker.read_text() == 'protected'


def test_redirected_entry_stops_before_eviction(cache, capsys):
    outside = cache.parent / 'evidence'
    outside.write_text('keep')
    (cache / 'a/b' / ('3' * 38)).symlink_to(outside)
    data = run(capsys, '--apply', '--ccache-only', code=1)
    assert 'linked' in data['items'][0]['reason']
    assert outside.read_text() == 'keep'


@pytest.mark.parametrize('failure', ['busy', 'override', 'tool'])
def test_failed_checks_leave_cache_intact(cache, capsys, monkeypatch, failure):
    monkeypatch.setattr(cleanup.shutil, 'which', lambda name: 'ccache')
    actual = cache.parent if failure == 'override' else cache
    monkeypatch.setattr(cleanup, 'output', lambda *cmd: '--evict-older-than' if '--help' in cmd else str(actual))

    def refuse(path):
        raise BlockingIOError('active build')

    def fail(cmd, **kwargs):
        assert failure == 'tool'
        raise subprocess.CalledProcessError(1, cmd)

    if failure == 'busy':
        monkeypatch.setattr(cleanup, 'check_idle', refuse)
    monkeypatch.setattr(cleanup.subprocess, 'run', fail)
    entry = run(capsys, '--ccache-only', '--apply', code=1)['items'][0]
    assert entry['state'] == ('error' if failure == 'tool' else 'skipped')
    assert len(list((cache / 'a/b').iterdir())) == 2


@pytest.fixture
def repo(root):
    cleanup.git('init', '-q', '-b', 'main')
    (root / '.gitignore').write_text('/build/\n/runs/\n')
    cleanup.git('add', '.gitignore')
    cleanup.git('-c', 'user.name=test', '-c', 'user.email=test@example.org', 'commit', '-qm', 'initial')
    cleanup.git('branch', 'retired')
    return root


def test_branch_requires_live_proof_and_bound_tip(repo, capsys, monkeypatch):
    tip = cleanup.git('rev-parse', 'HEAD')
    run(capsys, '--apply', '--unused-branch', 'retired=' + tip, code=1)
    assert cleanup.git('rev-parse', 'retired') == tip
    cleanup.git('remote', 'add', 'origin', 'https://example.invalid/test.git')
    git = cleanup.git

    def remote(*args):
        if args[0] == 'ls-remote':
            return tip + '\trefs/heads/main'
        return git(*args)

    monkeypatch.setattr(cleanup, 'git', remote)
    data = run(capsys, '--apply', '--unused-branch', 'main=' + tip,
               '--unused-branch', 'retired=' + 'f' * 40, '--unused-branch', 'retired=' + tip, code=1)
    assert [item['state'] for item in data['items']] == ['skipped', 'skipped', 'removed']
    assert data['items'][-1]['proof']['commit'] == tip
    assert git('branch', '--format=%(refname:short)') == 'main'


def test_orphan_requires_lock_and_excludes_live_targets(repo, capsys):
    build = repo / 'build/test-runner'
    folder = build / 'CMakeFiles/target.dir/src'
    folder.mkdir(parents=True)
    for name in ['old.cpp.o', 'live.cpp.o']:
        (folder / name).write_bytes(bytes.fromhex('cffaedfe') + bytes(8) + bytes.fromhex('01000000'))
        os.utime(folder / name, (10, 10))
    (build / 'CMakeCache.txt').write_text(f'CMAKE_HOME_DIRECTORY:INTERNAL={repo}\n')
    (build / 'build.ninja').write_text('# CMAKE generated file\nbuild CMakeFiles/target.dir/src/live.cpp.o: cxx\n')
    (repo / 'runs').mkdir()
    with (repo / 'runs/.test-runner.lock').open('w') as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        run(capsys, '--idle-build', str(repo), '--apply', code=1)
        assert (folder / 'old.cpp.o').exists()
    run(capsys, '--idle-build', str(repo), '--apply')
    assert not (folder / 'old.cpp.o').exists()
    assert (folder / 'live.cpp.o').exists()


def test_inventory_never_deletes_branches_or_test_artifacts(repo, capsys):
    (repo / 'runs').mkdir()
    evidence = repo / 'runs/output'
    evidence.write_text('diagnostic')
    data = run(capsys)
    assert data['branches']['refs/heads/retired'] == cleanup.git('rev-parse', 'HEAD')
    assert any(row['path'] == str(repo / 'runs') for row in data['review'])
    assert evidence.read_text() == 'diagnostic'


def test_git_environment_and_detached_operations_block_deletion(repo, monkeypatch, capsys):
    target = 'retired=' + cleanup.git('rev-parse', 'HEAD')
    with monkeypatch.context() as patch:
        patch.setenv('GIT_DIR', str(repo / '.git'))
        data = run(capsys, '--apply', '--unused-branch', target, code=1)
        assert 'environment' in data['items'][0]['reason']
    (repo / '.git/rebase-merge').mkdir()
    data = run(capsys, '--apply', '--unused-branch', target, code=1)
    assert 'unfinished' in data['items'][0]['reason']
    assert cleanup.git('rev-parse', 'retired') == target.split('=')[1]


def test_cache_entries_require_tag(cache, capsys):
    (cache / 'a/CACHEDIR.TAG').unlink()
    entry = run(capsys, '--ccache-only', '--apply', code=1)['items'][0]
    assert 'no ccache tag' in entry['reason']
    assert len(list((cache / 'a/b').iterdir())) == 2


def case_report(root, fixture, status='passed', name='a', binaries=None):
    location = root / 'runs/test-runner' / name
    location.mkdir(parents=True)
    case = dict(name='private_pg', status=status, properties=dict(fixture=str(fixture)))
    result = dict(name='pg_resident', status=status, case_results=[case])
    path = location / 'report.json'
    path.write_text(json.dumps(dict(root=str(root), status=status, results=[result],
                                    artifacts_sha256=binaries or {})))
    return path


@pytest.fixture
def scene(repo):
    fixture = repo / 'runs/pg-resident-ab12cd34'
    data = fixture / 'frontend/data'
    data.mkdir(parents=True)
    (repo / 'runs/.test-runner.lock').touch()
    (data / 'PG_VERSION').write_text('17')
    (data / 'postgresql.conf').write_text('port=5731')
    (fixture / 'frontend/modules').mkdir()
    (fixture / 'frontend/modules/lemo_pg.so').write_bytes(b'test module')
    (fixture / 'worker.log').write_text('evidence')
    return fixture


def test_full_cleanup_is_repeatable_and_keeps_diagnostics(repo, scene, capsys):
    session = 'a' * 32
    spill = scene / 'worker' / ('session-' + session) / 'spill'
    spill.mkdir(parents=True)
    (spill / 'part').write_bytes(b'intermediate')
    (spill.parent.parent / 'worker-incarnation').write_text('LEMO_RESULT_METADATA 1\nhash\nkey ' + session)
    (spill.parent / 'evidence').write_text('keep')
    oracle = scene / 'aggregate-oracle'
    oracle.mkdir()
    (oracle / 'PG_VERSION').write_text('17')
    source = case_report(repo, scene)
    preview = run(capsys)
    assert {'database', 'intermediates', 'oracle'} <= {i['action'] for i in preview['items']}
    assert spill.exists() and oracle.exists() and (scene / 'frontend/data').exists()
    applied = run(capsys, '--apply')
    assert applied['removed_allocated_bytes'] > 0
    assert not spill.exists() and not oracle.exists() and not (scene / 'frontend/modules').exists()
    assert (scene / 'frontend/retained-config/postgresql.conf').read_text() == 'port=5731'
    assert (scene / 'aggregate-oracle-config/PG_VERSION').read_text() == '17'
    assert (spill.parent / 'evidence').exists() and (scene / 'worker.log').exists() and source.exists()
    assert run(capsys, '--apply')['removed_allocated_bytes'] == 0


def test_failure_requires_more_than_later_pass(repo, scene, capsys):
    case_report(repo, scene, 'failed')
    later = case_report(repo, repo / 'runs/pg-resident-next0000', name='b')
    os.utime(later, (time.time() + 10,) * 2)
    result = run(capsys, '--apply')
    retained = next(e for e in result['follow_up'] if e['path'] == str(scene))
    assert retained['cases'][0]['later_pass'] == str(later)
    assert (scene / 'frontend/data').exists()


@pytest.mark.parametrize('guard', ['pid', 'link', 'tracked', 'changed', 'conflict', 'busy'])
def test_fixture_protection(repo, scene, guard, capsys):
    data = scene / 'frontend/data'
    if guard == 'pid':
        (data / 'postmaster.pid').touch()
    elif guard == 'link':
        (data / 'redirect').symlink_to(repo / '.gitignore')
    elif guard == 'tracked':
        cleanup.git('add', '-f', str(data / 'PG_VERSION'))
    elif guard == 'conflict':
        (scene / 'result.json').write_text('{"status":"failed"}')
    case_report(repo, scene)
    if guard == 'changed':
        os.utime(data / 'PG_VERSION', (time.time() + 10,) * 2)
    with (repo / 'runs/.test-runner.lock').open('rb') as lock:
        if guard == 'busy':
            fcntl.flock(lock, fcntl.LOCK_EX)
        result = run(capsys, '--apply', code=1)
    assert any(i['action'] == 'database' and i['state'] == 'skipped' for i in result['items'])
    assert (data / 'PG_VERSION').exists() and (repo / '.gitignore').exists()


def test_test_executable_requires_registration_and_exact_passed_bytes(repo, capsys):
    import build_cache
    build = repo / 'build/test-runner'
    build.mkdir(parents=True)
    (repo / 'runs').mkdir()
    (repo / 'runs/.test-runner.lock').touch()
    (build / 'CMakeCache.txt').write_text(f'CMAKE_HOME_DIRECTORY:INTERNAL={repo}\n')
    paths = [build / x for x in ('ok_test', 'modified_test', 'unregistered_test', 'lemo')]
    for path in paths:
        path.write_bytes(b'test binary')
        path.chmod(0o755)
    (build / 'build.ninja').write_text('# CMAKE generated file\n' + ''.join(
        f'build {path.name}: CXX_EXECUTABLE_LINKER__{path.name}_Debug\n' for path in paths))
    (build / 'CTestTestfile.cmake').write_text(''.join(
        f'add_test([=[{path.name}]=] "{path}")\n' for path in paths if path != paths[2]))
    case_report(repo, repo / 'runs/other', binaries={str(p): build_cache.sha(p) for p in paths})
    paths[1].write_bytes(b'new')
    run(capsys, '--apply')
    assert not paths[0].exists() and all(p.exists() for p in paths[1:])


def grpc_files(folder):
    import build_cache
    for name in build_cache.GRPC_REQUIRED | {'lib/libprotobuf.a'}:
        path = folder / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(name)
        if name in build_cache.GRPC_TOOLS:
            path.chmod(0o755)


@pytest.mark.parametrize('guard', ['valid', 'different', 'referenced', 'incomplete'])
def test_archive_requires_complete_unreferenced_replacement(repo, capsys, guard):
    import metadata_package
    import native_package
    identity = {'format': 1, 'toolchain': 'fixture'}
    key = native_package.key_for(identity)
    base = cleanup.CACHE / 'metadata-v1'
    install = base / key
    grpc_files(install)
    for name in metadata_package.required_files():
        path = install / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(name)
    (install / 'external-inputs.json').write_text('{}')
    native_package.seal(install, identity)
    archive = base / (key + '.tar.gz')
    (base / (key + '.lock')).touch()
    native_package.export_archive(install, archive)
    if guard == 'different':
        import build_cache
        archive.write_bytes(b'invalid archive')
        (base / (archive.name + '.sha256')).write_text(build_cache.sha(archive))
    elif guard == 'referenced':
        (repo / 'deployment.json').write_text(json.dumps({'rollback': str(archive)}))
    elif guard == 'incomplete':
        (install / 'external-inputs.json').unlink()
    run(capsys, '--apply', code=int(guard != 'valid'))
    assert archive.exists() == (guard != 'valid')
    assert (base / (archive.name + '.sha256')).exists() == archive.exists()
    assert (install / 'package.json').is_file()


def test_duplicate_grpc_requires_verified_component(repo, capsys):
    import build_cache
    import native_package
    (repo / 'runs').mkdir()
    (repo / 'runs/.test-runner.lock').touch()
    (repo / '.gitignore').write_text('/.deps/\n/build/\n/runs/\n')
    inputs = dict(build_type='Debug')
    producer = repo / '.deps/test-runner/grpc-builds' / native_package.key_for(inputs)[:20] / 'install'
    grpc_files(producer)
    files = {str(p.relative_to(producer)): build_cache.sha(p) for p in producer.rglob('*') if p.is_file()}
    (producer / 'lemo-build-receipt.json').write_text(json.dumps(dict(identity=inputs, files=files)))
    expected = dict(format=1, component='grpc', layout=1, inputs=inputs)
    shared = cleanup.CACHE / 'native-v1/components-v1/grpc' / native_package.key_for(expected)
    shutil.copytree(producer, shared)
    shared.with_suffix('.lock').touch()
    native_package.seal(shared, expected)
    linked = repo / 'other'
    linked.symlink_to(producer)
    run(capsys, '--apply', code=1)
    assert producer.is_dir()
    linked.unlink()
    run(capsys, '--apply')
    assert not producer.exists() and native_package.verify(shared, expected)


def test_discovery_keeps_published_branch_and_requires_evacuated_worktree(repo, capsys, monkeypatch, tmp_path_factory):
    import cleanup_git
    tip = cleanup.git('rev-parse', 'HEAD')
    other = tmp_path_factory.mktemp('retired').resolve() / 'linked'
    cleanup.git('worktree', 'add', '--detach', str(other), tip)
    monkeypatch.setattr(cleanup_git, 'branch_proof', lambda tip, *args: dict(commit=tip))
    try:
        data = run(capsys, '--apply')
        assert any(i.get('kind') == 'branch' and i['proof']['commit'] == tip for i in data['follow_up'])
        assert other.is_dir() and cleanup.git('rev-parse', 'retired') == tip
        (other / 'runs').mkdir()
        (other / 'runs/evidence').touch()
        target = str(other) + '=' + tip
        run(capsys, '--apply', '--retired-worktree', target, code=1)
        assert other.is_dir()
        (other / 'runs/evidence').unlink()
        run(capsys, '--apply', '--retired-worktree', target)
        assert not other.exists() and cleanup.git('rev-parse', 'retired') == tip
    finally:
        if other.is_dir():
            shutil.rmtree(other)


def test_interrupted_run_links_junit_failure_to_later_pass(repo, scene, capsys):
    path = case_report(repo, scene, 'interrupted')
    path.write_text(json.dumps(dict(root=str(repo), status='interrupted', results=[])))
    xml = path.parent / 'pytest/pg_resident.xml'
    xml.parent.mkdir()
    xml.write_text(f'<testsuite><testcase name="private_pg"><failure>artifacts={scene}\n'
                   'assertion failed</failure></testcase></testsuite>')
    later = case_report(repo, repo / 'runs/pg-resident-new12345', name='b')
    os.utime(later, (time.time() + 10,) * 2)
    result = run(capsys, '--apply')
    row = next(i for i in result['follow_up'] if i['path'] == str(scene))['cases'][0]
    assert row['junit'] == str(xml) and row['later_pass'] == str(later)
    assert (scene / 'frontend/data').exists()


def test_default_apply_discovers_orphans_but_preserves_prepared_binary(repo, capsys):
    import build_cache
    build = repo / 'build/test-runner'
    objects = build / 'CMakeFiles/obsolete.dir'
    objects.mkdir(parents=True)
    stale = objects / 'old.cpp.o'
    stale.write_bytes(bytes.fromhex('cffaedfe') + bytes(8) + bytes.fromhex('01000000'))
    os.utime(stale, (10, 10))
    (build / 'CMakeCache.txt').write_text(f'CMAKE_HOME_DIRECTORY:INTERNAL={repo}\n')
    (build / 'build.ninja').write_text('# CMAKE generated file\nbuild active_test: CXX_EXECUTABLE_LINKER__active_test_Debug\n')
    binary = build / 'active_test'
    binary.write_bytes(b'prepared')
    binary.chmod(0o755)
    (build / 'CTestTestfile.cmake').write_text(f'add_test([=[active]=] "{binary}")\n')
    artifacts = {str(binary): build_cache.sha(binary)}
    (build / 'test-runner.json').write_text(json.dumps(dict(artifacts_sha256=artifacts)))
    case_report(repo, repo / 'runs/other', binaries=artifacts)
    (repo / 'runs/.test-runner.lock').touch()
    run(capsys, '--ccache-only', '--apply')
    assert stale.exists()
    result = run(capsys, '--apply')
    assert binary.exists() and not stale.exists()
    assert result['summary']['states']['completed'] == 1
    assert result['free_change'] == result['free_after'] - result['free_before']


def test_custom_runner_report_needs_runner_shape_and_case_binding(repo, scene, capsys):
    original = case_report(repo, scene)
    path = repo / 'runs/custom/report.json'
    path.parent.mkdir()
    original.rename(path)
    run(capsys, '--apply')
    assert (scene / 'frontend/data').is_dir()
    path.write_text(json.dumps(dict(json.loads(path.read_text()), version=1, selection={})))
    run(capsys, '--apply')
    assert not (scene / 'frontend/data').exists()
    assert path.is_file()
