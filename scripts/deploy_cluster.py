#!/usr/bin/env python3
"""Package and deploy an isolated Linux Docker cluster; no dependency installation."""
import argparse
import hashlib
import json
import os
from pathlib import Path, PurePosixPath
import platform
import re
import shlex
import shutil
import subprocess
import sys
import tarfile
import tempfile
import time


def check(condition, message):
    if not condition:
        raise ValueError(message)


def digest(path):
    with Path(path).open('rb') as stream:
        value = hashlib.sha256()
        for block in iter(lambda: stream.read(1024 * 1024), b''):
            value.update(block)
    return value.hexdigest()


def command(args, **kwargs):
    return subprocess.run(list(map(str, args)), check=True, **kwargs)


def output(args, **kwargs):
    return command(args, text=True, capture_output=True, **kwargs).stdout.strip()


def load_config(path):
    config = json.loads(Path(path).read_text())
    check(config.get('version') == 1, 'config version must be 1')
    check(re.fullmatch(r'[a-z][a-z0-9-]{0,39}', config['name']), 'invalid deployment name')
    base = PurePosixPath(config['root'])
    check(base.is_absolute() and '..' not in base.parts and len(base.parts) >= 4,
          'root must be a dedicated absolute directory at least three levels deep')
    check(re.fullmatch(r'[a-z_][a-z0-9_-]*', config['pg_user']), 'invalid pg_user')
    check(isinstance(config['uid'], int) and config['uid'] > 0, 'PG requires a non-root uid')
    nodes = config['nodes']
    check(nodes and len({n['host'] for n in nodes}) == len(nodes), 'unique nodes required')
    check(config['control'] in {n['host'] for n in nodes}, 'control must be a node')
    for node in nodes:
        check(re.fullmatch(r'[a-zA-Z0-9_.-]+', node['host']) and not node['host'].startswith('-'), 'invalid host')
        check(re.fullmatch(r'[a-zA-Z0-9_-]+', node['ssh_user']), 'invalid ssh_user')
        check(re.fullmatch(r'sha256:[0-9a-f]{64}', node['image']), 'pin each local Docker image by sha256 ID')
        check(re.fullmatch(r'[0-9,-]+', node['cpus']), 'invalid worker CPU set')
        for key in ('threads', 'slots', 'memory_bytes', 'container_memory_bytes'):
            check(type(node[key]) is int and node[key] > 0, 'invalid node ' + key)
        check(node['slots'] <= 64 and node['container_memory_bytes'] > node['memory_bytes'], 'invalid worker budget')
    ports = [config[k] for k in ('master_port', 'worker_port', 'pg_port')]
    check(all(type(p) is int and 1 <= p <= 65535 for p in ports) and len(set(ports)) == 3, 'distinct valid ports required')
    check(re.fullmatch(r'[0-9,-]+', config['control_cpus']), 'invalid control CPU set')
    check(type(config['control_memory_bytes']) is int and config['control_memory_bytes'] > 0, 'invalid control budget')
    check(config['tables'], 'at least one registered source is required by coordinator-serve')
    for name, files in config['tables'].items():
        check(re.fullmatch(r'[a-z_][a-z0-9_]*', name) and files, 'invalid table')
        for item in files:
            path = PurePosixPath(item['path'])
            check(path.is_absolute() and '..' not in path.parts and ',' not in str(path), 'invalid data path')
            check(re.fullmatch(r'[0-9a-f]{64}', item['sha256']), 'data SHA256 required')
    return config


def identity(config):
    return hashlib.sha256(json.dumps(config, sort_keys=True).encode()).hexdigest()


def libraries(text):
    check('not found' not in text, 'unresolved dynamic library: ' + text)
    found = {}
    for line in text.splitlines():
        match = re.match(r'\s*(\S+) => (/\S+) \(', line)
        if match:
            name, path = match.groups()
            # The target image owns its glibc and loader, which must stay matched.
            if not re.fullmatch(r'lib(c|m|dl|rt|pthread|resolv|util|nss_\w+)\.so(?:\..*)?', name):
                found[name] = Path(path)
    return found


def verify_files(root, manifest):
    expected = manifest['files']
    actual = {str(p.relative_to(root)) for p in root.rglob('*') if p.is_file()}
    check(actual == set(expected) | {'manifest.json'}, 'release file inventory differs')
    for name, checksum in expected.items():
        path = root / name
        check(not path.is_symlink() and digest(path) == checksum, 'release digest differs: ' + name)


def extract(bundle, destination):
    with tarfile.open(bundle, 'r:gz') as archive:
        seen = set()
        for member in archive.getmembers():
            name = PurePosixPath(member.name)
            check(not name.is_absolute() and '..' not in name.parts and member.isfile(), 'unsafe archive entry')
            check(member.name not in seen and member.size <= 2 * 1024**3, 'invalid archive entry')
            seen.add(member.name)
            path = destination / member.name
            path.parent.mkdir(parents=True, exist_ok=True)
            with path.open('xb') as target:
                shutil.copyfileobj(archive.extractfile(member), target)
            path.chmod(member.mode & 0o755)
    manifest = json.loads((destination / 'manifest.json').read_text())
    verify_files(destination, manifest)
    return manifest


def pack(args):
    check(platform.system() == 'Linux', 'pack must run in the Linux build environment')
    source, build, pg, duckdb = [p.resolve() for p in (args.source, args.build, args.pg_deps, args.duckdb_root)]
    sys.path.insert(0, str(source / 'scripts'))
    from run_tests import source_fingerprint
    from test_environment import verify_duckdb, verify_pg
    receipt = json.loads((build / 'test-runner.json').read_text())
    check(receipt['root'] == str(source) and receipt['source_sha256'] == source_fingerprint(source), 'stale build receipt; prepare through run_tests.py')
    check(verify_pg(source, pg) and verify_duckdb(source, duckdb), 'pinned dependency provenance mismatch')
    sdk = receipt.get('dependencies', {}).get('hdfspp')
    if sdk:
        from bootstrap_hdfspp import verified
        check(verified(source, sdk, receipt['dependencies'].get('grpc_prefix')), 'native HDFS SDK provenance mismatch')
        check(receipt['dependencies'].get('hdfspp_receipt') == digest(Path(sdk) / 'receipt.json'), 'native HDFS SDK changed after build')
    writer_sdk = receipt.get('dependencies', {}).get('hdfs_writer')
    if writer_sdk:
        from bootstrap_hdfs_extension import verified as writer_verified
        check(writer_verified(source, Path(writer_sdk)), 'native HDFS writer provenance mismatch')
        check(receipt['dependencies'].get('hdfs_writer_receipt') == digest(Path(writer_sdk) / 'receipt.json'),
              'native HDFS writer changed after build')
    for path in (build / 'cspark', build / 'cspark_pg.so'):

        check(receipt['artifacts_sha256'].get(str(path)) == digest(path), 'artifact not covered by build receipt: ' + str(path))
    check(not args.output.exists(), 'refusing to overwrite output')
    with tempfile.TemporaryDirectory(prefix='cspark-package-') as temporary:
        root = Path(temporary)
        (root / 'bin').mkdir(); (root / 'lib').mkdir(); (root / 'scripts').mkdir(); (root / 'patches/postgresql').mkdir(parents=True)
        if sdk:
            shutil.copytree(Path(sdk)/'install/share/hdfspp', root/'third_party/hdfspp')
            shutil.copy2(Path(sdk)/'receipt.json', root/'third_party/hdfspp/sdk-receipt.json')
        if writer_sdk:
            evidence=root/'third_party/hdfs-writer';evidence.mkdir(parents=True)
            shutil.copy2(Path(writer_sdk)/'receipt.json', evidence/'sdk-receipt.json')
            upstream=Path(writer_sdk)/'duckdb-hdfs-3fb20ef426a65b78c620ba79a8c23da6d8d45bc2'
            shutil.copy2(upstream/'LICENSE',evidence/'LICENSE')
            shutil.copy2(upstream/'hdfs-bridge/Cargo.lock',evidence/'Cargo.lock')
            for package in (Path(writer_sdk)/'vendor').iterdir():
                if not package.is_dir():continue
                for license_file in package.iterdir():
                    if license_file.is_file() and license_file.name.upper().startswith(('LICENSE','COPYING','NOTICE')):
                        target=evidence/'licenses'/package.name/license_file.name
                        target.parent.mkdir(parents=True,exist_ok=True);shutil.copy2(license_file,target)
        shutil.copy2(build / 'cspark', root / 'bin/cspark')
        shutil.copy2(build / 'cspark_pg.so', root / 'lib/cspark_pg.so')
        shutil.copytree(pg / 'install', root / 'pg/install', symlinks=False)
        shutil.copy2(pg / 'portal-build.json', root / 'pg/portal-build.json')
        shutil.copy2(source / 'scripts/pg_frontend.py', root / 'scripts/pg_frontend.py')
        shutil.copy2(source / 'patches/postgresql/0001-portal-engine.patch', root / 'patches/postgresql/0001-portal-engine.patch')
        shutil.copy2(Path(__file__), root / 'deploy_cluster.py')
        # ldd traverses dependencies, including libpq and its SSL/compression dependencies.
        env = dict(os.environ, LD_LIBRARY_PATH=str(duckdb) + ':' + str(pg / 'install/lib'))
        candidates = [build / 'cspark', build / 'cspark_pg.so'] + list((pg / 'install').rglob('*'))
        deps = {}
        for path in candidates:
            if not path.is_file():
                continue
            with path.open('rb') as stream:
                if stream.read(4) != b'\x7fELF':
                    continue
            result = subprocess.run(['ldd', str(path)], env=env, text=True, capture_output=True)
            if 'not a dynamic executable' in result.stderr or 'statically linked' in result.stdout:
                continue
            check(result.returncode == 0, 'ldd failed: ' + str(path))
            for name, dependency in libraries(result.stdout).items():
                check(name not in deps or digest(deps[name]) == digest(dependency), 'conflicting library: ' + name)
                deps[name] = dependency
        for name, dependency in deps.items():
            shutil.copy2(dependency, root / 'lib' / name)
        manifest = {'version': 1, 'machine': platform.machine(), 'build_receipt': receipt,
                    'source_commit': output(['git', '-C', source, 'rev-parse', 'HEAD']),
                    'files': {str(p.relative_to(root)): digest(p) for p in sorted(root.rglob('*')) if p.is_file()}}
        (root / 'manifest.json').write_text(json.dumps(manifest, indent=2) + '\n')
        args.output.parent.mkdir(parents=True, exist_ok=True)
        with args.output.open('xb') as stream, tarfile.open(fileobj=stream, mode='w:gz') as archive:
            for path in sorted(root.rglob('*')):
                if path.is_file():
                    archive.add(path, arcname=str(path.relative_to(root)), recursive=False)
    print(json.dumps({'bundle': str(args.output), 'sha256': digest(args.output), 'commit': manifest['source_commit']}))


def prepare(args):
    check(platform.system() == 'Linux', 'prepare must run in the Linux build environment')
    runner = args.source.resolve() / 'scripts/run_tests.py'
    base = [sys.executable, str(runner), '--tests', 'module_boundaries', '--prepare-target', 'cspark', '--prepare-target', 'cspark_pg',
            '--build-dir', str(args.build), '--build-type', 'Release', '--build-jobs', str(args.build_jobs),
            '--jobs', '1', '--pg-deps', str(args.pg_deps.resolve()), '--duckdb-root', str(args.duckdb_root.resolve())]
    command(base + ['--list'], cwd=args.source)
    command(base + ['--prepare-only'], cwd=args.source)


def ssh(node, argv, **kwargs):
    return command(['ssh', '-o', 'BatchMode=yes', '-o', 'ConnectTimeout=15',
                    node['ssh_user'] + '@' + node['host'], shlex.join(list(map(str, argv)))], **kwargs)


def container_name(config, role):
    return 'cspark-' + config['name'] + '-' + role


def docker(config, role, *args):
    return ['docker', 'exec', '-e', 'LD_LIBRARY_PATH=/release/lib:/release/pg/install/lib', '-e', 'PGOPTIONS=-c statement_timeout=30000',
            container_name(config, role), *map(str, args)]


def owned_container(config, role, release_path):
    details = json.loads(output(['docker', 'inspect', container_name(config, role)]))[0]
    check(details['Config'].get('Labels', {}).get('cspark.deployment') == identity(config), 'container ownership label differs')
    check(any(m.get('Destination') == '/release' and m.get('Source') == str(release_path) for m in details['Mounts']), 'container release differs')
    return details


def node_action(config, node, action, release):
    root = Path(config['root']); control = node['host'] == config['control']
    marker = root / 'deployment.json'
    if action == 'preflight':
        check(platform.system() == 'Linux', 'Linux target required')
        output(['docker', 'image', 'inspect', node['image']])
        check(not root.exists() or (marker.is_file() and json.loads(marker.read_text()) == config), 'root is not owned by this exact configuration')
        import socket
        for port in [config['worker_port']] + ([config['master_port'], config['pg_port']] if control else []):
            with socket.socket() as sock:
                sock.bind(('0.0.0.0', port))
        for files in config['tables'].values():
            for item in files:
                check(Path(item['path']).is_file() and digest(item['path']) == item['sha256'], 'data missing/changed: ' + item['path'])
        print('preflight OK: ' + node['host']); return
    check(marker.is_file() and json.loads(marker.read_text()) == config, 'deployment ownership mismatch')
    release_path = root / 'releases' / release
    manifest = json.loads((release_path / 'manifest.json').read_text())
    verify_files(release_path, manifest)
    check(platform.machine() == manifest['machine'], 'artifact machine mismatch')
    if action == 'runtime':
        mounts = ['--mount', 'type=bind,src=' + str(release_path) + ',dst=/release,readonly']
        data_paths = sorted({item['path'] for files in config['tables'].values() for item in files})
        for path in data_paths:
            mounts += ['--mount', 'type=bind,src=' + path + ',dst=' + path + ',readonly']
        code = """import subprocess,sys,pwd,platform
from pathlib import Path
assert pwd.getpwuid(int(sys.argv[1])).pw_name==sys.argv[2], 'uid must resolve to pg_user in image'
assert platform.machine()==sys.argv[3], 'image architecture differs'
import json
for name in json.loads(sys.argv[4]):
 with Path(name).open('rb') as f: assert f.read(4)==b'PAR1', 'unreadable or invalid Parquet: '+name
paths=[Path('/release/bin/cspark'),Path('/release/lib/cspark_pg.so')]+list(Path('/release/pg/install').rglob('*'))
for p in paths:
 if not p.is_file(): continue
 with p.open('rb') as f: elf=f.read(4)==bytes([127,69,76,70])
 if not elf: continue
 r=subprocess.run(['ldd',str(p)],capture_output=True,text=True)
 assert 'not found' not in r.stdout+r.stderr, str(p)+': '+r.stdout+r.stderr
 assert r.returncode==0 or 'not a dynamic executable' in r.stdout+r.stderr or 'statically linked' in r.stdout+r.stderr, r.stdout+r.stderr
r=subprocess.run(['/release/pg/install/bin/pg_config','--version'],capture_output=True,text=True,check=True)
assert r.stdout.strip()=='PostgreSQL 17.4', r.stdout
shared=subprocess.run(['/release/pg/install/bin/pg_config','--sharedir'],capture_output=True,text=True,check=True).stdout.strip()
assert (Path(shared)/'postgres.bki').is_file(), 'PG sharedir relocation failed'
subprocess.run(['/release/pg/install/bin/initdb','--version'],check=True)
"""
        command(['docker', 'run', '--rm', '--read-only', '--network', 'none', '--user', str(config['uid']) + ':' + str(config['uid']), '-e', 'LD_LIBRARY_PATH=/release/lib:/release/pg/install/lib', *mounts, node['image'], 'python3', '-c', code, str(config['uid']), config['pg_user'], manifest['machine'], json.dumps(data_paths)]); return

    if action == 'start':
        # Always check every target's staged runtime before invoking start.
        for role in (['control', 'worker'] if control else ['worker']):
            name = container_name(config, role)
            check(subprocess.run(['docker', 'container', 'inspect', name], capture_output=True).returncode != 0, 'container already exists; inspect status instead: ' + name)
        state = root / 'state'
        check(not state.exists(), 'state already exists; refusing to initialize or restart over it')
        state.mkdir(); state.chmod(0o750); os.chown(state, config['uid'], config['uid'])
        for role in (['control', 'worker'] if control else ['worker']):
            runtime = ['docker', 'run', '-d', '--name', container_name(config, role), '--label', 'cspark.deployment=' + identity(config), '--network', 'host', '--cpuset-cpus', config['control_cpus'] if role == 'control' else node['cpus'], '--memory', str(config['control_memory_bytes'] if role == 'control' else node['container_memory_bytes']), '--user', str(config['uid']) + ':' + str(config['uid']), '-e', 'LD_LIBRARY_PATH=/release/lib:/release/pg/install/lib', '--mount', 'type=bind,src=' + str(release_path) + ',dst=/release,readonly', '--mount', 'type=bind,src=' + str(state) + ',dst=/state']
            for path in sorted({f['path'] for files in config['tables'].values() for f in files}):
                runtime += ['--mount', 'type=bind,src=' + path + ',dst=' + path + ',readonly']
            if role == 'worker':
                for key, value in {'THREADS': node['threads'], 'SLOTS': node['slots'], 'MEMORY_BYTES': node['memory_bytes']}.items():
                    runtime += ['-e', 'CSPARK_WORKER_' + key + '=' + str(value)]
                runtime += [node['image'], '/release/bin/cspark', 'join-worker', config['control'] + ':' + str(config['master_port']), node['host'] + ':' + str(config['worker_port']), '/state/worker', '--advertise-host', node['host']]
            else:
                runtime += [node['image'], '/release/bin/cspark', 'coordinator-serve', config['control'] + ':' + str(config['master_port']), '/state/master', '--frontend-role', config['pg_user'], '--advertise-host', node['host']]
                for table, files in config['tables'].items():
                    for item in files:
                        runtime += ['--shared-table', table + '=' + item['path']]
            command(runtime)
        return
    for role in (['control', 'worker'] if control else ['worker']):
        owned_container(config, role, release_path)
    if action == 'status':
        for role in (['control', 'worker'] if control else ['worker']):
            command(['docker', 'inspect', '--format', '{{.Name}} {{.State.Status}} {{.State.ExitCode}}', container_name(config, role)])
        return
    check(action == 'verify', 'unknown node action')
    if not control:
        command(docker(config, 'worker', '/release/bin/cspark', 'worker-stats', node['host'] + ':' + str(config['worker_port']))); return
    raw = output(docker(config, 'control', '/release/bin/cspark', 'cluster-members', config['control'] + ':' + str(config['master_port'])))
    rows = [shlex.split(line) for line in raw.splitlines()[1:]]
    deadline = time.monotonic() + 90
    while not (len(rows) == len(config['nodes']) and all(row[4] == 'alive' for row in rows)) and time.monotonic() < deadline:
        time.sleep(1)
        raw = output(docker(config, 'control', '/release/bin/cspark', 'cluster-members', config['control'] + ':' + str(config['master_port'])))
        rows = [shlex.split(line) for line in raw.splitlines()[1:]]
    check(len(rows) == len(config['nodes']) and all(row[4] == 'alive' for row in rows), 'workers not all alive: ' + raw)
    frontend = '/state/frontend'
    # Keep PG in the control container, using the existing PG lifecycle implementation.
    helper = 'import os,subprocess; from pathlib import Path; p=Path("/state/pg-password"); fd=os.open(str(p),os.O_WRONLY|os.O_CREAT|os.O_EXCL,0o600); os.write(fd,os.urandom(32).hex().encode()+bytes([10])); os.close(fd)'
    if not (root / 'state/frontend').exists():
        command(docker(config, 'control', 'python3', '-c', helper))
        command(docker(config, 'control', 'python3', '/release/scripts/pg_frontend.py', 'init', frontend, '--deps', '/release/pg', '--module', '/release/lib/cspark_pg.so', '--master', config['control'] + ':' + str(config['master_port']), '--port', str(config['pg_port']), '--socket-dir', '/state/socket', '--listen', '', '--user', config['pg_user'], '--password-file', '/state/pg-password', '--auth-local', 'peer'))
    command(docker(config, 'control', 'python3', '/release/scripts/pg_frontend.py', 'start', frontend))
    def sql(statement):
        return output(docker(config, 'control', '/release/pg/install/bin/psql', '-XAtw', '-v', 'ON_ERROR_STOP=1', '-h', '/state/socket', '-p', str(config['pg_port']), '-U', config['pg_user'], '-d', 'postgres', '-c', statement))
    check(sql('SELECT 1') == '1', 'frontend smoke failed')
    sql('CREATE SCHEMA IF NOT EXISTS business')
    for table in config['tables']:
        exists = sql("SELECT to_regclass('business." + table + "') IS NOT NULL")
        if exists == 'f':
            sql(sql("SELECT pg_catalog.cspark_source_ddl('business','" + table + "','" + table + "')"))
    # Execute distributed work as well as PG-local SELECT 1.
    if config['tables']:
        table = next(iter(config['tables']))
        sql('SELECT * FROM business."' + table + '" LIMIT 1')
    print('frontend and distributed smoke OK' if config['tables'] else 'frontend OK; no table configured for distributed smoke')


def stage(config, node, bundle):
    checksum = digest(bundle)
    probe = "import json,hashlib,sys; from pathlib import Path; root=Path(sys.argv[1]); cfg=json.loads(sys.argv[3]); target=root/'releases'/sys.argv[2]; assert not any(p.is_symlink() for p in [root,*root.parents]); assert json.loads((root/'deployment.json').read_text())==cfg; m=json.loads((target/'manifest.json').read_text()); assert {str(p.relative_to(target)) for p in target.rglob('*') if p.is_file()}==set(m['files'])|{'manifest.json'}; assert all(not (target/n).is_symlink() and hashlib.sha256((target/n).read_bytes()).hexdigest()==s for n,s in m['files'].items())"
    try:
        ssh(node, ['python3', '-c', probe, config['root'], checksum, json.dumps(config)], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        print('Reusing verified release on ' + node['host']); return
    except subprocess.CalledProcessError:
        pass
    # This receiver only creates a new release. It never replaces a release or touches state.
    receiver = '''import sys,json,tempfile,hashlib,tarfile,os,shutil
from pathlib import Path
root=Path(sys.argv[1]); checksum=sys.argv[2]; config=json.loads(sys.argv[3])
assert not any(p.is_symlink() for p in [root,*root.parents]), 'symlink deployment root'
if root.exists(): assert (root/'deployment.json').is_file() and json.loads((root/'deployment.json').read_text())==config, 'ownership mismatch'
else:
 root.mkdir(parents=True); (root/'deployment.json').write_text(json.dumps(config))
releases=root/'releases'; releases.mkdir(exist_ok=True)
with tempfile.TemporaryDirectory(prefix='.incoming-',dir=releases) as tmp:
 tmp=Path(tmp); archive=tmp/'bundle.tar.gz'
 with archive.open('wb') as f: shutil.copyfileobj(sys.stdin.buffer,f)
 assert hashlib.sha256(archive.read_bytes()).hexdigest()==checksum, 'transfer checksum differs'
 payload=tmp/'payload'; payload.mkdir()
 with tarfile.open(archive) as t:
  names=set()
  for m in t.getmembers():
   p=Path(m.name)
   assert m.isfile() and not p.is_absolute() and '..' not in p.parts and m.name not in names, 'unsafe archive'
   names.add(m.name); target=payload/p; target.parent.mkdir(parents=True,exist_ok=True)
   with target.open('xb') as f: shutil.copyfileobj(t.extractfile(m),f)
   target.chmod(m.mode & 0o755)
 manifest=json.loads((payload/'manifest.json').read_text())
 assert names==set(manifest['files'])|{'manifest.json'}, 'inventory differs'
 for name,sha in manifest['files'].items(): assert hashlib.sha256((payload/name).read_bytes()).hexdigest()==sha, name
 target=releases/checksum
 if target.exists():
  assert (target/'manifest.json').read_bytes()==(payload/'manifest.json').read_bytes(), 'existing release differs'
  for name,sha in manifest['files'].items(): assert hashlib.sha256((target/name).read_bytes()).hexdigest()==sha, name
 else: payload.rename(target)
 print(checksum)
'''
    with bundle.open('rb') as stream:
        ssh(node, ['python3', '-c', receiver, config['root'], checksum, json.dumps(config)], stdin=stream)


def remote(config, node, action, release):
    # Use stdin source rather than writing helper files into a remote test directory.
    script = Path(__file__).read_text()
    args = ['python3', '-c', script, '_node', '--config-json', json.dumps(config), '--host', node['host'], '--action', action, '--release', release]
    ssh(node, args)


def main():
    check(sys.version_info >= (3, 9), 'Python 3.9 or newer required')
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest='command', required=True)
    preparation = sub.add_parser('prepare')
    for name in ('source', 'build', 'pg-deps', 'duckdb-root'):
        preparation.add_argument('--' + name, required=True, type=Path)
    preparation.add_argument('--build-jobs', type=int, default=4)
    package = sub.add_parser('pack')
    for name in ('source', 'build', 'pg-deps', 'duckdb-root', 'output'):
        package.add_argument('--' + name, required=True, type=Path)
    for name in ('plan', 'preflight', 'stage', 'runtime', 'start', 'status', 'verify', 'deploy'):
        p = sub.add_parser(name); p.add_argument('--config', type=Path, required=True)
        if name not in ('plan', 'preflight'):
            p.add_argument('--bundle', type=Path, required=True)
    node = sub.add_parser('_node')
    node.add_argument('--config-json'); node.add_argument('--host'); node.add_argument('--action'); node.add_argument('--release')
    args = parser.parse_args()
    if args.command == 'prepare':
        prepare(args); return
    if args.command == 'pack':
        pack(args); return
    if args.command == '_node':
        config = json.loads(args.config_json)
        node_action(config, next(n for n in config['nodes'] if n['host'] == args.host), args.action, args.release); return
    config = load_config(args.config)
    if args.command == 'plan':
        print(json.dumps({'configuration_sha256': identity(config), 'configuration': config, 'order': ['preflight all nodes', 'stage immutable bundle', 'runtime loader check all nodes', 'start control and workers', 'verify membership and PG/distributed smoke']}, indent=2)); return
    release = digest(args.bundle) if hasattr(args, 'bundle') else ''
    actions = (['preflight', 'stage', 'runtime', 'start', 'verify'] if args.command == 'deploy' else
               ['runtime', 'start'] if args.command == 'start' else [args.command])
    for action in actions:
        for node in sorted(config['nodes'], key=lambda n: n['host'] != config['control']):
            if action == 'stage':
                stage(config, node, args.bundle)
            else:
                remote(config, node, action, release)
    print('Completed: ' + args.command)


if __name__ == '__main__':
    try:
        main()
    except (ValueError, OSError, subprocess.CalledProcessError) as error:
        print('deployment error: ' + str(error), file=sys.stderr)
        sys.exit(1)
