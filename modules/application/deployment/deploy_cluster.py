#!/usr/bin/env python3
"""Package and deploy an isolated Linux Docker cluster; no dependency installation."""
import argparse
import hashlib
from http.client import HTTPConnection, HTTPException
from ipaddress import ip_network
import json
import os
import fcntl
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
from urllib.parse import urlsplit


DEFAULT_CONSOLE_PORT = 18765
DEFAULT_CATALOG_PORT = 19092
DUCKDB = 'duckdb-frontend'
METADATA_BINARY = 'bin/lemo-metadata'
CONSOLE_FILES = (
    'modules/application/console/duckdb_client.py', 'modules/application/console/server.py', 'modules/application/console/resident.py', 'modules/application/console/diagnostics.py',
    'modules/application/console/retention.py', 'modules/application/console/plan_description.py', 'modules/application/console/web/index.html', 'modules/application/console/web/app.js',
    'modules/application/console/web/style.css', 'modules/application/runtime/grpc_transport.py',
)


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


def catalog_port(config):
    return None if config.get('catalog_endpoint') else config.get('catalog_port', DEFAULT_CATALOG_PORT)


def catalog_endpoint(config, bundled):
    port = catalog_port(config)
    return config.get('catalog_endpoint') or (f'{config["control"]}:{port}' if port is not None and bundled else None)


def frontend_endpoints(config):
    pool = config.get('duckdb_frontend')
    return [f'{replica["host"]}:{pool["port"]}' for replica in pool['replicas']] if pool else []


def frontend_replica(config, node):
    return next((r for r in config.get('duckdb_frontend', {}).get('replicas', [])
                 if r['host'] == node['host']), None)


def validate_frontends(config, ports):
    # Existing deployments without an explicit pool never open another listener.
    if 'duckdb_frontend' not in config:
        check(config['pg_port'] is not None, 'configure a DuckDB frontend pool or a PG port')
        return
    pool = config['duckdb_frontend']
    check(isinstance(pool, dict) and set(pool) == {'port', 'managed_schema', 'replicas'},
          'duckdb_frontend requires port, managed_schema and replicas')
    ports.append(pool['port'])
    replicas = pool['replicas']
    check(isinstance(replicas, list) and 1 <= len(replicas) <= 16, 'expected 1..16 DuckDB frontend replicas')
    hosts = {node['host'] for node in config['nodes']}
    for replica in replicas:
        check(isinstance(replica, dict) and set(replica) == {'host', 'cpus', 'container_memory_bytes'},
              'invalid DuckDB frontend replica fields')
        host = replica['host']
        check(isinstance(host, str) and host in hosts and host != '0.0.0.0',
              'DuckDB frontend replicas require distinct configured node hosts')
        hosts.remove(host)
        check(isinstance(replica['cpus'], str) and re.fullmatch(r'[0-9]+(?:-[0-9]+)?(?:,[0-9]+(?:-[0-9]+)?)*', replica['cpus'])
              and type(replica['container_memory_bytes']) is int and replica['container_memory_bytes'] > 0,
              'invalid DuckDB frontend replica budget')
    check(isinstance(pool['managed_schema'], str) and pool['managed_schema'] in config['managed_namespaces'],
          'DuckDB frontend requires a mapped managed_schema')
    check(config.get('catalog_endpoint') not in frontend_endpoints(config),
          'DuckDB frontend conflicts with external Catalog')


def load_config(path):
    config = json.loads(Path(path).read_text())
    check(config.get('version') == 2, 'config version must be 2; initialize tables through metastore')
    check('tables' not in config, 'tables file registration is retired; use managed_namespaces')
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
    ports = [config[k] for k in ('master_port', 'worker_port')]
    console_port = config.get('console_port', DEFAULT_CONSOLE_PORT)
    if config['pg_port'] is not None:
        ports.append(config['pg_port'])
    if console_port is not None:
        ports.append(console_port)
    metadata_port = catalog_port(config)
    if metadata_port is not None:
        ports.append(metadata_port)
    check(config.get('catalog_endpoint') or metadata_port is not None, 'catalog_port is required for managed Catalog')
    pg_networks = config.get('pg_client_networks', ['samenet'])
    check(isinstance(pg_networks, list) and all(isinstance(network, str) for network in pg_networks),
          'pg_client_networks must be a list of CIDRs')
    for network in pg_networks:
        if network not in ('samehost', 'samenet'):
            ip_network(network)
    catalog = config.get('catalog_endpoint')
    if catalog is not None:
        match = re.fullmatch(r'(?:[a-zA-Z0-9_.-]+|\[[0-9a-fA-F:]+\]):([0-9]{1,5})', catalog) if isinstance(catalog, str) else None
        check(match and 1 <= int(match[1]) <= 65535, 'invalid catalog endpoint')
    check(re.fullmatch(r'[0-9,-]+', config['control_cpus']), 'invalid control CPU set')
    check(type(config['control_memory_bytes']) is int and config['control_memory_bytes'] > 0, 'invalid control budget')
    namespaces = config.get('managed_namespaces')
    check(isinstance(namespaces, dict) and namespaces, 'managed_namespaces must map PG schemas to Catalog namespaces')
    for schema, target in namespaces.items():
        check(isinstance(schema, str) and len(schema) < 64 and re.fullmatch(r'[a-z_][a-z0-9_]*', schema), 'invalid PG schema')
        check(isinstance(target, str) and re.fullmatch(r'[a-z_][a-z0-9_]*\.[a-z_][a-z0-9_]*', target), 'invalid Catalog namespace')
    check(len(set(namespaces.values())) == len(namespaces), 'Catalog namespace already mapped')
    validate_frontends(config, ports)
    check(all(type(p) is int and 1 <= p <= 65535 for p in ports) and len(set(ports)) == len(ports), 'distinct valid ports required')
    storage = config.get('storage_environment', {})
    allowed_storage = {'LEMO_METADATA_WAREHOUSE_URI', 'LEMO_STORAGE_HDFS_AUTHORITY',
                       'LEMO_STORAGE_HDFS_USER', 'LEMO_STORAGE_HDFS_WEB_ENDPOINT',
                       'LEMO_STORAGE_HDFS_RPC_ENDPOINT', 'LEMO_STORAGE_HDFS_READ_BACKEND',
                       'LEMO_STORAGE_HDFS_TABLE_WRITE_BACKEND', 'LEMO_STORAGE_HDFS_RESULT_WRITE_BACKEND',
                       'LEMO_STORAGE_RESULT_ROOT_URI'}
    check(isinstance(storage, dict) and not storage.keys() - allowed_storage and
          all(isinstance(value, str) and value and '\0' not in value for value in storage.values()),
          'invalid storage_environment')
    warehouse = storage.get('LEMO_METADATA_WAREHOUSE_URI')
    check(warehouse, 'deployment requires a shared HDFS warehouse')
    result_root = storage.get('LEMO_STORAGE_RESULT_ROOT_URI')
    uri = urlsplit(warehouse)
    check(uri.scheme == 'hdfs' and uri.netloc == storage.get('LEMO_STORAGE_HDFS_AUTHORITY') and
          uri.path.startswith('/') and not uri.path.endswith('/') and '..' not in PurePosixPath(uri.path).parts and
          not uri.query and not uri.fragment, 'invalid HDFS warehouse/authority')
    check(storage.get('LEMO_STORAGE_HDFS_WEB_ENDPOINT'), 'WebHDFS endpoint required for result cleanup')
    check(storage.get('LEMO_STORAGE_HDFS_RESULT_WRITE_BACKEND', 'webhdfs') in ('native', 'webhdfs'),
          'invalid HDFS result write backend')
    if result_root:
        result = urlsplit(result_root)
        check(result.scheme == 'hdfs' and result.netloc == uri.netloc and result.path.startswith('/') and
              not result.path.endswith('/') and not result.query and not result.fragment and
              '..' not in PurePosixPath(result.path).parts and result.path != uri.path and
              not result.path.startswith(uri.path + '/') and not uri.path.startswith(result.path + '/'),
              'invalid or overlapping HDFS result root')
    backend = storage.get('LEMO_STORAGE_HDFS_READ_BACKEND', 'libhdfspp')
    check(backend in ('libhdfspp', 'webhdfs'), 'invalid HDFS read backend')
    check(storage.get('LEMO_STORAGE_HDFS_WEB_ENDPOINT' if backend == 'webhdfs' else 'LEMO_STORAGE_HDFS_RPC_ENDPOINT'),
          'HDFS backend endpoint required')
    check(storage.get('LEMO_STORAGE_HDFS_USER'), 'HDFS user required')
    check(storage.get('LEMO_STORAGE_HDFS_TABLE_WRITE_BACKEND', 'webhdfs') in ('native', 'webhdfs'),
          'invalid HDFS table write backend')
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


def copy_libraries(paths, destination, environment):
    deps = {}
    for path in paths:
        if not path.is_file():
            continue
        with path.open('rb') as stream:
            if stream.read(4) != b'\x7fELF':
                continue
        result = subprocess.run(['ldd', str(path)], env=environment, text=True, capture_output=True)
        if 'not a dynamic executable' in result.stderr or 'statically linked' in result.stdout:
            continue
        check(result.returncode == 0, 'ldd failed: ' + str(path))
        for name, dependency in libraries(result.stdout).items():
            check(name not in deps or digest(deps[name]) == digest(dependency), 'conflicting library: ' + name)
            deps[name] = dependency
    destination.mkdir(parents=True, exist_ok=True)
    for name, dependency in deps.items():
        shutil.copy2(dependency, destination / name)
    return deps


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


def verify_native_dependency(source, directory, name, build_type):
    from test_environment import verify_duckdb, verify_pg
    if (directory / 'package.json').exists():
        from component_package import identity
        from native_package import verify
        return (not directory.is_symlink()
                and not any(path.is_symlink() for path in directory.rglob('*'))
                and verify(directory, identity(source, name, build_type)))
    return {'duckdb': verify_duckdb, 'pg': verify_pg}[name](source, directory)


def copy_writer_evidence(writer_sdk, root):
    evidence = root / 'third_party/hdfs-writer'
    shutil.copytree(writer_sdk / 'share/hdfs-writer', evidence)
    shutil.copy2(writer_sdk / 'receipt.json', evidence / 'sdk-receipt.json')


def pack(args):
    check(platform.system() == 'Linux', 'pack must run in the Linux build environment')
    source, build, pg, duckdb = [p.resolve() for p in (args.source, args.build, args.pg_deps, args.duckdb_root)]
    sys.path.insert(0, str(source / 'scripts'))
    from run_tests import source_fingerprint
    receipt = json.loads((build / 'test-runner.json').read_text())
    check(receipt['root'] == str(source) and receipt['source_sha256'] == source_fingerprint(source), 'stale build receipt; prepare through run_tests.py')
    check(all(verify_native_dependency(source, directory, name, receipt['build_type'])
              for name, directory in (('pg', pg), ('duckdb', duckdb))),
          'pinned dependency provenance mismatch')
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
    for path in (build / 'lemo', build / 'lemo_pg.so'):
        check(receipt['artifacts_sha256'].get(str(path)) == digest(path), 'artifact not covered by build receipt: ' + str(path))
    metadata = None
    if not args.without_metadata:
        metadata_dir = receipt.get('dependencies', {}).get('metadata')
        check(metadata_dir, 'metadata build receipt missing; run deploy_cluster.py prepare')
        metadata = (Path(metadata_dir) / 'lemo-metadata').resolve()
        check(metadata.is_file() and receipt['artifacts_sha256'].get(str(metadata)) == digest(metadata),
              'lemo-metadata not covered by build receipt')
    check(not args.output.exists(), 'refusing to overwrite output')
    with tempfile.TemporaryDirectory(prefix='lemo-package-') as temporary:
        root = Path(temporary)
        (root / 'bin').mkdir(); (root / 'lib').mkdir(); (root / 'scripts').mkdir(); (root / 'patches/postgresql').mkdir(parents=True)
        if sdk:
            shutil.copytree(Path(sdk)/'install/share/hdfspp', root/'third_party/hdfspp')
            shutil.copy2(Path(sdk)/'receipt.json', root/'third_party/hdfspp/sdk-receipt.json')
        if writer_sdk:
            copy_writer_evidence(Path(writer_sdk), root)
        shutil.copy2(build / 'lemo', root / 'bin/lemo')
        shutil.copy2(build / 'lemo_pg.so', root / 'lib/lemo_pg.so')
        if metadata:
            shutil.copy2(metadata, root / METADATA_BINARY)
            libs = copy_libraries([metadata], root / 'metadata/lib', None)
            check(any(name.startswith('libarrow.so.') for name in libs) and
                  any(name.startswith('libparquet.so.') for name in libs), 'metadata Arrow/Parquet runtime closure missing')
            shutil.copytree(source / 'modules/catalog/service/licenses', root / 'third_party/metadata/licenses')
            shutil.copy2(source / 'modules/catalog/service/THIRD_PARTY.md', root / 'third_party/metadata/THIRD_PARTY.md')
        shutil.copytree(pg / 'install', root / 'pg/install', symlinks=False)
        shutil.copy2(pg / 'portal-build.json', root / 'pg/portal-build.json')
        for relative in ('modules/frontend/postgres/runtime/pg_frontend.py', 'modules/application/runtime/start_role.py', 'modules/application/runtime/parameter_names.py', 'modules/application/runtime/parameter_names.json', 'modules/application/runtime/grpc_transport.py', 'modules/application/deployment/deploy_cluster.py', 'modules/frontend/postgres/runtime/catalog_binding.py', 'modules/catalog/adapters/python/source_resolution.py', 'tools/catalog.py', 'scripts/pg_frontend.py', 'scripts/start_role.py', 'scripts/parameter_names.py', 'scripts/grpc_transport.py', 'scripts/deploy_cluster.py', 'scripts/plan_description.py'):
            destination = root / relative
            destination.parent.mkdir(parents=True, exist_ok=True)
            shutil.copy2(source / relative, destination)
        for name in CONSOLE_FILES:
            destination = root / name
            destination.parent.mkdir(parents=True, exist_ok=True)
            shutil.copy2(source / name, destination)
        (root / 'generated').mkdir()
        for name in ('transport_pb2.py', 'values_pb2.py', 'duckdb_frontend_pb2.py'):
            shutil.copy2(build / 'generated' / name, root / 'generated' / name)
        shutil.copy2(source / 'patches/postgresql/0001-portal-engine.patch', root / 'patches/postgresql/0001-portal-engine.patch')
        shutil.copy2(source / 'scripts/deploy_cluster.py', root / 'deploy_cluster.py')
        # ldd traverses dependencies, including libpq and its SSL/compression dependencies.
        env = dict(os.environ, LD_LIBRARY_PATH=str(duckdb) + ':' + str(pg / 'install/lib'))
        candidates = [build / 'lemo', build / 'lemo_pg.so'] + list((pg / 'install').rglob('*'))
        copy_libraries(candidates, root / 'lib', env)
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
    base = [sys.executable, str(runner), '--tests', 'module_boundaries', 'metadata_runtime', '--prepare-target', 'lemo', '--prepare-target', 'lemo_pg',
            '--build-dir', str(args.build), '--build-type', 'Release', '--build-jobs', str(args.build_jobs),
            '--jobs', '1', '--pg-deps', str(args.pg_deps.resolve()), '--duckdb-root', str(args.duckdb_root.resolve())]
    for option in ('grpc_prefix', 'metadata_dependency_cache', 'metadata_compiler'):
        value = getattr(args, option, None)
        if value:
            base += ['--' + option.replace('_', '-'), str(value)]
    for cache in getattr(args, 'cache_from', []):
        base += ['--cache-from', str(cache)]
    command(base + ['--list'], cwd=args.source)
    command(base + ['--prepare-only'], cwd=args.source)


def ssh(node, argv, **kwargs):
    return command(['ssh', '-o', 'BatchMode=yes', '-o', 'ConnectTimeout=15',
                    node['ssh_user'] + '@' + node['host'], shlex.join(list(map(str, argv)))], **kwargs)


def container_name(config, role):
    return 'lemo-' + config['name'] + '-' + role


def docker(config, role, *args, environment=None):
    argv = ['docker', 'exec', '-e', 'LD_LIBRARY_PATH=/release/lib:/release/pg/install/lib', '-e', 'PGOPTIONS=-c statement_timeout=30000']
    for key, value in (environment or {}).items():
        argv += ['-e', key + '=' + value]
    return [*argv, container_name(config, role), *map(str, args)]


def owned_container(config, role, release_path):
    details = json.loads(output(['docker', 'inspect', container_name(config, role)]))[0]
    check(details['Config'].get('Labels', {}).get('lemo.deployment') == identity(config), 'container ownership label differs')
    check(any(m.get('Destination') == '/release' and m.get('Source') == str(release_path) for m in details['Mounts']), 'container release differs')
    return details


def frontend_path(config):
    return '/state/instances/frontend'


def socket_path(config):
    return frontend_path(config) + '/tmp/socket'


def console_configuration(config, release, manifest):
    return {'name': config['name'], 'commit': manifest.get('source_commit'), 'release': release,
              'workers': [n['host'] + ':' + str(config['worker_port']) for n in config['nodes']],
              'configuration': {
                  'master': {'cpus': config['control_cpus'], 'container_memory_bytes': config['control_memory_bytes']},
                  'catalog': {'cpus': config['control_cpus'], 'container_memory_bytes': config['control_memory_bytes']}
                             if catalog_port(config) is not None and METADATA_BINARY in manifest['files'] else {},
                  'workers': {f'{n["host"]}:{config["worker_port"]}':
                              {'cpus': n['cpus'], 'container_memory_bytes': n['container_memory_bytes'],
                               'config_file': '/state/instances/worker/conf/worker.conf',
                               'master': f'{config["control"]}:{config["master_port"]}',
                               'state_directory': '/state/instances/worker'} for n in config['nodes']},
              }}


def write_console_status(config, release, manifest, phase, host, failed=False, check_name=None):
    path = Path(config['root']) / 'state'
    path = path / 'instances/console/tmp'
    if path.is_symlink():
        raise ValueError('unsafe console runtime directory')
    path.mkdir(exist_ok=True)
    os.chown(path, config['uid'], config['uid'])
    path = path / 'console-deployment.json'
    if failed and not check_name:
        try:
            previous = json.loads(path.read_text())
            if (previous['phase'], previous['host']) == (phase, host):
                check_name = previous.get('check')
        except (OSError, ValueError, KeyError):
            pass
    status = dict(console_configuration(config, release, manifest), phase=phase, host=host,
                  failed=failed, check=check_name, updated_at=time.time())
    guard = os.open(path.parent, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        fcntl.flock(guard, fcntl.LOCK_EX)
        temporary = path.with_name('.console-deployment.json.pending')
        temporary.unlink(missing_ok=True)
        with os.fdopen(os.open(temporary, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600), 'w') as stream:
            try:
                json.dump(status, stream)
                stream.flush()
                os.fchmod(stream.fileno(), 0o644)
                temporary.replace(path)
            finally:
                temporary.unlink(missing_ok=True)
    finally:
        os.close(guard)


def console_ready(port, name, release):
    url = f'http://127.0.0.1:{port}/'
    deadline = time.monotonic() + 10
    while True:
        connection = HTTPConnection('127.0.0.1', port, timeout=1)
        try:
            connection.request('GET', '/api/state')
            with connection.getresponse() as response:
                body = json.load(response) if response.status == 200 else None
            deployment = body.get('deployment') if isinstance(body, dict) else None
            if isinstance(deployment, dict) and (deployment.get('name'), deployment.get('release')) == (name, release):
                connection.request('GET', '/')
                with connection.getresponse() as response:
                    if response.status == 200 and b'id="resources-view"' in response.read():
                        return url
        except (OSError, HTTPException, ValueError):
            pass
        finally:
            connection.close()
        check(time.monotonic() < deadline, 'console did not serve its page at ' + url)
        time.sleep(.2)


def print_console_access(node, port):
    print(f'Web console: http://127.0.0.1:{port}/', flush=True)
    print(f'SSH tunnel: ssh -N -L 127.0.0.1:{port}:127.0.0.1:{port} '
          f'{node["ssh_user"]}@{node["host"]}', flush=True)


def list_catalogs(config, endpoint, role, wait=False):
    argv = docker(config, role, '/release/bin/lemo', 'metadata-catalog', endpoint, 'list')
    deadline = time.monotonic() + 20
    while True:
        try:
            catalogs = output(argv, timeout=4)
            check(catalogs, 'Catalog has no configured directories: ' + endpoint)
            return catalogs
        except (subprocess.CalledProcessError, subprocess.TimeoutExpired) as error:
            if not wait or time.monotonic() >= deadline:
                raise ValueError('Catalog RPC failed at ' + endpoint + ': ' + (error.stderr or str(error))) from error
            time.sleep(.25)


INSTANCE_ROLES = {'control': 'master', 'catalog': 'metadata', 'worker': 'worker', 'console': 'console', DUCKDB: DUCKDB}


def initialize_namespaces(config, endpoint, run):
    known = {}
    for schema, target in config['managed_namespaces'].items():
        catalog, namespace = target.split('.')
        if catalog not in known:
            known[catalog] = set()
            for line in run('metadata-namespace', endpoint, 'list', catalog).splitlines():
                fields = shlex.split(line)
                check(len(fields) >= 3 and fields[0] == catalog and len(fields) == 3 + 2 * int(fields[2]),
                      'invalid metastore namespace response')
                known[catalog].add(fields[1])
        if namespace not in known[catalog]:
            operation = 'deployment-namespace-' + hashlib.sha256((identity(config) + schema).encode()).hexdigest()
            run('metadata-namespace', endpoint, 'create', catalog, namespace, operation)
            known[catalog].add(namespace)


def role_configuration(config, node, role, metadata_endpoint):
    master = f'{config["control"]}:{config["master_port"]}'
    if role == DUCKDB:
        pool = config['duckdb_frontend']
        check(frontend_replica(config, node), 'node has no DuckDB frontend replica')
        return dict(frontend_duckdb_listen_endpoint=f'{node["host"]}:{pool["port"]}',
                    frontend_duckdb_state_directory='/state/instances/duckdb-frontend/tmp',
                    frontend_duckdb_master_endpoint=master, frontend_duckdb_role=config['pg_user'],
                    frontend_duckdb_managed_schema=pool['managed_schema'])
    storage = dict(config.get('storage_environment', {}))
    if (role in ('master', 'worker') and storage.get('LEMO_METADATA_WAREHOUSE_URI') and
            storage.get('LEMO_STORAGE_HDFS_READ_BACKEND') == 'webhdfs' and not storage.get('LEMO_STORAGE_HDFS_RPC_ENDPOINT')):
        storage.setdefault('LEMO_STORAGE_HDFS_RESULT_WRITE_BACKEND', 'webhdfs')
    if role == 'master':
        return dict(master_listen_endpoint=master, master_advertise_host=node['host'],
                    master_state_directory='/state/instances/master', master_metadata_endpoint=metadata_endpoint,
                    master_frontend_roles=[config['pg_user']],
                    master_managed_namespaces=config['managed_namespaces'], environment=storage)
    if role == 'worker':
        return dict(worker_master_endpoint=master, worker_listen_endpoint=f'{node["host"]}:{config["worker_port"]}',
                    worker_advertise_host=node['host'], worker_state_directory='/state/instances/worker',
                    worker_slots=node['slots'], worker_engine_threads=node['threads'],
                    worker_engine_memory_bytes=node['memory_bytes'], environment=storage)
    if role == 'metadata':
        storage.pop('LEMO_STORAGE_RESULT_ROOT_URI', None)
        storage.pop('LEMO_STORAGE_HDFS_RESULT_WRITE_BACKEND', None)
        return dict(metadata_listen_endpoint=metadata_endpoint, metadata_state_directory='/state/instances/metadata', environment=storage)
    work = '/state/instances/console/tmp'
    endpoints = frontend_endpoints(config)
    if endpoints:
        schema = config['duckdb_frontend']['managed_schema']
        frontend = dict(console_duckdb_endpoints=','.join(endpoints),
                        console_duckdb_namespace=schema + '=' + config['managed_namespaces'][schema])
    else:
        frontend = dict(console_frontend_directory=frontend_path(config))
    return dict(console_master_endpoint=master, console_metadata_endpoint=metadata_endpoint,
                **frontend, console_port=config.get('console_port', DEFAULT_CONSOLE_PORT),
                console_workspace_directory=work,
                console_deployment_info_file=work+'/console-deployment.json',
                console_result_retention_ms=3600000, console_cleanup_interval_ms=300000)


def runtime_mounts(release_path, state, uid, role=None):
    target = '/state'
    if role == DUCKDB:
        # The SQL listener has no use for PG credentials or other roles' state.
        state = state / 'instances' / DUCKDB
        target += '/instances/' + DUCKDB
    return ['--user', f'{uid}:{uid}', '-e', 'LD_LIBRARY_PATH=/release/lib:/release/pg/install/lib',
            '--mount', f'type=bind,src={release_path},dst=/release,readonly',
            '--mount', f'type=bind,src={state},dst={target}']


def initialize_frontend(config, node, release_path, state):
    networks = dict.fromkeys(['samehost', *config.get('pg_client_networks', ['samenet'])])
    access = [arg for network in networks for arg in ('--frontend-pg-allowed-host-network', network)]
    command(['docker', 'run', '--rm', '-i', '--network', 'none',
             *runtime_mounts(release_path, state, config['uid']), node['image'],
             'python3', '/release/modules/frontend/postgres/runtime/pg_frontend.py', 'init', frontend_path(config),
             '--frontend-pg-dependency-directory', '/release/pg', '--frontend-pg-module-path', '/release/lib/lemo_pg.so',
             '--frontend-pg-master-endpoint', f'{config["control"]}:{config["master_port"]}', '--frontend-pg-port', str(config['pg_port']),
             '--frontend-pg-socket-directory', socket_path(config), '--frontend-pg-listen-address', config['control'], '--frontend-pg-user', config['pg_user'],
             '--frontend-pg-password-file', '/dev/stdin', '--frontend-pg-local-auth-method', 'peer', *access],
            input=(os.urandom(32).hex() + '\n').encode())


def pg_sql(config, statement, tcp_host=None):
    client = ['/release/pg/install/bin/psql', '-XAtw', '-v', 'ON_ERROR_STOP=1', '-h',
              tcp_host or socket_path(config), '-p', str(config['pg_port']),
              '-U', config['pg_user'], '-d', 'postgres', '-c', statement]
    if tcp_host:
        login = ('import os,sys; from pathlib import Path; '
                 'p=Path("/state/instances/frontend/conf/pg-password"); '
                 'os.environ["PGPASSWORD"]=p.read_text().strip(); '
                 'os.execv(sys.argv[1],sys.argv[1:])')
        client = ['python3', '-c', login, *client]
    return output(docker(config, 'control', *client))


def wait_master(config):
    # The PG projection is loaded through Master. Workers register later.
    address = f'{config["control"]}:{config["master_port"]}'
    deadline = time.monotonic() + 90
    while True:
        try:
            output(docker(config, 'control', '/release/bin/lemo', 'cluster-members', address), timeout=4)
            return
        except (subprocess.CalledProcessError, subprocess.TimeoutExpired) as error:
            if time.monotonic() >= deadline:
                raise ValueError('Master did not become ready at ' + address) from error
            time.sleep(.25)


def wait_frontend(config, node, release_path):
    # start only creates fresh containers. Match this process's own banner,
    # never an old endpoint file or a different service occupying the port.
    name = container_name(config, DUCKDB)
    endpoint = f'{node["host"]}:{config["duckdb_frontend"]["port"]}'
    deadline = time.monotonic() + 30
    while True:
        details = owned_container(config, DUCKDB, release_path)
        check(details['State']['Running'], f'{name} exited before listening at {endpoint}')
        lines = output(['docker', 'logs', '--tail', '100', name], timeout=5).splitlines()
        if 'duckdb-frontend=' + endpoint in lines:
            return
        check(time.monotonic() < deadline, 'DuckDB frontend did not listen at ' + endpoint)
        time.sleep(.25)


def check_instances(state, roles, release, config, node):
    def required(path):
        check(not path.is_symlink() and path.is_file() and path.stat().st_size,
              'missing or unsafe instance file: ' + str(path))
        return path

    initialized = state / '.initialized-release'
    check(not state.is_symlink() and not initialized.is_symlink() and initialized.is_file()
          and initialized.read_text().strip() == release,
          'instance configuration is missing or belongs to another release; restore matching state')
    instances = state / 'instances'
    check(not instances.is_symlink(), 'unsafe instances directory')
    names = [INSTANCE_ROLES[role] for role in roles]
    if 'control' in roles and config['pg_port'] is not None:
        names.append('frontend')
    for name in names:
        instance = instances / name
        conf = instance / 'conf'
        for path in (instance, conf, instance / 'tmp', instance / 'logs'):
            check(not path.is_symlink() and (not path.exists() or path.is_dir()), 'unsafe directory: ' + str(path))
        filename = 'frontend.json' if name == 'frontend' else name + '.conf'
        settings = json.loads(required(conf / filename).read_text())
        check(isinstance(settings, dict) and settings, 'invalid instance configuration: ' + str(conf / filename))
        if name == DUCKDB:
            check(settings == role_configuration(config, node, DUCKDB, None),
                  'DuckDB frontend configuration differs from deployment')
        elif name == 'frontend':
            password = required(conf / 'pg-password')
            check(password.stat().st_mode & 0o777 == 0o600 and password.read_bytes().strip(),
                  'missing or unsafe frontend password (expected 0600)')
        elif name == 'metadata':
            data = instance / 'data'
            check(not data.is_symlink() and data.is_dir(), 'restore the Catalog data directory')
            required(data / 'catalog.db')
            required(data / 'warehouse.txt')
        elif name == 'console':
            if frontend_endpoints(config):
                check(settings == role_configuration(config, node, 'console', catalog_endpoint(config, True)),
                      'DuckDB console configuration differs from deployment')
            seed = json.loads(required(conf / 'deployment.json').read_text())
            check(seed['release'] == release, 'console configuration belongs to another release')


def initialize_instances(config, node, release_path, state, roles, metadata_endpoint, release, manifest):
    # Publish only a complete node. A retry never rewrites an existing PG
    # password or initializes a replacement Catalog on top of old state.
    if state.exists() or state.is_symlink():
        check_instances(state, roles, release, config, node)
        return
    with tempfile.TemporaryDirectory(prefix='.initializing-', dir=state.parent) as name:
        staging = Path(name)
        staging.chmod(0o750)
        os.chown(staging, config['uid'], config['uid'])
        instances = staging / 'instances'
        instances.mkdir()
        os.chown(instances, config['uid'], config['uid'])
        for container in roles:
            role = INSTANCE_ROLES[container]
            directory = staging / 'instances' / role / 'conf'
            directory.mkdir(parents=True)
            os.chown(directory.parent, config['uid'], config['uid'])
            (directory / (role + '.conf')).write_text(
                json.dumps(role_configuration(config, node, role, metadata_endpoint), indent=2) + '\n')
            if role == 'console':
                (directory / 'deployment.json').write_text(
                    json.dumps(console_configuration(config, release, manifest), indent=2) + '\n')
            os.chown(directory, config['uid'], config['uid'])
            for path in directory.iterdir():
                os.chown(path, config['uid'], config['uid'])
        if 'control' in roles:
            if 'catalog' in roles:
                command(['docker', 'run', '--rm', '--network', 'host',
                         *runtime_mounts(release_path, staging, config['uid']), node['image'],
                         'python3', '/release/modules/application/runtime/start_role.py', 'metadata',
                         '--instance-dir', '/state/instances/metadata', '--initialize-catalog'])
            if config['pg_port'] is not None:
                initialize_frontend(config, node, release_path, staging)
        (staging / '.initialized-release').write_text(release + '\n')
        check_instances(staging, roles, release, config, node)
        staging.rename(state)


def node_action(config, node, action, release, progress=None):
    root = Path(config['root']); control = node['host'] == config['control']
    replica = frontend_replica(config, node)
    pg = config['pg_port'] is not None
    console_port = config.get('console_port', DEFAULT_CONSOLE_PORT) if control else None
    marker = root / 'deployment.json'
    if action == 'preflight':
        check(platform.system() == 'Linux', 'Linux target required')
        output(['docker', 'image', 'inspect', node['image']])
        check(not root.exists() or (marker.is_file() and json.loads(marker.read_text()) == config), 'root is not owned by this exact configuration')
        import socket
        ports = [config['worker_port']] + ([config['master_port']] if control else [])
        if control and pg:
            ports.append(config['pg_port'])
        if replica:
            ports.append(config['duckdb_frontend']['port'])
        if control and catalog_port(config) is not None:
            ports.append(catalog_port(config))
        for port in ports:
            with socket.socket() as sock:
                sock.bind(('0.0.0.0', port))
        if console_port is not None:
            with socket.socket() as sock:
                sock.bind(('127.0.0.1', console_port))
        print('preflight OK: ' + node['host']); return
    check(marker.is_file() and json.loads(marker.read_text()) == config, 'deployment ownership mismatch')
    release_path = root / 'releases' / release
    manifest = json.loads((release_path / 'manifest.json').read_text())
    bundled_metadata = METADATA_BINARY in manifest['files']
    managed_catalog = control and catalog_port(config) is not None and bundled_metadata
    metadata_endpoint = catalog_endpoint(config, bundled_metadata)
    if control and action in ('runtime', 'initialize', 'check-start', 'start', 'bind', 'verify') and catalog_port(config) is not None:
        check(bundled_metadata, 'managed Catalog requires a bundle with lemo-metadata; prepare and pack again')
    if action in ('status', 'verify', 'progress') and 'modules/application/console/server.py' not in manifest['files']:
        console_port = None
    if action == 'progress':
        if console_port is not None:
            owned_container(config, 'console', release_path)
            write_console_status(config, release, manifest, **progress)
        return
    verify_files(release_path, manifest)
    check(platform.machine() == manifest['machine'], 'artifact machine mismatch')
    roles = ((['console'] if console_port is not None else []) + (['catalog'] if managed_catalog else []) +
             (['control', 'worker'] if control else ['worker']))
    if replica:
        roles.append(DUCKDB)
    if action == 'runtime':
        mounts = ['--mount', 'type=bind,src=' + str(release_path) + ',dst=/release,readonly']
        code = """import subprocess,sys,pwd,platform
from pathlib import Path
assert pwd.getpwuid(int(sys.argv[1])).pw_name==sys.argv[2], 'uid must resolve to pg_user in image'
assert platform.machine()==sys.argv[3], 'image architecture differs'
paths=[Path('/release/bin/lemo'),Path('/release/lib/lemo_pg.so')]+list(Path('/release/pg/install').rglob('*'))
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
        if replica:
            code += """
sys.path.insert(0, '/release/modules/application/runtime')
from start_role import ROLE_FIELDS
assert 'duckdb-frontend' in ROLE_FIELDS, 'release lacks DuckDB frontend launcher'
help_text = subprocess.check_output(['/release/bin/lemo', 'frontend', '--help'], text=True)
assert '--frontend-duckdb-managed-schema' in help_text, 'release lacks managed DuckDB frontend'
"""
        if managed_catalog:
            code += """
import os
metadata=subprocess.run(['ldd','/release/bin/lemo-metadata'],capture_output=True,text=True,check=True,
    env=dict(os.environ,LD_LIBRARY_PATH='/release/metadata/lib'))
assert 'not found' not in metadata.stdout+metadata.stderr, metadata.stdout+metadata.stderr
"""
        if console_port is not None:
            code += """
try:
 sys.path[:0]=['/release/scripts', '/release/modules/application/console', '/release/generated']
 from server import options
 import duckdb_frontend_pb2
 from grpc_transport import _messages
 _messages()
except Exception as error:
 raise RuntimeError('Console requires compatible grpcio, protobuf, and the console release files') from error
"""
        command(['docker', 'run', '--rm', '--read-only', '--network', 'none', '--user', str(config['uid']) + ':' + str(config['uid']), '-e', 'LD_LIBRARY_PATH=/release/lib:/release/pg/install/lib', *mounts, node['image'], 'python3', '-c', code, str(config['uid']), config['pg_user'], manifest['machine']]); return

    state = root / 'state'
    if action in ('initialize', 'check-start', 'start'):
        for role in roles:
            name = container_name(config, role)
            check(subprocess.run(['docker', 'container', 'inspect', name], capture_output=True).returncode != 0,
                  'container already exists; inspect status instead: ' + name)
    if action == 'initialize':
        check('modules/application/runtime/start_role.py' in manifest['files'], 'role configuration requires a newly packed release')
        initialize_instances(config, node, release_path, state, roles, metadata_endpoint, release, manifest)
        return
    if action in ('check-start', 'start'):
        check_instances(state, roles, release, config, node)
    if action == 'check-start':
        return
    if action == 'start':
        for role in roles:
            instance_role = INSTANCE_ROLES[role]
            budget = replica if role == DUCKDB else node if role == 'worker' else None
            runtime = ['docker', 'run', '-d', '--name', container_name(config, role),
                       '--log-opt', 'max-size=20m', '--log-opt', 'max-file=2',
                       '--label', 'lemo.deployment=' + identity(config), '--network', 'host',
                       '--cpuset-cpus', budget['cpus'] if budget else config['control_cpus'],
                       '--memory', str(budget['container_memory_bytes'] if budget else config['control_memory_bytes']),
                       *runtime_mounts(release_path, state, config['uid'], role),
                       '--workdir', '/state/instances/' + instance_role]
            if role == 'console':
                write_console_status(config, release, manifest, 'start', node['host'])
            runtime += [node['image'], 'python3', '/release/modules/application/runtime/start_role.py', instance_role]
            try:
                command(runtime)
                if role == 'catalog':
                    list_catalogs(config, metadata_endpoint, 'catalog', wait=True)
                if role == DUCKDB:
                    wait_frontend(config, node, release_path)
                if role == 'control':
                    wait_master(config)
                    if pg:
                        command(docker(config, 'control', 'python3', '/release/modules/frontend/postgres/runtime/pg_frontend.py',
                                       'start', frontend_path(config)))
            except (ValueError, OSError, subprocess.SubprocessError):
                if role != 'console' and console_port is not None:
                    write_console_status(config, release, manifest, 'start', node['host'], failed=True, check_name=role)
                raise
            if role == 'console':
                console_ready(console_port, config['name'], release)
                print_console_access(node, console_port)
        return
    for role in roles:
        details = owned_container(config, role, release_path)
        if action == 'verify' and role == DUCKDB:
            check(details['State']['Running'], 'DuckDB frontend container is not running on ' + node['host'])
        if action == 'status':
            command(['docker', 'inspect', '--format', '{{.Name}} {{.State.Status}} {{.State.ExitCode}}', container_name(config, role)])
            if role == 'console':
                print(f'Console on {node["host"]}: http://127.0.0.1:{console_port}/')
    if action == 'status':
        return
    if action == 'bind':
        if control and pg:
            command(docker(config, 'control', 'python3', '/release/modules/frontend/postgres/runtime/pg_frontend.py',
                           'bootstrap', frontend_path(config)))
        if control:
            initialize_namespaces(config, metadata_endpoint,
                                  lambda *args: output(docker(config, 'control', '/release/bin/lemo', *args)))
        if control and pg:
            for schema, target in config['managed_namespaces'].items():
                pg_sql(config, 'CREATE SCHEMA IF NOT EXISTS "' + schema + '"')
                catalog, namespace = target.split('.')
                tables = output(docker(config, 'control', '/release/bin/lemo', 'metadata-tables',
                                       metadata_endpoint, catalog, namespace))
                for line in tables.splitlines():
                    fields = shlex.split(line)
                    check(len(fields) >= 3 and fields[:2] == [catalog, namespace], 'invalid metastore table response')
                    table = fields[2]
                    qualified = '"' + schema + '"."' + table.replace('"', '""') + '"'
                    literal = lambda value: "'" + value.replace("'", "''") + "'"
                    exists = pg_sql(config, 'SELECT to_regclass(' + literal(qualified) + ') IS NOT NULL')
                    if exists == 'f':
                        source = 'managed:' + schema + ':' + table
                        pg_sql(config, pg_sql(config, 'SELECT pg_catalog.lemo_source_ddl(' +
                                              ','.join(map(literal, (schema, table, source))) + ')'))
        return
    check(action == 'verify', 'unknown node action')
    if not control:
        command(docker(config, 'worker', '/release/bin/lemo', 'worker-stats', node['host'] + ':' + str(config['worker_port']))); return
    if metadata_endpoint:
        if console_port is not None:
            write_console_status(config, release, manifest, 'verify', node['host'], check_name='catalog')
        catalogs = list_catalogs(config, metadata_endpoint, 'control')
        print('Catalog RPC verified at ' + metadata_endpoint + '\n' + catalogs)
    if console_port is not None:
        write_console_status(config, release, manifest, 'verify', node['host'], check_name='membership')
    raw = output(docker(config, 'control', '/release/bin/lemo', 'cluster-members', config['control'] + ':' + str(config['master_port'])))
    rows = [shlex.split(line) for line in raw.splitlines()[1:]]
    deadline = time.monotonic() + 90
    while not (len(rows) == len(config['nodes']) and all(row[4] == 'alive' for row in rows)) and time.monotonic() < deadline:
        time.sleep(1)
        raw = output(docker(config, 'control', '/release/bin/lemo', 'cluster-members', config['control'] + ':' + str(config['master_port'])))
        rows = [shlex.split(line) for line in raw.splitlines()[1:]]
    check(len(rows) == len(config['nodes']) and all(row[4] == 'alive' for row in rows), 'workers not all alive: ' + raw)
    if console_port is not None:
        write_console_status(config, release, manifest, 'verify', node['host'], check_name='frontend')
    if pg:
        listen = pg_sql(config, 'SHOW listen_addresses')
        tcp_host = ('127.0.0.1' if listen == '127.0.0.1' else config['control']) if listen else None
        if tcp_host:
            check(pg_sql(config, 'SELECT 1', tcp_host) == '1', 'PostgreSQL TCP smoke failed')
            print(f'PostgreSQL TCP: {tcp_host}:{config["pg_port"]}')
        check(pg_sql(config, 'SELECT 1') == '1', 'frontend smoke failed')
    if console_port is not None:
        write_console_status(config, release, manifest, 'verify', node['host'], check_name='query')
    endpoints = frontend_endpoints(config)
    if endpoints:
        # A pooled probe could hide an unhealthy replica through client failover.
        for endpoint in endpoints:
            rows = output(docker(config, 'control', '/release/bin/lemo', 'frontend', '-e',
                                 'SELECT 40 + 2 AS answer',
                                 environment={'LEMO_FRONTEND_DUCKDB_ENDPOINTS': endpoint}), timeout=60)
            check(rows == '42', 'DuckDB frontend smoke failed at ' + endpoint + ': ' + rows)
            print('DuckDB frontend verified at ' + endpoint)
    else:
        # Preserve the original verification for existing PG-only deployments.
        rows = output(docker(config, 'control', '/release/bin/lemo', 'frontend', 'spark-sql', '-e',
                             'SELECT count(*) FROM range(3)', environment={
                                 'LEMO_SPARK_SQL_MASTER': config['control'] + ':' + str(config['master_port']),
                                 'LEMO_SPARK_SQL_ROLE': config['pg_user']}))
        check(rows == '3', 'distributed query smoke failed: ' + rows)
    print('frontend and distributed smoke OK')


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


def remote(config, node, action, release, progress=None):
    # Use stdin source rather than writing helper files into a remote test directory.
    script = Path(__file__).read_text()
    args = ['python3', '-c', script, '_node', '--config-json', json.dumps(config), '--host', node['host'], '--action', action, '--release', release]
    if progress is not None:
        args += ['--progress-json', json.dumps(progress)]
    ssh(node, args)


def main():
    check(sys.version_info >= (3, 9), 'Python 3.9 or newer required')
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest='command', required=True)
    preparation = sub.add_parser('prepare')
    for name in ('source', 'build', 'pg-deps', 'duckdb-root'):
        preparation.add_argument('--' + name, required=True, type=Path)
    preparation.add_argument('--build-jobs', type=int, default=4)
    preparation.add_argument('--grpc-prefix', type=Path)
    preparation.add_argument('--metadata-dependency-cache', type=Path)
    preparation.add_argument('--metadata-compiler')
    preparation.add_argument('--cache-from', action='append', type=Path, default=[])
    package = sub.add_parser('pack')
    for name in ('source', 'build', 'pg-deps', 'duckdb-root', 'output'):
        package.add_argument('--' + name, required=True, type=Path)
    package.add_argument('--without-metadata', action='store_true', help='Compute benchmark bundle for an independent runtime')
    for name in ('plan', 'preflight', 'stage', 'runtime', 'initialize', 'start', 'bind', 'status', 'verify', 'deploy'):
        p = sub.add_parser(name); p.add_argument('--config', type=Path, required=True)
        if name not in ('plan', 'preflight'):
            p.add_argument('--bundle', type=Path, required=True)
    node = sub.add_parser('_node')
    node.add_argument('--config-json'); node.add_argument('--host'); node.add_argument('--action'); node.add_argument('--release')
    node.add_argument('--progress-json', type=json.loads)
    args = parser.parse_args()
    if args.command == 'prepare':
        prepare(args); return
    if args.command == 'pack':
        pack(args); return
    if args.command == '_node':
        config = json.loads(args.config_json)
        node_action(config, next(n for n in config['nodes'] if n['host'] == args.host), args.action, args.release, args.progress_json); return
    config = load_config(args.config)
    if args.command == 'plan':
        console_port = config.get('console_port', DEFAULT_CONSOLE_PORT)
        start = 'start managed Catalog, control and workers' if catalog_port(config) is not None else 'start control and workers with external Catalog'
        if console_port is not None:
            start = 'start console, then ' + start.removeprefix('start ')
        endpoints = frontend_endpoints(config)
        if endpoints:
            start += ' and DuckDB frontend replicas'
        pg = config['pg_port'] is not None
        order = ['preflight all nodes', 'stage immutable bundle', 'runtime loader check all nodes',
                 'initialize instance configuration and Catalog if managed', start,
                 'initialize namespaces' + (' and bind PG tables' if pg else ''),
                 'verify Catalog and membership' + (', PG' if pg else '') +
                 (', query each DuckDB frontend' if endpoints else ', Spark SQL smoke')]
        print(json.dumps({'configuration_sha256': identity(config), 'configuration': config, 'console_port': console_port,
                          'catalog_endpoint': catalog_endpoint(config, True), 'duckdb_frontend_endpoints': endpoints,
                          'order': order}, indent=2))
        return
    release = digest(args.bundle) if hasattr(args, 'bundle') else ''
    actions = (['preflight', 'stage', 'runtime', 'initialize', 'start', 'bind', 'verify'] if args.command == 'deploy' else
               ['runtime', 'start'] if args.command == 'start' else [args.command])
    if 'start' in actions:
        actions.insert(actions.index('start'), 'check-start')
    nodes = sorted(config['nodes'], key=lambda n: n['host'] != config['control'])
    console_port = config.get('console_port', DEFAULT_CONSOLE_PORT)
    for action in actions:
        track = console_port is not None and action in ('start', 'verify')
        control_started = False
        try:
            for node in nodes:
                if track and action == 'verify':
                    remote(config, nodes[0], 'progress', release, dict(phase=action, host=node['host']))
                if action == 'bind' and node != nodes[0]:
                    continue
                if action == 'stage':
                    stage(config, node, args.bundle)
                else:
                    remote(config, node, action, release)
                    if action == 'start' and node == nodes[0]:
                        control_started = True
        except (ValueError, OSError, subprocess.SubprocessError):
            if track and (action == 'verify' or control_started):
                try:
                    remote(config, nodes[0], 'progress', release, dict(phase=action, host=node['host'], failed=True))
                except (ValueError, OSError, subprocess.CalledProcessError) as error:
                    print('Could not update console deployment status: ' + str(error), file=sys.stderr)
            raise
        if track:
            remote(config, nodes[0], 'progress', release, dict(phase='verified' if action == 'verify' else 'started', host=None))
    print('Completed: ' + args.command)
    if args.command in ('deploy', 'start', 'status', 'verify') and frontend_endpoints(config):
        print('export LEMO_FRONTEND_DUCKDB_ENDPOINTS=' + ','.join(frontend_endpoints(config)))
    if args.command == 'deploy' and config['pg_port'] is not None:
        print(f'PostgreSQL: {config["control"]}:{config["pg_port"]} (database postgres, user {config["pg_user"]})')
    if console_port is not None and args.command in ('deploy', 'start'):
        print_console_access(nodes[0], console_port)


if __name__ == '__main__':
    try:
        main()
    except (ValueError, OSError, subprocess.SubprocessError) as error:
        print('deployment error: ' + str(error), file=sys.stderr)
        sys.exit(1)
