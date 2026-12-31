#!/usr/bin/env python3
"""Start a deployed role using conf/<role>.conf in its instance directory."""
import argparse
import json
import os
import re
import sys
import signal
import subprocess
import time
import fcntl
from pathlib import Path


from parameter_names import NAMES, normalize_fields, validate_environment


RELEASE = Path(__file__).resolve().parents[3]


ROLE_FIELDS = {role: set(fields.values()) for role, fields in NAMES['fields'].items()}


def launch_spec(role, config, release=RELEASE):
    config = normalize_fields(role, config)
    fields = ROLE_FIELDS[role] - {'master_managed_namespaces'}
    optional = {'options', 'environment'} if role in ('master', 'worker') else set()
    if role == 'master':
        optional.add('master_managed_namespaces')
    if role == 'metadata':
        optional.add('environment')
    if role == 'console':
        optional.update(('console_frontend_directory', 'console_duckdb_endpoints', 'console_duckdb_namespace'))
        fields -= optional
        if 'console_duckdb_endpoints' in config:
            if 'console_frontend_directory' in config or not config['console_duckdb_endpoints']:
                raise ValueError('expected only DuckDB frontend endpoints')
        elif not config.get('console_frontend_directory') or 'console_duckdb_namespace' in config:
            raise ValueError('missing console frontend')
    if role == 'duckdb-frontend':
        optional.update(('frontend_duckdb_sources', 'frontend_duckdb_managed_schema', 'query_partitions'))
        fields -= optional
    if not isinstance(config, dict) or not fields <= config.keys() or config.keys() - fields - optional:
        raise ValueError(f'invalid {role} fields (expected {", ".join(sorted(fields))})')
    env = {}
    binary = str(release / 'bin/lemo')
    if role == 'master':
        args = [binary, 'master', config['master_listen_endpoint'], config['master_state_directory'],
                '--master-advertise-host', config['master_advertise_host']]
        for user in config['master_frontend_roles']:
            args += ['--master-frontend-role', user]
        if config['master_metadata_endpoint']:
            args += ['--master-metadata-endpoint', config['master_metadata_endpoint']]
        namespaces = config.get('master_managed_namespaces', {})
        if not isinstance(namespaces, dict) or (namespaces and not config['master_metadata_endpoint']):
            raise ValueError('managed namespaces require a metastore endpoint and a mapping')
        for schema, target in namespaces.items():
            args += ['--master-managed-namespace', schema + '=' + target]
    elif role == 'duckdb-frontend':
        if any(not isinstance(config[key], str) or not config[key] or '\0' in config[key] for key in fields):
            raise ValueError('invalid DuckDB frontend setting')
        args = [binary, 'frontend', 'serve', config['frontend_duckdb_listen_endpoint'],
                config['frontend_duckdb_state_directory'],
                '--frontend-duckdb-master-endpoint', config['frontend_duckdb_master_endpoint'],
                '--frontend-duckdb-role', config['frontend_duckdb_role']]
        sources = config.get('frontend_duckdb_sources', [])
        if not isinstance(sources, list) or any(not isinstance(s, str) or not s or '\0' in s for s in sources):
            raise ValueError('invalid DuckDB frontend sources')
        if 'frontend_duckdb_managed_schema' in config:
            schema = config['frontend_duckdb_managed_schema']
            if sources or not isinstance(schema, str) or not re.fullmatch('[a-z0-9_]{1,63}', schema):
                raise ValueError('expected one managed schema without individual sources')
            args += ['--frontend-duckdb-managed-schema', schema]
        for source in sources:
            args += ['--frontend-duckdb-source', source]
        if 'query_partitions' in config:
            partitions = config['query_partitions']
            if type(partitions) is not int or not 1 <= partitions <= 4096:
                raise ValueError('query_partitions must be in 1..4096')
            args += ['--query_partitions', str(partitions)]
    elif role == 'worker':
        args = [binary, 'worker', config['worker_master_endpoint'], config['worker_listen_endpoint'], config['worker_state_directory'],
                '--worker-advertise-host', config['worker_advertise_host']]
        for key in ('worker_slots', 'worker_engine_threads', 'worker_engine_memory_bytes'):
            env['LEMO_' + key.upper()] = str(config[key])
    elif role == 'metadata':
        args = [str(release / 'bin/lemo-metadata'), config['metadata_listen_endpoint'], config['metadata_state_directory']]
        env['LD_LIBRARY_PATH'] = str(release / 'metadata/lib')
        storage = config.get('environment', {})
        if not isinstance(storage, dict) or any(not isinstance(value, str) or not value or '\0' in value for value in storage.values()):
            raise ValueError('invalid metadata storage environment')
        validate_environment(storage)
        for key, value in storage.items():
            if key not in ('LEMO_METADATA_WAREHOUSE_URI', 'LEMO_METADATA_ICEBERG_REST_ENDPOINT',
                           'LEMO_METADATA_ICEBERG_REST_TOKEN_FILE', 'AWS_REGION') and not key.startswith(('LEMO_STORAGE_HDFS_','LEMO_STORAGE_S3_')):
                raise ValueError('invalid metadata storage environment key ' + repr(key))
            env[key] = str(value)
    else:
        args = [sys.executable, str(release / 'modules/application/console/server.py'), '--console-master-endpoint', config['console_master_endpoint'],
                '--console-port', str(config['console_port']),
                '--console-workspace-directory', config['console_workspace_directory'],
                '--console-result-retention-ms', str(config['console_result_retention_ms']),
                '--console-cleanup-interval-ms', str(config['console_cleanup_interval_ms'])]
        if 'console_duckdb_endpoints' in config:
            args += ['--console-duckdb-endpoints', config['console_duckdb_endpoints']]
            if 'console_duckdb_namespace' in config:
                args += ['--console-duckdb-namespace', config['console_duckdb_namespace']]
        else:
            args += ['--console-frontend-directory', config['console_frontend_directory']]
        if config['console_deployment_info_file'] is not None:
            args += ['--console-deployment-info-file', config['console_deployment_info_file']]
        if config['console_metadata_endpoint']:
            args += ['--console-metadata-endpoint', config['console_metadata_endpoint']]
        env['LEMO_RPC_PYTHON_MODULE_DIRECTORY'] = str(release / 'generated')
    if role in ('master', 'worker'):
        for option, values in config.get('options', {}).items():
            canonical = NAMES['cli'][role].get(option, option)
            if canonical != option:
                raise ValueError(f'retired parameter {option}; use {canonical}')
            used = {NAMES['cli'][role].get(arg, arg) for arg in args}
            if not option.startswith('--') or canonical in used or canonical == '--master-metadata-endpoint':
                raise ValueError(f'invalid or duplicate {role} option {option!r}')
            for value in values if isinstance(values, list) else [values]:
                args += [option, str(value).lower() if isinstance(value, bool) else str(value)]
        validate_environment(config.get('environment', {}))
        for key, value in config.get('environment', {}).items():
            if not key.startswith('LEMO_') or key in env:
                raise ValueError(f'invalid or duplicate {role} environment key {key!r}')
            env[key] = str(value).lower() if isinstance(value, bool) else str(value)
    return args, env


def read_config(instance, role):
    path = instance / 'conf' / (role + '.conf')
    if instance.is_symlink() or path.parent.is_symlink() or path.is_symlink() or not path.is_file():
        raise ValueError('missing or unsafe role configuration: ' + str(path))
    return normalize_fields(role, json.loads(path.read_text()))


def publish_snapshot(path, value):
    pending = path.with_name('.' + path.name + '.pending')
    pending.unlink(missing_ok=True)
    with os.fdopen(os.open(pending, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600), 'w') as stream:
        try:
            json.dump(value, stream)
            stream.flush()
            pending.replace(path)
        finally:
            pending.unlink(missing_ok=True)


def supervise_common(instance, release=RELEASE):
    """Run distinct metadata/Master processes within one control resource budget."""
    metadata = read_config(instance / 'metadata', 'metadata')
    master = read_config(instance / 'master', 'master')
    launch_spec('metadata', metadata, release)
    launch_spec('master', master, release)
    if master['master_metadata_endpoint'] != metadata['metadata_listen_endpoint']:
        raise ValueError('common control endpoints must identify the same metastore')
    children = []
    stopping = False
    previous = {}
    def stop(signum, frame):
        nonlocal stopping
        stopping = True
    try:
        for signum in (signal.SIGTERM, signal.SIGINT):
            previous[signum] = signal.signal(signum, stop)
        launcher = release / 'modules/application/runtime/start_role.py'
        def start(role):
            child = subprocess.Popen([sys.executable, str(launcher), role, '--instance-dir', str(instance / role)])
            children.append(child)
            return child
        catalog = start('metadata')
        deadline = time.monotonic() + 60
        while not stopping:
            if catalog.poll() is not None:
                raise RuntimeError('common metastore exited before readiness')
            try:
                ready = subprocess.run([str(release / 'bin/lemo'), 'metadata-catalog',
                    metadata['metadata_listen_endpoint'], 'list'], stdout=subprocess.DEVNULL,
                    stderr=subprocess.DEVNULL, timeout=2)
                if ready.returncode == 0:
                    break
            except subprocess.TimeoutExpired:
                pass
            if time.monotonic() >= deadline:
                raise RuntimeError('common metastore readiness deadline')
            time.sleep(.1)
        if not stopping:
            start('master')
        while not stopping:
            if any(child.poll() is not None for child in children):
                raise RuntimeError('common control role exited')
            time.sleep(.1)
    finally:
        # Master exits before metadata so its normal shutdown can still use it.
        for child in reversed(children):
            if child.poll() is None:
                child.terminate()
                try:
                    child.wait(timeout=30)
                except subprocess.TimeoutExpired:
                    child.kill()
                    child.wait()
        for signum, handler in previous.items():
            signal.signal(signum, handler)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('role', choices=(*ROLE_FIELDS, 'common'))
    parser.add_argument('--instance-dir', type=Path, default=Path.cwd())
    parser.add_argument('--initialize-catalog', action='store_true',
                        help='Initialize an empty metadata instance and exit without listening')
    args = parser.parse_args()
    if args.initialize_catalog and args.role != 'metadata':
        parser.error('--initialize-catalog requires the metadata role')
    path = args.instance_dir / 'conf' / (args.role + '.conf')
    try:
        if args.role == 'common':
            supervise_common(args.instance_dir)
            return
        config = read_config(args.instance_dir, args.role)
        argv, environment = launch_spec(args.role, config)
        validate_environment(os.environ)
        if args.initialize_catalog:
            os.execve(argv[0], [argv[0], 'init', argv[2]], {**os.environ, **environment})
        # Publish only the role fields, never arbitrary environment settings.
        runtime = args.instance_dir / 'tmp'
        if runtime.is_symlink():
            raise ValueError('unsafe instance tmp directory')
        runtime.mkdir(mode=0o700,exist_ok=True)
        snapshot = runtime / (args.role + '.startup.json')
        guard = os.open(runtime, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
        try:
            fcntl.flock(guard, fcntl.LOCK_EX)
            publish_snapshot(snapshot, {key: config[key] for key in ROLE_FIELDS[args.role] if key in config})
            if args.role == 'console':
                status = runtime / 'console-deployment.json'
                seed = path.parent / 'deployment.json'
                if status.is_symlink() or seed.is_symlink():
                    raise ValueError('unsafe console deployment path')
                if not status.exists() and seed.is_file():
                    # Preserve live deployment progress. Never claim that a
                    # previous verify succeeded after losing the status file.
                    info = json.loads(seed.read_text())
                    publish_snapshot(status, dict(info, phase='restarted', host=None, failed=False,
                                                  check=None, updated_at=time.time()))
        finally:
            os.close(guard)
        os.execve(argv[0], argv, {**os.environ, **environment})
    except (OSError, ValueError, TypeError, KeyError, RuntimeError) as error:
        parser.exit(1, f'{path}: {error}\n')


if __name__ == '__main__':
    main()
