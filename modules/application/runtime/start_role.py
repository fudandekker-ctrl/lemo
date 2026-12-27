#!/usr/bin/env python3
"""Start a deployed role using conf/<role>.conf in its instance directory."""
import argparse
import json
import os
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
                '--console-frontend-directory', config['console_frontend_directory'], '--console-port', str(config['console_port']),
                '--console-workspace-directory', config['console_workspace_directory'], '--console-deployment-info-file', config['console_deployment_info_file'],
                '--console-result-retention-ms', str(config['console_result_retention_ms']),
                '--console-cleanup-interval-ms', str(config['console_cleanup_interval_ms'])]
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


def supervise_common(instance, release=RELEASE):
    """Run distinct metadata/Master processes within one control resource budget."""
    metadata = normalize_fields('metadata', json.loads((instance / 'metadata' / 'conf/metadata.conf').read_text()))
    master = normalize_fields('master', json.loads((instance / 'master' / 'conf/master.conf').read_text()))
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
    parser.add_argument('role', choices=('master', 'worker', 'metadata', 'console', 'common'))
    parser.add_argument('--instance-dir', type=Path, default=Path.cwd())
    args = parser.parse_args()
    path = args.instance_dir / 'conf' / (args.role + '.conf')
    try:
        if args.role == 'common':
            supervise_common(args.instance_dir)
            return
        config = json.loads(path.read_text())
        argv, environment = launch_spec(args.role, config)
        config = normalize_fields(args.role, config)
        # Publish only the role fields, never arbitrary environment settings.
        runtime = args.instance_dir / 'tmp'
        if runtime.is_symlink():
            raise ValueError('unsafe instance tmp directory')
        runtime.mkdir(mode=0o700,exist_ok=True)
        snapshot = runtime / (args.role + '.startup.json')
        guard = os.open(runtime, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
        try:
            fcntl.flock(guard, fcntl.LOCK_EX)
            temporary = runtime / ('.' + snapshot.name + '.pending')
            temporary.unlink(missing_ok=True)  # Interrupted publication for this role.
            with os.fdopen(os.open(temporary, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600), 'w') as stream:
                try:
                    json.dump({key: config[key] for key in ROLE_FIELDS[args.role] if key in config}, stream)
                    stream.flush()
                    temporary.replace(snapshot)
                finally:
                    temporary.unlink(missing_ok=True)
        finally:
            os.close(guard)
        validate_environment(os.environ)
        os.execve(argv[0], argv, {**os.environ, **environment})
    except (OSError, ValueError, TypeError, KeyError, RuntimeError) as error:
        parser.exit(1, f'{path}: {error}\n')


if __name__ == '__main__':
    main()
