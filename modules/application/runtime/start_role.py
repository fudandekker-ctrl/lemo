#!/usr/bin/env python3
"""Start a deployed role using conf/<role>.conf in its instance directory."""
import argparse
import json
import os
import sys
from tempfile import NamedTemporaryFile
from pathlib import Path


from parameter_names import NAMES, normalize_fields, validate_environment


RELEASE = Path(__file__).resolve().parents[3]


ROLE_FIELDS = {role: set(fields.values()) for role, fields in NAMES['fields'].items()}


def launch_spec(role, config, release=RELEASE):
    config = normalize_fields(role, config)
    fields = ROLE_FIELDS[role]
    optional = {'options', 'environment'} if role in ('master', 'worker') else set()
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
        for name, paths in config['master_shared_tables'].items():
            for path in paths:
                args += ['--master-shared-table', f'{name}={path}']
    elif role == 'worker':
        args = [binary, 'worker', config['worker_master_endpoint'], config['worker_listen_endpoint'], config['worker_state_directory'],
                '--worker-advertise-host', config['worker_advertise_host']]
        for key in ('worker_slots', 'worker_engine_threads', 'worker_engine_memory_bytes'):
            env['LEMO_' + key.upper()] = str(config[key])
    elif role == 'metadata':
        args = [str(release / 'bin/lemo-metadata'), config['metadata_listen_endpoint'], config['metadata_state_directory']]
        env['LD_LIBRARY_PATH'] = str(release / 'metadata/lib')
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


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('role', choices=('master', 'worker', 'metadata', 'console'))
    parser.add_argument('--instance-dir', type=Path, default=Path.cwd())
    args = parser.parse_args()
    path = args.instance_dir / 'conf' / (args.role + '.conf')
    try:
        config = json.loads(path.read_text())
        argv, environment = launch_spec(args.role, config)
        config = normalize_fields(args.role, config)
        # Publish only the role fields, never arbitrary environment settings.
        snapshot = args.instance_dir / (args.role + '.startup.json')
        with NamedTemporaryFile(mode='w', dir=args.instance_dir, prefix='.startup-', delete=False) as stream:
            temporary = Path(stream.name)
            try:
                json.dump({key: config[key] for key in ROLE_FIELDS[args.role]}, stream)
                stream.flush()
                temporary.replace(snapshot)
            finally:
                temporary.unlink(missing_ok=True)
        validate_environment(os.environ)
        os.execve(argv[0], argv, {**os.environ, **environment})
    except (OSError, ValueError, TypeError, KeyError) as error:
        parser.exit(1, f'{path}: {error}\n')


if __name__ == '__main__':
    main()
