#!/usr/bin/env python3
"""Start a deployed role using conf/<role>.conf in its instance directory."""
import argparse
import json
import os
import sys
from tempfile import NamedTemporaryFile
from pathlib import Path


from parameter_names import NAMES, normalize_fields, canonical_environment


RELEASE = Path(__file__).resolve().parents[3]


ROLE_FIELDS = {
    'master': {'listen', 'advertise_host', 'state_directory', 'frontend_roles', 'metadata', 'shared_tables'},
    'worker': {'master', 'listen', 'advertise_host', 'state_directory', 'slots', 'threads', 'memory_bytes'},
    'metadata': {'listen', 'state_directory'},
    'console': {'master', 'metadata', 'frontend_directory', 'port', 'workspace_directory', 'deployment_info',
                'result_retention_seconds', 'cleanup_interval_seconds'},
}


def launch_spec(role, config, release=RELEASE):
    config = normalize_fields(role, config)
    fields = ROLE_FIELDS[role]
    optional = {'options', 'environment'} if role in ('master', 'worker') else set()
    if not isinstance(config, dict) or not fields <= config.keys() or config.keys() - fields - optional:
        raise ValueError(f'invalid {role} fields (expected {", ".join(sorted(fields))})')
    env = {}
    binary = str(release / 'bin/lemo')
    if role == 'master':
        args = [binary, 'master', config['listen'], config['state_directory'],
                '--advertise-host', config['advertise_host']]
        for user in config['frontend_roles']:
            args += ['--frontend-role', user]
        if config['metadata']:
            args += ['--metadata', config['metadata']]
        for name, paths in config['shared_tables'].items():
            for path in paths:
                args += ['--shared-table', f'{name}={path}']
    elif role == 'worker':
        args = [binary, 'worker', config['master'], config['listen'], config['state_directory'],
                '--advertise-host', config['advertise_host']]
        for key in ('slots', 'threads', 'memory_bytes'):
            env[canonical_environment('LEMO_WORKER_' + key.upper())] = str(config[key])
    elif role == 'metadata':
        args = [str(release / 'bin/lemo-metadata'), config['listen'], config['state_directory']]
        env['LD_LIBRARY_PATH'] = str(release / 'metadata/lib')
    else:
        args = [sys.executable, str(release / 'modules/application/console/server.py'), '--master', config['master'],
                '--frontend-dir', config['frontend_directory'], '--port', str(config['port']),
                '--workspace-root', config['workspace_directory'], '--deployment-info', config['deployment_info'],
                '--result-retention-seconds', str(config['result_retention_seconds']),
                '--cleanup-interval-seconds', str(config['cleanup_interval_seconds'])]
        if config['metadata']:
            args += ['--catalog', config['metadata']]
        env['LEMO_RPC_PYTHON_MODULE_DIRECTORY'] = str(release / 'generated')
    env = {canonical_environment(key): value for key, value in env.items()}
    if role in ('master', 'worker'):
        for option, values in config.get('options', {}).items():
            canonical = NAMES['cli'][role].get(option, option)
            used = {NAMES['cli'][role].get(arg, arg) for arg in args}
            if not option.startswith('--') or canonical in used or canonical == '--master-metadata-endpoint':
                raise ValueError(f'invalid or duplicate {role} option {option!r}')
            for value in values if isinstance(values, list) else [values]:
                args += [option, str(value).lower() if isinstance(value, bool) else str(value)]
        for key, value in config.get('environment', {}).items():
            canonical = canonical_environment(key)
            if not canonical.startswith('LEMO_') or canonical in {canonical_environment(name) for name in env}:
                raise ValueError(f'invalid or duplicate {role} environment key {key!r}')
            env[key] = str(value).lower() if isinstance(value, bool) else str(value)
    if role in NAMES['cli']:
        mapping = NAMES['cli'][role]
        for index in range({'master':4, 'worker':5, 'console':2}[role], len(args), 2):
            if args[index] in ('--result-retention-seconds', '--cleanup-interval-seconds'):
                args[index+1] = str(float(args[index+1])*1000)
            args[index] = mapping.get(args[index], args[index])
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
        os.execve(argv[0], argv, {**os.environ, **environment})
    except (OSError, ValueError, TypeError, KeyError) as error:
        parser.exit(1, f'{path}: {error}\n')


if __name__ == '__main__':
    main()
