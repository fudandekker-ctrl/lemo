"""Stage two package replacement for a retained trace. Never initialize data."""
import hashlib
import json
from pathlib import Path
import subprocess
import uuid

from nightly_report import read, write


def save(directory, name, value):
    pending = directory / (name + '.tmp')
    write(pending, value)
    pending.replace(directory / name)


def service(deployment, control, action):
    # The original package may predate this helper. Supply the same checked
    # runner code on stdin for both sides of the comparison and for rollback.
    helper = Path(__file__).with_name('trace_services.py').read_text()
    # compute_plan puts the same native settings in master.conf and strips
    # them from the container. PG must inherit them on both restart paths.
    env = read(deployment.directory / 'instances/control/master/conf/master.conf')['environment']
    output = deployment.remote.run(['docker', 'exec', '-i', *deployment.frontend_environment(env),
                                    control, 'python3', '-', action],
                                   input=helper, timeout=420)
    return json.loads(output) if action != 'stop' else None


def check_inputs(root, deployment, saved, config, package, state):
    directory = deployment.directory
    if state['host'] != saved['site']['host']:
        raise ValueError('package belongs to another host')
    build = read(package / 'nightly-config.json')
    if (config['nightly']['build_configuration'] != {k: build[k] for k in ('build_type', 'optimization')}
            or config['duckdb_parquet_diagnostics'] != build['duckdb_parquet_diagnostics']):
        raise ValueError('trace build settings differ')
    source = read(package / 'source-manifest.json')
    previous = read(directory / 'source-manifest.json')
    for key in ('scripts/nightly/dataset.json', 'scripts/tpcds/query-manifest.json',
                'scripts/nightly/iceberg_sql.py', 'patches/postgresql/0001-portal-engine.patch'):
        if source[key] != previous[key]:
            raise ValueError('incompatible trace input: ' + key)
    helper = Path(__file__).with_name('trace_services.py')
    if source['scripts/nightly/trace_services.py'] != hashlib.sha256(helper.read_bytes()).hexdigest():
        raise ValueError('package lacks matching trace helper')
    run = read(directory / 'run.json')
    if (run['run_id'] != deployment.run_id or run['manifest'] != read(root / 'scripts/nightly/dataset.json')
            or not run.get('reusable_trace')):
        raise ValueError('trace dataset or identity differs')
    deployment.prepared_base = state['remote']
    mounts, env, source_spec = deployment.compute_inputs(config)
    instances, metadata, container_env = deployment.compute_plan(config, mounts, env, source_spec)
    files = {'instances/control/metadata/conf/metadata.conf': metadata, 'run.json': run}
    for name, role, settings, *_ in instances:
        if name == 'control':
            name += '/' + role
        files[f'instances/{name}/conf/{role}.conf'] = settings
    checks = []
    for path, settings in files.items():
        if read(directory / path) != settings:
            raise ValueError('trace configuration differs: ' + path)
        checksum = hashlib.sha256((directory / path).read_bytes()).hexdigest()
        checks.append(f'{checksum}  {deployment.base}/{path}\n')
    deployment.remote.run(['sha256sum', '-c', '-'], input=''.join(checks))
    updated = dict(config, source_sha256=build['source_sha256'],
                   main_commit=subprocess.check_output(['git', 'rev-parse', 'HEAD'], cwd=root, text=True).strip())
    updated['nightly'] = dict(config['nightly'])
    environment = config['nightly']['environment']
    updated['nightly']['environment'] = dict(environment, images=dict(environment['images'],
        build=read(package / 'build-workspace.json')['image']))
    return instances, container_env, mounts, updated, source, previous


def replace_package(root, deployment, saved, config, package, state, progress):
    from nightly_stages import read_container, verify_package
    directory = deployment.directory
    old = saved['runtime']['workload']
    verify_package(deployment.remote, package, state['remote'])
    instances, env, mounts, updated, source, previous = check_inputs(root, deployment, saved, config, package, state)
    if old != saved['owned'] or len(old) != len(instances):
        raise ValueError('unexpected trace container inventory')
    for name, instance in zip(old, instances):
        info = read_container(deployment, name)
        if not info['State']['Running'] or not name.endswith('-' + instance[0]):
            raise ValueError('trace service is not ready: ' + name)
        mounted = {m['Destination']: m['Source'] for m in info['Mounts']}
        if (mounted.get('/work') != deployment.base
                or mounted.get('/work/release') != saved['prepared_base'] + '/release'
                or mounted.get('/work/source') != saved['prepared_base'] + '/source'):
            raise ValueError('trace service uses unexpected mounts: ' + name)
    before = service(deployment, old[0], 'inspect')
    if set(before) != {t['name'] for t in read(directory / 'run.json')['manifest']['tables']}:
        raise ValueError('incomplete trace table set')
    prefix = uuid.uuid4().hex[:12] + '-'
    names = ['lemo-nightly-' + deployment.run_id + '-' + prefix + row[0] for row in instances]
    receipt = directory / 'package-update.json'
    last_update = read(receipt) if receipt.exists() else None
    pending = dict(saved, status='updating', owned=old + names)
    save(directory, 'deployment.json', pending)
    workload = None
    progress.update('原地换包：保留表和实例配置，重启计算服务')
    try:
        service(deployment, old[0], 'stop')
        deployment.docker('stop', '-t', '75', *reversed(old), timeout=120)
        # Keep the stopped containers until the new services pass validation.
        workload = deployment.launch_compute(instances, env, prefix)
        after = service(deployment, workload[0], 'restart')
        for name in workload:
            if not read_container(deployment, name)['State']['Running']:
                raise RuntimeError('service exited during update: ' + name)
        if before != after:
            raise RuntimeError('managed table identity or snapshot changed during update')
        save(directory, 'source-manifest.json', source)
        save(directory, 'nightly-config.json', updated)
        pending.update(package=str(package), prepared_base=state['remote'],
                       runtime={'workload': workload, 'mounts': mounts})
        save(directory, 'deployment.json', pending)
        save(directory, receipt.name, {'previous': saved['package'], 'package': str(package),
                                       'run_id': deployment.run_id, 'before': before, 'after': after})
    except BaseException:
        progress.update('换包未通过，尝试恢复原服务')
        if deployment.owned:
            if workload:
                try:
                    service(deployment, deployment.owned[0], 'stop')
                except Exception:
                    pass  # Startup may have failed before PostgreSQL started.
            if not deployment.cleanup():
                raise RuntimeError('cannot remove failed services; original containers retained')
        # A stop failure can leave a subset running. Stop the original
        # generation before restoring the frontend module from its mount.
        deployment.docker('stop', '-t', '75', *old, timeout=120)
        deployment.docker('start', *old)
        if service(deployment, old[0], 'restart') != before:
            raise RuntimeError('original trace could not be verified')
        if last_update is None:
            receipt.unlink(missing_ok=True)
        else:
            save(directory, receipt.name, last_update)
        save(directory, 'source-manifest.json', previous)
        save(directory, 'nightly-config.json', config)
        save(directory, 'owned.json', old)
        save(directory, 'deployment.json', saved)
        raise
    if not deployment.cleanup(old):
        raise RuntimeError('updated services ready but stopped container cleanup incomplete')
    save(directory, 'owned.json', workload)
    save(directory, 'deployment.json', dict(pending, status='installed', owned=workload))
    return len(before)
