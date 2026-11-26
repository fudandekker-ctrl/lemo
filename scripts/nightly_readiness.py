"""Prepared nightly environment checkpoints. Execution checks metadata, not data bytes.

Full pinned-byte verification belongs to preparation. A changed file, directory,
image, Hadoop route or configuration invalidates the checkpoint; checks never
repair it, compile, synchronize sources, or publish a release.
"""
from datetime import datetime, timezone
import hashlib
import json
import re
from pathlib import Path


def relative_file(name):
    value = Path(name)
    if value.is_absolute() or '..' in value.parts or not value.parts:
        raise ValueError('unsafe prepared file path: ' + name)
    return str(value)


def metadata(remote, paths):
    paths = sorted(set(map(str, paths)))
    if not paths: return {}
    # GNU stat runs once per argument batch, not once per file/SSH request.
    # ctime catches rewritten contents even when an old mtime is restored.
    output = remote.run(['env', 'LC_ALL=C', 'TZ=UTC', 'xargs', '-0', '-r',
                         'stat', '-L', '-c', '%d:%i:%f:%s:%y:%z', '--'],
                        input='\0'.join(paths) + '\0', timeout=60).splitlines()
    if len(output) != len(paths): raise ValueError('prepared file metadata is incomplete')
    return dict(zip(paths, output))


def configuration(root, site):
    keys = ('host', 'dataset', 'dataset_manifest_sha256', 'java', 'java_sha256',
            'oracle_python', 'oracle_module_sha256', 'pg_archive', 'java_tzdb',
            'java_tzdb_sha256', 'spark', 'spark_jars_sha256', 'images',
            'hdfs_dataset', 'object_source', 'extensions')
    return {'site': {key: site.get(key) for key in keys},
            'dataset': hashlib.sha256((root / 'scripts/nightly/dataset.json').read_bytes()).hexdigest(),
            'sql': hashlib.sha256((root / 'scripts/tpcds/query-manifest.json').read_bytes()).hexdigest()}


def capture(remote, root, site):
    dataset = json.loads((root / 'scripts/nightly/dataset.json').read_text())
    sql = json.loads((root / 'scripts/tpcds/query-manifest.json').read_text())['query_sha256']
    files = [site['dataset'], site['dataset'] + '/manifest.json', site['dataset'] + '/queries',
             site['spark'] + '/jars', site['spark'] + '/RELEASE', site['java'] + '/bin/java',
             site['java_tzdb'], site['pg_archive'], site['oracle_python'] + '/_duckdb.abi3.so',
             '/etc/os-release']
    data_files = [relative_file(f['file']) for table in dataset['tables'] for f in table['files']]
    files += [site['dataset'] + '/' + name for name in data_files]
    files += [site['dataset'] + '/queries/' + relative_file(name) for name in sql]
    jars = sorted(remote.run(['find', site['spark'] + '/jars', '-maxdepth', '1', '-type', 'f', '-print']).splitlines())
    if any(not name.startswith(site['spark'] + '/jars/') for name in jars):
        raise ValueError('unexpected Spark jar path')
    files += jars
    if site.get('object_source'):
        from bootstrap_duckdb_extensions import PLATFORM_PINS
        for name in PLATFORM_PINS['linux_amd64']:
            files += [site['extensions'] + '/' + name + suffix for suffix in ('.gz', '.duckdb_extension')]
    result = {'configuration': configuration(root, site), 'files': metadata(remote, files),
              'boot_id': remote.run(['cat', '/proc/sys/kernel/random/boot_id']).strip()}
    if site.get('hdfs_dataset'):
        h = site['hdfs_dataset']
        command = ['env', 'JAVA_HOME=' + site['java'], 'HADOOP_CONF_DIR=' + h['conf'], h['hadoop'] + '/bin/hdfs']
        # One metadata RPC command for all pinned files, not a read/hash of their data blocks.
        result['hdfs_files'] = remote.run([*command, 'dfs', '-stat', '%b:%Y:%n',
                                          *[h['prefix'] + name for name in data_files]], timeout=60)
        result['hdfs_ha'] = remote.run([*command, 'haadmin', '-ns', h['prefix'].split('/')[2],
                                       '-getAllServiceState'], timeout=60)
        hosts = sorted({line.split(':')[0] for line in result['hdfs_ha'].splitlines() if line.strip()})
        result['hdfs_addresses'] = {host: remote.run(['getent', 'ahostsv4', host]) for host in hosts}
        files = remote.run(['find', h['conf'], '-maxdepth', '1', '-type', 'f', '-print']).splitlines()
        result['hadoop_configuration'] = metadata(remote, files)
    return result


def require_unchanged(previous, current):
    if previous != current:
        raise ValueError('Prepared environment changed; rerun --nightly --prepare-only. Check/execution never rebuilds or rehashes the dataset.')


def prepared_paths(directory, base, release):
    manifest = json.loads((directory / 'source-manifest.json').read_text())
    return ([base + '/release/' + relative_file(name) for name in release]
            + [base + '/full-runner.jar']
            + [base + '/source/' + relative_file(name) for name in manifest if name.startswith('scripts/')])


def verify(remote, root, site, directory, state, include_release=True):
    path = directory / 'ready-environment.json'
    if not path.is_file():
        raise ValueError('Prepared environment checkpoint missing; run --nightly --prepare-only once')
    saved = json.loads(path.read_text())
    if saved.get('version') != 1 or state.get('status') != 'prepared':
        raise ValueError('Invalid prepared environment checkpoint')
    require_unchanged(saved['environment'], capture(remote, root, site))
    if state.get('host') != site['host']:
        raise ValueError('Prepared environment belongs to another host')
    for image in set(site['images'].values()):
        item = json.loads(remote.run(['docker', 'image', 'inspect', image]))[0]
        if item['Id'] != image or item['Architecture'] != 'amd64':
            raise ValueError('Prepared image is unavailable or differs')
    if include_release:
        base = state['remote']
        if not base.startswith(site['remote_parent'] + '/cspark-nightly-') or '..' in Path(base).parts:
            raise ValueError('unsafe prepared workspace')
        files = json.loads((directory / 'release-manifest.json').read_text())['files']
        paths = prepared_paths(directory, base, files)
        require_unchanged(saved['release'], metadata(remote, paths))
    facts = dict(saved['facts'])
    facts['prepared_verification_time'] = facts['time']
    facts['time'] = datetime.now(timezone.utc).isoformat()
    facts['validation'] = 'unchanged prepared file identities; no full dataset/jar rehash'
    sockets = remote.run(['ss', '-lnt'])
    for port in (site['ports'].values() if site.get('_allocation') else []):
        if re.search(r':'+str(port)+r'\s', sockets):
            raise ValueError('nightly port already occupied: '+str(port))
    facts['memory'] = remote.run(['cat', '/proc/meminfo'])
    facts['load'] = remote.run(['cat', '/proc/loadavg']).split()
    facts['disk'] = remote.run(['df', '-Pk', site['remote_parent']])
    return facts


def publish(remote, root, site, directory, base, environment, facts):
    require_unchanged(environment, capture(remote, root, site))
    files = json.loads((directory / 'release-manifest.json').read_text())['files']
    paths = prepared_paths(directory, base, files)
    record = {'version': 1, 'environment': environment, 'facts': facts,
              'release': metadata(remote, paths)}
    target = directory / 'ready-environment.json'
    temporary = target.with_suffix('.tmp')
    temporary.write_text(json.dumps(record, indent=2)); temporary.replace(target)
