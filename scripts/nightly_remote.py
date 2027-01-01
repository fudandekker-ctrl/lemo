"""Owned single-host deployment for the fixed nightly workload.

Public operations use build_package.py, install_deploy.py and run_tests.py.
Each stage owns its internal checks; there is no standalone precheck stage.
"""
from datetime import datetime, timezone
import hashlib
import inspect
import ipaddress
import json
import os
from pathlib import Path
import re
import shlex
import shutil
import subprocess
import sys
import tarfile
import time
import uuid
import threading
import html
import copy
from urllib.parse import urlsplit

from nightly_resources import cpu_list, memory_bytes

from nightly_report import preview, read, write, validate_config
from nightly_compare import assemble
from parameter_names import validate_environment

ROOT = Path(__file__).resolve().parents[1]
DEFAULT_SITE = ROOT / 'scripts/nightly/site.json'


def extract_evidence(bundle, directory):
    """Materialize only regular records and in-archive hardlinked log copies."""
    directory = Path(directory).resolve()
    with tarfile.open(bundle) as archive:
        members = archive.getmembers()
        by_name = {}
        for member in members:
            path = Path(member.name)
            if (path.is_absolute() or '..' in path.parts or not path.parts
                    or path.parts[0] not in ('results', 'spark-results', 'oracle', 'logs')
                    or str(path) != member.name.rstrip('/')
                    or str(path) in by_name
                    or not (member.isfile() or member.isdir() or member.islnk())):
                raise ValueError('unsafe evidence archive')
            by_name[str(path)] = member
        for member in members:
            for ancestor in Path(member.name).parents:
                previous = by_name.get(str(ancestor))
                if previous is not None and not previous.isdir():
                    raise ValueError('conflicting evidence file/directory')
        def regular(member):
            seen = set()
            while member.islnk():
                if member.name in seen or member.linkname not in by_name:
                    raise ValueError('unsafe evidence hardlink')
                seen.add(member.name)
                member = by_name[member.linkname]
            if not member.isfile():
                raise ValueError('evidence hardlink does not name a regular file')
            return member
        for member in members:
            if member.islnk():
                regular(member)
            target = directory / member.name
            if not target.resolve().is_relative_to(directory):
                raise ValueError('unsafe evidence destination')
            for part in (target, *target.parents):
                if part == directory:
                    break
                if part.is_symlink():
                    raise ValueError('evidence destination is a symlink')
        for member in members:
            target = directory / member.name
            if member.isdir():
                target.mkdir(parents=True, exist_ok=True)
            else:
                target.parent.mkdir(parents=True, exist_ok=True)
                with archive.extractfile(regular(member)) as source, target.open('wb') as output:
                    shutil.copyfileobj(source, output)


def digest(path):
    return hashlib.sha256(Path(path).read_bytes()).hexdigest()


def site_config(path=None):
    site = read(path or os.environ.get('LEMO_NIGHTLY_SITE', DEFAULT_SITE))
    site.setdefault('downloads_dir', site['remote_parent'] + '/lemo-downloads')
    site['ports'].setdefault('metadata', 31693)
    for key in ('spark_baseline_allow_build_image_difference', 'spark_baseline_allow_cpu_affinity_difference',
                'stage_pytest_wheels'):
        if type(site.get(key, False)) is not bool:
            raise ValueError(key + ' must be boolean')
    for key in ('dataset','dependencies','grpc_archives','spark','java','oracle_python','remote_parent','pg_archive','java_tzdb', *[k for k in ('grpc_install','extensions','duckdb_root','hdfspp_root','hdfspp_archive_cache','hdfs_writer_root','hdfs_writer_git_bundle','downloads_dir','dependency_cache','cppgc_dependency_cache','metadata_dependency_cache') if k in site]):
        value = site[key]
        if not re.fullmatch(r'/[A-Za-z0-9_./-]+',value) or '..' in Path(value).parts:
            raise ValueError('unsafe site path: '+key)
    if 'hdfs_dataset' in site:
        dataset = site['hdfs_dataset']
        if type(dataset.get('publish_on_host', False)) is not bool:
            raise ValueError('hdfs_dataset.publish_on_host must be boolean')
        if 'table_write_backend' in dataset and dataset['table_write_backend'] != 'native':
            raise ValueError('hdfs_dataset.table_write_backend must be native when specified')
        if not re.fullmatch(r'hdfs://[a-z0-9.-]+/(?:[A-Za-z0-9_-]+/)+', dataset['prefix']):
            raise ValueError('HDFS dataset requires a nameservice and an exact directory prefix')
        for key in ('hadoop', 'conf'):
            value = dataset[key]
            if not re.fullmatch(r'/[A-Za-z0-9_./-]+', value) or '..' in Path(value).parts:
                raise ValueError('unsafe HDFS dataset path: '+key)
    if not re.fullmatch(r'[A-Za-z0-9_.-]+',site['host']) or site['user'] != 'root':
        raise ValueError('invalid host/user')
    if any(not re.fullmatch(r'sha256:[0-9a-f]{64}',v) for v in site['images'].values()):
        raise ValueError('images must use immutable IDs')
    if site.get('grpc_prefix') and (not re.fullmatch(r'/[A-Za-z0-9_./-]+',site['grpc_prefix']) or '..' in Path(site['grpc_prefix']).parts):
        raise ValueError('unsafe read-only gRPC prefix')
    for name, service in site.get('service_containers', {}).items():
        if (not re.fullmatch(r'lemo-[A-Za-z0-9_.-]+', name)
                or not re.fullmatch(r'[0-9a-f]{64}', service.get('id', ''))
                or service.get('role') not in ('hdfs', 'idle-tool', 'inactive')):
            raise ValueError('service exemption requires exact container identity and role')
    if len(set(site['ports'].values())) != len(site['ports']) or any(type(p)!=int or not 1024<p<65536 for p in site['ports'].values()):
        raise ValueError('ports must be distinct unprivileged ports')
    if type(site.get('compiler_cache', False)) is not bool:
        raise ValueError('compiler_cache must be a boolean')
    for key in ('build_cpus', 'build_jobs', 'upload_timeout_seconds'):
        if key in site and (type(site[key]) is not int or site[key] < 1):
            raise ValueError(key + ' must be a positive integer')
    ready_timeout = site.get('lemo_ready_timeout_seconds', 180)
    if type(ready_timeout) is not int or ready_timeout < 0:
        raise ValueError('lemo_ready_timeout_seconds must be a nonnegative integer')
    query_timeout = site.get('nightly_query_timeout_seconds', 300)
    # PG socket and frontend RPC wait one extra minute, RPC is capped at 3600s.
    if type(query_timeout) is not int or not 1 <= query_timeout <= 3540:
        raise ValueError('nightly_query_timeout_seconds must be an integer in 1..3540')
    if memory_bytes(site['build_memory']) <= 0:
        raise ValueError('build_memory must be positive')
    resources = site['resources']
    for cpus in [resources['control_cpus'],resources['spark_worker_cpus'],*resources['worker_cpus']]:
        if not cpu_list(cpus):
            raise ValueError('CPU lists required')
    return site


def build_parallelism(site, override=None):
    jobs = site.get('build_jobs', 4) if override is None else override
    if type(jobs) is not int or jobs < 1:
        raise ValueError('build_jobs must be a positive integer')
    return jobs


def compiler_cache_settings(site):
    if not site.get('compiler_cache', False):
        return None
    # All worktrees use /work/source inside containers. Keep ccache's normal
    # path/compiler/header checks, sharing only its own managed result store.
    root = site['remote_parent'] + '/lemo-ccache-v1/' + site['images']['build'].split(':')[1]
    return {'root': root, 'mount': (root, '/compiler-cache', False),
            'environment': {'CCACHE_DIR': '/compiler-cache',
                            'CCACHE_STATSLOG': '/work/ccache-stats.log'}}


def build_cache_options(site):
    """One cache layout for every remote preparation caller; no resource changes."""
    parent = site.get('remote_parent', '/mnt/disk1')
    mounts, arguments = [], ['--dependency-reuse', 'auto']
    for key, target, default, option in (
            ('dependency_cache', '/native-cache', 'lemo-native-packages-v1', '--dependency-cache'),
            ('cppgc_dependency_cache', '/cppgc-cache', 'lemo-cppgc-packages-v1', '--cppgc-dependency-cache'),
            ('metadata_dependency_cache', '/metadata-cache', 'lemo-metadata-packages-v1', '--metadata-dependency-cache')):
        mounts.append((site.get(key, parent + '/' + default), target, False))
        arguments += [option, target]
    settings = compiler_cache_settings(dict(site, remote_parent=parent))
    if settings:
        mounts.append(settings['mount'])
        arguments += ['--compiler-cache', 'ccache']
    return {'mounts': mounts, 'arguments': arguments,
            'environment': settings['environment'] if settings else {}}


def cache_container_arguments(options):
    arguments = []
    for source, target, readonly in options['mounts']:
        arguments += ['--mount', 'type=bind,src=' + source + ',dst=' + target + (',readonly' if readonly else '')]
    for key, value in options['environment'].items():
        arguments += ['-e', key + '=' + value]
    return arguments


def stage_pytest_wheels(root, directory, remote, base, site):
    """Supply only the locked pure-Python wheels to this package build."""
    if not site.get('stage_pytest_wheels'):
        return {}
    requirements = root / 'scripts/e2e-pytest-requirements.txt'
    expected = set()
    for line in requirements.read_text().splitlines():
        pin = re.fullmatch(r'[\w.-]+==[\w.]+\s+--hash=sha256:([0-9a-f]{64})', line)
        if not pin:
            raise ValueError('expected pinned pytest wheel and SHA-256')
        expected.add(pin[1])
    wheels = directory / 'pytest-wheels'
    wheels.mkdir()
    subprocess.run([sys.executable, '-m', 'pip', 'download', '--disable-pip-version-check',
                    '--require-hashes', '--only-binary=:all:', '--no-deps', '--platform', 'any',
                    '--python-version', '3.12', '--dest', wheels, '-r', requirements], check=True)
    hashes = {}
    for wheel in wheels.iterdir():
        if wheel.is_symlink() or not re.fullmatch(r'[\w.-]+-py3-none-any\.whl', wheel.name):
            raise ValueError('expected a universal pytest wheel')
        hashes[wheel.name] = digest(wheel)
    if not hashes or len(hashes) != len(expected) or set(hashes.values()) != expected:
        raise ValueError('pytest wheel set differs from pinned SHA-256 values')
    target = base + '/pytest-wheels'
    remote.run(['mkdir', target])
    for name in sorted(hashes):
        remote.upload(wheels / name, target + '/' + name)
    remote.run(['sha256sum', '-c', '-'], input=''.join(
        checksum + '  ' + target + '/' + name + '\n' for name, checksum in hashes.items()))
    write(directory / 'pytest-wheels.json', hashes)
    return {'LEMO_PYTEST_WHEEL_DIR': '/work/pytest-wheels'}


class Remote:
    def __init__(self, site):
        self.site=site
        self.prefix=[]
        self.environment=dict(os.environ)
        identity=site.get('identity_file')
        self.options=['-o','BatchMode=yes','-o','ConnectTimeout=8','-o','StrictHostKeyChecking=yes',
                      '-o','ControlMaster=auto','-o','ControlPersist=60','-o','ControlPath='+str(Path.home()/'.ssh/lemo-nightly-%C')]
        if site.get('ssh_namespace'):
            if not re.fullmatch('[a-z0-9-]{1,32}',site['ssh_namespace']):raise ValueError('invalid SSH namespace')
            self.options[-1]='ControlPath='+str(Path.home()/('.ssh/lemo-'+site['ssh_namespace']+'-%C'))
        if identity:
            self.options += ['-i',str(Path(identity).expanduser()),'-o','IdentitiesOnly=yes']
        elif site.get('auth_file'):
            path=Path(site['auth_file']).expanduser()
            if path.stat().st_mode & 0o077:
                raise ValueError('nightly auth file must have mode 0600')
            auth=read(path)
            if site['host'] not in auth['hosts'] or auth['user']!=site['user']:
                raise ValueError('auth does not authorize this host')
            executable=shutil.which('sshpass')
            if not executable:
                raise ValueError('sshpass is required for temporary password authentication')
            self.prefix=[executable,'-e']
            self.environment['SSHPASS']=auth['password']
            self.options[self.options.index('BatchMode=yes')]='BatchMode=no'
        self.target=site['user']+'@'+site['host']

    def run(self,args,*,input=None,timeout=60,binary=False,check=True):
        command=[*self.prefix,'ssh',*self.options,self.target,shlex.join(list(map(str,args)))]
        result=subprocess.run(command,input=input,capture_output=True,text=not binary,
                              env=self.environment,timeout=timeout)
        if check and result.returncode:
            error=(result.stdout+result.stderr).decode(errors='replace') if binary else result.stdout+result.stderr
            raise RuntimeError('remote operation failed: '+error[-4000:])
        return result.stdout

    def upload(self,source,target):
        with Path(source).open('rb') as stream:
            # Bundled preparation inputs can exceed 1 GiB. Budget at least
            # one second per MiB plus setup, retaining the small-file limit.
            size = os.fstat(stream.fileno()).st_size
            timeout = max(self.site.get('upload_timeout_seconds', 300),
                          60 + (size + 1024 * 1024 - 1) // (1024 * 1024))
            deadline = time.monotonic() + timeout
            offset = 0
            # Bound the stream passed to each SSH channel. A failed write is
            # terminal. Never append to an unexpected offset or reset the budget.
            while True:
                length = min(size - offset, 16 * 1024 * 1024)
                block = stream.read(length)
                if len(block) != length:
                    raise ValueError('short local upload input')
                receive = ('test "$(wc -c < "$2")" -eq "$3" && head -c "$1" >> "$2"' if offset else
                           'head -c "$1" > "$2"')
                receive += ' && test "$(wc -c < "$2")" -eq "$4"'
                remaining = timeout if not offset else deadline - time.monotonic()
                if remaining <= 0:
                    raise subprocess.TimeoutExpired('upload', timeout)
                command = [*self.prefix, 'ssh', *self.options, self.target,
                           shlex.join(['sh', '-c', receive, 'receive', str(length), str(target),
                                       str(offset), str(offset + length)])]
                try:
                    subprocess.run(command, input=block, capture_output=True, env=self.environment,
                                   timeout=remaining, check=True)
                except subprocess.CalledProcessError as error:
                    detail = (error.stderr or b'').decode(errors='replace')[-2000:]
                    raise RuntimeError(f'upload failed at {offset}/{size} bytes (exit {error.returncode}): {detail}') from error
                offset += length
                if offset == size:
                    return
                if offset % (128 * 1024 * 1024) == 0:
                    print(f'Uploaded {offset}/{size} bytes', flush=True)

    def download(self,source,target):
        Path(target).write_bytes(self.run(['cat',source],binary=True,timeout=300))


def java_mounts(site):
    return [(site['java'],'/java',True),
            (site['java_tzdb'],'/usr/share/javazi-1.8/tzdb.dat',True)]


def resource_helper(site, source, request):
    command=['python3','-u','-c',source,json.dumps(request)]
    image=site.get('resource_helper_image')
    if image:
        if not re.fullmatch(r'sha256:[0-9a-f]{64}',image):
            raise ValueError('resource helper image must use an immutable ID')
        # The same host PID identity, network observations, registry and flock
        # remain authoritative; the container supplies only Python's runtime.
        command=['docker','run','--rm','-i','--pid=host','--network=host',
                 '--mount','type=bind,src='+site['remote_parent']+',dst='+site['remote_parent'],
                 '--mount','type=bind,src=/usr/bin/docker,dst=/usr/bin/docker,readonly',
                 '--mount','type=bind,src=/var/run/docker.sock,dst=/var/run/docker.sock',
                 image,*command]
    return command


def active_webhdfs_endpoint(remote, dataset, rpc, active_host):
    """Use the same HA node for libhdfspp reads and table import writes."""
    import xml.etree.ElementTree as ET
    authority = urlsplit(dataset['prefix']).netloc
    config = ET.fromstring(remote.run(['cat', dataset['conf'] + '/hdfs-site.xml']))
    props = {p.findtext('name', '').strip(): p.findtext('value', '').strip()
             for p in config.findall('property')}
    nodes = props.get('dfs.ha.namenodes.' + authority, '').split(',')
    ip, port = rpc.split(':')
    matches = [node.strip() for node in nodes if node.strip() and
               props.get('dfs.namenode.rpc-address.' + authority + '.' + node.strip())
               in (rpc, active_host + ':' + port)]
    if len(matches) != 1:
        raise ValueError('expected one configured HA node for active RPC ' + rpc)
    protocol = 'https' if props.get('dfs.http.policy') == 'HTTPS_ONLY' else 'http'
    address = props.get('dfs.namenode.' + protocol + '-address.' + authority + '.' + matches[0], '')
    match = re.fullmatch(r'([A-Za-z0-9_.-]+):(\d+)', address)
    if not match or not 1 <= int(match[2]) <= 65535:
        raise ValueError('missing or invalid WebHDFS address for active RPC ' + rpc)
    # Preserve a configured TLS hostname for certificate validation.
    host = ip if match[1] == '0.0.0.0' or (protocol == 'http' and match[1] == active_host) else match[1]
    return protocol + '://' + host + ':' + match[2]


def publication_checks(text, warehouse, manifest):
    receipt = json.loads(text)
    if receipt['dataset'] != manifest or receipt['warehouse'] != warehouse:
        raise ValueError('Iceberg publication does not match the pinned SF10 dataset and warehouse')
    required = {'catalog.json'}
    for table in manifest['tables']:
        base = 'tpcds/' + table['name'] + '/metadata/'
        required.update([base + 'v1.metadata.json', base + 'version-hint.text'])
    files = receipt['files']
    if not required.issubset(files):
        raise ValueError('incomplete Iceberg publication')
    index = {'tables': [{'namespace': 'tpcds', 'name': table['name'],
                         'metadata-location': warehouse + '/tpcds/' + table['name'] + '/metadata/v1.metadata.json'}
                        for table in manifest['tables']]}
    if files['catalog.json'] != hashlib.sha256(json.dumps(index, sort_keys=True).encode()).hexdigest():
        raise ValueError('unexpected Iceberg publication index')
    checks = []
    for name, sha in files.items():
        if (not re.fullmatch(r'[A-Za-z0-9_.-]+(?:/[A-Za-z0-9_.-]+)*', name) or
                any(part in ('.', '..') for part in name.split('/')) or not re.fullmatch('[0-9a-f]{64}', sha)):
            raise ValueError('invalid Iceberg publication file')
        checks.append((sha, 'iceberg/' + name))
    return checks


def publish_hdfs_dataset(remote, site, hdfs, prefix, manifest, args, deployment=None):
    """Install the immutable benchmark once, independently of any Lemo service."""
    warehouse = site['hdfs_dataset']['prefix'] + 'iceberg'
    listing = remote.run([*hdfs, 'dfs', '-ls', '-C', prefix], timeout=90)
    if any(urlsplit(path).path.rstrip('/') == urlsplit(warehouse).path for path in listing.splitlines()):
        return
    print('Publishing the pinned SF10 Iceberg warehouse', flush=True)
    staging = remote.run(['mktemp', '-d', site['remote_parent'] + '/lemo-publication.XXXXXXXXXX']).strip()
    if not re.fullmatch(re.escape(site['remote_parent']) + r'/lemo-publication\.[A-Za-z0-9]{10}', staging):
        raise ValueError('unexpected staging directory')
    pending = prefix + '.publication-' + uuid.uuid4().hex
    try:
        if site['hdfs_dataset'].get('publish_on_host'):
            if deployment is None:
                raise ValueError('host publication requires a leased deployment')
            checksum = deployment.stage_iceberg(staging, warehouse)
        else:
            checksum = stage_controller_iceberg(remote, site, manifest, args, staging, warehouse)
        remote.run(['sha256sum', '-c', '-'], timeout=600,
                   input=checksum + '  ' + staging + '/iceberg.tar\n')
        remote.run(['tar', '-xf', staging + '/iceberg.tar', '-C', staging], timeout=600)
        remote.run([*hdfs, 'dfs', '-mkdir', pending])
        try:
            remote.run([*hdfs, 'dfs', '-put', staging + '/iceberg', pending + '/'], timeout=1800)
            # Move into the existing parent. Hadoop refuses an existing child
            # named iceberg, including a concurrent publisher's completed copy.
            remote.run([*hdfs, 'dfs', '-mv', pending + '/iceberg', prefix], timeout=90)
        finally:
            remote.run([*hdfs, 'dfs', '-rm', '-r', pending], timeout=300)
    finally:
        remote.run(['rm', '-r', '--', staging], timeout=300)


def stage_controller_iceberg(remote, site, manifest, args, staging, warehouse):
    import tempfile
    from test_environment import Environment
    from repository_downloads import sha256
    environment = Environment(ROOT, args, lambda command: subprocess.run(command, check=True))
    environment.ensure({'python'}, prepare=True)
    # Keep the verified source copy, output and archive confined to this installation.
    with tempfile.TemporaryDirectory(dir=ROOT / 'runs', prefix='sf10-publication-') as temp:
        work = Path(temp)
        for table in manifest['tables']:
            for entry in table['files']:
                path = work / entry['file']
                path.parent.mkdir(parents=True, exist_ok=True)
                remote.download(site['dataset'] + '/' + entry['file'], path)
        subprocess.run([environment.python, ROOT / 'scripts/nightly/publish_iceberg.py',
                        work, work / 'iceberg', warehouse], check=True)
        archive = work / 'iceberg.tar'
        with tarfile.open(archive, 'w') as output:
            output.add(work / 'iceberg', arcname='iceberg')
        checksum = sha256(archive)
        remote.upload(archive, staging + '/iceberg.tar')
        return checksum


def build_iceberg_archive(warehouse):
    """Run inside the isolated build image with read-only dataset and wheel mounts."""
    from pathlib import Path
    import shutil
    import subprocess
    import sys
    import tarfile

    root = Path('/tmp/publication')
    shutil.copytree('/source', root)
    sys.path.insert(0, str(root / 'scripts'))
    from run_tests import parser
    from test_environment import Environment
    from repository_downloads import sha256
    environment = Environment(root, parser().parse_args([]), lambda cmd: subprocess.run(cmd, check=True))
    environment.ensure({'python'}, prepare=True)
    subprocess.run([environment.python, root / 'scripts/nightly/publish_iceberg.py',
                    '/dataset', root / 'iceberg', warehouse], check=True)
    archive = Path('/staging/iceberg.tar')
    with tarfile.open(archive, 'x') as output:
        output.add(root / 'iceberg', arcname='iceberg')
    print(sha256(archive), flush=True)


def verify_hdfs_dataset(remote, site, checks, manifest, args=None, deployment=None):
    if deployment is None:
        raise ValueError('HDFS verification requires the verified deployment package')
    dataset = site['hdfs_dataset']
    authority = urlsplit(dataset['prefix']).netloc
    hdfs = ['env', 'JAVA_HOME='+site['java'], 'HADOOP_CONF_DIR='+dataset['conf'],
            dataset['hadoop']+'/bin/hdfs']
    states = remote.run([*hdfs, 'haadmin', '-ns', authority, '-getAllServiceState'])
    active = re.findall(r'^([A-Za-z0-9_.-]+):(\d+)\s+active\s*$', states, re.M)
    if len(active) != 1:
        raise ValueError('expected one active NameNode for '+authority)
    host, port = active[0]
    addresses = {row.split()[0] for row in remote.run(['getent', 'ahostsv4', host]).splitlines() if row.strip()}
    if len(addresses) != 1 or not 1 <= int(port) <= 65535:
        raise ValueError('expected one IPv4 RPC address for '+host)
    endpoint = str(ipaddress.IPv4Address(addresses.pop()))+':'+port
    web_endpoint = active_webhdfs_endpoint(remote, dataset, endpoint, host)
    prefix = 'hdfs://'+endpoint+urlsplit(dataset['prefix']).path
    if args is not None:
        publish_hdfs_dataset(remote, site, hdfs, prefix, manifest, args, deployment)
    receipt = remote.run([*hdfs, 'dfs', '-cat', prefix + 'iceberg/publication.json'])
    checks = checks + publication_checks(receipt, dataset['prefix'] + 'iceberg', manifest)
    # One JVM and one FileSystem for the entire checklist. Keep individual file
    # boundaries, even for empty files, and reject incomplete remote results.
    started = time.monotonic()
    output = remote.run(['env', 'JAVA_HOME='+site['java'], 'HADOOP_CONF_DIR='+dataset['conf'],
                         dataset['hadoop']+'/bin/hadoop', 'jar', deployment.prepared_base+'/full-runner.jar',
                         'HdfsVerify', prefix, str(len(checks))],
                        input=''.join(sha+'  '+prefix+file+'\n' for sha, file in checks), timeout=600)
    if output.strip().splitlines()[-1:] != ['HDFS_SHA256_OK ' + str(len(checks))]:
        raise ValueError('incomplete HDFS SHA-256 verification')
    print(f'Verified {len(checks)} HDFS files in {time.monotonic()-started:.2f}s', flush=True)
    return endpoint, web_endpoint


def verify_spark(remote, directory, expected):
    release = remote.run(['cat', directory + '/RELEASE'])
    if not release.startswith('Spark 3.5.2 (git revision bb7846dd487)'):
        raise ValueError('Spark version differs')
    command = ('set -o pipefail; cd "$1" && find jars -maxdepth 1 -type f -print0 | '
               'sort -z | xargs -0 sha256sum | sha256sum')
    jars = remote.run(['bash', '-c', command, 'spark-jars', directory], timeout=120).split()[0]
    if jars != expected:
        raise ValueError('Spark jars checksum mismatch')
    return release, jars


def preflight(site, args=None, deployment=None):
    remote=Remote(site)
    if site.get('object_source'):
        from bootstrap_duckdb_extensions import PLATFORM_PINS
        if not site.get('extensions'):raise ValueError('object source requires pinned extensions')
        for name, sha in PLATFORM_PINS['linux_amd64'].items():
            archive=site['extensions']+'/'+name+'.gz'
            remote.run(['sha256sum','-c','-'],input=sha+'  '+archive+'\n',timeout=60)
            remote.run(['sh','-c','gzip -dc '+shlex.quote(archive)+' | cmp - '+shlex.quote(site['extensions']+'/'+name+'.duckdb_extension')],timeout=60)
    expected=read(ROOT/'scripts/nightly/dataset.json')
    text=remote.run(['cat',site['dataset']+'/manifest.json'])
    if hashlib.sha256(text.encode()).hexdigest()!=site['dataset_manifest_sha256'] or json.loads(text)!=expected:
        raise ValueError('SF10 manifest differs from pinned data')
    checks=[]
    for table in expected['tables']:
        if not re.fullmatch('[a-z_]+',table['name']):raise ValueError('invalid table name')
        for f in table['files']:
            checks.append((f['sha256'], f['file']))
    if not site.get('hdfs_dataset') and not site.get('object_source'):
        receipt = remote.run(['cat', site['dataset'] + '/iceberg/publication.json'])
        checks.extend(publication_checks(receipt, 'file:///work/dataset/iceberg', expected))
    remote.run(['sh','-c','cd '+shlex.quote(site['dataset'])+' && sha256sum -c -'],
               input='\n'.join(sha+'  '+file for sha, file in checks)+'\n',timeout=300)
    sql_pins=read(ROOT/'scripts/tpcds/query-manifest.json')['query_sha256']
    remote.run(['sh','-c','cd '+shlex.quote(site['dataset'])+' && sha256sum -c -'],
               input='\n'.join(sha+'  queries/'+name for name,sha in sql_pins.items())+'\n',timeout=60)
    hashes=remote.run(['sha256sum',site['java']+'/bin/java',site['oracle_python']+'/_duckdb.abi3.so',site['pg_archive'],site['java_tzdb']]).splitlines()
    from bootstrap_pg import SHA256
    if [line.split()[0] for line in hashes] != [site['java_sha256'],site['oracle_module_sha256'],SHA256,site['java_tzdb_sha256']]:
        raise ValueError('Java/oracle/PG archive checksum mismatch')
    release, jars = verify_spark(remote, site['spark'], site['spark_jars_sha256'])
    for image in set(site['images'].values()):
        data=json.loads(remote.run(['docker','image','inspect',image]))[0]
        if data['Id']!=image or data['Architecture']!='amd64':raise ValueError('runtime image differs')
    hdfs_endpoint = verify_hdfs_dataset(remote, site, checks, expected, args, deployment) if site.get('hdfs_dataset') else None
    memory=remote.run(['cat','/proc/meminfo'])
    loads=remote.run(['cat','/proc/loadavg']).split()
    # Capacity is reserved atomically by admission, not inferred from host load.
    sockets=remote.run(['ss','-lnt'])
    for port in (site['ports'].values() if site.get('_allocation') else []):
        if re.search(r':'+str(port)+r'\s',sockets):raise ValueError('nightly port already occupied: '+str(port))
    facts={'host':site['host'],'time':datetime.now(timezone.utc).isoformat(),
           'hardware':remote.run(['lscpu']),'os_release':remote.run(['cat','/etc/os-release']),
           'memory':memory,'load':loads,
           'disk':remote.run(['df','-Pk',site['remote_parent']]),'spark_release':release,
           'spark_jars_sha256':jars,'dataset_sha256':site['dataset_manifest_sha256']}
    if hdfs_endpoint:
        facts['hdfs_rpc_endpoint'], facts['hdfs_web_endpoint'] = hdfs_endpoint
    print('Nightly remote preflight OK: data, images, fixed archives and allocated ports; no workload services or benchmark SQL started',flush=True)
    return facts


def sync_build_source(snapshot, workspace, delta=False):
    """Synchronize only manifested sources; retain this nightly's deps and Ninja state."""
    import hashlib
    import json
    from pathlib import Path
    import shutil
    snapshot, workspace = Path(snapshot), Path(workspace)
    marker = workspace / 'nightly-build-owner.json'
    owner = {'owner': 'lemo-nightly-build', 'version': 1}
    if workspace.is_symlink():
        raise ValueError('nightly build workspace must not be a symlink')
    if workspace.exists():
        if json.loads(marker.read_text()) != owner:
            raise ValueError('unowned nightly build workspace')
    else:
        workspace.mkdir()
        marker.write_text(json.dumps(owner))
    source = workspace / 'source'
    if source.is_symlink():
        raise ValueError('nightly source directory must not be a symlink')
    source.mkdir(exist_ok=True)
    manifest = json.loads((snapshot / 'source-manifest.json').read_text())
    previous = workspace / 'source-manifest.json'
    old = json.loads(previous.read_text()) if previous.exists() else {}
    for name in set(old) | set(manifest):
        relative = Path(name)
        if (relative.is_absolute() or '..' in relative.parts or
                relative.parts[0] in ('.deps', 'build', 'runs', '.git') or
                not (source / relative).resolve().is_relative_to(source.resolve())):
            raise ValueError('unsafe cached source path: ' + name)
    for name in old.keys() - manifest.keys():
        (source / name).unlink(missing_ok=True)
    for name, checksum in manifest.items():
        incoming, target = snapshot / 'source' / name, source / name
        if incoming.is_file():
            if hashlib.sha256(incoming.read_bytes()).hexdigest() != checksum:
                raise ValueError('snapshot source checksum mismatch: ' + name)
        elif not delta:
            raise ValueError('missing snapshot source: ' + name)
        if target.is_file() and hashlib.sha256(target.read_bytes()).hexdigest() == checksum:
            continue
        if not incoming.is_file():
            raise ValueError('cached source differs from delta base: ' + name)
        target.parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(incoming, target)
        target.chmod(incoming.stat().st_mode)
    previous.write_text(json.dumps(manifest, sort_keys=True))


def complete_package_source(workspace, package):
    """Populate the installable source tree from the verified incremental workspace."""
    import hashlib
    import json
    from pathlib import Path
    import shutil
    workspace, package = Path(workspace), Path(package)
    manifest = json.loads((package / 'source-manifest.json').read_text())
    if manifest != json.loads((workspace / 'source-manifest.json').read_text()):
        raise ValueError('package source manifest differs from build workspace')
    source, destination = workspace / 'source', package / 'source'
    for name, checksum in manifest.items():
        relative = Path(name)
        if (relative.is_absolute() or '..' in relative.parts or
                relative.parts[0] in ('.deps', 'build', 'runs', '.git') or
                not (source / relative).resolve().is_relative_to(source.resolve()) or
                not (destination / relative).resolve().is_relative_to(destination.resolve())):
            raise ValueError('unsafe package source path: ' + name)
        incoming, target = source / relative, destination / relative
        if not incoming.is_file() or hashlib.sha256(incoming.read_bytes()).hexdigest() != checksum:
            raise ValueError('package source checksum mismatch: ' + name)
        if target.is_file() and hashlib.sha256(target.read_bytes()).hexdigest() == checksum:
            continue
        target.parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(incoming, target)
        target.chmod(incoming.stat().st_mode)


def build_workspace_path(root, site):
    return (site['remote_parent'] + '/lemo-nightly-build-' + site['images']['build'].split(':')[1]
            + '-' + hashlib.sha256(str(Path(root).resolve()).encode()).hexdigest()[:16])


def snapshot_build_source(root, directory, remote, site):
    """Both packaged SQL runs and registered native tests use this delta contract."""
    workspace = build_workspace_path(root, site)
    previous = remote.run(['sh', '-c', 'if test -f "$1"; then cat "$1"; fi',
                           'manifest', workspace + '/source-manifest.json']).strip()
    previous = json.loads(previous) if previous else None
    head = subprocess.check_output(['git', 'rev-parse', 'HEAD'], cwd=root, text=True).strip()
    remote_head = remote.run(['git', '-C', workspace + '/source', 'rev-parse', 'HEAD'], check=False).strip()
    if not re.fullmatch(r'[0-9a-f]{40}', remote_head):
        # Some runtime hosts have no Git. Read the same workspace metadata with
        # the already pinned build toolchain instead of assuming a cache miss.
        remote_head = remote.run(['docker', 'run', '--rm', '--network', 'none', '--read-only',
            '--mount', 'type=bind,src=' + workspace + '/source,dst=/source,readonly',
            '--entrypoint', 'git', site['images']['build'], '--git-dir=/source/.git',
            'rev-parse', 'HEAD'], check=False).strip()
    bundle = head != remote_head
    source = snapshot(root, directory, previous=previous, include_bundle=bundle)
    write(directory / 'source-transfer.json', {'delta': previous is not None, 'bundle': bundle})
    return source


def snapshot(root,directory,previous=None,include_bundle=True):
    from run_tests import source_fingerprint
    files=subprocess.check_output(['git','ls-files','-co','--exclude-standard','-z'],cwd=root).decode().split('\0')
    before = source_fingerprint(root)
    manifest={}
    with tarfile.open(directory/'source.tar.gz','w:gz') as archive:
        for name in sorted(set(filter(None,files))):
            # Runtime evidence and managed caches are never source inputs, even
            # when a file below one of these roots was committed to Git.
            if Path(name).parts[0] in ('.deps', 'build', 'runs', '.git'):
                continue
            if Path(name).parts[0] == 'downloads' and name not in (
                    'downloads/manifest.json', 'downloads/README.md', 'downloads/python/requirements-cp312.txt'):
                continue
            path=root/name
            if not path.is_file():continue
            if path.is_symlink() or not path.resolve().is_relative_to(root.resolve()):
                raise ValueError('source symlink is not supported: '+name)
            manifest[name]=digest(path)
            if previous is None or previous.get(name) != manifest[name]:
                archive.add(path,arcname=name,recursive=False)
    write(directory/'source-manifest.json',manifest)
    if include_bundle:
        subprocess.run(['git','bundle','create',str(directory/'source.bundle'),'HEAD'],cwd=root,check=True,capture_output=True)
    after = source_fingerprint(root)
    if before != after or any(digest(root/name)!=value for name,value in manifest.items()):
        raise ValueError('checkout changed while snapshotting; retry after edits stop')
    return after


def make_config(root,site,directory,run_id,source_sha,facts, *, frontend="duckdb"):
    manifest=read(root/'scripts/nightly/dataset.json')
    query_timeout = site.get('nightly_query_timeout_seconds', 300)
    metadata={'time':facts['time'],'series':'sf10-single-host-dynamic-resources-v2',
              'environment':{'host':site['host'],'topology':'single host, two Workers, two Spark Executors','images':site['images'],
                  'cpu_model':re.search(r'^Model name:\s+(.+)',facts['hardware'],re.M)[1],
                  'logical_cpus':int(re.search(r'^CPU\(s\):\s+(\d+)',facts['hardware'],re.M)[1]),
                  'host_memory_kib':int(re.search(r'^MemTotal:\s+(\d+)',facts['memory'],re.M)[1]),
                  'os_release':facts['os_release']},
              'resources':site['resources'], 'dataset':{'scale':10,'path':site['dataset'],'manifest_sha256':site['dataset_manifest_sha256'],
                  'query_manifest_sha256':digest(root/'scripts/tpcds/query-manifest.json'),
                  'tables':len(manifest['tables']),'rows':sum(t['rows'] for t in manifest['tables']),
                  'parquet_bytes':sum(t['parquet_bytes'] for t in manifest['tables'])},
              'procedure':['use the installed package snapshot including its recorded local changes; no build or deployment during tests',
                           'same read-only SF10 Parquet; repository SQL hashes verified',
                           'alternate engine first each round; R0 warmup, R1–R3 formal; no cache clearing',
                           ('lemo DuckDB Frontend CLI launch through full receipt and exit vs Spark spark.sql.collect; service startup excluded'
                            if frontend == 'duckdb' else 'lemo PG request through full receipt; startup excluded'),
                           f'AQE on; 16 partitions; {query_timeout}s query/task budget; duplicate-sensitive comparison; ORDER BY ties accepted only when proven',
                           'DuckDB 2.0.0 same-file oracle; exact except DOUBLE up to 4 ULP; failed attempts explicitly counted'],
              'cohorts':read(root/'scripts/nightly/cohorts.json'),
              'planning_engine':'spark'}
    if site.get('hdfs_dataset'):
        metadata['series'] = 'sf10-hdfs-single-host-dynamic-resources-v1'
        metadata['environment']['hdfs_rpc_endpoint'] = facts['hdfs_rpc_endpoint']
        metadata['environment']['hdfs_web_endpoint'] = facts['hdfs_web_endpoint']
        metadata['dataset'].update(path=site['hdfs_dataset']['prefix'], oracle_path=site['dataset'])
    metadata['procedure'][1] = ('lemo initializes managed tables by SQL from the published SF10 Iceberg catalog; '
                                'Spark and oracle use the pinned source Parquet; SQL hashes verified')
    metadata['series'] += '-spark-planning-iceberg-sql'
    metadata['frontend'] = frontend
    if frontend == 'duckdb':
        metadata['series'] += '-duckdb-frontend'
        metadata['procedure'].append('PG setup only; DuckDB Frontend and oracle use NULLS_LAST')
    if query_timeout != 300:
        metadata['series'] += f'-timeout-{query_timeout}s'
    if query_timeout > 300:
        metadata['procedure'].append(f'Wait up to {query_timeout}s for idle Workers outside SQL timing')
    metadata['procedure'].append('lemo uses the C++ Spark planning engine; unsupported SQL fails without fallback')
    return {'output':str(directory.relative_to(root)),'driver':'builtin-nightly',
            'main_commit':subprocess.check_output(['git','rev-parse','HEAD'],cwd=root,text=True).strip(),
            'source_sha256':source_sha,'queries':list(range(1,100)),'rounds':[0,1,2,3],
            'engines':['lemo','spark'],'nightly':metadata,'run_id':run_id,
            'query_timeout_seconds':query_timeout}


class Deployment:
    def __init__(self,site,directory,run_id):
        self.site,self.directory,self.run_id=site,directory,run_id
        self.remote=Remote(site)
        self.base=site['remote_parent']+'/lemo-nightly-'+run_id
        self.owned=[]

    def docker(self,*args,timeout=90):
        if args and args[0]=='logs':
            # Docker preserves container stdout/stderr separately. Runtime
            # diagnostics use stderr; Remote.run normally returns stdout only.
            return self.remote.run(['sh','-c',shlex.join(['docker',*args])+' 2>&1'],timeout=timeout)
        return self.remote.run(['docker',*args],timeout=timeout)

    def launch(self,role,image,args,cpus,memory,mounts,env=None,user=None,network='host', *, create_only=False):
        name='lemo-nightly-'+self.run_id+'-'+role
        count=len(cpu_list(cpus))
        command=['create'] if create_only else ['run','-d']
        command+=['--name',name,'--label','lemo.nightly='+self.run_id,
                 '--network',network,'--cpuset-cpus',cpus,'--cpus',str(count),
                 '--memory',memory,'--memory-swap',memory,'--pids-limit','2048',
                 '--log-opt','max-size=20m','--log-opt','max-file=2']
        for src,dst,ro in mounts:
            command+=['--mount','type=bind,src='+src+',dst='+dst+(',readonly' if ro else '')]
        for key,value in (env or {}).items():command+=['-e',key+'='+str(value)]
        if user:command+=['--user',str(user)]
        self.owned.append(name)
        write(self.directory/'owned.json',self.owned)
        self.guarded_command([*command, image, *args])
        return name

    def guarded_command(self, command):
        if self.site.get('_allocation'):
            source=(Path(__file__).parent/'nightly_resources.py').read_text()
            request={'action':'launch','remote_parent':self.site['remote_parent'],
                     'run_id':self.run_id,'command':command}
            self.remote.run(resource_helper(self.site,source,request),timeout=120)
        else:
            self.docker(*command)

    def wait(self,filename,seconds,containers):
        if getattr(self, 'progress', None):
            self.progress.stage = '等待 '+filename
        deadline = float('inf') if seconds is None else time.monotonic() + seconds
        while time.monotonic()<deadline:
            result=self.remote.run(['sh','-c','if test -f '+self.base+'/harness-error; then cat '+self.base+'/harness-error; elif test -f '+self.base+'/'+filename+'; then echo READY; fi'])
            if result.strip()=='READY':return
            if result.strip():raise RuntimeError(result[-6000:])
            for name in containers:
                state=self.docker('inspect','--format','{{.State.Running}} {{.State.OOMKilled}}',name).strip()
                if state!='true false':raise RuntimeError('container exited or OOM: '+name)
            time.sleep(3)
        raise TimeoutError('nightly stage timed out: '+filename)

    def cleanup(self, names=None):
        outcomes=[]
        for name in reversed(self.owned if names is None else names):
            try:
                # Unknown launch ACKs must not delete somebody else's container.
                state=json.loads(self.docker('inspect',name))[0]
                if state['Config']['Labels'].get('lemo.nightly')!=self.run_id:
                    raise ValueError('ownership label differs')
                log_error=None
                try:
                    log=self.docker('logs', *([] if getattr(self, 'trace', False) else ['--tail', '1000']), name)
                    (self.directory/(name+'.log')).write_text(log)
                except Exception as error:
                    log_error=str(error)
                self.docker('rm','-f',name)
                outcomes.append({'name':name,'removed':True,'log_error':log_error})
            except ValueError as error:
                outcomes.append({'name':name,'error':str(error)})
            except Exception as error:
                # A previous removal may have succeeded despite a lost reply.
                # Only a successful exact-name inventory proves absence; SSH or
                # Docker failures must retain the reservation for a later retry.
                try:
                    names = self.docker('ps', '-a', '--filter', 'name=^/' + name + '$',
                                        '--format', '{{.Names}}').splitlines()
                    if not names:
                        outcomes.append({'name':name,'removed':True,'already_absent':True})
                        continue
                except Exception:
                    pass
                outcomes.append({'name':name,'error':str(error)})
        write(self.directory/'cleanup.json',outcomes)
        return all(v.get('removed') for v in outcomes)

    def stage_iceberg(self, staging, warehouse):
        site = self.site
        resources = site['resources']
        checks = ('manifest.json', 'python/requirements-cp312.txt')
        self.remote.run(['sha256sum', '-c', '-'], input=''.join(
            digest(ROOT / 'downloads' / item) + '  ' + site['downloads_dir'] + '/' + item + '\n'
            for item in checks))
        mounts = [(site['dataset'], '/dataset', True), (site['downloads_dir'], '/downloads', True),
                  (self.prepared_base + '/source', '/source', True), (staging, '/staging', False)]
        name = self.launch('publication', site['images']['build'], ['sleep', 'infinity'],
                           resources['control_cpus'], resources['control_memory'], mounts,
                           env={'LEMO_DOWNLOADS_DIR': '/downloads'}, network='none')
        try:
            script = inspect.getsource(build_iceberg_archive) + "\nbuild_iceberg_archive(__import__('sys').argv[1])"
            output = self.docker('exec', name, 'python3', '-c', script, warehouse, timeout=1800)
            (self.directory / 'publication.log').write_text(output)
            checksum = output.strip().splitlines()[-1] if output.strip() else ''
            if not re.fullmatch('[0-9a-f]{64}', checksum):
                raise ValueError('missing Iceberg archive checksum')
            return checksum
        finally:
            self.docker('rm', '-f', name)
            self.owned.remove(name)
            write(self.directory / 'owned.json', self.owned)

    def build_step(self, build, command, mode):
        log = self.directory / ((mode + '-prepare.log') if mode in ('environment', 'build') else ('dependency-preflight.log' if mode == '--preflight-only' else 'build-list.log' if mode == '--list' else 'build-prepare.log'))
        report_directory = 'runs/dev-prepare/nightly-' + uuid.uuid4().hex
        try:
            result = self.docker('exec', '-w', '/work/source', build, *command, mode,
                                 '--report-dir', report_directory, timeout=30000)
        except Exception as error:
            log.write_text(str(error))
            try:
                # Copy this invocation's runner evidence before removing its container.
                latest = '/work/source/' + report_directory
                files = self.docker('exec', build, 'ls', latest).splitlines()
                evidence = self.directory / 'build-runner'
                evidence.mkdir(exist_ok=True)
                for name in files:
                    if name in ('report.json', 'report.html') or re.fullmatch(r'command-[0-9]+\.log', name):
                        (evidence / name).write_text(self.docker('exec', build, 'cat', latest + '/' + name))
                details = []
                for path in sorted(evidence.glob('command-*.log')):
                    lines = path.read_text().splitlines()
                    for index, line in enumerate(lines):
                        if 'CMake Error' in line or 'fatal error:' in line or line.startswith('FAILED:'):
                            details.append('\n'.join(lines[index:index + 8]))
                raise RuntimeError(str(error) + '\nBuild diagnostics: ' + str(evidence) + '\n' + '\n'.join(details)[-4000:]) from error
            except RuntimeError:
                raise
            except Exception as collection_error:
                raise RuntimeError(str(error) + '\nDiagnostic collection failed: ' + str(collection_error)) from error
        log.write_text(result)
        return report_directory

    def collect_compiler_cache(self, build):
        settings = compiler_cache_settings(self.site)
        if settings is None:
            return
        report = {'root': settings['root'], 'image': self.site['images']['build'],
                  'scope': 'this preparation; per-run CCACHE_STATSLOG',
                  'version': getattr(self, 'compiler_cache_version', None)}
        try:
            report['statistics'] = json.loads(self.docker(
                'exec', build, 'ccache', '--print-log-stats', '--format=json'))
            self.remote.download(self.base + '/ccache-stats.log', self.directory / 'ccache-stats.log')
        except Exception as error:
            report['collection_error'] = str(error)
        try:
            write(self.directory / 'compiler-cache.json', report)
        except OSError as error:
            print('Could not save compiler cache diagnostics: ' + str(error), flush=True)

    def prepare(self,root,config,build_jobs,facts):
        base=self.base
        # Docker on the build host can omit the missing bind source from its
        # error. Name all required inputs before we transfer the source bundle.
        required = [self.site[k] for k in ('pg_archive', 'java_tzdb')]
        if self.site.get('hdfs_writer_git_bundle'):
            required.append(self.site['hdfs_writer_git_bundle'])
        verify = '''
result=0
sha256sum -c - || result=1
if ! test -d "$1"; then
    printf 'Missing build input directory: %s\\n' "$1" >&2
    result=1
fi
shift
for path do
    if ! test -f "$path"; then
        printf 'Missing build input file: %s\\n' "$path" >&2
        result=1
    fi
done
exit "$result"
'''
        self.remote.run(['sh', '-c', verify, 'nightly-build-inputs', self.site['spark'] + '/jars',
                         self.site['java'] + '/bin/java', *required],
                        input=digest(root / 'downloads/manifest.json') + '  ' + self.site['downloads_dir'] + '/manifest.json\n')
        verify_spark(self.remote, self.site['spark'], self.site['spark_jars_sha256'])
        self.remote.run(['mkdir',base])  # refuse collisions, including stale directories
        self.remote.run(['mkdir',base+'/source',base+'/release',base+'/logs',base+'/results',base+'/spark-results',base+'/oracle',base+'/classes',base+'/events',base+'/conf',base+'/worker',base+'/results/telemetry',base+'/spark-local',base+'/spark-work'])
        transfer = read(self.directory / 'source-transfer.json')
        files = ['source.tar.gz', 'source-manifest.json'] + (['source.bundle'] if transfer['bundle'] else [])
        for file in files:
            self.remote.upload(self.directory/file,base+'/'+file)
        self.remote.run(['tar','-xzf',base+'/source.tar.gz','-C',base+'/source'],timeout=300)
        # Resource admission serializes preparation for this checkout identity.
        # Image identity separates compiler/toolchain caches; runner still verifies pins.
        workspace = build_workspace_path(root, self.site)
        sync_script = inspect.getsource(sync_build_source)+chr(10)+'sync_build_source(*__import__("sys").argv[1:])'+chr(10)
        marker = json.dumps({'owner':'lemo-nightly-build','version':1})
        setup = ('if mkdir '+shlex.quote(workspace)+'; then printf %s '+shlex.quote(marker)+
                 ' > '+shlex.quote(workspace+'/nightly-build-owner.json')+'; else test ! -L '+shlex.quote(workspace)+
                 ' && test "$(cat '+shlex.quote(workspace+'/nightly-build-owner.json')+')" = '+shlex.quote(marker)+' || exit 1; fi; mkdir -p '+shlex.quote(workspace+'/source'))
        self.remote.run(['sh','-c',setup])
        write(self.directory/'build-workspace.json',{'path':workspace,'image':self.site['images']['build'],
                                                   'mode':'incremental','source_sha256':config['source_sha256']})
        # Remove tracked files deleted in the source checkout: git reset recreates only index,
        # not worktree files; the archive is the sole filesystem snapshot.
        dependency_mounts = [
            (self.site.get(key), target, True) for key, target in (
                ('dependencies', '/deps'), ('grpc_archives', '/grpc-cache'),
                ('duckdb_root', '/duckdb-install'), ('hdfspp_root', '/hdfspp-install'),
                ('hdfs_writer_root', '/hdfs-writer-install'),
                ('hdfspp_archive_cache', '/hdfspp-archives'))
        ]
        dependency_mounts.append((self.site.get('grpc_prefix') or self.site.get('grpc_install'),
                                  '/grpc-install', True))
        configured = [mount for mount in dependency_mounts if mount[0]]
        available = set(self.remote.run([
            'sh', '-c', 'for path do if test -d "$path"; then printf "%s\\n" "$path"; fi; done',
            'nightly-dependencies', *(path for path, _, _ in configured)
        ]).splitlines())
        # Check all configured inputs in the container even if a host bind source
        # is absent. Docker would otherwise stop at the first missing mount.
        shared = build_cache_options(self.site)
        self.remote.run(['mkdir', '-p', *(path for path, _, _ in shared['mounts'])])
        duckdb_cache = self.site['remote_parent'] + '/lemo-duckdb-packages-v1'
        self.remote.run(['mkdir', '-p', duckdb_cache])
        mounts = [(self.site['downloads_dir'], '/downloads', True),
                  (duckdb_cache, '/duckdb-cache', True), (base,'/work',False), (base,'/snapshot',True),
                  (base,'/package',False),
                  (workspace+'/source','/work/source',False), (workspace,'/build-cache',False),
                  (self.site['pg_archive'],'/pg-source.tar.bz2',True), (self.site['spark'],'/spark',True),
                  *shared['mounts']]
        cache_settings = compiler_cache_settings(self.site)
        mounts += [mount for mount in configured if mount[0] in available]
        if self.site.get('hdfs_writer_git_bundle'):
            mounts.append((self.site['hdfs_writer_git_bundle'], '/hdfs-native.bundle', True))
        pytest_env = stage_pytest_wheels(root, self.directory, self.remote, base, self.site)
        r=self.site['resources']
        build=self.launch('build',self.site['images']['build'],['sleep','infinity'],
                          self.site.get('_build_cpu_affinity', r['control_cpus']),
                          self.site['build_memory'],mounts+java_mounts(self.site),
                          env={**(cache_settings['environment'] if cache_settings else {}),
                               'LEMO_DOWNLOADS_DIR': '/downloads', **pytest_env}, network='host')
        self.docker('exec',build,'python3','-c',sync_script,'/snapshot','/build-cache',
                    *(['1'] if transfer['delta'] else []),timeout=300)
        if transfer['bundle']:
            self.docker('exec','-w','/work/source',build,'sh','-c',
                        'git init -q && git fetch -q /work/source.bundle HEAD && git reset --mixed -q FETCH_HEAD',timeout=300)
        command=['python3','scripts/prepare_dev.py','--with-metadata',
                 '--downloads-dir','/downloads',
                 '--pg-source-archive','/pg-source.tar.bz2', *shared['arguments'],
                 '--dependency-reuse', config.get('dependency_reuse', 'auto'),
                 '--cache-from','/duckdb-cache',
                 '--cache-from','/grpc-cache','--cache-from','/deps',
                 '--build-type',config.get('build_type', 'Release'),
                 '--jobs','1','--build-jobs',str(build_jobs),'--prepare-timeout',str(config.get('prepare_timeout', 14400))]
        if config.get('build_keep_going'):
            command += ['--build-keep-going']
        if config.get('optimization'):
            command += ['--optimization', config['optimization']]
        source = self.site.get('object_source', {})
        environment = source.get('environment', {})
        backend = environment.get('LEMO_STORAGE_HDFS_READ_BACKEND', '')
        hdfs_read = any(uri.startswith('hdfs://') for uri in
                        (source.get('prefix', ''), environment.get('LEMO_STORAGE_RESULT_ROOT_URI', '')))
        # Site configuration supplies locations and requested features only.
        # prepare_dev/run_tests owns all reuse, provenance and build decisions.
        for configured_path, option, mounted_path in (
                (self.site.get('duckdb_root'), '--duckdb-root', '/duckdb-install'),
                (self.site.get('grpc_prefix') or self.site.get('grpc_install'), '--grpc-prefix', '/grpc-install'),
                (self.site.get('hdfspp_root'), '--hdfspp-root', '/hdfspp-install'),
                (self.site.get('hdfs_writer_root'), '--hdfs-writer-root', '/hdfs-writer-install'),
                (self.site.get('hdfspp_archive_cache'), '--hdfspp-archive-cache', '/hdfspp-archives')):
            if configured_path:
                command += [option, mounted_path]
        if self.site.get('hdfspp_root') or self.site.get('hdfs_dataset') or backend == 'libhdfspp' or (not backend and hdfs_read):
            command += ['--with-hdfspp']
        if config.get('duckdb_parquet_diagnostics'):
            command += ['--duckdb-parquet-diagnostics']
        if cache_settings:
            command += ['--compiler-cache', 'ccache']
            self.compiler_cache_version = self.docker('exec', build, 'ccache', '--version').strip()
            self.docker('exec', build, 'python3', '-c',
                        'from pathlib import Path; Path("/work/ccache-stats.log").touch(exist_ok=False)')
        if environment.get('LEMO_STORAGE_HDFS_RESULT_WRITE_BACKEND') == 'native' or self.site.get('hdfs_dataset') or source.get('prefix','').startswith('hdfs://'):
            command += ['--with-hdfs-writer']
        if self.site.get('hdfs_writer_git_bundle'):
            command += ['--hdfs-writer-git-bundle','/hdfs-native.bundle']

        if getattr(self, 'progress', None):
            self.progress.update('统一编译入口准备依赖及缓存；不执行独立预检')
        if getattr(self, 'progress', None):
            self.progress.update('统一编译入口准备依赖并增量构建；不执行 SQL')

        compiler_output=self.docker('exec',build,'/java/bin/java','-cp','/spark/jars/*','scala.tools.nsc.Main',
                                    '-usejavacp','-d','/work/classes','/work/source/scripts/nightly/FullRunner.scala',timeout=300)
        (self.directory/'spark-compile.log').write_text(compiler_output)
        self.docker('exec', build, '/java/bin/javac', '-proc:none', '-cp', '/spark/jars/*',
                    '-d', '/work/classes', '/work/source/scripts/nightly/HdfsVerify.java', timeout=300)
        self.docker('exec',build,'/java/bin/jar','cf','/work/full-runner.jar','-C','/work/classes','.')
        try:
            build_report = self.build_step(build, [*command, '--phase'], 'all')
            report = json.loads(self.docker('exec', build, 'cat', '/work/source/' + build_report + '/report.json'))
            write(self.directory/'build-dependencies.json', report.get('dependency_preflight', report.get('native_components', {})))

        finally:
            self.collect_compiler_cache(build)

        # Compare remote snapshot identity with the sending checkout before packaging.
        receipt=json.loads(self.docker('exec',build,'cat','/work/source/build/test-runner/test-runner.json'))
        if receipt['source_sha256']!=config['source_sha256']:raise ValueError('remote source snapshot differs')
        write(self.directory/'build-receipt.json',receipt)
        package_source_script = inspect.getsource(complete_package_source) + chr(10) + 'complete_package_source(*__import__("sys").argv[1:])' + chr(10)
        self.docker('exec', build, 'python3', '-c', package_source_script, '/build-cache', '/package', timeout=300)
        self.docker('exec','-w','/work/source',build,'python3','modules/application/deployment/deploy_cluster.py','pack','--source','/work/source',
                    '--build','/work/source/build/test-runner','--pg-deps',receipt['dependencies']['pg'],'--duckdb-root',receipt['dependencies']['duckdb'],'--output','/work/release.tar.gz',timeout=1800)
        self.docker('exec',build,'tar','-xzf','/work/release.tar.gz','-C','/work/release',timeout=300)
        self.docker('exec',build,'chmod','-R','a+rX','/work/release')
        self.remote.run(['chmod','777',base,base+'/results',base+'/results/telemetry',base+'/logs',base+'/worker'])
        run={'run_id':self.run_id,'master_endpoint':self.site['host']+':'+str(self.site['ports']['master']),
             'manifest':read(root/'scripts/nightly/dataset.json'),'oracle_module_sha256':self.site['oracle_module_sha256']}
        write(self.directory/'run.json',run)
        self.remote.upload(self.directory/'run.json',base+'/run.json')
        self.remote.download(base+'/release/manifest.json',self.directory/'release-manifest.json')
        write(self.directory/'prepared-artifacts.json', {'spark_jar_sha256':self.remote.run(['sha256sum',base+'/full-runner.jar']).split()[0]})
        self.docker('rm','-f',build)
        self.owned.remove(build)
        print('Nightly isolated build/package prepared; no SQL executed',flush=True)

    def compute_plan(self, config, mounts, env, source):
        if not source:
            raise ValueError('nightly compute requires an HDFS or S3 warehouse')
        site = self.site
        resources = site['resources']
        host = site['host']
        master = f'{host}:{site["ports"]["master"]}'
        validate_environment(env)
        native_env = {key: value for key, value in env.items()
                      if key.startswith(('LEMO_',))}
        container_env = {key: value for key, value in env.items()
                         if not key.startswith(('LEMO_',))}
        runtime_filter = config.get('runtime_filter')
        timeout_ms = config.get('query_timeout_seconds', 300) * 1000
        options = {'--query-aqe-enabled': 'off' if runtime_filter is not None else 'on',
                   '--task-execution-timeout-ms': timeout_ms, '--task-admission-timeout-ms': timeout_ms}
        if runtime_filter is not None:
            options['--query-optimizer-rule'] = 'runtime-filter=' + runtime_filter
        if 'cbo_join_reorder' in config:
            options['--query-cbo-enabled'] = 'on'
            options['--query-cbo-join-reorder-enabled'] = config['cbo_join_reorder']
        elif config.get('mode') == 'lemo-trace' and 'trace_cbo' in config:
            options['--query-cbo-enabled'] = config['trace_cbo']
        catalog = f'{host}:{site["ports"]["metadata"]}'
        tables = read(self.directory/'run.json')['manifest']['tables']
        options['--master-catalog-table'] = [
            f"external_{t['name']}=external.tpcds.{t['name']}" for t in tables]
        if source and site.get('extensions'):
            options['--master-extension-directory'] = '/extensions'
        metadata_env = {key:value for key,value in native_env.items() if key.startswith(('LEMO_STORAGE_HDFS_','LEMO_STORAGE_S3_'))}
        if source:
            metadata_env['LEMO_METADATA_WAREHOUSE_URI'] = (urlsplit(source['prefix']).scheme+'://' + urlsplit(source['prefix']).netloc +
                '/lemo/nightly/' + self.run_id + '/warehouse')
            native_env['LEMO_METADATA_WAREHOUSE_URI'] = metadata_env['LEMO_METADATA_WAREHOUSE_URI']
        master_config = dict(master_listen_endpoint=master, master_advertise_host=host, master_state_directory='/work/instances/control/master',
                             master_frontend_roles=['bench'], master_metadata_endpoint=catalog,
                             master_managed_namespaces={'business':'local.nightly'},
                             options=options, environment=native_env)
        metadata_config = dict(metadata_listen_endpoint=catalog,metadata_state_directory='/work/instances/control/metadata',
                               environment=metadata_env)
        instances = [('control', 'master', master_config, resources['control_cpus'],
                      resources['control_memory'], mounts)]
        worker_env = {**native_env, 'LEMO_WORKER_RESOURCE_MODE': 'shared'}
        if config.get('mode') == 'lemo-trace' and config.get('duckdb_parquet_diagnostics'):
            # DuckDB's patched Parquet extension reads the process environment,
            # independently of the session trace bit propagated to Worker Tasks.
            worker_env['LEMO_QUERY_TRACE_ENABLED'] = '1'
            if 'hdfs_scan_ranges' in config:
                worker_env['LEMO_WORKER_TRACE_HDFS_SCAN_RANGES'] = str(config['hdfs_scan_ranges'])
        for index in range(len(resources['worker_cpus'])):
            name = f'worker{index}'
            worker_config = dict(worker_master_endpoint=master, worker_listen_endpoint=f'{host}:{site["ports"][name]}', worker_advertise_host=host,
                                 worker_state_directory=f'/work/instances/{name}', worker_slots=resources['slots'],
                                 worker_engine_threads=resources['threads'], worker_engine_memory_bytes=resources['worker_execution_bytes'],
                                 options={'--worker-heartbeat-interval-ms': 1000},
                                 environment=worker_env)
            instances.append((name, 'worker', worker_config, resources['worker_cpus'][index],
                              resources['worker_memory'],
                              [mount for mount in mounts if mount[1] != '/work/dataset'] if source else mounts))
        return instances, metadata_config, container_env

    def start_compute(self, config, mounts, env, source):
        instances, metadata_config, container_env = self.compute_plan(config, mounts, env, source)
        for name, role, settings, _, _, _ in [*instances, ('control', 'metadata', metadata_config, None, None, None)]:
            relative = Path('instances') / name
            if name == 'control':
                relative /= role
            local = self.directory / relative / 'conf' / (role + '.conf')
            local.parent.mkdir(parents=True, exist_ok=True)
            write(local, settings)
            remote = f'{self.base}/{relative.as_posix()}'
            self.remote.run(['install', '-d', '-m', '755', remote + '/conf'])
            # The unprivileged launcher writes its snapshot into the instance directory.
            self.remote.run(['chown', '1001:1001', remote])
            self.remote.run(['chmod', '755', remote])
            self.remote.upload(local, remote + '/conf/' + local.name)
            self.remote.run(['chmod', '644', remote + '/conf/' + local.name])
        # Initialize once during installation, never during trace updates or rollback.
        _, _, _, cpus, memory, control_mounts = instances[0]
        initializer = self.launch('catalog-init', self.site['images']['lemo'],
                                  ['python3', '/work/release/modules/application/runtime/start_role.py', 'metadata',
                                   '--instance-dir', '/work/instances/control/metadata', '--initialize-catalog'],
                                  cpus, memory, control_mounts, container_env, 1001)
        status = self.docker('wait', initializer).strip()
        if not self.cleanup([initializer]):
            raise RuntimeError('could not retire Catalog initializer')
        self.owned.remove(initializer)
        write(self.directory / 'owned.json', self.owned)
        if status != '0':
            raise RuntimeError('Catalog initialization failed: ' + status)
        return self.launch_compute(instances, container_env)

    def launch_compute(self, instances, container_env, prefix=''):
        return [self.launch(prefix + name, self.site['images']['lemo'],
                            ['python3', '/work/release/modules/application/runtime/start_role.py', 'common' if role=='master' else role,
                             '--instance-dir', '/work/instances/' + name],
                            cpus, memory, role_mounts, container_env, 1001)
                for name, role, _, cpus, memory, role_mounts in instances]

    def compute_inputs(self,config):
        self.trace = config.get('mode') == 'lemo-trace'
        s,b=self.site,self.base
        mounts=[(b,'/work',False),(s['dataset'],'/work/dataset',True)]
        if getattr(self, 'prepared_base', None):
            mounts += [(self.prepared_base+'/release','/work/release',True),
                       (self.prepared_base+'/source','/work/source',True)]
        rpc_ms = (config.get('query_timeout_seconds', 300) + 60) * 1000
        env={'LD_LIBRARY_PATH':'/work/release/lib:/work/release/pg/install/lib','USER':'bench','LOGNAME':'bench','HOME':'/home/bench','LEMO_FRONTEND_PG_RPC_TIMEOUT_MS':str(rpc_ms),'TMPDIR':'/work/worker'}
        source = s.get('object_source')
        if source:
            if config.get('mode') != 'lemo-trace':raise ValueError('object source requires selected-query observation')
            prefix = source['prefix']
            if not prefix.startswith(('s3://','hdfs://')) or not prefix.endswith('/') or any(c in prefix for c in '?#[*\\\r\n'):
                raise ValueError('invalid exact object source prefix')
            allowed={'LEMO_STORAGE_S3_ENDPOINT','LEMO_STORAGE_S3_URL_STYLE','LEMO_STORAGE_S3_SSL_ENABLED','LEMO_STORAGE_S3_CONDITIONAL_DELETE_SUPPORTED','AWS_REGION','LEMO_STORAGE_HDFS_WEB_ENDPOINT','LEMO_STORAGE_HDFS_AUTHORITY','LEMO_STORAGE_HDFS_USER',
                     'LEMO_STORAGE_HDFS_READ_BACKEND','LEMO_STORAGE_HDFS_TABLE_WRITE_BACKEND','LEMO_STORAGE_HDFS_RPC_ENDPOINT','LEMO_STORAGE_HDFS_RESULT_WRITE_BACKEND','HADOOP_CONF_DIR','LEMO_STORAGE_RESULT_ROOT_URI'}
            validate_environment(source.get('environment', {}))
            if not set(source.get('environment',{})) <= allowed:raise ValueError('unsupported object source environment')
            env.update(source.get('environment',{}))
            if not s.get('extensions'):raise ValueError('object source requires a verified extensions directory')
            mounts.append((s['extensions'],'/extensions',True))
        elif s.get('hdfs_dataset'):
            prefix = s['hdfs_dataset']['prefix']
            source = {'prefix': prefix}
            env.update(LEMO_STORAGE_HDFS_READ_BACKEND='libhdfspp',
                       LEMO_STORAGE_HDFS_AUTHORITY=urlsplit(prefix).netloc,
                       LEMO_STORAGE_HDFS_WEB_ENDPOINT=config['nightly']['environment']['hdfs_web_endpoint'],
                       LEMO_STORAGE_HDFS_USER='bench',
                       LEMO_STORAGE_HDFS_RPC_ENDPOINT=config['nightly']['environment']['hdfs_rpc_endpoint'])
            if s['hdfs_dataset'].get('table_write_backend') == 'native':
                env['LEMO_STORAGE_HDFS_TABLE_WRITE_BACKEND'] = 'native'
            if config.get('native_hdfs_results'):
                env.update(LEMO_STORAGE_RESULT_ROOT_URI='hdfs://' + urlsplit(prefix).netloc +
                               '/lemo/nightly/' + self.run_id + '/results',
                           LEMO_STORAGE_HDFS_RESULT_WRITE_BACKEND='native',
                           LEMO_QUERY_RESULT_ARCHIVE_RETENTION_MS='5000')
        else:
            raise ValueError('nightly compute requires an HDFS or S3 warehouse')
        env['LEMO_EXTENSION_DIRECTORY']='/extensions'
        if config.get('mode') == 'lemo-trace':
            env['LEMO_WORKER_SHUFFLE_PARQUET_EXPERIMENT'] = config.get('parquet_experiment','baseline')
            for key, value in config.get('shuffle_output_budgets', {}).items():
                env['LEMO_WORKER_SHUFFLE_OUTPUT_' + key.upper() + '_BYTES'] = str(value)
        validate_environment(env)
        return mounts, env, source

    @staticmethod
    def frontend_environment(env):
        return [arg for key, value in env.items() if key.startswith('LEMO_')
                for arg in ('-e', f'{key}={value}')]

    def install(self,config):
        s,r,b=self.site,self.site['resources'],self.base
        mounts, env, source = self.compute_inputs(config)
        workload=self.start_compute(config,mounts,env,source)
        control=workload[0]
        run=read(self.directory/'run.json')
        run.update(metadata_endpoint=f'{s["host"]}:{s["ports"]["metadata"]}',
                   external_connector='iceberg-static',
                   external_warehouse=source['prefix'] + 'iceberg')
        write(self.directory/'run.json',run)
        self.remote.upload(self.directory/'run.json',b+'/run.json')
        # The client waits for two registered idle Workers before signalling ready.
        # A detached exec can exit before Python installs its error handler.
        # The long-lived control container does not reflect that exit.
        client = ('python3 /work/source/scripts/nightly/lemo_client.py > /work/logs/lemo.log 2>&1; '
                  'rc=$?; if [ ! -f /work/lemo.ready ] && [ ! -s /work/harness-error ]; then '
                  'echo "lemo client exited before readiness (status $rc), see logs/lemo.log" > /work/harness-error; '
                  'fi; touch /work/lemo-client-exited; exit "$rc"')
        self.docker('exec','-d',*self.frontend_environment(env),control,
                    'sh','-c',client)
        self.wait('lemo.ready', s.get('lemo_ready_timeout_seconds', 180) or None, workload)
        once=config.get('mode') in ('lemo-single-round', 'lemo-trace')
        self.runtime = {'workload': workload, 'mounts': mounts}
        if not once:
            sequential = config.get('sequential_engines', False)
            sm=[(b,b,False),(s['dataset'],b+'/dataset',True),(s['spark'],'/spark',True),*java_mounts(s)]
            se={'JAVA_HOME':'/java','SPARK_HOME':'/spark','SPARK_CONF_DIR':b+'/conf','HADOOP_CONF_DIR':b+'/conf','SPARK_LOCAL_IP':s['host'],'SPARK_LOCAL_DIRS':b+'/spark-local','SPARK_WORKER_DIR':b+'/spark-work','SPARK_SCALA_VERSION':'2.12','SPARK_DAEMON_JAVA_OPTS':'-XX:ParallelGCThreads=2 -XX:ConcGCThreads=1'}
            endpoint='spark://'+s['host']+':'+str(s['ports']['spark_master'])
            sc=self.launch('spark-control',s['images']['spark'],['/java/bin/java','-Xmx1g','-cp','/spark/jars/*','org.apache.spark.deploy.master.Master','--host',s['host'],'--port',str(s['ports']['spark_master']),'--webui-port',str(s['ports']['spark_master_ui'])],r['control_cpus'],r['control_memory'],sm,se,create_only=sequential)
            sw=self.launch('spark-worker',s['images']['spark'],['/java/bin/java','-Dspark.home=/spark','-Xmx1g','-cp','/spark/jars/*','org.apache.spark.deploy.worker.Worker','--host',s['host'],'--port',str(s['ports']['spark_worker']),'--webui-port',str(s['ports']['spark_worker_ui']),'--cores','16','--memory','32g','--work-dir',b+'/spark-work',endpoint],r['spark_worker_cpus'],r['spark_worker_memory'],sm,se,create_only=sequential)
            submit=['/spark/bin/spark-submit','--master',endpoint,'--class','FullRunner','--driver-memory',r['driver_memory']]
            conf={'spark.executor.memory':r['executor_memory'],'spark.executor.cores':'8','spark.executor.instances':'2','spark.cores.max':'16','spark.default.parallelism':'16','spark.sql.shuffle.partitions':'16','spark.sql.files.minPartitionNum':'16','spark.sql.adaptive.enabled':'true','spark.sql.ansi.enabled':'false','spark.sql.session.timeZone':'UTC','spark.driver.host':s['host'],'spark.driver.bindAddress':s['host'],'spark.ui.port':str(s['ports']['spark_driver_ui']),'spark.eventLog.enabled':'true','spark.eventLog.dir':'file://'+b+'/events','spark.sql.warehouse.dir':'file://'+b+'/warehouse','spark.hadoop.fs.defaultFS':'file:///','spark.executor.extraJavaOptions':'-XX:ParallelGCThreads=4 -XX:ConcGCThreads=2'}
            for k,v in conf.items():submit+=['--conf',k+'='+v]
            submit+=['--driver-java-options','-XX:ParallelGCThreads=4 -XX:ConcGCThreads=2',b+'/full-runner.jar',b]
            write(self.directory/'spark-command.json',submit)
            if sequential:
                self.runtime['pending_spark'] = {'containers': [sc, sw], 'submit': submit}
            else:
                self.submit_spark([sc, sw], submit)
                workload += [sc,sw]
        return self.runtime

    def submit_spark(self, containers, submit):
        self.docker('exec','-d',containers[0],'sh','-c',
                    'exec '+shlex.join(submit)+' > '+self.base+'/logs/spark.log 2>&1')
        self.wait('spark.ready',180,containers)

    def switch_to_spark(self, workload, pending):
        # Keep the original lease. Do not start even the first Spark process
        # until every Lemo container has stopped and released its memory.
        self.wait('lemo-client-exited', 90, workload)
        for name in workload:
            self.docker('stop', '--time', '30', name)
        for name in workload:
            if self.docker('inspect', '--format', '{{.State.Status}} {{.State.OOMKilled}}', name).strip() != 'exited false':
                raise RuntimeError('Lemo shutdown not confirmed: ' + name)
        containers = pending['containers']
        for name in containers:
            self.guarded_command(['start', name])
        self.submit_spark(containers, pending['submit'])
        return containers

    def run_rounds(self, config, workload, round_seconds):
        def run(engine, round_id, active):
            print('Nightly %s R%d' % (engine, round_id), flush=True)
            self.remote.run(['touch', self.base + '/turn-' + engine + '-' + str(round_id)])
            self.wait(engine + '-round' + str(round_id) + '.done', round_seconds, active)

        if config.get('sequential_engines'):
            for round_id in config['rounds']:
                run('lemo', round_id, workload)
            workload = self.switch_to_spark(workload, self.runtime['pending_spark'])
            for round_id in config['rounds']:
                run('spark', round_id, workload)
        else:
            once = config.get('mode') in ('lemo-single-round', 'lemo-trace')
            for round_id in config['rounds']:
                engines = ['lemo'] if once else ['lemo','spark'] if round_id % 2 == 0 else ['spark','lemo']
                for engine in engines:
                    run(engine, round_id, workload)
        return workload

    def wait_result_cleanup(self, failed=False, *, persistent_root=None):
        # Catalog holds the durable Master and Worker journals for this deployment.
        deployment_root = persistent_root or self.base
        marker_root = self.base + '/results' if persistent_root else self.base
        roots = [deployment_root + '/instances/control/metadata/data/result-journals']
        report = self.directory / 'result-cleanup.json'
        evidence = dict(backend='native', status='unknown', journal_root=roots[0],
                        root_uri='hdfs://' + urlsplit(self.site['hdfs_dataset']['prefix']).netloc +
                                 '/lemo/nightly/' + self.run_id + '/results')
        deadline = time.monotonic() + 60
        try:
            while True:
                # A failing harness can leave its detached client active.
                # Never infer completion from empty journals while it can submit.
                if not failed or self.remote.run(['find', marker_root, '-maxdepth', '1', '-name',
                                                  'lemo-client-exited', '-print'], timeout=5).strip():
                    pending = self.remote.run(['find', *roots, '-name', '*.pb', '-print', '-quit'],
                                              timeout=5).strip()
                    evidence.update(checked_directories=len(roots), status='pending' if pending else 'drained')
                    if not pending:
                        write(report, dict(evidence, pending_records=0))
                        return
                if time.monotonic() >= deadline:
                    raise RuntimeError('HDFS result cleanup did not drain before shutdown')
                time.sleep(1)
        except BaseException:
            write(report, dict(evidence, recovery='Inspect the deployment-specific Catalog result '
                               'journals with its stable Worker identity before reclaiming the private root.'))
            raise

    def submit_trace(self, config):
        """Use the installed services but isolate every marker, result and Oracle."""
        token = self.directory.name
        if not re.fullmatch('[a-z0-9-]+', token):
            raise ValueError('invalid submission id')
        parent = self.base
        base = parent + '/submissions/' + token
        self.remote.run(['mkdir', '-p', parent + '/submissions'])
        self.remote.run(['mkdir', base])
        self.remote.run(['mkdir', '-m', '777', base+'/results', base+'/spark-results', base+'/oracle'])
        self.remote.upload(self.directory / 'run.json', base + '/run.json')
        since = self.remote.run(['date', '+%s.%N']).strip()
        self.base = base
        try:
            return self.execute(config, persistent_root=parent, since=since)
        finally:
            self.base = parent

    def execute(self,config, *, persistent_root=None, since=None):
        runtime = getattr(self, 'runtime', None)
        if runtime is None:
            raise ValueError('No installed deployment; run install_deploy.py first')
        s,r,b=self.site,self.site['resources'],self.base
        workload, mounts = runtime['workload'], runtime['mounts']
        once=config.get('mode') in ('lemo-single-round', 'lemo-trace')
        from nightly.cpu_profile import CPUProfile
        round_seconds = max(33000, (config.get('query_timeout_seconds', 300) + 30) * len(config.get('queries', [])))
        try:
            with CPUProfile(self, config):
                if persistent_root:
                    self.docker('exec', workload[0], 'python3', '/work/source/scripts/nightly/lemo_client.py',
                                self.directory.name, timeout=round_seconds * len(config['rounds']))
                else:
                    workload = self.run_rounds(config, workload, round_seconds)
        except BaseException:
            if config.get('native_hdfs_results'):
                try:
                    self.wait_result_cleanup(failed=True, persistent_root=persistent_root)
                except BaseException as error:
                    print('HDFS result cleanup unconfirmed:', error, flush=True)
            raise
        if config.get('native_hdfs_results'):
            self.wait_result_cleanup(persistent_root=persistent_root)
        # Persistent traces reserve Oracle memory alongside the idle services.
        if persistent_root:
            mounts = [(b if dst == '/work' else src, dst, ro) for src, dst, ro in mounts]
            for name in workload:
                log = self.docker('logs', '--since', since, name)
                (self.directory / (name + '.log')).write_text(log)
            self.remote.run(['cp', '-r', persistent_root + '/logs', b + '/logs'])
        else:
            for name in workload:self.docker('stop','--time','30',name)
        if not (config.get('trace_skip_oracle') or config.get('skip_oracle')):
            oracle=self.launch('oracle',s['images']['lemo'],['python3','/work/source/scripts/nightly/oracle.py'],r['spark_worker_cpus'],'48g',mounts+[(s['oracle_python'],'/oracle-python',True)],{'PYTHONPATH':'/oracle-python'})
            self.wait('oracle.done',round_seconds,[oracle])
            if persistent_root:
                if not self.cleanup([oracle]):
                    raise RuntimeError('could not release trace Oracle')
                self.owned.remove(oracle)
        elif persistent_root:
            write(self.directory / 'cleanup.json', [])
        # Keep the evidence layout without archiving role configuration or Catalog data.
        role_logs = (persistent_root or b) + '/instances/control/master/logs'
        self.remote.run(['sh', '-c', 'if test -d "$1"; then mkdir -p "$2" && cp -R "$1" "$2/"; fi',
                         'collect-master-logs', role_logs, b + '/results/master'])
        data=self.remote.run(['tar','-czf','-','--exclude=results/frontend','--exclude=results/socket','--exclude=results/password','--exclude=oracle/temp','-C',b,'results','spark-results','oracle','logs'],binary=True,timeout=600)
        bundle=self.directory/'evidence.tar.gz';bundle.write_bytes(data)
        extract_evidence(bundle, self.directory)
        write(self.directory/'nightly-config.json',config)
        if once:
            from nightly_compare import assemble_lemo_once
            report=assemble_lemo_once(self.directory,config)
        else:
            assemble(self.directory,config)
            report=preview(self.directory,config)
        if config.get('mode') == 'lemo-trace':
            return report
        (self.directory/'report.html').write_text((self.directory/'nightly.html').read_text())
        return report


class Progress:
    """A live report exists from startup, including on failure; no implicit archive."""
    def __init__(self, directory, interval=60):
        self.directory = directory
        self.interval = interval
        self.guard = threading.Lock()
        self.stage = '初始化'
        self.stop = threading.Event()
        self.thread = threading.Thread(target=self.loop, daemon=True)

    def update(self, stage, terminal=False):
        with self.guard:
            self._update(stage, terminal)

    def _update(self, stage, terminal=False):
        self.stage = stage
        temporary = self.directory/'state.json.tmp'
        write(temporary, {'status': stage, 'time': datetime.now(timezone.utc).isoformat()})
        temporary.replace(self.directory/'state.json')
        path = self.directory/'nightly.html'
        if terminal:
            self.stop.set()
        # Installation and execution share a directory. Replace the previous
        # stage's heartbeat, but never a rendered SQL report.
        header = '<!doctype html><meta charset="utf-8"><h1>Nightly 状态</h1>'
        if (not (self.directory/'nightly.json').exists() and not (self.directory/'lemo-single-round.json').exists()
                and (not path.exists() or path.read_text().startswith(header))):
            path.write_text(header + '<p>' + html.escape(stage) + '</p><p>尚未归档；此页仅显示阶段状态。</p>')
        print('Nightly: '+stage+' | Report: '+str(path), flush=True)

    def loop(self):
        while not self.stop.wait(self.interval):
            with self.guard:
                if not self.stop.is_set():
                    self._update(self.stage)

    def __enter__(self):
        self.update(self.stage)
        self.thread.start()
        return self

    def __exit__(self, *args):
        self.stop.set()
        self.thread.join()


class ResourceLease:
    def __init__(self,remote,site,root,run_id,prepare,once,exclusive, *, sequential=False):
        self.remote=remote
        self.site=copy.deepcopy(site)
        self.process=None
        r=site['resources']
        control=len(cpu_list(r['control_cpus']))
        workers=[len(cpu_list(c)) for c in r['worker_cpus']]
        execution=max(sum(workers),len(cpu_list(r['spark_worker_cpus'])))
        if prepare:
            memory = memory_bytes(site['build_memory'])
        else:
            lemo = len(workers) * memory_bytes(r['worker_memory']) + memory_bytes(r['control_memory'])
            spark = 0 if once else memory_bytes(r['spark_worker_memory']) + memory_bytes(r['control_memory'])
            # Oracle runs after all engines stop. Alternating engines remain resident together.
            memory = max(memory_bytes('48g'), max(lemo, spark) if sequential else lemo + spark)
        self.control=control
        self.workers=workers
        self.request={'run_id':run_id,'host':site['host'],'remote_parent':site['remote_parent'],
                      'exclusive':exclusive,'cpu_count':site.get('build_cpus', control) if prepare else control+execution,
                      'memory':memory,'disk':memory_bytes(site.get('minimum_run_disk','32g')),
                      'host_reserve':memory_bytes(site.get('host_memory_reserve','16g')),
                      'port_names':[k for k in site['ports'] if prepare or not once or not k.startswith('spark_')],
                      'wait_seconds':site.get('resource_wait_seconds',600),
                      'service_containers':site.get('service_containers',{}),
                      'build_key':hashlib.sha256(str(root).encode()).hexdigest() if prepare else None}

    def acquire(self,progress):
        source=(Path(__file__).parent/'nightly_resources.py').read_text()
        command=[*self.remote.prefix,'ssh',*self.remote.options,self.remote.target,
                 shlex.join(resource_helper(self.site,source,self.request))]
        self.process=subprocess.Popen(command,stdin=subprocess.PIPE,stdout=subprocess.PIPE,
                                      stderr=subprocess.PIPE,env=self.remote.environment)
        while True:
            line=self.process.stdout.readline()
            if not line:
                error=self.process.stderr.read().decode(errors='replace')
                raise RuntimeError('remote resource admission failed: '+error[-2000:])
            event=json.loads(line)
            if 'allocated' not in event:
                progress.update('等待远端资源：'+event.get('waiting','资源不足'))
                continue
            allocation=event['allocated']
            site=self.site
            site['_allocation']=allocation
            site['ports']=allocation['ports']
            cpus=allocation['cpus']
            fmt=lambda values: ','.join(map(str,values))
            if self.request['build_key']:
                site['_build_cpu_affinity']=fmt(cpus)
            else:
                site['resources']['control_cpus']=fmt(cpus[:self.control])
                remaining=cpus[self.control:]
                offset=0
                groups=[]
                for count in self.workers:
                    groups.append(fmt(remaining[offset:offset+count]));offset+=count
                site['resources']['worker_cpus']=groups
                site['resources']['spark_worker_cpus']=fmt(remaining)
            return site

    def close(self, handoff=False):
        if self.process is None:
            return
        if self.process.stdin:
            if handoff:
                self.process.stdin.write(b'handoff\n')
                self.process.stdin.flush()
            self.process.stdin.close()
        try:
            self.process.wait(timeout=45)
        except subprocess.TimeoutExpired:
            self.process.terminate()
            self.process.wait(timeout=15)
        if handoff and self.process.returncode:
            raise RuntimeError('deployment resource handoff failed')
        if self.process.stdout:self.process.stdout.close()
        if self.process.stderr:self.process.stderr.close()


def prepared_input(root, path=None):
    pointer = Path(path) if path else root/'runs/nightly/prepared.json'
    if not pointer.exists():
        raise ValueError('没有已登记的制品；执行阶段不会自动编译。请先运行 --nightly --prepare-only，再安装部署并运行；用户要求跑 nightly 已包含必要构建授权，无需再次确认。也可用 --nightly-prepared 指定已准备目录')
    directory = pointer if pointer.is_dir() else Path(read(pointer)['directory'])
    if not directory.is_dir():
        raise ValueError('准备目录不存在；请先运行 --nightly --prepare-only，或指定有效的 --nightly-prepared 目录；执行阶段不会自动编译')
    state = read(directory/'state.json')
    if state.get('status') != 'prepared':
        raise ValueError('制品尚未准备完成；请核对准备报告，完成 --nightly --prepare-only 后再运行；执行阶段不会自动编译')
    manifest = read(directory/'source-manifest.json')
    # Require exact build inputs; report-only changes do not require recompilation.
    prefixes = ('cmake/', 'modules/', 'patches/')
    expected = {k:v for k,v in manifest.items() if k.startswith(prefixes) or k=='CMakeLists.txt'}
    actual_names = {str(p.relative_to(root)) for name in prefixes for p in (root/name).rglob('*') if p.is_file()}
    actual_names.add('CMakeLists.txt')
    if set(expected) != actual_names or any(digest(root/k)!=v for k,v in expected.items()):
        raise ValueError('制品源码与当前构建输入不一致；请先运行 --nightly --prepare-only，再安装部署并运行；执行阶段不隐式重编译')
    report_only = {'scripts/nightly_report.py', 'scripts/nightly_compare.py'}
    for name, checksum in manifest.items():
        if name.startswith('scripts/') and name not in report_only:
            if not (root/name).is_file() or digest(root/name) != checksum:
                raise ValueError('Prepared runtime script changed: '+name+'; run --nightly --prepare-only')
    launcher = 'modules/application/runtime/start_role.py'
    release = read(directory/'release-manifest.json')['files']
    if release.get(launcher) != digest(root/launcher):
        raise ValueError('制品缺少当前角色启动脚本；请先运行 --nightly --prepare-only')
    return directory, state


def workflow(root=ROOT, *, downloads_dir=None, check_only=False, prepare_only=False,
             build_jobs=None, site_path=None, prepared=None, deployed=None, lemo_once=False,
             spark_baseline=None, trace_queries=None, shuffle_memory_bytes=None,
             shuffle_disk_bytes=None, runtime_filter=None, exclusive=False,
             parquet_diagnostics=False, parquet_experiment=None, trace_skip_oracle=False,
             build_keep_going=False):
    """Compatibility adapter; stage ownership lives only in nightly_stages.

    New callers use build_package.py, install_deploy.py and run_tests.py. This
    adapter never restores the former combined deployment/execution or precheck.
    """
    if check_only:
        raise ValueError('No separate nightly precheck; use the three stage scripts')
    if runtime_filter is not None and (not trace_queries or runtime_filter not in ('on', 'off')):
        raise ValueError('Runtime filter override requires trace mode and on/off')
    from run_tests import parser
    from nightly_stages import build_package, test_deployment
    args = parser().parse_args([])
    args.nightly = not (lemo_once or trace_queries)
    args.tpcds_lemo_once, args.tpcds_trace = lemo_once, trace_queries
    args.prepare_only = prepare_only
    args.nightly_site = Path(site_path) if site_path else None
    args.nightly_prepared = Path(prepared) if prepared else None
    args.nightly_deployment = Path(deployed) if deployed else None
    args.downloads_dir = Path(downloads_dir) if downloads_dir else None
    args.spark_baseline = Path(spark_baseline) if spark_baseline else None
    args.trace_shuffle_memory_bytes, args.trace_shuffle_disk_bytes = shuffle_memory_bytes, shuffle_disk_bytes
    args.trace_runtime_filter, args.nightly_exclusive = runtime_filter, exclusive
    args.duckdb_parquet_diagnostics, args.trace_shuffle_parquet = parquet_diagnostics, parquet_experiment
    args.trace_skip_oracle, args.build_keep_going = trace_skip_oracle, build_keep_going
    args.build_type, args.prepare_timeout = 'Release', 14400
    if prepare_only:
        args.build_jobs = build_parallelism(site_config(site_path), build_jobs)
    return (build_package if prepare_only else test_deployment)(Path(root).resolve(), args)
