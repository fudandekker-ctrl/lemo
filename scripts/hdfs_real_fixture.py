"""Owned real Hadoop deployment and transparent HTTP fault proxy for acceptance.

No byte operation is emulated: the oracle downloads unchanged objects from the
real NameNode/DataNode. Only a successful CREATE response can be lost on purpose.
"""
import base64
from contextlib import closing
import hashlib
import http.client
import http.server
import json
import os
from pathlib import Path
import re
import threading
import time
import urllib.parse
import urllib.request
import uuid
from xml.sax.saxutils import escape

from nightly_remote import Remote, site_config


class _UpstreamConnections:
    """Sequential connections owned by one downstream HTTP handler; never replay."""
    def __init__(self):
        self.connections = {}
        self.reused = False
        self.connect_ns = 0

    def request(self, parsed, method, body):
        key = (parsed.hostname, parsed.port)
        connection = self.connections.get(key)
        self.reused = connection is not None and connection.sock is not None
        self.connect_ns = 0
        if connection is None:
            connection = http.client.HTTPConnection(*key, timeout=15)
            self.connections[key] = connection
        try:
            if connection.sock is None:
                started = time.monotonic_ns()
                try:
                    connection.connect()
                finally:
                    self.connect_ns = time.monotonic_ns() - started
            connection.request(method, parsed.path + '?' + parsed.query, body=body)
            with connection.getresponse() as response:
                # Fully drain before reuse, including redirects and error responses.
                result = response.status, response.getheader('Location'), response.read()
                if response.will_close:
                    self.connections.pop(key).close()
                return result
        except BaseException:
            self.connections.pop(key, None)
            connection.close()
            raise

    def close(self):
        for connection in self.connections.values():
            connection.close()
        self.connections.clear()


class RealHdfsFixture:
    def __init__(self, root, ready_timeout=60, lease_experiment=False):
        self.root = Path(root)
        self.root.mkdir()
        self.requests, self.created, self.access = [], [], []
        self.pause_create = False
        self.pause_create_path_fragment = ""
        self.create_entered = threading.Event()
        self.create_release = threading.Event()
        self.fail_after_create = False
        self.fail_after_create_suffix = None
        self.fail_after_delete = False
        self.fail_delete_path = None
        self.reject_delete_once_path = None
        self.reject_data_open_once_path = None
        self.pause_partial_upload = False
        self.partial_upload_path = None
        self.partial_upload_entered = threading.Event()
        self.partial_upload_release = threading.Event()
        self.pause_delete_path = None
        self.delete_entered = threading.Event()
        self.delete_release = threading.Event()
        self.pause_before_delete_path = None
        self.before_delete_entered = threading.Event()
        self.before_delete_release = threading.Event()
        self.bare_not_found_path = None
        self.fail_status_path = None
        self.failed_status_paths = []
        self.pause_gc_path = None
        self.pause_gc_operation = 'OPEN'
        self.gc_read_entered = threading.Event()
        self.gc_read_release = threading.Event()
        self.uncertain_path = None
        self.metadata_fault = None
        self.metadata_fault_paths = []
        self.pause_metadata_prefix = None
        self.metadata_create_entered = threading.Event()
        self.metadata_create_release = threading.Event()
        self.server = self.thread = None
        self.closed = False
        config = json.loads(Path(os.environ['CSPARK_HDFS_ICEBERG_REAL_CONFIG']).read_text())
        assert config['private_instance'] is True
        self.site = site_config(config['site'])
        self.remote = Remote(self.site)
        self.host = self.site['host']
        self.owner = 'iceberg-' + uuid.uuid4().hex[:16]
        self.directory = self.site['remote_parent'] + '/cspark-hdfs-' + self.owner
        self.nn, self.dn = 'cspark-' + self.owner + '-nn', 'cspark-' + self.owner + '-dn'
        self.image, self.hadoop, self.java = config['image'], config['hadoop'], self.site['java']
        assert re.fullmatch(r'sha256:[0-9a-f]{64}', self.image)
        assert re.fullmatch(r'/[a-zA-Z0-9_./-]+', self.hadoop) and '..' not in Path(self.hadoop).parts
        self.report = {'status': 'preparing', 'owner': self.owner, 'remote_root': self.directory,
                       'hadoop': '3.4.2', 'runtime_image': self.image, 'real_hadoop': True}
        try:
            self.guard_names = config.get('guard_containers', [])
            assert all(re.fullmatch(r'[a-zA-Z0-9_.-]+', n) for n in self.guard_names)
            self.guard_before = self.inspect_guards()
            jar = self.hadoop + '/share/hadoop/common/hadoop-common-3.4.2.jar'
            actual = self.remote.run(['sha256sum', jar]).split()[0]
            assert actual == config['hadoop_common_sha256'], 'Hadoop runtime provenance changed'
            self.report['hadoop_common_sha256'] = actual
            setup = '''import os,socket,json,sys
p=sys.argv[1];os.mkdir(p)
for n in ('conf','state','state/logs','state/pids'):os.mkdir(p+'/'+n)
ports=[];sockets=[]
for _ in range(5):
 s=socket.socket();s.bind(('0.0.0.0',0));ports.append(s.getsockname()[1]);sockets.append(s)
print(json.dumps(ports))
'''
            self.ports = json.loads(self.remote.run(['python', '-c', setup, self.directory]))
            rpc, nn_http, data, ipc, data_http = self.ports
            self.upstream = f'http://{self.host}:{nn_http}'
            self.report.update(ports=self.ports, namenode=self.upstream)
            core = {'fs.defaultFS': f'hdfs://{self.host}:{rpc}'}
            hdfs = {'dfs.namenode.name.dir': 'file:///state/nn', 'dfs.datanode.data.dir': 'file:///state/dn',
                    'dfs.namenode.rpc-address': f'{self.host}:{rpc}', 'dfs.namenode.http-address': f'0.0.0.0:{nn_http}',
                    'dfs.datanode.address': f'0.0.0.0:{data}', 'dfs.datanode.ipc.address': f'0.0.0.0:{ipc}',
                    'dfs.datanode.http.address': f'0.0.0.0:{data_http}', 'dfs.datanode.hostname': self.host,
                    'dfs.namenode.datanode.registration.ip-hostname-check': 'false',
                    'dfs.replication': '1', 'dfs.permissions.enabled': 'false', 'dfs.webhdfs.enabled': 'true',
                    'dfs.namenode.safemode.extension': '0', 'dfs.client.retry.policy.enabled': 'false'}
            if lease_experiment:
                hdfs.update({'dfs.namenode.lease-hard-limit-sec': '40',
                             'dfs.namenode.lease-recheck-interval-ms': '1000'})
                self.report['lease_settings'] = {key: value for key, value in hdfs.items()
                                                 if key.startswith('dfs.namenode.lease-')}
            for name, values in [('core-site.xml', core), ('hdfs-site.xml', hdfs)]:
                xml = '<configuration>' + ''.join('<property><name>' + escape(k) + '</name><value>' +
                      escape(v) + '</value></property>' for k, v in values.items()) + '</configuration>'
                self.remote.run(['python', '-c', 'import sys;open(sys.argv[1],"w").write(sys.stdin.read())',
                                 self.directory + '/conf/' + name], input=xml)
            self.created.append(self.nn + '-format')
            self.remote.run(self.container_args(self.nn + '-format', 'nn') +
                            [self.image, '/hadoop/bin/hdfs', 'namenode', '-format', '-nonInteractive'], timeout=60)
            for name, role in [(self.nn, 'namenode'), (self.dn, 'datanode')]:
                self.created.append(name)
                self.remote.run(self.container_args(name, role) + ['-d', self.image, '/hadoop/bin/hdfs', role], timeout=30)
            self.wait_ready(ready_timeout)
            fixture = self

            class Handler(http.server.BaseHTTPRequestHandler):
                protocol_version = 'HTTP/1.1'
                # Header and small body are separate writes; avoid artificial delayed-ACK stalls.
                disable_nagle_algorithm = True

                def setup(self):
                    super().setup()
                    self.upstream_connections = _UpstreamConnections()

                def finish(self):
                    try:
                        super().finish()
                    finally:
                        self.upstream_connections.close()

                def log_message(self, *_):
                    pass

                def forward(self):
                    started_ns = time.monotonic_ns()
                    target = fixture.upstream + self.path
                    if self.path.startswith('/relay/'):
                        target = base64.urlsafe_b64decode(self.path[7:].encode()).decode()
                    parsed = urllib.parse.urlsplit(target)
                    assert parsed.scheme == 'http' and parsed.hostname == fixture.host and parsed.port in fixture.ports
                    query = urllib.parse.parse_qs(parsed.query)
                    logical = urllib.parse.unquote(parsed.path).removeprefix('/webhdfs/v1')
                    fixture.requests.append((self.command, logical, query))
                    body = self.rfile.read(int(self.headers.get('Content-Length', '0')))
                    upstream_status, transport_error = None, None
                    try:
                        if self.command == 'DELETE' and logical == fixture.pause_before_delete_path:
                            fixture.pause_before_delete_path = None
                            fixture.before_delete_entered.set()
                            assert fixture.before_delete_release.wait(15), 'DELETE submission gate timeout'
                        if self.command == 'DELETE' and logical == fixture.reject_delete_once_path:
                            fixture.reject_delete_once_path = None
                            fixture.reject_data_open_once_path = logical
                            status, location, data = 503, None, b'DELETE not forwarded'
                        elif (fixture.pause_partial_upload and self.path.startswith('/relay/')
                                and query.get('op') == ['CREATE'] and logical.endswith('-file-1.parquet')):
                            fixture.pause_partial_upload = False
                            # Deliver only the first half to the real DataNode, then
                            # hold the upload open while the client Worker is killed.
                            with closing(http.client.HTTPConnection(parsed.hostname, parsed.port, timeout=15)) as upload:
                                upload.putrequest(self.command, parsed.path + '?' + parsed.query)
                                upload.putheader('Content-Length', str(len(body)))
                                upload.endheaders()
                                upload.send(body[:len(body) // 2])
                                fixture.partial_upload_path = logical
                                fixture.partial_upload_entered.set()
                                assert fixture.partial_upload_release.wait(10), 'partial upload gate timeout'
                            status, location, data = 503, None, b'interrupted upload'
                        else:
                            status, location, data = self.upstream_connections.request(parsed, self.command, body)
                            upstream_status = status
                    except (OSError, http.client.HTTPException) as error:
                        transport_error = type(error).__name__
                        status, location, data = 503, None, b'private HDFS backend unavailable'
                    if (self.path.startswith('/relay/') and query.get('op') == ['OPEN']
                            and logical == fixture.reject_data_open_once_path):
                        fixture.reject_data_open_once_path = None
                        status, data = 404, b'DataNode read unavailable'
                    if location:
                        location = fixture.endpoint + '/relay/' + base64.urlsafe_b64encode(location.encode()).decode()
                    lose_reply = (status == 201 and fixture.fail_after_create and logical.endswith('.parquet')
                                  and (not fixture.fail_after_create_suffix
                                       or logical.endswith(fixture.fail_after_create_suffix)))
                    if lose_reply: fixture.fail_after_create = False
                    if (status == 201 and fixture.pause_create and logical.endswith('.parquet')
                            and fixture.pause_create_path_fragment in logical):
                        fixture.create_entered.set()
                        assert fixture.create_release.wait(25), "CREATE cancellation gate timeout"
                    if lose_reply:
                        fixture.uncertain_path = logical
                        status = 503  # The real DataNode already stored and closed the object.
                    if status == 201 and fixture.metadata_fault == 'lost' and '/metadata/' in logical:
                        fixture.metadata_fault_paths.append(logical)
                        status = 503  # Successful native HDFS close; only the acknowledgement is lost.
                    prefix = fixture.pause_metadata_prefix
                    if status == 201 and prefix and logical.startswith(prefix) and logical.endswith('.metadata.json'):
                        fixture.pause_metadata_prefix = None
                        fixture.metadata_create_entered.set()
                        assert fixture.metadata_create_release.wait(10), 'metadata publication gate timeout'
                    if self.command == 'DELETE' and status == 200 and logical == fixture.pause_delete_path:
                        fixture.pause_delete_path = None
                        fixture.delete_entered.set()
                        assert fixture.delete_release.wait(10), 'DELETE acknowledgement gate timeout'
                    if self.command == 'DELETE' and status == 200 and (fixture.fail_after_delete or logical == fixture.fail_delete_path):
                        fixture.fail_after_delete = False
                        fixture.fail_delete_path = None
                        status = 503
                    if query.get('op') == ['GETFILESTATUS'] and logical == fixture.fail_status_path:
                        fixture.fail_status_path = None
                        fixture.failed_status_paths.append(logical)
                        status, data = 503, b'injected planning input failure'
                    if query.get('op') == ['GETFILESTATUS'] and logical == fixture.bare_not_found_path:
                        fixture.bare_not_found_path = None
                        status, data = 404, b'proxy route unavailable'
                    if query.get('op') == [fixture.pause_gc_operation] and logical == fixture.pause_gc_path:
                        fixture.pause_gc_path = None
                        fixture.gc_read_entered.set()
                        assert fixture.gc_read_release.wait(10), 'GC read isolation gate timeout'
                    fixture.access.append({'method': self.command, 'path': logical, 'port': parsed.port,
                        'operation': query.get('op', []), 'user': query.get('user.name', []),
                        'upstream_status': upstream_status, 'delivered_status': status,
                        'transport_error': transport_error,
                        'upstream_reused': self.upstream_connections.reused,
                        'connect_ns': self.upstream_connections.connect_ns,
                        'redirect': bool(location), 'started_ns': started_ns,
                        'elapsed_ns': time.monotonic_ns() - started_ns})
                    self.send_response(status)
                    self.send_header('Content-Length', str(len(data)))
                    if location:
                        self.send_header('Location', location)
                    self.end_headers()
                    try:
                        self.wfile.write(data)
                    except (BrokenPipeError, ConnectionResetError):
                        pass

                do_GET = do_PUT = do_DELETE = forward

            self.server = http.server.ThreadingHTTPServer(('127.0.0.1', 0), Handler)
            self.server.daemon_threads = True
            self.endpoint = 'http://127.0.0.1:' + str(self.server.server_port)
            self.thread = threading.Thread(target=self.server.serve_forever, daemon=True)
            self.thread.start()
            self.report['status'] = 'running'
            self.save()
        except BaseException:
            self.close()
            raise

    def container_args(self, name, role):
        return ['docker', 'run', '--name', name, '--label', 'cspark.test.owner=' + self.owner,
                '--network', 'host', '--cpus', '1', '--memory', '1g',
                '--mount', f'type=bind,src={self.hadoop},dst=/hadoop,readonly',
                '--mount', f'type=bind,src={self.java},dst=/java,readonly',
                '--mount', f'type=bind,src={self.site["java_tzdb"]},dst=/usr/share/javazi-1.8/tzdb.dat,readonly',
                '--mount', f'type=bind,src={self.directory}/conf,dst=/conf,readonly',
                '--mount', f'type=bind,src={self.directory}/state,dst=/state',
                '-e', 'JAVA_HOME=/java', '-e', 'HADOOP_CONF_DIR=/conf', '-e', 'HADOOP_LOG_DIR=/state/logs',
                '-e', 'HADOOP_PID_DIR=/state/pids', '-e', 'HADOOP_HEAPSIZE_MAX=512', '-e', 'HADOOP_LOGFILE=' + role + '.log']

    def inspect_guards(self):
        if not self.guard_names:
            return ''
        return self.remote.run(['docker', 'inspect', *self.guard_names, '--format', '{{.Name}} {{.Id}} {{.State.StartedAt}} {{.State.Running}}'])

    def wait_ready(self, timeout=60):
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            try:
                with urllib.request.urlopen(self.upstream + '/jmx?qry=Hadoop:service=NameNode,name=NameNodeInfo', timeout=3) as response:
                    beans = json.load(response)['beans']
                if not beans:
                    time.sleep(.25)
                    continue
                bean = beans[0]
                if json.loads(bean['LiveNodes']) and bean.get('Safemode', '') == '':
                    return
            except (OSError, ValueError, KeyError):
                pass
            time.sleep(.25)
        raise AssertionError('private real HDFS did not become ready')

    def path(self, uri):
        parsed = urllib.parse.urlsplit(uri)
        assert parsed.scheme == 'hdfs' and parsed.netloc == 'warehouse' and '..' not in parsed.path.split('/')
        url = self.upstream + '/webhdfs/v1' + urllib.parse.quote(parsed.path, safe='/') + '?op=OPEN&user.name=oracle-reader'
        with urllib.request.urlopen(url, timeout=20) as response:
            data = response.read()
        target = self.root / parsed.path.lstrip('/')
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_bytes(data)
        return target

    def stop_data_node(self):
        self.remote.run(['docker', 'stop', '-t', '5', self.dn], timeout=15)

    def restart_data_node(self):
        self.remote.run(['docker', 'start', self.dn], timeout=15)
        self.wait_ready()
        deadline = time.monotonic() + 60
        while time.monotonic() < deadline:
            try:
                self.path('hdfs://warehouse' + self.uncertain_path)
                return
            except OSError:
                time.sleep(.25)
        raise AssertionError('restarted DataNode cannot serve its retained file')

    def save(self):
        (self.root / 'real-hdfs.json').write_text(json.dumps(self.report, indent=2) + '\n')

    def close(self):
        self.create_release.set()
        self.gc_read_release.set()
        if hasattr(self, 'before_delete_release'):
            self.before_delete_release.set()
        if hasattr(self,'partial_upload_release'):
            self.partial_upload_release.set()
        if self.closed:
            return
        self.closed = True
        errors = []
        if self.server:
            try:
                self.server.shutdown()
                self.server.server_close()
                self.thread.join()
            except Exception as error:
                errors.append(str(error))
        removed = []
        for name in reversed(self.created):
            owned = False
            try:
                label = self.remote.run(['docker', 'inspect', name, '--format', '{{index .Config.Labels "cspark.test.owner"}}']).strip()
                assert label == self.owner, 'container ownership changed'
                owned = True
            except Exception as error:
                errors.append(str(error))
            if not owned:
                continue
            try:
                log = self.remote.run(['docker', 'logs', name], timeout=15, check=False)
                (self.root / (name + '.log')).write_text(log)
            except Exception as error:
                errors.append(str(error))
            try:
                self.remote.run(['docker', 'rm', '-f', name], timeout=30)
                removed.append(name)
            except Exception as error:
                errors.append(str(error))
        try:
            self.report['guard_services_unchanged'] = self.inspect_guards() == self.guard_before
        except Exception as error:
            errors.append(str(error))
        access = getattr(self, 'access', [])
        (self.root / 'webhdfs-access.json').write_text(json.dumps(access, indent=2) + '\n')
        self.report.update(status='closed', cleanup_errors=errors, owned_containers_removed=len(removed) == len(self.created),
                           requests=len(self.requests), removed_containers=removed,
                           lost_successful_create_reply=any(a['upstream_status'] == 201 and a['delivered_status'] == 503 for a in access))
        self.save()
        assert not errors and self.report.get('guard_services_unchanged'), self.report
