"""Real common-mode role composition without pre-registered data files."""
import json
import os
import signal
from pathlib import Path
import subprocess
import tempfile
from unittest.mock import patch

from deploy_cluster import initialize_namespaces, role_configuration
from spark_sql_cluster_fixture import close_cluster, start, wait_for
from start_role import launch_spec
from hdfs_fixture import HdfsFixture


def storage(root, request, monkeypatch):
    hdfs = HdfsFixture(root / 'hdfs')
    request.addfinalizer(hdfs.close)
    for key, value in hdfs.storage_environment().items():
        monkeypatch.setenv(key, value)
    return hdfs


def test_standalone_common_store(e2e_command, request, monkeypatch):
    import pwd
    import shutil
    import socket
    from contextlib import ExitStack
    from urllib.request import Request, urlopen

    binary, metadata, data_python, pg_module = map(Path, e2e_command)
    assert pg_module.is_file() and pg_module.parent == binary.parent
    root = Path(tempfile.mkdtemp(prefix='solo-', dir=Path(__file__).resolve().parents[1] / 'runs'))
    instance = root / 'db'
    pg = instance / 'pg'
    user = pwd.getpwuid(os.getuid()).pw_name
    hdfs = storage(root, request, monkeypatch)
    # The optional Web console uses the runner's pinned gRPC Python environment.
    monkeypatch.setenv('PATH', str(data_python.parent) + os.pathsep + os.environ['PATH'])
    children = []
    with ExitStack() as stack:
        ports = {}
        for name in ('master', 'catalog', 'worker', 'duckdb', 'pg', 'web'):
            sock = stack.enter_context(socket.socket())
            sock.bind(('127.0.0.1', 0))
            ports[name] = str(sock.getsockname()[1])
    endpoint = lambda name: '127.0.0.1:' + ports[name]
    settings = ['--master-frontend-role', user, '--master-managed-namespace', 'business=local.default']

    def command(*arguments, **kwargs):
        result = subprocess.run([str(binary), *map(str, arguments)], capture_output=True,
                                text=True, timeout=60, **kwargs)
        assert result.returncode == 0, (arguments, result.stdout, result.stderr)
        return result.stdout.strip()

    def reject(*arguments):
        result = subprocess.run([binary, 'standalone', *arguments], capture_output=True, text=True, timeout=45)
        assert result.returncode, result
        return result.stderr

    def read(master):
        env = dict(os.environ, LEMO_SPARK_SQL_MASTER=master, LEMO_SPARK_SQL_ROLE=user,
                   LEMO_SPARK_SQL_READ_SOURCES='managed:business:sample')
        return command('frontend', 'spark-sql', '-e',
            'SELECT count(*),count(k),sum(k) FROM `managed:business:sample`', env=env)

    def sql(text):
        return subprocess.check_output([Path(config['install']) / 'bin/psql', '-XAtw', '-v', 'ON_ERROR_STOP=1',
            '-h', pg / 'tmp/socket', '-p', ports['pg'], '-U', user, '-d', 'postgres', '-c', text],
            text=True, timeout=30).strip()

    def duckdb(path, text):
        # Instance selection takes precedence over the calling terminal's pool.
        return command('standalone', 'sql', path, '-e', text,
                       env=dict(os.environ, LEMO_FRONTEND_DUCKDB_ENDPOINTS='127.0.0.1:1'))

    def web(path='state', **data):
        payload = json.dumps(data).encode() if data else None
        request = Request('http://' + endpoint('web') + '/api/' + path, payload, {'Content-Type': 'application/json'})
        with urlopen(request, timeout=5) as response:
            return json.load(response)

    def stop_roles():
        for process in reversed(children):
            if process.poll() is None:
                process.terminate()
                expected = -signal.SIGTERM if process.args[0] == str(metadata) else 0
                assert process.wait(timeout=30) == expected

    def boot():
        assert start(binary, root, children, 'standalone', 'standalone', 'start', instance) == endpoint('master')
        with urlopen('http://' + endpoint('web') + '/', timeout=5) as response:
            assert b'id="resources-view"' in response.read()
        assert sql('SELECT 1') == '1'
        assert duckdb(instance, 'SELECT 42') == '42'
        assert {p.name for p in instance.iterdir()} == {'conf', 'catalog', 'master', 'worker', 'duckdb-frontend', 'pg', 'web'}
        for directory in instance.iterdir():
            if directory.name == 'conf':
                continue
            names = {p.name for p in directory.iterdir()}
            assert {'conf', 'tmp'} <= names <= {'conf', 'tmp', 'logs', 'data'}, (directory, names)
            assert ('data' in names) == (directory.name == 'catalog')

    try:
        port_options = [arg for role in ('master', 'catalog', 'worker', 'duckdb')
                        for arg in ('--' + role + '-port', ports[role])]
        init = ['init', instance, *port_options, '--web-port', ports['web'], '--pg-port', ports['pg']]
        command('standalone', *init)
        config = json.loads((pg/'conf/frontend.json').read_text())
        secret = (pg/'conf/pg-password').read_bytes()
        assert 'already exists' in reject(*init)
        assert (pg/'conf/pg-password').read_bytes() == secret
        # The last child cannot bind its port. PG, Worker and both embedded
        # roles must be drained before a subsequent launch can succeed.
        with socket.socket() as busy:
            busy.bind(('127.0.0.1', int(ports['web'])))
            busy.listen()
            assert 'web exited' in reject('start', instance)
        assert not (pg/'tmp/data').exists()
        boot()
        supervisor = children[-1]
        reject('start', instance)
        master, catalog = endpoint('master'), endpoint('catalog')
        source = root / 'source.parquet'
        subprocess.run([str(data_python), '-c',
            'import duckdb,sys; duckdb.sql("COPY (SELECT k::BIGINT k FROM (VALUES (1),(1),(NULL)) t(k)) TO ? (FORMAT PARQUET)",params=[sys.argv[1]])',
            str(source)], check=True, capture_output=True, text=True, timeout=30)
        from managed_table_fixture import initialize_parquet_table, describe_table_head
        initialize_parquet_table(binary, catalog, master, user, 'managed:business:sample',
            'local.default.sample', 'standalone-seed', [hdfs.stage(source)], [('k', 'BIGINT', True)], root, partitions=1)
        head = describe_table_head(binary, catalog, 'local.default.sample')
        assert read(master) == '3\t2\t2'
        query = 'SELECT count(*),count(k),sum(k) FROM business.sample'
        # The new table is already visible, before any PG binding exists.
        assert duckdb(instance, query) == '3\t2\t2'
        assert duckdb(instance, 'SELECT k FROM sample WHERE k IS NOT NULL') == '1\n1'
        wait_for(lambda: any(t['sql_schema'] == 'business' and t['sql_relation'] == 'sample'
                             for t in web()['catalogs']))
        binding = web('catalog/resolve', table='local.default.sample')
        assert binding['queryable'] and binding['mapping']['pg_schema'] == 'business'
        job = web('queries', sql=query)
        assert job['frontend'] == 'duckdb'
        wait_for(lambda: web('queries/' + job['id'])['status'] in ('succeeded', 'failed'))
        result = web('queries/' + job['id'])
        assert result['status'] == 'succeeded' and result['result']['rows'] == [['3', '2', '2']], result
        assert 'not authorized' in reject('sql', instance, '-e', 'SELECT * FROM private.sample')
        assert 'invalid managed table' in reject('sql', instance, '-e', 'SELECT * FROM "managed:business:sample"')
        command('frontend', 'pg', 'bind', pg, '--frontend-pg-binding-schema', 'business',
                '--frontend-pg-binding-relation', 'sample', '--frontend-pg-binding-source', 'managed:business:sample')
        assert sql(query) == '3|2|2'
        schema = root / 'duplicate-schema.txt'
        schema.write_text('1 1 "k" 0 0 0 1\n')
        conflict = subprocess.run([str(binary), 'metadata-create', catalog, 'local.default.sample',
            'different-create', str(schema)], capture_output=True, text=True, timeout=20)
        assert conflict.returncode != 0 and 'exist' in conflict.stderr.lower(), conflict.stderr
        assert describe_table_head(binary, catalog, 'local.default.sample') == head
        assert 'one instance' in reject('127.0.0.1:0', instance, '--master-metadata-endpoint', catalog, *settings)
        assert supervisor.poll() is None
        rows = subprocess.check_output(['ps', '-axo', 'pid=,ppid=,command='], text=True).splitlines()
        processes = [row.split(None, 2) for row in rows]
        hosts = [pid for pid, parent, cmd in processes if int(parent) == supervisor.pid and ' standalone ' in cmd]
        assert len(hosts) == 1 and not any(parent in hosts and 'lemo-metadata' in cmd for _, parent, cmd in processes)
        stop_roles()
        assert not (pg / 'tmp/data').exists()
        assert 'not running' in reject('sql', instance, '-e', 'SELECT 42')
        # An independent Catalog can open the identical role directory.
        catalog = start(metadata, root, children, 'metadata', '127.0.0.1:0', instance / 'catalog')
        master = start(binary, root, children, 'coordinator', 'master', '127.0.0.1:0', root / 'common-master',
                       '--master-metadata-endpoint', catalog, *settings)
        start(binary, root, children, 'worker', 'worker', master, '127.0.0.1:0', root / 'worker-common')
        wait_for(lambda: ' alive ' in command('cluster-members', master))
        assert describe_table_head(binary, catalog, 'local.default.sample') == head
        assert read(master) == '3\t2\t2'
        stop_roles()
        for role in instance.iterdir():
            for name in ('tmp', 'logs'):
                if (role / name).exists():
                    shutil.rmtree(role / name)
        data = instance / 'catalog/data'
        data.rename(root / 'saved')
        assert 'Catalog data directory' in reject('start', instance)
        assert not data.exists()
        (root / 'saved').rename(data)
        boot()
        assert describe_table_head(binary, endpoint('catalog'), 'local.default.sample') == head
        assert read(endpoint('master')) == '3\t2\t2'
        assert duckdb(instance, query) == '3\t2\t2'
        assert sql(query) == '3|2|2'
        assert (pg/'conf/pg-password').read_bytes() == secret
        stop_roles()

        # A pre-DuckDB layout must still start without creating a new role.
        web_config = instance / 'web/conf/console.conf'
        original = json.loads(web_config.read_text())
        legacy = {key: value for key, value in original.items() if not key.startswith('console_duckdb_')}
        web_config.write_text(json.dumps(dict(legacy, console_frontend_directory=str(pg))))
        for directory in ('conf', 'duckdb-frontend'):
            (instance / directory).rename(root / directory)
        assert start(binary, root, children, 'standalone', 'standalone', 'start', instance) == endpoint('master')
        assert sql(query) == '3|2|2'
        assert 'legacy instance' in reject('sql', instance, '-e', 'SELECT 1')
        assert not (instance / 'duckdb-frontend').exists()
        copied_module = pg / 'tmp/modules/lemo_pg.so'
        removed_bytes = copied_module.stat().st_size
        stop_roles()
        assert not (pg / 'tmp/data').exists() and not copied_module.exists()
        for directory in ('conf', 'duckdb-frontend'):
            (root / directory).rename(instance / directory)

        web_config.write_text(json.dumps(original))
        # Web alone must not initialize PG or require its socket and credentials.
        web_only = root / 'web-only'
        command('standalone', 'init', web_only, *port_options, '--web-port', ports['web'])
        assert not (web_only / 'pg').exists()
        assert start(binary, root, children, 'standalone', 'standalone', 'start', web_only) == endpoint('master')
        wait_for(lambda: web()['frontend_ready'])
        assert web()['frontend'] == 'duckdb' and not web()['pg_available']
        stop_roles()

        # Default deployment has no PG or console. A dead Worker must close
        # the DuckDB listener and the embedded control host.
        minimal = root / 'min'
        monkeypatch.setenv('LEMO_METADATA_WAREHOUSE_URI', 'hdfs://warehouse/minimal')
        command('standalone', 'init', minimal, *port_options)
        with socket.socket() as busy:
            busy.bind(('127.0.0.1', int(ports['duckdb'])))
            busy.listen()
            assert 'duckdb-frontend exited' in reject('start', minimal)
        assert start(binary, root, children, 'standalone', 'standalone', 'start', minimal) == endpoint('master')
        assert not (minimal / 'web').exists() and not (minimal / 'pg').exists()
        statement = root / 'standalone.sql'
        statement.write_text('SELECT 40 + 2 AS answer')
        assert command('standalone', 'sql', minimal, '-f', statement) == '42'
        assert command('frontend', '-e', 'SELECT 42',
                       env=dict(os.environ, LEMO_FRONTEND_DUCKDB_ENDPOINTS=endpoint('duckdb'))) == '42'
        initialize_parquet_table(binary, endpoint('catalog'), endpoint('master'), user,
            'managed:business:sample', 'local.default.sample', 'standalone-duckdb-only',
            [hdfs.stage(source)], [('k', 'BIGINT', True)], root, partitions=1)
        assert duckdb(minimal, query) == '3\t2\t2'
        assert duckdb(minimal, 'SELECT COUNT(*) FROM sample') == '3'
        # The original instance is stopped and its old port now belongs to minimal.
        assert 'not running' in reject('sql', instance, '-e', 'SELECT 42')
        supervisor = children[-1]
        rows = subprocess.check_output(['ps', '-axo', 'pid=,ppid=,command='], text=True).splitlines()
        children_by_pid = {int(pid): cmd for pid, parent, cmd in (row.split(None, 2) for row in rows)
                           if int(parent) == supervisor.pid}
        workers = [pid for pid, cmd in children_by_pid.items()
                   if cmd.startswith(str(binary) + ' worker ') and str(minimal / 'worker') in cmd]
        assert len(workers) == 1, children_by_pid
        os.kill(workers[0], signal.SIGKILL)
        assert supervisor.wait(timeout=30) != 0
        assert not (minimal / 'pg/tmp/data').exists()
        for name in ('master', 'catalog', 'duckdb', 'pg'):
            with socket.socket() as probe:
                probe.settimeout(1)
                assert probe.connect_ex(('127.0.0.1', int(ports[name]))) != 0, name
        (root / 'result.json').write_text(json.dumps({'head': head, 'rows': '3\t2\t2',
            'duckdb_only': True, 'removed_module_bytes': removed_bytes,
            'modes': ['standalone', 'common', 'standalone-restart'], 'duplicate_rejected': True}) + '\n')
    finally:
        try:
            stop_roles()
        finally:
            close_cluster(root, children)


def loopback_frontend(master, directory):
    # Both simulated nodes run on loopback. Let the server allocate a free
    # port and relocate the container-local state directory into the fixture.
    node = {'host': '127.0.0.1'}
    config = {'control': node['host'], 'master_port': int(master.rsplit(':', 1)[1]), 'pg_user': 'fixture',
              'duckdb_frontend': {'port': 0, 'managed_schema': 'business', 'replicas': [node]}}
    value = role_configuration(config, node, 'duckdb-frontend', None)
    value['frontend_duckdb_state_directory'] = str(directory / 'tmp')
    return value


def test_common_control_supervisor(e2e_command, request, monkeypatch):
    import shutil
    import socket
    import sys
    binary, metadata = map(Path, e2e_command)
    root = Path(tempfile.mkdtemp(prefix='common-control-', dir=Path(__file__).resolve().parents[1] / 'runs'))
    release = root / 'release'
    runtime = release / 'modules/application/runtime'
    runtime.mkdir(parents=True)
    (release / 'bin').mkdir()
    for name in ('start_role.py', 'parameter_names.py', 'parameter_names.json'):
        shutil.copy2(Path(__file__).resolve().parents[1] / 'modules/application/runtime' / name, runtime / name)
    shutil.copy2(binary, release / 'bin/lemo')
    shutil.copy2(metadata, release / 'bin/lemo-metadata')
    with socket.socket() as reservation:
        reservation.bind(('127.0.0.1', 0))
        catalog = '127.0.0.1:' + str(reservation.getsockname()[1])
    instance = root / 'control'
    (root / 'metastore').mkdir()
    settings = {
        'metadata': {'metadata_listen_endpoint': catalog, 'metadata_state_directory': str(root / 'metastore')},
        'master': {'master_listen_endpoint': '127.0.0.1:0', 'master_advertise_host': '127.0.0.1',
                   'master_state_directory': str(root / 'master'), 'master_frontend_roles': ['fixture'],
                   'master_metadata_endpoint': catalog,
                   'master_managed_namespaces': {'business': 'local.default'}}}
    for role, value in settings.items():
        conf = instance / role / 'conf'
        conf.mkdir(parents=True)
        (conf / (role + '.conf')).write_text(json.dumps(value))
    hdfs = storage(root, request, monkeypatch)
    children = []
    try:
        subprocess.run([sys.executable, runtime / 'start_role.py', 'metadata', '--instance-dir',
                        instance / 'metadata', '--initialize-catalog'], check=True, timeout=30)
        master = start(sys.executable, root, children, 'coordinator', runtime / 'start_role.py', 'common',
                       '--instance-dir', instance)
        supervisor = children[0]
        def command(*args, **kwargs):
            result = subprocess.run([str(binary), *args], capture_output=True, text=True, timeout=30, **kwargs)
            assert result.returncode == 0, (result.stdout, result.stderr)
            return result.stdout.strip()
        command('metadata-namespace', catalog, 'create', 'local', 'default', 'control-default')
        start(binary, root, children, 'worker', 'worker', master, '127.0.0.1:0', root / 'worker')
        wait_for(lambda: ' alive ' in command('cluster-members', master))
        rows = command('frontend', 'spark-sql', '-e', 'SELECT count(*) FROM range(3)',
                       env=dict(os.environ, LEMO_SPARK_SQL_MASTER=master, LEMO_SPARK_SQL_ROLE='fixture'))
        assert rows == '3', rows
        peers = {}
        for index in range(2):
            directory = root / f'node-{index}' / 'duckdb-frontend'
            (directory / 'conf').mkdir(parents=True)
            value = loopback_frontend(master, directory)
            (directory / 'conf/duckdb-frontend.conf').write_text(json.dumps(value))
            address = start(sys.executable, root, children, 'duckdb-frontend', runtime / 'start_role.py',
                            'duckdb-frontend', '--instance-dir', directory)
            peers[address] = children[-1]
            assert json.loads((directory / 'tmp/duckdb-frontend.startup.json').read_text()) == value
            assert command('frontend', '-e', 'SELECT 40 + 2 AS answer',
                           env=dict(os.environ, LEMO_FRONTEND_DUCKDB_ENDPOINTS=address)) == '42'
        first, second = peers.values()
        first.terminate()
        assert first.wait(timeout=15) == 0
        assert command('frontend', '-e', 'SELECT 42',
                       env=dict(os.environ, LEMO_FRONTEND_DUCKDB_ENDPOINTS=','.join(peers))) == '42'
        second.terminate()
        assert second.wait(timeout=15) == 0
        processes = subprocess.check_output(['ps', '-axo', 'pid=,ppid='], text=True).splitlines()
        roles = [int(pid) for pid, parent in (row.split() for row in processes) if int(parent) == supervisor.pid]
        assert len(roles) == 2, roles
        assert all((instance / role / 'tmp' / (role + '.startup.json')).is_file() for role in settings)
        supervisor.terminate()
        assert supervisor.wait(timeout=40) == 0
        for pid in roles:
            try:
                os.kill(pid, 0)
            except ProcessLookupError:
                continue
            raise AssertionError(('common role survived its supervisor', pid))
        (root / 'result.json').write_text(json.dumps({'rows': rows, 'role_pids': roles,
            'independent_processes': True, 'both_reaped': True}) + '\n')
    finally:
        close_cluster(root, children)
        shutil.rmtree(release)


def test_common_empty_namespace(e2e_command, request, monkeypatch):
    binary, metadata = map(Path, e2e_command)
    root = Path(tempfile.mkdtemp(prefix='common-deployment-', dir=Path(__file__).resolve().parents[1] / 'runs'))
    hdfs = storage(root, request, monkeypatch)
    children = []
    config = {'control': '127.0.0.1', 'master_port': 0, 'worker_port': 0,
              'pg_user': 'fixture', 'managed_namespaces': {'business': 'local.default'}}
    node = {'host': '127.0.0.1', 'slots': 1, 'threads': 1, 'memory_bytes': 256 * 1024**2}
    settings = {}

    def launch(role, label, catalog=None):
        value = role_configuration(config, node, role, catalog)
        value[role + '_state_directory'] = str(root / role)
        if role == 'worker':
            value['options'] = {'--worker-heartbeat-interval-ms': 250}
        settings[role] = value
        (root / 'roles.json').write_text(json.dumps(settings, indent=2) + '\n')
        args, environment = launch_spec(role, value, Path('/release'))
        args[0] = str(metadata if role == 'metadata' else binary)
        with patch.dict(os.environ, environment):
            return start(args[0], root, children, label, *args[1:])

    def command(*arguments, **kwargs):
        result = subprocess.run([str(binary), *arguments], capture_output=True, text=True, timeout=30, **kwargs)
        assert result.returncode == 0, (result.stdout, result.stderr)
        return result.stdout.strip()

    try:
        instance = root / 'metadata'
        data = instance / 'data'
        def rejected(action, message):
            result = subprocess.run([metadata, action, instance], capture_output=True, text=True, timeout=10)
            assert result.returncode != 0 and message in result.stderr, result

        rejected('127.0.0.1:0', 'Catalog data directory')
        assert not data.exists()
        subprocess.run([metadata, 'init', instance], check=True, timeout=30)
        db = data / 'catalog.db'
        original = db.read_bytes()
        rejected('init', 'empty data directory')
        data.rename(root / 'saved-data')
        rejected('127.0.0.1:0', 'Catalog data directory')
        assert not data.exists()
        data.symlink_to(root / 'saved-data')
        rejected('127.0.0.1:0', 'Catalog data directory')
        data.unlink()
        (root / 'saved-data').rename(data)
        for name in ('catalog.db', 'warehouse.txt'):
            (data / name).rename(root / name)
            rejected('127.0.0.1:0', 'Catalog data/' + name)
            assert not (data / name).exists()
            (root / name).rename(data / name)
        assert db.read_bytes() == original
        (instance / 'tmp').rename(root / 'old-tmp')
        (instance / 'tmp').symlink_to(root / 'old-tmp')
        rejected('127.0.0.1:0', 'writable role directory')
        (instance / 'tmp').unlink()
        catalog = launch('metadata', 'metadata', '127.0.0.1:0')
        for name in ('warehouse-cache', 'maintenance-cache'):
            assert (instance / 'tmp' / name).is_dir()
        master = launch('master', 'coordinator', catalog)
        config['master_port'] = int(master.rsplit(':', 1)[1])
        worker = launch('worker', 'worker')
        wait_for(lambda: ' alive ' in command('cluster-members', master))
        initialize_namespaces(config, catalog, command)
        assert command('metadata-tables', catalog, 'local', 'default') == ''
        before = json.loads(command('worker-stats', worker))['executions']
        result = command('frontend', 'spark-sql', '-e', 'SELECT count(*) FROM range(3)',
                         env=dict(os.environ, LEMO_SPARK_SQL_MASTER=master, LEMO_SPARK_SQL_ROLE='fixture'))
        assert result == '3', result
        assert json.loads(command('worker-stats', worker))['executions'] > before
        assert command('metadata-tables', catalog, 'local', 'default') == ''
        (root / 'result.json').write_text(json.dumps({'result': result, 'metastore': catalog,
                                                    'master': master, 'worker': worker}) + '\n')
    finally:
        close_cluster(root, children)


def test_common_file_import(e2e_command, request, monkeypatch):
    binary, metadata, data_python = map(Path, e2e_command)
    root = Path(tempfile.mkdtemp(prefix='common-import-', dir=Path(__file__).resolve().parents[1] / 'runs'))
    hdfs = storage(root, request, monkeypatch)
    children = []

    def command(*arguments, success=True, **kwargs):
        result = subprocess.run([str(binary), *map(str, arguments)], capture_output=True,
                                text=True, timeout=60, **kwargs)
        assert (result.returncode == 0) == success, (arguments, result.stdout, result.stderr)
        return result.stdout.strip() if success else result.stderr

    try:
        warehouse = root / 'warehouse'
        warehouse.mkdir()
        subprocess.run([metadata, 'init', warehouse], check=True, timeout=30)
        catalog = start(metadata, root, children, 'metadata', '127.0.0.1:0', warehouse)
        command('metadata-namespace', catalog, 'create', 'local', 'default', 'create-default')
        master = start(binary, root, children, 'coordinator', 'master', '127.0.0.1:0', root / 'master',
                       '--master-metadata-endpoint', catalog, '--master-frontend-role', 'fixture',
                       '--master-managed-namespace', 'business=local.default')
        worker = start(binary, root, children, 'worker', 'worker', master, '127.0.0.1:0', root / 'worker',
                       '--worker-heartbeat-interval-ms', '250')
        wait_for(lambda: ' alive ' in command('cluster-members', master))
        # Dataset generation is fixture preparation; import itself uses product roles.
        inputs = [root / 'a.parquet', root / 'b.parquet']
        generator = """import duckdb,sys
c=duckdb.connect()
for p in sys.argv[1:]:
 c.execute("COPY (SELECT a::BIGINT k,b::TINYINT tiny,c::UBIGINT u64 FROM (VALUES (1,-128,0),(1,127,18446744073709551615),(NULL,NULL,NULL)) t(a,b,c)) TO ? (FORMAT PARQUET)",[p])
"""
        subprocess.run([str(data_python), '-c', generator, *map(str, inputs)], check=True,
                       capture_output=True, text=True, timeout=30)
        before = json.loads(command('worker-stats', worker))['executions']
        from managed_table_fixture import initialize_parquet_table
        result = initialize_parquet_table(binary, catalog, master, 'fixture', 'managed:business:imported',
            'local.default.imported', 'seed', [*inputs, inputs[0]],
            [('k', 'BIGINT', True), ('tiny', 'TINYINT', True), ('u64', 'UBIGINT', True)], root)
        identity_error = command('cluster-import-files', master, 'fixture', 'managed:business:imported',
                                 'invalid_operation', '1', *inputs, success=False)
        assert 'invalid import operation identity' in identity_error, identity_error
        assert 'rows=9' in result, result
        assert json.loads(command('worker-stats', worker))['executions'] > before
        env = dict(os.environ, LEMO_SPARK_SQL_MASTER=master, LEMO_SPARK_SQL_ROLE='fixture',
                   LEMO_SPARK_SQL_READ_SOURCES='managed:business:imported')
        for path in inputs:
            path.unlink()  # The committed table owns new Writer outputs.
        # Native source names with ':' need a quoted Spark identifier.
        rows = command('frontend', 'spark-sql', '-e',
                       'SELECT count(*),count(k),min(tiny),max(tiny),min(u64),max(u64) '
                       'FROM `managed:business:imported`', env=env)
        assert rows == '9\t6\t-128\t127\t0\t18446744073709551615', rows
        frontend = loopback_frontend(master, root / 'duckdb-frontend')
        args, environment = launch_spec('duckdb-frontend', frontend)
        assert not environment
        endpoint = start(binary, root, children, 'duckdb-frontend', *args[1:])
        duckdb_env = dict(os.environ, LEMO_FRONTEND_DUCKDB_ENDPOINTS=endpoint)
        actual = command('frontend', '-e', 'SELECT count(*),count(k),min(tiny),max(tiny),min(u64),max(u64) '
                         'FROM business.imported', env=duckdb_env)
        assert actual == rows
        assert 'not authorized' in command('frontend', '-e', 'SELECT * FROM private.imported',
                                           env=duckdb_env, success=False)
        # Failed physical input must not publish a second snapshot or alter rows.
        mismatch = root / 'wrong.parquet'
        subprocess.run([str(data_python), '-c',
                        'import duckdb,sys; duckdb.sql("COPY (SELECT 1::BIGINT k,1::BIGINT tiny,1::UBIGINT u64) TO ? (FORMAT PARQUET)",params=[sys.argv[1]])',
                        str(mismatch)], check=True, capture_output=True, text=True, timeout=30)
        error = command('cluster-import-files', master, 'fixture', 'managed:business:imported',
                        'import-wrong-schema', '1', mismatch, success=False)
        assert 'schema' in error.lower() or 'type' in error.lower(), error
        assert command('frontend', 'spark-sql', '-e',
                       'SELECT count(*) FROM `managed:business:imported`', env=env) == '9'
        preserved = root / 'preserved.parquet'
        generator = """import pyarrow as pa,pyarrow.parquet as pq,sys
schema=pa.schema([pa.field('k',pa.int64(),metadata={'PARQUET:field_id':'1'}),pa.field('s',pa.string(),metadata={'PARQUET:field_id':'2'})])
pq.write_table(pa.Table.from_pydict({'k':[1,2,None,4],'s':['a',None,'bbbb','c']},schema=schema),sys.argv[1],write_statistics=False,row_group_size=2)
"""
        subprocess.run([str(data_python), '-c', generator, str(preserved)], check=True,
                       capture_output=True, text=True, timeout=30)
        import hashlib
        original_hash = hashlib.sha256(preserved.read_bytes()).hexdigest()
        initialize_parquet_table(binary,catalog,master,'fixture','managed:business:preserved',
            'local.default.preserved','preserved',[preserved],[('k','BIGINT',True),('s','VARCHAR',True)],root,preserve=True)
        from managed_table_fixture import describe_table_head
        _, native_metadata = describe_table_head(binary,catalog,'local.default.preserved')
        inspected = subprocess.run([str(data_python), '-c',
            "import json,sys,hashlib; from pyiceberg.table import StaticTable; import pyarrow.parquet as pq; "
            "from pathlib import Path; sys.path.insert(0,sys.argv[2]); "
            "from hdfs_fixture import fixture_path,configure_hdfs_oracle; "
            "resolve=lambda uri:fixture_path(Path(sys.argv[3]),uri); configure_hdfs_oracle(resolve); "
            "f=list(StaticTable.from_metadata(sys.argv[1]).scan().plan_files()); assert len(f)==1; "
            "p=resolve(f[0].file.file_path); m=pq.read_metadata(p); "
            "assert m.num_rows==4 and m.num_row_groups==2; "
            "assert all(m.row_group(i).column(0).statistics is None for i in range(2)); "
            "print(json.dumps({'sha256':hashlib.sha256(p.read_bytes()).hexdigest(),'path':str(p)}))", native_metadata,
            Path(__file__).parent, hdfs.root], check=True,capture_output=True,text=True,timeout=30)
        actual = json.loads(inspected.stdout)
        assert actual['sha256'] == original_hash and Path(actual['path']) != preserved, actual
        no_ids = root / 'preserved-no-ids.parquet'
        subprocess.run([str(data_python),'-c',
            "import duckdb,sys; duckdb.sql(\"COPY (SELECT 1::BIGINT k,'x'::VARCHAR s) TO ? (FORMAT PARQUET)\",params=[sys.argv[1]])",str(no_ids)],
            check=True,capture_output=True,text=True,timeout=30)
        before_head=describe_table_head(binary,catalog,'local.default.preserved')
        preserve_error=command('cluster-import-files',master,'fixture','managed:business:preserved',
            'preserve-no-ids', '1','--preserve-file',no_ids,success=False)
        assert 'field ID' in preserve_error, preserve_error
        assert describe_table_head(binary,catalog,'local.default.preserved')==before_head
        preserved.unlink()
        preserve_env = dict(env,LEMO_SPARK_SQL_READ_SOURCES='managed:business:preserved')
        assert command('frontend','spark-sql','-e',
            'SELECT count(*),count(k),count(s),min(k),max(k) FROM `managed:business:preserved`',env=preserve_env)=='4\t3\t3\t1\t4'
        (root / 'result.json').write_text(json.dumps({'rows': rows, 'import': result, 'rejection': error, 'identity_rejection': identity_error, 'preserved': actual, 'preserve_rejection': preserve_error}) + '\n')
    finally:
        close_cluster(root, children)
