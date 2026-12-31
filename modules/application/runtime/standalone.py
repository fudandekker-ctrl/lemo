"""Run one loopback-only Lemo instance in the foreground."""
import argparse
from contextlib import contextmanager, ExitStack
import fcntl
import json
import os
from pathlib import Path
import pwd
import re
import secrets
import shlex
import signal
import subprocess
import sys
import tempfile
import threading
import time

from start_role import launch_spec, read_config, validate_environment

MODULES = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(MODULES / 'frontend/postgres/runtime'))
sys.path.insert(0, str(MODULES / 'application/deployment'))
from deploy_cluster import initialize_namespaces

HOST = '127.0.0.1'
FRONTEND = 'duckdb-frontend'


def check(value, message):
    if not value:
        raise ValueError(message)


def local_port(endpoint):
    match = re.fullmatch(r'127\.0\.0\.1:([1-9][0-9]{0,4})', endpoint)
    check(match and int(match[1]) <= 65535, 'standalone requires fixed loopback addresses')
    return int(match[1])


def check_ports(ports):
    check(all(type(p) is int and 1 <= p <= 65535 for p in ports) and len(set(ports)) == len(ports),
          'standalone requires distinct fixed ports in 1..65535')


def instance_roles(root):
    # Older instances have PG configuration but no role manifest. Never
    # silently drop a configured service because its directory was lost.
    conf = root / 'conf'
    path = conf / 'standalone.json'
    if not conf.exists() and not conf.is_symlink():
        check(not (root / FRONTEND).exists() and not (root / FRONTEND).is_symlink(),
              'missing standalone role configuration')
        return ['pg', 'web'] if (root / 'web').exists() or (root / 'web').is_symlink() else ['pg']
    check(not conf.is_symlink() and not path.is_symlink() and path.is_file(), 'unsafe standalone role configuration')
    roles = json.loads(path.read_text())
    check(roles in ([FRONTEND], [FRONTEND, 'web'], [FRONTEND, 'pg'], [FRONTEND, 'pg', 'web']), 'invalid standalone role configuration')
    return roles


@contextmanager
def frontend_endpoint(root, listener):
    # NetworkServer atomically publishes a fresh endpoint file on every boot.
    # The supervisor holds its lock only while all configured roles are ready.
    tmp = root / FRONTEND / 'tmp'
    check(not tmp.is_symlink(), 'unsafe DuckDB frontend directory')
    with os.fdopen(os.open(tmp / 'endpoint', os.O_RDONLY | os.O_NOFOLLOW)) as stream:
        check(stream.read().split()[:1] == [listener], 'DuckDB frontend endpoint changed')
        yield stream


def require_running(root, listener):
    with frontend_endpoint(root, listener) as stream:
        try:
            fcntl.flock(stream, fcntl.LOCK_SH | fcntl.LOCK_NB)
        except BlockingIOError:
            return
        raise ValueError('standalone instance is not running')


def initialize(args, binary, deps, metadata):
    root = args.root
    check(not root.exists(), 'standalone instance already exists, use start or restore the complete instance')
    roles = [FRONTEND]
    ports = [args.master_port, args.catalog_port, args.worker_port, args.duckdb_port]
    if args.with_pg or args.pg_port is not None or args.password_file is not None:
        import pg_frontend
        if args.pg_port is None:
            args.pg_port = 55432
        roles.append('pg')
        ports.append(args.pg_port)
        pg_frontend.check_socket_path(root / 'pg/tmp/socket', args.pg_port)
    if args.web_port is not None:
        roles.append('web')
        ports.append(args.web_port)
    check_ports(ports)
    user = pwd.getpwuid(os.geteuid()).pw_name
    master = f'{HOST}:{args.master_port}'
    catalog = f'{HOST}:{args.catalog_port}'
    root.parent.mkdir(parents=True, exist_ok=True)
    # No in-place repair. Only publish an instance with all credentials and
    # its initialized Catalog. Store paths relative to the final role layout.
    with tempfile.TemporaryDirectory(prefix='.s-', dir=root.parent) as name:
        staging = Path(name)

        def configure(directory, role, **settings):
            launch_spec(role, settings)
            conf = staging / directory / 'conf'
            conf.mkdir(parents=True)
            (conf / (role + '.conf')).write_text(json.dumps(settings, indent=2) + '\n')

        (staging / 'conf').mkdir()
        (staging / 'conf/standalone.json').write_text(json.dumps(roles) + '\n')
        configure(FRONTEND, FRONTEND, frontend_duckdb_listen_endpoint=f'{HOST}:{args.duckdb_port}',
                  frontend_duckdb_state_directory=str(root / FRONTEND / 'tmp'), frontend_duckdb_master_endpoint=master,
                  frontend_duckdb_role=user, frontend_duckdb_managed_schema='business')
        configure('catalog', 'metadata', metadata_listen_endpoint=catalog,
                  metadata_state_directory=str(root / 'catalog'))
        configure('master', 'master', master_listen_endpoint=master, master_advertise_host=HOST,
                  master_metadata_endpoint=catalog, master_state_directory=str(root / 'master'),
                  master_frontend_roles=[user], master_managed_namespaces={'business': 'local.default'})
        configure('worker', 'worker', worker_master_endpoint=master, worker_advertise_host=HOST,
                  worker_listen_endpoint=f'{HOST}:{args.worker_port}', worker_state_directory=str(root / 'worker'),
                  worker_slots=1, worker_engine_threads=2, worker_engine_memory_bytes=256 * 1024**2)
        if args.web_port is not None:
            configure('web', 'console', console_master_endpoint=master, console_metadata_endpoint=catalog,
                      console_duckdb_endpoints=f'{HOST}:{args.duckdb_port}', console_port=args.web_port,
                      console_duckdb_namespace='business=local.default',
                      console_workspace_directory=str(root / 'web/tmp'), console_deployment_info_file=None,
                      console_result_retention_ms=3600000, console_cleanup_interval_ms=300000)
        subprocess.run([metadata, 'init', staging / 'catalog'], check=True)
        if 'pg' in roles:
            subprocess.run([sys.executable, pg_frontend.__file__, 'init', staging / 'pg',
                            '--frontend-pg-user', user, '--frontend-pg-master-endpoint', master,
                            '--frontend-pg-dependency-directory', deps, '--frontend-pg-module-path', binary.parent / 'lemo_pg.so',
                            '--frontend-pg-local-auth-method', 'peer', '--frontend-pg-port', str(args.pg_port),
                            '--frontend-pg-password-file', args.password_file or '/dev/stdin'],
                           input=None if args.password_file else secrets.token_urlsafe(32) + '\n',
                           text=True, stdout=subprocess.DEVNULL, check=True)
            path = staging / 'pg/conf/frontend.json'
            pg = json.loads(path.read_text())
            for key in ('socket', 'module'):
                pg[key] = str(root / Path(pg[key]).relative_to(staging))
            path.write_text(json.dumps(pg, indent=2) + '\n')
        staging.rename(root)
    print(f'Initialized {root} (DuckDB Frontend {HOST}:{args.duckdb_port})')
    if 'pg' in roles:
        print('PostgreSQL password in pg/conf/pg-password')


class Stopping(Exception):
    pass


class Instance:
    def __init__(self, root, binary):
        self.root = root
        self.binary = binary
        self.children = {}
        self.stopping = threading.Event()

    def check(self):
        if self.stopping.is_set():
            raise Stopping()
        for name, process in self.children.items():
            if process.poll() is not None:
                raise RuntimeError(f'{name} exited with status {process.returncode}')

    def wait(self, ready, description):
        deadline = time.monotonic() + 90
        while True:
            self.check()
            if ready():
                return
            if time.monotonic() >= deadline:
                raise RuntimeError('timed out waiting for ' + description)
            self.stopping.wait(.1)

    @contextmanager
    def child(self, name, command, environment, banner):
        self.check()
        # Read readiness from our child, never from another process holding the
        # requested port. Drain subsequent output without accumulating logs.
        ready = threading.Event()
        process = subprocess.Popen(command, env={**os.environ, **environment}, start_new_session=True,
                                   stdout=subprocess.PIPE, text=True, errors='replace')
        self.children[name] = process

        def forward():
            for line in process.stdout:
                if line.startswith(banner):
                    ready.set()
                print(line, end='', flush=True)

        reader = threading.Thread(target=forward, daemon=True)
        try:
            reader.start()
            self.wait(ready.is_set, name)
            yield
        finally:
            if process.poll() is None:
                process.terminate()
                try:
                    process.wait(timeout=30)
                except subprocess.TimeoutExpired:
                    process.kill()
                    process.wait()
            reader.join(timeout=2)
            del self.children[name]

    def run(self):
        root = self.root
        roles = {'master': 'master', 'catalog': 'metadata', 'worker': 'worker'}
        enabled = instance_roles(root)
        if FRONTEND in enabled:
            roles[FRONTEND] = FRONTEND
        if 'web' in enabled:
            roles['web'] = 'console'
        for role in ('master', 'catalog', 'worker', *enabled):
            base = root / role
            for path in (base, base / 'tmp', base / 'logs'):
                check(not path.is_symlink() and (not path.exists() or path.is_dir()), 'unsafe directory ' + str(path))
        configs = {d: read_config(root / d, r) for d, r in roles.items()}
        specs = {d: launch_spec(r, configs[d]) for d, r in roles.items()}
        master, catalog, worker = configs['master'], configs['catalog'], configs['worker']
        address = master['master_listen_endpoint']
        endpoint = catalog['metadata_listen_endpoint']
        check(address == worker['worker_master_endpoint'] and endpoint == master['master_metadata_endpoint'],
              'inconsistent standalone endpoints')
        check(master['master_advertise_host'] == worker['worker_advertise_host'] == HOST,
              'standalone requires loopback addresses')
        ports = [local_port(e) for e in (address, endpoint, worker['worker_listen_endpoint'])]
        if FRONTEND in roles:
            frontend = configs[FRONTEND]
            listener = frontend['frontend_duckdb_listen_endpoint']
            ports.append(local_port(listener))
            check(frontend['frontend_duckdb_master_endpoint'] == address and
                  frontend['frontend_duckdb_role'] in master['master_frontend_roles'] and
                  frontend['frontend_duckdb_state_directory'] == str(root / FRONTEND / 'tmp') and
                  frontend.get('frontend_duckdb_managed_schema') in master['master_managed_namespaces'],
                  'inconsistent standalone DuckDB frontend configuration')
        if 'pg' in enabled:
            import pg_frontend
            pg = pg_frontend.load(root / 'pg')
            ports.append(int(pg['port']))
            check(pg['master'] == address and pg['user'] in master['master_frontend_roles'] and pg['listen'] == HOST,
                  'inconsistent standalone PG configuration')
        for directory in ('master', 'catalog', 'worker'):
            check(configs[directory][roles[directory] + '_state_directory'] == str(root / directory),
                  'unexpected standalone state directory for ' + directory)
        check(not catalog.get('environment'), 'configure the shared warehouse in the process environment')
        if 'web' in roles:
            web = configs['web']
            ports.append(web['console_port'])
            if 'console_duckdb_endpoints' in web:
                check(FRONTEND in roles and web['console_duckdb_endpoints'] == listener and
                      web.get('console_duckdb_namespace') == frontend['frontend_duckdb_managed_schema'] + '=' +
                      master['master_managed_namespaces'][frontend['frontend_duckdb_managed_schema']],
                      'inconsistent standalone DuckDB web configuration')
            else:
                check('pg' in enabled and web['console_frontend_directory'] == str(root / 'pg'),
                      'inconsistent standalone PG web configuration')
            check(web['console_master_endpoint'] == address and web['console_metadata_endpoint'] == endpoint
                  and web['console_workspace_directory'] == str(root / 'web/tmp')
                  and web['console_deployment_info_file'] is None, 'inconsistent standalone web configuration')

        check_ports(ports)

        def cli(*args):
            return subprocess.check_output([self.binary, *args], timeout=10, text=True)

        def registered():
            for row in cli('cluster-members', address).splitlines()[1:]:
                fields = shlex.split(row)
                if fields[3] == worker['worker_listen_endpoint'] and fields[4] == 'alive':
                    return True
            return False

        def serve(config=None, pid_file=None):
            pid = int(pid_file.read_text().splitlines()[0]) if pid_file else None
            with ExitStack() as stack:
                if 'web' in roles:
                    command, env = specs['web']
                    env['LEMO_RPC_PYTHON_MODULE_DIRECTORY'] = str(self.binary.parent / 'generated')
                    stack.enter_context(self.child('web', command, env, '{"url":'))
                self.check()
                banner = f'standalone={address}'
                if FRONTEND in roles:
                    active = stack.enter_context(frontend_endpoint(root, listener))
                    fcntl.flock(active, fcntl.LOCK_EX | fcntl.LOCK_NB)
                    banner += f' duckdb-frontend={listener}'
                if config:
                    banner += f" pg={HOST}:{config['port']} user={config['user']}"
                print(banner, flush=True)
                while not self.stopping.wait(1):
                    self.check()
                    if pid_file:
                        if not pid_file.is_file() or int(pid_file.read_text().splitlines()[0]) != pid:
                            raise RuntimeError('PostgreSQL exited')
                        os.kill(pid, 0)

        command, env = specs['master']
        command[:4] = [self.binary, 'standalone', address, root]
        with self.child('master/catalog', command, env, 'coordinator='):
            initialize_namespaces({'managed_namespaces': master['master_managed_namespaces']}, endpoint, cli)
            command, env = specs['worker']
            command[0] = self.binary
            with self.child('worker', command, env, 'worker='):
                self.wait(registered, 'worker registration')
                with ExitStack() as stack:
                    if FRONTEND in roles:
                        command, env = specs[FRONTEND]
                        command[0] = self.binary
                        stack.enter_context(self.child(FRONTEND, command, env, 'duckdb-frontend=' + listener))
                    if 'pg' in enabled:
                        pg_frontend.main(['start', str(root / 'pg')], supervise=serve)
                    else:
                        serve()


def main(binary, deps, metadata, argv):
    parser = argparse.ArgumentParser(prog='lemo standalone', allow_abbrev=False, description=__doc__)
    actions = parser.add_subparsers(dest='action', required=True)
    init = actions.add_parser('init', help='initialize a new instance', allow_abbrev=False)
    init.add_argument('root', type=Path)
    for role, default in [('master', 19090), ('catalog', 19092), ('worker', 19091), ('duckdb', 19094), ('pg', None), ('web', None)]:
        init.add_argument('--' + role + '-port', type=int, default=default)
    init.add_argument('--with-pg', action='store_true', help='also run experimental PG (implied by PG options)')
    init.add_argument('--password-file', type=Path, help='initial PG password (default: generate one)')
    actions.add_parser('start', help='run until SIGINT or SIGTERM').add_argument('root', type=Path)
    sql = actions.add_parser('sql', help='query the instance through its DuckDB frontend', allow_abbrev=False)
    sql.add_argument('root', type=Path)
    source = sql.add_mutually_exclusive_group(required=True)
    source.add_argument('-e', metavar='SQL')
    source.add_argument('-f', metavar='FILE')
    args = parser.parse_args(argv)
    validate_environment(os.environ)
    check(not args.root.is_symlink(), 'unsafe standalone root')
    args.root = args.root.resolve()
    if args.action == 'init':
        initialize(args, binary, deps, metadata)
        return
    if args.action == 'sql':
        check(FRONTEND in instance_roles(args.root), 'legacy instance has no DuckDB frontend')
        config = read_config(args.root / FRONTEND, FRONTEND)
        launch_spec(FRONTEND, config)
        listener = config['frontend_duckdb_listen_endpoint']
        local_port(listener)
        require_running(args.root, listener)
        query = ['-e', args.e] if args.e is not None else ['-f', args.f]
        os.execve(binary, [binary, 'frontend', *query], dict(os.environ, LEMO_FRONTEND_DUCKDB_ENDPOINTS=listener))
        return
    instance = Instance(args.root, binary)
    for signum in (signal.SIGINT, signal.SIGTERM):
        signal.signal(signum, lambda *_: instance.stopping.set())
    lock = os.open(args.root, os.O_DIRECTORY | os.O_RDONLY | os.O_NOFOLLOW)
    try:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        instance.run()
    except Stopping:
        pass
    finally:
        os.close(lock)


if __name__ == '__main__':
    try:
        main(Path(sys.argv[1]), Path(sys.argv[2]), Path(sys.argv[3]), sys.argv[4:])
    except (OSError, KeyError, ValueError, RuntimeError, subprocess.SubprocessError) as error:
        sys.exit(f'standalone: {error}')
