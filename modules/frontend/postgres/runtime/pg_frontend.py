#!/usr/bin/env python3
from pathlib import Path as _ModulePath
import sys as _module_sys
_module_root = _ModulePath(__file__).resolve().parents[4]
_module_sys.path.insert(0, str(_module_root / "modules/application/runtime"))
from parameter_names import normalize_arguments, validate_environment
"""Provision and manage one resident pinned PostgreSQL frontend (never a query compiler)."""
import argparse
import fcntl
import getpass
import time
import hashlib
from ipaddress import ip_network
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys

ROOT=Path(__file__).resolve().parents[4]

def require_unprivileged_user():
    if os.geteuid() == 0:
        raise ValueError('PostgreSQL requires a non-root OS user; run the test/container as its unprivileged owner (--user is a database role, not an OS user switch)')

def check_socket_path(socket, port):
    limit = 108 if sys.platform.startswith('linux') else 104
    if len(os.fsencode(Path(socket) / f'.s.PGSQL.{port}')) >= limit:
        raise ValueError('Unix socket path too long, choose a shorter instance path or --frontend-pg-socket-directory')


def preflight_init(root, socket):
    require_unprivileged_user()
    if root.exists():
        raise ValueError('frontend directory already exists: ' + str(root))
    if not root.parent.is_dir() or not os.access(root.parent, os.W_OK | os.X_OK):
        raise ValueError('frontend parent directory must exist and be writable: ' + str(root.parent))
    if socket == root/'tmp/socket':
        return
    if socket.exists():
        if not socket.is_dir() or socket.stat().st_uid != os.geteuid():
            raise ValueError('socket directory must be owned by the current OS user: ' + str(socket))
        if not os.access(socket, os.W_OK | os.X_OK):
            raise ValueError('socket directory is not writable: ' + str(socket))
    elif not socket.parent.is_dir() or not os.access(socket.parent, os.W_OK | os.X_OK):
        raise ValueError('socket parent directory must exist and be writable: ' + str(socket.parent))

def literal(value):return "'"+str(value).replace("'","''")+"'"
def identifier(value):return '"'+value.replace('"','""')+'"'
def host_network(value):
    if value in ('samehost','samenet'):
        return value
    try:
        return str(ip_network(value))
    except ValueError as error:
        raise argparse.ArgumentTypeError('expected a CIDR, samehost, or samenet') from error

def command(args,env=None,capture=False,pass_fds=()):
    result=subprocess.run(list(map(str,args)),env=env,text=True,capture_output=capture,pass_fds=pass_fds)
    if result.returncode:raise RuntimeError(result.stderr if capture else 'command failed: '+str(args[0]))
    return result.stdout if capture else ''
def password_environment(args):
    environment=dict(os.environ)
    if args.password_file:
        source = sys.stdin.read() if args.password_file == Path('/dev/stdin') else args.password_file.read_text()
        value = source.rstrip('\r\n')
        if not value.strip() or '\n' in value or '\r' in value:raise ValueError('password file requires one nonempty line')
        environment['PGPASSWORD']=value
    return environment
def load(root):
    path = root/'conf/frontend.json'
    if path.parent.is_symlink() or path.is_symlink() or not path.is_file():
        raise ValueError('missing or unsafe frontend configuration: ' + str(path))
    config=json.loads(path.read_text())
    if config['version']!=1:raise ValueError('unsupported frontend deployment metadata')
    if config.get('portal_abi')!=2:raise ValueError('Old execution-path deployment; initialize a new Portal frontend directory')
    return config
def psql(config,sql,args):
    return command([Path(config['install'])/'bin/psql','-XAtw','-v','ON_ERROR_STOP=1','-h',config['socket'],'-p',config['port'],'-U',config['user'],'-d','postgres','-c',sql],password_environment(args),True)
def cluster_staging(root):
    # Publish and retire PGDATA by rename. Even a kill during initdb or
    # recursive removal leaves data/ either complete or absent.
    staging = root/'.lemo-pg-staging'
    if staging.is_symlink():
        raise ValueError('unsafe PG staging path')
    staging.mkdir(mode=0o700,exist_ok=True)
    marker = staging/'.owned'
    if not any(staging.iterdir()):
        marker.touch(exist_ok=False)
    if marker.is_symlink() or not marker.is_file():
        raise ValueError('unmanaged PG staging directory')
    return staging/'data'


def initialize_data(root,config,password_file,guard=None):
    install = Path(config['install'])
    module = Path(config['source'])
    if hashlib.sha256(module.read_bytes()).hexdigest()!=config['module_sha256']:
        raise ValueError('frontend module differs from configuration')
    data = cluster_staging(root)
    modules = root/'modules'
    modules.mkdir(exist_ok=True)
    if modules.is_symlink() or (modules/'lemo_pg.so').is_symlink():
        raise ValueError('unsafe frontend module path')
    shutil.copy2(module,modules/'lemo_pg.so')
    command([install/'bin/initdb','-D',data,'--username',config['user'],'--auth-local',config['auth'],
             '--auth-host','scram-sha-256','--pwfile',password_file,'--no-locale','--encoding=UTF8'],
            pass_fds=(guard.fileno(),) if guard is not None else ())
    hba = data/'pg_hba.conf'
    with hba.open('a') as stream:
        for network in config['allow_host']:
            stream.write(f'\nhost all all {network} scram-sha-256\n')
    settings = dict(shared_preload_libraries=modules/'lemo_pg.so',listen_addresses=config['listen'],
                    unix_socket_directories=config['socket'],password_encryption='scram-sha-256')
    settings['lemo.frontend_pg_ddl_role'] = config['user']
    settings['lemo.frontend_pg_master_endpoint'] = config['master']
    # Only the OS owner can bootstrap over the Unix socket. No TCP
    # connections are admitted before the Catalog revision is installed.
    hba.rename(data/'pg_hba.ready')
    hba.write_text('local all all trust\n')
    password = password_file.read_bytes().rstrip(b'\r\n')
    salt = ('lemo-pg-v1/'+config['master']+'/'+config['user']).encode()
    key = hashlib.pbkdf2_hmac('sha256',password,salt,600000,64)
    with os.fdopen(os.open(data/'projection.key',os.O_EXCL|os.O_CREAT|os.O_WRONLY,0o600),'wb') as stream:
        stream.write(key)
    settings['lemo.frontend_pg_projection_key'] = root/'data/projection.key'
    settings.update(restart_after_crash='off',unix_socket_permissions='0700',logging_collector='on',
                    log_directory=root.parent/'logs',log_filename='pg-%Y%m%d-%H%M%S.log',log_rotation_age='1h',
                    log_rotation_size='8192',log_truncate_on_rotation='on',log_file_mode='0600')
    (data/'.lemo-cluster').write_text('1\n')
    with (data/'postgresql.conf').open('a') as stream:
        stream.write('\nport='+str(config['port'])+'\n')
        for name,value in settings.items():
            stream.write(name+'='+literal(value)+'\n')
    data.rename(root/'data')


def retire_cluster_data(root):
    data = root/'data'
    marker = data/'.lemo-cluster'
    if data.is_symlink() or (data.exists() and (marker.is_symlink() or not marker.is_file() or marker.read_text()!='1\n')):
        raise ValueError('unmanaged or legacy PGDATA requires migration before cluster restart')
    staging = cluster_staging(root)
    if staging.exists():
        shutil.rmtree(staging)
    if data.exists():
        data.rename(staging)
        shutil.rmtree(staging)
    for name in ('bootstrapped','ddl-bootstrapped','write-receipt-bootstrapped'):
        (root/name).unlink(missing_ok=True)
    module = root/'modules/lemo_pg.so'
    if not module.parent.is_symlink():
        module.unlink(missing_ok=True)
        if module.parent.is_dir() and not any(module.parent.iterdir()):
            module.parent.rmdir()


def rebuild_cluster(root,config,guard):
    retire_cluster_data(root)
    socket = Path(config['socket'])
    socket.mkdir(mode=0o700,exist_ok=True)
    if socket.stat().st_uid!=os.getuid():
        raise ValueError('socket directory has a different owner')
    logs = root.parent/'logs'
    logs.mkdir(mode=0o700,exist_ok=True)
    if (logs/'postgres.log').exists():
        (logs/'postgres.log').replace(logs/'postgres.log.1')
    # Keep the management lock until initdb exits even if this wrapper dies.
    initialize_data(root,config,root.parent/'conf/pg-password',guard)


def main(argv=None, *, supervise=None):
    parser=argparse.ArgumentParser(description=__doc__, allow_abbrev=False);sub=parser.add_subparsers(dest='command',required=True)
    init=sub.add_parser('init', allow_abbrev=False);init.add_argument('root',type=Path);init.add_argument('--frontend-pg-dependency-directory', dest='deps',type=Path,default=(ROOT/'pg' if (ROOT/'pg/install').is_dir() else ROOT/'.deps/pg-portal'));init.add_argument('--frontend-pg-module-path', dest='module',type=Path,default=(ROOT/'lib/lemo_pg.so' if (ROOT/'lib/lemo_pg.so').is_file() else ROOT/'build/test-runner/lemo_pg.so'))
    init.add_argument('--frontend-pg-master-endpoint', dest='master',required=True);init.add_argument('--frontend-pg-port', dest='port',type=int,default=55432);init.add_argument('--frontend-pg-listen-address', dest='listen',default='127.0.0.1');init.add_argument('--frontend-pg-socket-directory', dest='socket_dir',type=Path)
    init.add_argument('--frontend-pg-allowed-host-network', dest='allow_host',type=host_network,action='append',default=[],help='Additional source network for PostgreSQL SCRAM connections')
    init.add_argument('--frontend-pg-user', dest='user',default=getpass.getuser());init.add_argument('--frontend-pg-password-file', dest='password_file',type=Path,required=True);init.add_argument('--frontend-pg-local-auth-method', dest='auth_local',choices=['scram-sha-256','trust','peer'],default='scram-sha-256')
    for name in ['start','bootstrap','stop','status','bind']:
        p=sub.add_parser(name, allow_abbrev=False);p.add_argument('root',type=Path);p.add_argument('--frontend-pg-password-file', dest='password_file',type=Path)
        if name=='bind':p.add_argument('--frontend-pg-binding-schema', dest='schema',default='business');p.add_argument('--frontend-pg-binding-relation', dest='relation',required=True);p.add_argument('--frontend-pg-binding-source', dest='source',required=True)
    try:
        validate_environment(os.environ)
        inputs=normalize_arguments('frontend', sys.argv[1:] if argv is None else argv)
    except ValueError as error:
        parser.error(str(error))
    args=parser.parse_args(inputs)
    if args.root.is_symlink():
        raise ValueError('unsafe frontend instance directory')
    root=args.root.resolve()
    if args.command=='init':
        default_socket = root/'tmp/socket'
        socket = (args.socket_dir or default_socket).resolve()
        check_socket_path(socket, args.port)
        preflight_init(root, socket)
        install=args.deps.resolve()/'install';module=args.module.resolve()
        if command([install/'bin/pg_config','--version'],capture=True).strip()!='PostgreSQL 17.4':raise ValueError('requires pinned PostgreSQL 17.4')
        provenance=json.loads((args.deps.resolve()/'portal-build.json').read_text())
        expected=hashlib.sha256((ROOT/'patches/postgresql/0001-portal-engine.patch').read_bytes()).hexdigest()
        if provenance.get('portal_abi')!=2 or provenance.get('patch_sha256')!=expected:raise ValueError('requires the current PG Portal patch')
        if not module.is_file():raise ValueError('build lemo_pg before provisioning')
        if not 1<=args.port<=65535:raise ValueError('invalid port')
        password = password_environment(args)['PGPASSWORD'].encode()
        root.mkdir(mode=0o700)
        (root/'tmp').mkdir(mode=0o700)
        socket.mkdir(mode=0o700,exist_ok=True)
        if socket.stat().st_uid!=os.getuid():raise ValueError('socket directory has a different owner')
        config={'version':1,'portal_abi':2,'builtin_compatibility_revision':2,'pg_patch_sha256':expected,'postgres_version':'17.4','install':str(install),'module':str(root/'tmp/modules/lemo_pg.so'),'module_sha256':hashlib.sha256(module.read_bytes()).hexdigest(),'socket':str(socket),'port':str(args.port),'user':args.user,'master':args.master}
        config.update(source=str(module),auth=args.auth_local,listen=args.listen,allow_host=args.allow_host)
        config['managed_socket'] = socket == root/'tmp/socket'
        conf = root / 'conf'
        conf.mkdir(mode=0o700)
        with os.fdopen(os.open(conf / 'pg-password',os.O_EXCL|os.O_CREAT|os.O_WRONLY,0o600),'wb') as stream:
            stream.write(password + b'\n')
        (conf/'frontend.json').write_text(json.dumps(config,indent=2)+'\n')
        print('Initialized resident frontend:',root)
        return
    config=load(root);ctl=Path(config['install'])/'bin/pg_ctl'
    if args.command == 'start':
        password = root/'conf/pg-password'
        if (password.is_symlink() or not password.is_file() or password.stat().st_uid != os.getuid()
                or password.stat().st_mode & 0o777 != 0o600 or not password.read_bytes().strip()):
            raise ValueError('missing or unsafe frontend conf/pg-password (expected owner mode 0600)')
    if (root/'tmp').is_symlink() or (root/'logs').is_symlink():
        raise ValueError('unsafe frontend runtime directory')
    root = root/'tmp'
    root.mkdir(mode=0o700,exist_ok=True)
    config['module'] = str(root/'modules/lemo_pg.so')
    if config.get('managed_socket'):
        if (root/'socket').is_symlink():
            raise ValueError('unsafe PG socket directory')
        config['socket'] = str(root/'socket')
    check_socket_path(config['socket'], config['port'])
    startup_log = root.parent/'logs/postgres.log'
    if args.command in ('start','bootstrap','stop'):
        guard = os.fdopen(os.open(root/'frontend.lock', os.O_WRONLY | os.O_CREAT | os.O_NOFOLLOW, 0o600), 'a')
        fcntl.flock(guard,fcntl.LOCK_EX|fcntl.LOCK_NB)
    if args.command in ('start','bootstrap'):
        status=subprocess.run([str(ctl),'-D',str(root/'data'),'status'],capture_output=True,text=True)
        if supervise is not None and status.returncode == 0:
            raise RuntimeError('standalone cannot take over a running PostgreSQL instance')
        started = args.command=='start' and status.returncode==3
        if status.returncode==0 and not (root/'data/.lemo-ready').exists():
            if args.command!='start' or not (root/'data/.lemo-cluster').is_file():
                raise RuntimeError('incomplete cluster bootstrap requires start')
            command([ctl,'-D',root/'data','-m','fast','-w','stop'])
            started = True
        if args.command=='start' and (started or (status.returncode==4 and not (root/'data').exists())):
            rebuild_cluster(root,config,guard)
            started = True
        if not started and status.returncode:
            raise RuntimeError(status.stderr)
        try:
            if started:
                command([ctl,'-D',root/'data','-l',startup_log,'-w','start'])
            if not (root/'bootstrapped').exists():
                module=literal(config['module'])
                sql="BEGIN; CREATE FUNCTION pg_catalog.lemo_execution_stats() RETURNS text AS "+module+",'lemo_execution_stats' LANGUAGE C; CREATE FUNCTION pg_catalog.lemo_compile(text) RETURNS text AS "+module+",'lemo_compile' LANGUAGE C STRICT; CREATE FUNCTION pg_catalog.lemo_source_ddl(text,text,text) RETURNS text AS "+module+",'lemo_source_ddl' LANGUAGE C STRICT; REVOKE ALL ON FUNCTION pg_catalog.lemo_source_ddl(text,text,text) FROM PUBLIC; CREATE FUNCTION lemo_fdw_handler() RETURNS fdw_handler AS "+module+",'lemo_fdw_handler' LANGUAGE C STRICT; CREATE FUNCTION lemo_fdw_validator(text[],oid) RETURNS void AS "+module+",'lemo_fdw_validator' LANGUAGE C STRICT; CREATE FUNCTION pg_catalog.concat_ws(text) RETURNS text LANGUAGE internal STABLE PARALLEL SAFE AS 'text_concat_ws'; CREATE FUNCTION pg_catalog.lemo_count_transition(bigint,\"any\",VARIADIC \"any\") RETURNS bigint AS "+module+",'lemo_count_transition' LANGUAGE C; CREATE AGGREGATE pg_catalog.count(\"any\",VARIADIC \"any\") (SFUNC=pg_catalog.lemo_count_transition,STYPE=bigint,INITCOND='0'); CREATE FOREIGN DATA WRAPPER lemo_fdw HANDLER lemo_fdw_handler VALIDATOR lemo_fdw_validator; CREATE SERVER lemo FOREIGN DATA WRAPPER lemo_fdw; COMMIT"
                psql(config,sql,args);(root/'bootstrapped').write_text('PG 17.4 extension bootstrap completed\n')
            if not (root/'write-receipt-bootstrapped').exists():
                module = literal(config['module'])
                psql(config, "CREATE OR REPLACE FUNCTION pg_catalog.lemo_write_receipt(text) RETURNS text AS "
                     + module + ",'lemo_write_receipt' LANGUAGE C STRICT", args)
                (root/'write-receipt-bootstrapped').write_text('Write receipt lookup v1\n')
            if not (root/'ddl-bootstrapped').exists():
                module=literal(config['module'])
                psql(config,"CREATE OR REPLACE FUNCTION pg_catalog.lemo_ddl_initialize() RETURNS void AS "+module+",'lemo_ddl_initialize' LANGUAGE C; CREATE OR REPLACE FUNCTION pg_catalog.lemo_ddl_status() RETURNS text AS "+module+",'lemo_ddl_status' LANGUAGE C; CREATE OR REPLACE FUNCTION pg_catalog.lemo_recover_ddl() RETURNS void AS "+module+",'lemo_recover_ddl' LANGUAGE C; REVOKE ALL ON FUNCTION pg_catalog.lemo_ddl_initialize(),pg_catalog.lemo_recover_ddl(),pg_catalog.lemo_ddl_status() FROM PUBLIC; SELECT pg_catalog.lemo_ddl_initialize()",args)
                (root/'ddl-bootstrapped').write_text('DDL projection recovery v1\n')
            if started:
                (root/'data/pg_hba.ready').replace(root/'data/pg_hba.conf')
                command([ctl,'-D',root/'data','reload'])
                (root/'data/.lemo-ready').write_text('1\n')
        except BaseException:
            # pg_ctl -w may time out after forking a live postmaster. The
            # management lock still guards this invocation's fresh PGDATA.
            if started and (root/'data/postmaster.pid').exists():
                probe = subprocess.run([str(ctl), '-D', str(root/'data'), 'status'], capture_output=True)
                if probe.returncode == 0:
                    command([ctl,'-D',root/'data','-m','fast','-w','stop'])
            raise
        if supervise is not None:
            # Keep the management lock across the foreground lifetime. Only
            # stop a postmaster started by this invocation, never an existing PG.
            try:
                supervise(config, root/'data/postmaster.pid')
            finally:
                command([ctl,'-D',root/'data','-m','fast','-w','stop'])
                retire_cluster_data(root)
        else:
            print('Resident frontend socket:',config['socket'],'port:',config['port'])
        return
    if args.command=='stop':
        command([ctl,'-D',root/'data','-m','fast','-w','stop'])
        retire_cluster_data(root)
        return
    if args.command=='status':command([ctl,'-D',root/'data','status']);return
    if args.command=='bind':
        ddl=psql(config,'SELECT pg_catalog.lemo_source_ddl('+','.join(literal(s) for s in [args.schema,args.relation,args.source])+')',args).strip()
        psql(config,'BEGIN; CREATE SCHEMA IF NOT EXISTS '+identifier(args.schema)+'; '+ddl+'; COMMIT',args)
        print('Bound',args.schema+'.'+args.relation,'to',args.source)
if __name__=='__main__':main()
