#!/usr/bin/env python3
from pathlib import Path as _ModulePath
import sys as _module_sys
_module_root = _ModulePath(__file__).resolve().parents[4]
_module_sys.path.insert(0, str(_module_root / "modules/application/runtime"))
from parameter_names import normalize_arguments
"""Provision and manage one resident pinned PostgreSQL frontend (never a query compiler)."""
import argparse
import getpass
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

def preflight_init(root, socket):
    require_unprivileged_user()
    if root.exists():
        raise ValueError('frontend directory already exists: ' + str(root))
    if not root.parent.is_dir() or not os.access(root.parent, os.W_OK | os.X_OK):
        raise ValueError('frontend parent directory must exist and be writable: ' + str(root.parent))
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

def command(args,env=None,capture=False):
    result=subprocess.run(list(map(str,args)),env=env,text=True,capture_output=capture)
    if result.returncode:raise RuntimeError(result.stderr if capture else 'command failed: '+str(args[0]))
    return result.stdout if capture else ''
def password_environment(args):
    environment=dict(os.environ)
    if args.password_file:
        value=args.password_file.read_text().rstrip('\r\n')
        if not value or '\n' in value or '\r' in value:raise ValueError('password file requires one nonempty line')
        environment['PGPASSWORD']=value
    return environment
def load(root):
    config=json.loads((root/'frontend.json').read_text())
    if config['version']!=1:raise ValueError('unsupported frontend deployment metadata')
    if config.get('portal_abi')!=2:raise ValueError('Old execution-path deployment; initialize a new Portal frontend directory')
    return config
def psql(config,sql,args):
    return command([Path(config['install'])/'bin/psql','-XAtw','-v','ON_ERROR_STOP=1','-h',config['socket'],'-p',config['port'],'-U',config['user'],'-d','postgres','-c',sql],password_environment(args),True)
def main():
    parser=argparse.ArgumentParser(description=__doc__, allow_abbrev=False);sub=parser.add_subparsers(dest='command',required=True)
    init=sub.add_parser('init', allow_abbrev=False);init.add_argument('root',type=Path);init.add_argument('--frontend-pg-dependency-directory', '--deps', dest='deps',type=Path,default=(ROOT/'pg' if (ROOT/'pg/install').is_dir() else ROOT/'.deps/pg-portal'));init.add_argument('--frontend-pg-module-path', '--module', dest='module',type=Path,default=(ROOT/'lib/lemo_pg.so' if (ROOT/'lib/lemo_pg.so').is_file() else ROOT/'build/test-runner/lemo_pg.so'))
    init.add_argument('--frontend-pg-master-endpoint', '--master', dest='master',required=True);init.add_argument('--frontend-pg-port', '--port', dest='port',type=int,default=55432);init.add_argument('--frontend-pg-listen-address', '--listen', dest='listen',default='127.0.0.1');init.add_argument('--frontend-pg-socket-directory', '--socket-dir', dest='socket_dir',type=Path)
    init.add_argument('--frontend-pg-allowed-host-network', '--allow-host', dest='allow_host',type=host_network,action='append',default=[],help='Additional source network for PostgreSQL SCRAM connections')
    init.add_argument('--frontend-pg-user', '--user', dest='user',default=getpass.getuser());init.add_argument('--frontend-pg-password-file', '--password-file', dest='password_file',type=Path,required=True);init.add_argument('--frontend-pg-local-auth-method', '--auth-local', dest='auth_local',choices=['scram-sha-256','trust','peer'],default='scram-sha-256')
    for name in ['start','bootstrap','stop','status','bind']:
        p=sub.add_parser(name, allow_abbrev=False);p.add_argument('root',type=Path);p.add_argument('--frontend-pg-password-file', '--password-file', dest='password_file',type=Path)
        if name=='start':p.add_argument('--frontend-pg-runtime-only-enabled', '--runtime-only', dest='runtime_only',action='store_true')
        if name=='bind':p.add_argument('--frontend-pg-binding-schema', '--schema', dest='schema',default='business');p.add_argument('--frontend-pg-binding-relation', '--relation', dest='relation',required=True);p.add_argument('--frontend-pg-binding-source', '--source', dest='source',required=True)
    try:
        inputs=normalize_arguments('frontend', sys.argv[1:])
    except ValueError as error:
        parser.error(str(error))
    args=parser.parse_args(inputs);root=args.root.resolve()
    if args.command=='init':
        socket=(args.socket_dir or Path('/tmp')/('lemo-pg-'+hashlib.sha256(str(root).encode()).hexdigest()[:12])).resolve()
        preflight_init(root, socket)
        install=args.deps.resolve()/'install';module=args.module.resolve()
        if command([install/'bin/pg_config','--version'],capture=True).strip()!='PostgreSQL 17.4':raise ValueError('requires pinned PostgreSQL 17.4')
        provenance=json.loads((args.deps.resolve()/'portal-build.json').read_text())
        expected=hashlib.sha256((ROOT/'patches/postgresql/0001-portal-engine.patch').read_bytes()).hexdigest()
        if provenance.get('portal_abi')!=2 or provenance.get('patch_sha256')!=expected:raise ValueError('requires the current PG Portal patch')
        if not module.is_file():raise ValueError('build lemo_pg before provisioning')
        if not 1<=args.port<=65535:raise ValueError('invalid port')
        password_environment(args)
        root.mkdir(mode=0o700);(root/'modules').mkdir();shutil.copy2(module,root/'modules/lemo_pg.so')
        socket.mkdir(mode=0o700,exist_ok=True)
        if socket.stat().st_uid!=os.getuid():raise ValueError('socket directory has a different owner')
        command([install/'bin/initdb','-D',root/'data','--username',args.user,'--auth-local',args.auth_local,'--auth-host','scram-sha-256','--pwfile',args.password_file.resolve(),'--no-locale','--encoding=UTF8'])
        if args.allow_host:
            with (root/'data/pg_hba.conf').open('a') as hba:
                for network in args.allow_host:
                    hba.write(f'\nhost all all {network} scram-sha-256\n')
        with (root/'data/postgresql.conf').open('a') as f:
            f.write('\nshared_preload_libraries='+literal(root/'modules/lemo_pg.so')+'\nlemo.frontend_pg_ddl_role='+literal(args.user)+'\nlemo.frontend_pg_master_endpoint='+literal(args.master)+'\nlisten_addresses='+literal(args.listen)+'\nunix_socket_directories='+literal(socket)+'\nport='+str(args.port)+'\npassword_encryption=\'scram-sha-256\'\n')
        config={'version':1,'portal_abi':2,'builtin_compatibility_revision':2,'pg_patch_sha256':expected,'postgres_version':'17.4','install':str(install),'module':str(root/'modules/lemo_pg.so'),'module_sha256':hashlib.sha256(module.read_bytes()).hexdigest(),'socket':str(socket),'port':str(args.port),'user':args.user,'master':args.master}
        (root/'frontend.json').write_text(json.dumps(config,indent=2)+'\n');print('Initialized resident frontend:',root);return
    config=load(root);ctl=Path(config['install'])/'bin/pg_ctl'
    if args.command in ('start','bootstrap'):
        status=subprocess.run([str(ctl),'-D',str(root/'data'),'status'],capture_output=True,text=True)
        started = args.command=='start' and status.returncode==3
        if started:command([ctl,'-D',root/'data','-l',root/'postgres.log','-w','start'])
        elif status.returncode:raise RuntimeError(status.stderr)
        if args.command=='start' and args.runtime_only:
            print('Resident frontend started:',root);return
        try:
            if not (root/'bootstrapped').exists():
                module=literal(config['module'])
                sql="BEGIN; CREATE FUNCTION pg_catalog.lemo_execution_stats() RETURNS text AS "+module+",'lemo_execution_stats' LANGUAGE C; CREATE FUNCTION pg_catalog.lemo_compile(text) RETURNS text AS "+module+",'lemo_compile' LANGUAGE C STRICT; CREATE FUNCTION pg_catalog.lemo_source_ddl(text,text,text) RETURNS text AS "+module+",'lemo_source_ddl' LANGUAGE C STRICT; REVOKE ALL ON FUNCTION pg_catalog.lemo_source_ddl(text,text,text) FROM PUBLIC; CREATE FUNCTION lemo_fdw_handler() RETURNS fdw_handler AS "+module+",'lemo_fdw_handler' LANGUAGE C STRICT; CREATE FUNCTION lemo_fdw_validator(text[],oid) RETURNS void AS "+module+",'lemo_fdw_validator' LANGUAGE C STRICT; CREATE FUNCTION pg_catalog.concat_ws(text) RETURNS text LANGUAGE internal STABLE PARALLEL SAFE AS 'text_concat_ws'; CREATE FUNCTION pg_catalog.lemo_count_transition(bigint,\"any\",VARIADIC \"any\") RETURNS bigint AS "+module+",'lemo_count_transition' LANGUAGE C; CREATE AGGREGATE pg_catalog.count(\"any\",VARIADIC \"any\") (SFUNC=pg_catalog.lemo_count_transition,STYPE=bigint,INITCOND='0'); CREATE FOREIGN DATA WRAPPER lemo_fdw HANDLER lemo_fdw_handler VALIDATOR lemo_fdw_validator; CREATE SERVER cspark FOREIGN DATA WRAPPER lemo_fdw; COMMIT"
                psql(config,sql,args);(root/'bootstrapped').write_text('PG 17.4 extension bootstrap completed\n')
            if not (root/'ddl-bootstrapped').exists():
                module=literal(config['module'])
                psql(config,"CREATE OR REPLACE FUNCTION pg_catalog.lemo_ddl_initialize() RETURNS void AS "+module+",'lemo_ddl_initialize' LANGUAGE C; CREATE OR REPLACE FUNCTION pg_catalog.lemo_ddl_status() RETURNS text AS "+module+",'lemo_ddl_status' LANGUAGE C; CREATE OR REPLACE FUNCTION pg_catalog.lemo_recover_ddl() RETURNS void AS "+module+",'lemo_recover_ddl' LANGUAGE C; REVOKE ALL ON FUNCTION pg_catalog.lemo_ddl_initialize(),pg_catalog.lemo_recover_ddl(),pg_catalog.lemo_ddl_status() FROM PUBLIC; SELECT pg_catalog.lemo_ddl_initialize()",args)
                (root/'ddl-bootstrapped').write_text('DDL projection recovery v1\n')
            if not (root/'write-receipt-bootstrapped').exists():
                module = literal(config['module'])
                psql(config, "CREATE OR REPLACE FUNCTION pg_catalog.lemo_write_receipt(text) RETURNS text AS "
                     + module + ",'lemo_write_receipt' LANGUAGE C STRICT", args)
                (root/'write-receipt-bootstrapped').write_text('Write receipt lookup v1\n')
        except BaseException:
            if started:
                subprocess.run([str(ctl),'-D',str(root/'data'),'-m','fast','-w','stop'],capture_output=True)
            raise
        print('Resident frontend socket:',config['socket'],'port:',config['port']);return
    if args.command=='stop':command([ctl,'-D',root/'data','-m','fast','-w','stop']);return
    if args.command=='status':command([ctl,'-D',root/'data','status']);return
    if args.command=='bind':
        ddl=psql(config,'SELECT pg_catalog.lemo_source_ddl('+','.join(literal(s) for s in [args.schema,args.relation,args.source])+')',args).strip()
        psql(config,'BEGIN; CREATE SCHEMA IF NOT EXISTS '+identifier(args.schema)+'; '+ddl+'; COMMIT',args)
        print('Bound',args.schema+'.'+args.relation,'to',args.source)
if __name__=='__main__':main()
