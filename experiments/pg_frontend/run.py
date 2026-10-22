#!/usr/bin/env python3
"""One command builds pinned PostgreSQL and validates the private planner experiment."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import shutil
import subprocess
import tarfile
import tempfile
import time
import urllib.request
from validate import validate, check_fixture

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[1]
VERSION = '17.4'
SHA256 = 'c4605b73fea11963406699f949b966e5d173a7ee0ccaef8938dec0ca8a995fe7'
URL = f'https://ftp.postgresql.org/pub/source/v{VERSION}/postgresql-{VERSION}.tar.bz2'

def execute(args, **kwargs):
    return subprocess.run([str(x) for x in args], check=True, text=True, **kwargs)

def prepare(deps):
    deps.mkdir(parents=True, exist_ok=True)
    archive = deps / f'postgresql-{VERSION}.tar.bz2'
    if not archive.exists():
        urllib.request.urlretrieve(URL, archive)
    if hashlib.sha256(archive.read_bytes()).hexdigest() != SHA256:
        raise RuntimeError('PostgreSQL archive checksum mismatch')
    source = deps / f'postgresql-{VERSION}'
    if not source.exists():
        with tarfile.open(archive) as tar:
            for m in tar.getmembers():
                if not (deps / m.name).resolve().is_relative_to(deps.resolve()):
                    raise RuntimeError('unsafe archive member')
            tar.extractall(deps)
    install = deps / 'install'
    if not (install / 'bin/pg_config').exists():
        commands = [ ['./configure',f'--prefix={install}','--without-icu','--without-readline','--without-zlib'], ['make',f'-j{min(os.cpu_count() or 2,8)}'], ['make','install'] ]
        for name, cmd in zip(('configure','build','install'),commands):
            with (deps / f'{name}.log').open('w') as log:
                execute(cmd,cwd=source,stdout=log,stderr=subprocess.STDOUT)
    actual = subprocess.check_output([str(install / 'bin/pg_config'),'--version'],text=True).strip()
    if actual != 'PostgreSQL '+VERSION:
        raise RuntimeError('unexpected PG version: '+actual)
    return install

def main():
    parser=argparse.ArgumentParser()
    parser.add_argument('--deps',type=Path,default=ROOT/'.deps/p01')
    parser.add_argument('--run-dir',type=Path)
    parser.add_argument('--prepare-only',action='store_true')
    opts=parser.parse_args()
    install=prepare(opts.deps.resolve())
    if opts.prepare_only:
        print(install)
        return
    base=ROOT/'runs/p01';base.mkdir(parents=True,exist_ok=True)
    run=opts.run_dir.resolve() if opts.run_dir else Path(tempfile.mkdtemp(prefix='run-',dir=base))
    run.mkdir(parents=True,exist_ok=True)
    if (run/'data').exists():
        raise RuntimeError('run directory already contains a database; choose a fresh directory')
    build=run/'extension';build.mkdir()
    for name in ('Makefile','pg_frontend.c'):
        shutil.copy2(HERE/name,build/name)
    with (run/'extension-build.log').open('w') as log:
        execute(['make',f'PG_CONFIG={install}/bin/pg_config'],cwd=build,stdout=log,stderr=subprocess.STDOUT)
    bin=install/'bin';data=run/'data'
    with (run/'initdb.log').open('w') as log:
        execute([bin/'initdb','-D',data,'-A','trust','--no-locale','--encoding=UTF8'],stdout=log,stderr=subprocess.STDOUT)
    socket=Path(tempfile.mkdtemp(prefix='cspark-p01-'))
    report={'pg_version':VERSION,'source_url':URL,'source_sha256':SHA256,'run_dir':str(run),'passes':[],'rejects':[],'validator_rejects':[],'repeat_equal':False,'stopped':False,'status':'failed'}
    try:
        execute([bin/'pg_ctl','-D',data,'-l',run/'postgres.log','-o',f"-k {socket} -p 55439 -c listen_addresses=''",'-w','start'],stdout=subprocess.DEVNULL)
        def sql(query):
            return subprocess.run([str(bin/'psql'),'-X','-A','-t','-v','ON_ERROR_STOP=1','-h',str(socket),'-p','55439','-d','postgres','-c',query],text=True,capture_output=True)
        def success(query):
            result=sql(query)
            if result.returncode:
                raise RuntimeError(result.stderr)
            return result.stdout.strip()
        def literal(value):
            return "'"+value.replace("'","''")+"'"
        module=build/'pg_frontend'
        success(f"CREATE FUNCTION cspark_export(text) RETURNS text AS {literal(str(module))}, 'cspark_export' LANGUAGE C STRICT")
        catalog=json.loads((HERE/'fixtures/catalog.json').read_text())
        def identifier(value):
            return '"'+value.replace('"','""')+'"'
        table=identifier(catalog['pg_schema'])+'.'+identifier(catalog['pg_relation'])
        columns=[]
        for field in catalog['fields']:
            if field['pg_type'] not in ('integer','bigint','text','boolean','date'):
                raise RuntimeError('unsupported catalog fixture type')
            columns.append(identifier(field['name'])+' '+field['pg_type']+('' if field['nullable'] else ' NOT NULL'))
        def value_sql(value):
            if value is None:
                return 'NULL'
            if type(value) is bool:
                return 'true' if value else 'false'
            if type(value) is int:
                return str(value)
            return literal(value)
        rows=','.join('('+','.join(value_sql(v) for v in row)+')' for row in catalog['rows'])
        success('CREATE SCHEMA '+identifier(catalog['pg_schema'])+'; CREATE TABLE '+table+'('+','.join(columns)+'); CREATE TABLE p01.other(id integer); INSERT INTO '+table+' VALUES '+rows+'; CREATE INDEX ON '+table+'(id); ANALYZE '+table)
        report['catalog_fixture']=catalog
        report['actual_version']=success('SELECT version()')
        report['statistics']=success("SELECT reltuples, relpages FROM pg_class WHERE oid='p01.catalog_orders'::regclass")
        cases=json.loads((HERE/'fixtures/cases.json').read_text())
        plans={}
        for case in cases['pass']:
            query='SELECT cspark_export('+literal(case['sql'])+')'
            plan=validate(json.loads(success(query)))
            if plan['relation']['kind']!=case['kind'] or [o['expression']['type']['name'] for o in plan['relation']['outputs']]!=case['types']:
                raise RuntimeError('unexpected bound types: '+case['name'])
            if 'field_ids' in case and [o['expression']['args'][0]['field_id'] for o in plan['relation']['outputs']]!=case['field_ids']:
                raise RuntimeError('aggregate child slot mapping mismatch')
            (run/(case['name']+'.json')).write_text(json.dumps(plan,indent=2)+'\n')
            (run/(case['name']+'.explain.json')).write_text(success('EXPLAIN (FORMAT JSON, VERBOSE) '+case['sql'])+'\n')
            if 'expected_result' in case:
                result=success("SELECT COALESCE(("+case['sql']+")::text, 'NULL')")
                if result!='NULL':
                    raise RuntimeError('SUM empty/all-null behavior mismatch')
            if json.loads(success(query))!=plan:
                raise RuntimeError('repeated planning changed semantic export')
            plans[case['name']]=plan
            report['passes'].append(case['name'])
        report['repeat_equal']=True
        for case in cases['reject']:
            result=sql(case.get('settings','')+'SELECT cspark_export('+literal(case['sql'])+')')
            if result.returncode==0:
                raise RuntimeError('accepted rejection case: '+case['name'])
            report['rejects'].append({'name':case['name'],'error':result.stderr.strip()})
        fixture=json.loads((HERE/'fixtures/filter_plan.json').read_text())
        validate(fixture)
        if fixture!=plans['filter_only_dependency']:
            raise RuntimeError('live export differs from checked-in plan fixture')
        report['validator_rejects']=check_fixture(fixture)
        report['status']='passed'
    except BaseException as error:
        report['error']=str(error)
        raise
    finally:
        # The data directory was created by this invocation. A failed/interrupting
        # pg_ctl start may still leave its server running; inspect only our pidfile.
        try:
            if (data/'postmaster.pid').exists():
                execute([bin/'pg_ctl','-D',data,'-m','fast','-w','stop'],stdout=subprocess.DEVNULL)
            report['stopped']=not (data/'postmaster.pid').exists()
        except BaseException as error:
            report['status']='failed'
            report['cleanup_error']=str(error)
            raise
        finally:
            if not (data/'postmaster.pid').exists():
                shutil.rmtree(socket)
            (run/'result.json').write_text(json.dumps(report,indent=2)+'\n')
    print(json.dumps({'status':report['status'],'result':str(run/'result.json'),'passes':len(report['passes']),'rejects':len(report['rejects']),'validator_rejects':len(report['validator_rejects'])}))

if __name__=='__main__':
    main()
