#!/usr/bin/env python3
"""Compile SQL against an explicit pinned relation mapping into public v1.

Without --binding, retain the original fixed demo mapping for compatibility.
"""
import argparse
import json
import os
import time
from pathlib import Path
import shutil
import signal
import subprocess
import tempfile
from adapt import adapt, ROOT



def literal(value):
    return "'" + value.replace("'", "''") + "'"


PG_TYPES = {'int32':'integer', 'int64':'bigint', 'text':'text', 'boolean':'boolean', 'date':'date'}


def identifier(value):
    if not isinstance(value, str) or not value or '\0' in value or len(value.encode()) > 63:
        raise ValueError('PG identifier must contain 1..63 bytes')
    return '"'+value.replace('"','""')+'"'


def validate_mapping(mapping):
    identifier(mapping['pg_schema'])
    identifier(mapping['pg_relation'])
    if mapping['pg_schema'].lower().startswith('pg_') or mapping['pg_schema'] in ('public','information_schema'):
        raise ValueError('reserved PG namespace')
    fields = mapping['fields']
    if not isinstance(fields, list) or not 1 <= len(fields) <= 1600:
        raise ValueError('invalid mapping field count')
    ids, names = set(), set()
    for f in fields:
        identifier(f['name'])
        if (type(f['field_id']) is not int or not 0 < f['field_id'] <= 2**32-1 or
                f['field_id'] in ids or f['name'] in names or f['type'] not in PG_TYPES or
                type(f['nullable']) is not bool):
            raise ValueError('invalid field mapping')
        ids.add(f['field_id']); names.add(f['name'])
    return mapping


class Planner:
    def __init__(self, deps, run, mapping=None):
        if mapping is None:
            mapping = json.loads((ROOT/'tools/pg_frontend/fixtures/catalog.json').read_text())
            for field in mapping['fields']:
                field['nullable'] = True
        self.mappings = [validate_mapping(m) for m in (mapping if isinstance(mapping, list) else [mapping])]
        self.mapping = self.mappings[0]
        self.install = Path(deps).resolve()/'install'
        config = self.install/'bin/pg_config'
        if not config.is_file():
            raise ValueError('PG runtime unavailable; run scripts/bootstrap_pg.py --deps '+str(Path(deps).resolve()))
        actual = subprocess.check_output([str(config),'--version'],text=True).strip()
        if actual != 'PostgreSQL 17.4':
            raise ValueError('expected PostgreSQL 17.4, got '+actual)
        self.run = Path(run).resolve()
        self.run.mkdir(parents=True, exist_ok=False)
        self.data = self.run/'data'
        self.socket = Path(tempfile.mkdtemp(prefix='cspark-bound-pg-'))
        self.server_requested = False

    def command(self, args, log):
        with (self.run/log).open('w') as out:
            process = subprocess.Popen([str(x) for x in args], stdout=out, stderr=subprocess.STDOUT, start_new_session=True)
            try:
                code = process.wait()
                if code:
                    raise subprocess.CalledProcessError(code, args)
            except BaseException:
                # initdb itself creates a temporary single-user postgres child.
                # Terminate the owned group so stopping a caller cannot orphan it.
                try:
                    os.killpg(process.pid, signal.SIGTERM)
                except ProcessLookupError:
                    pass
                try:
                    process.wait(timeout=5)
                except subprocess.TimeoutExpired:
                    os.killpg(process.pid, signal.SIGKILL)
                    process.wait(timeout=5)
                raise

    def __enter__(self):
        try:
            extension = self.run/'extension'
            extension.mkdir()
            for name in ('Makefile', 'pg_frontend.c'):
                shutil.copy2(ROOT/'tools/pg_frontend'/name, extension/name)
            with (self.run/'extension.log').open('w') as log:
                subprocess.run(['make', 'PG_CONFIG='+str(self.install/'bin/pg_config')], cwd=extension,
                               stdout=log, stderr=subprocess.STDOUT, check=True)
            # This database only holds disposable planner metadata, never table data.
            self.command([self.install/'bin/initdb', '-D', self.data, '-A', 'trust', '--no-locale', '--encoding=UTF8', '--no-sync'], 'initdb.log')
            self.server_requested = True
            self.command([self.install/'bin/pg_ctl', '-D', self.data, '-l', self.run/'postgres.log', '-o',
                          "-k "+str(self.socket)+" -p 55439 -c listen_addresses=''", '-w', 'start'], 'start.log')
            self.sql("CREATE FUNCTION cspark_export(text,text,text) RETURNS text AS "+literal(str(extension/'pg_frontend'))+
                     ", 'cspark_export' LANGUAGE C STRICT")
            self.sql("CREATE FUNCTION cspark_export_multi(text,text,text[]) RETURNS text AS "+literal(str(extension/'pg_frontend'))+
                     ", 'cspark_export_multi' LANGUAGE C STRICT")
            schemas = set()
            for m in self.mappings:
                if m['pg_schema'] not in schemas:
                    self.sql('CREATE SCHEMA '+identifier(m['pg_schema']))
                    schemas.add(m['pg_schema'])
                columns = ','.join(identifier(f['name'])+' '+PG_TYPES[f['type']] for f in m['fields'])
                self.sql('CREATE TABLE '+identifier(m['pg_schema'])+'.'+identifier(m['pg_relation'])+' ('+columns+')')
            self.sql('ALTER DATABASE postgres SET search_path TO '+identifier(self.mapping['pg_schema'])+', pg_catalog')
            return self
        except BaseException:
            self.close()
            raise

    def sql(self, sql):
        result = subprocess.run([str(self.install/'bin/psql'), '-X', '-A', '-t', '-v', 'ON_ERROR_STOP=1',
                                 '-h', str(self.socket), '-p', '55439', '-d', 'postgres', '-c', sql],
                                text=True, capture_output=True, check=True)
        return result.stdout.strip()

    def export(self, sql, source, snapshot=None):
        pg_plan = json.loads(self.sql('SELECT public.cspark_export('+literal(sql)+','+literal(self.mapping['pg_schema'])+','+literal(self.mapping['pg_relation'])+')'))
        return pg_plan, adapt(pg_plan, source, snapshot, self.mapping)

    def export_multi(self, sql, bindings):
        names = ','.join(literal(m['pg_relation']) for m in self.mappings)
        pg = json.loads(self.sql('SET enable_nestloop=off; SET enable_mergejoin=off; SELECT public.cspark_export_multi('+
                                literal(sql)+','+literal(self.mapping['pg_schema'])+',ARRAY['+names+']::text[])').splitlines()[-1])
        if pg['version'] == 3:
            from relational import adapt_relational
            return pg, adapt_relational(pg, bindings)
        source = pg['catalog']['table']
        binding = bindings[source]
        return pg, adapt(pg,source,binding['snapshot'],binding['mapping'])

    def close(self):
        pidfile = self.data/'postmaster.pid'
        if pidfile.exists() and self.server_requested:
            try:
                self.command([self.install/'bin/pg_ctl', '-D', self.data, '-m', 'fast', '-w', 'stop'], 'stop.log')
            except subprocess.CalledProcessError:
                if pidfile.exists():
                    raise
        # A terminated initdb child can take a brief moment to remove its pidfile.
        deadline = time.monotonic()+3
        while pidfile.exists() and time.monotonic()<deadline:
            time.sleep(.02)
        if pidfile.exists():
            raise RuntimeError('Private PG did not finish shutdown: '+str(self.data))
        if self.socket.exists():
            shutil.rmtree(self.socket)

    def __exit__(self, *_):
        self.close()


def main():
    # A console shutdown must unwind Planner and stop only its private PG.
    def interrupt(*_):
        raise SystemExit(143)
    signal.signal(signal.SIGTERM, interrupt)
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument('--sql', required=True)
    p.add_argument('--source')
    p.add_argument('--binding', type=Path, help='Pinned unified Catalog resolution JSON')
    p.add_argument('--output', required=True, type=Path)
    p.add_argument('--snapshot', type=Path)
    p.add_argument('--deps', type=Path, default=ROOT/'.deps/pg')
    p.add_argument('--run-dir', type=Path, help='Fresh private planner directory for caller-owned lifecycle')
    opts = p.parse_args()
    if opts.output.exists() or Path(str(opts.output)+'.pg.json').exists():
        raise ValueError('output must be new')
    base = ROOT/'runs'
    base.mkdir(exist_ok=True)
    run = opts.run_dir.resolve() if opts.run_dir else Path(tempfile.mkdtemp(prefix='bound-pg-', dir=base))/'planner'
    binding = json.loads(opts.binding.read_text()) if opts.binding else None
    if binding and (opts.source or opts.snapshot):
        raise ValueError('--binding forbids --source/--snapshot')
    source = binding['source'] if binding else opts.source
    if not source:
        raise ValueError('--source or --binding required')
    snapshot = binding['snapshot'] if binding else (json.loads(opts.snapshot.read_text()) if opts.snapshot else None)
    with Planner(opts.deps, run, binding['mapping'] if binding else None) as planner:
        pg_plan, bound = planner.export(opts.sql, source, snapshot)
    with opts.output.open('x') as out:
        out.write(bound)
    with Path(str(opts.output)+'.pg.json').open('x') as out:
        json.dump(pg_plan, out, indent=2)
    print(json.dumps({'plan': str(opts.output), 'pg_evidence': str(opts.output)+'.pg.json', 'logs': str(run), 'pg_stopped': True}))


if __name__ == '__main__':
    main()
