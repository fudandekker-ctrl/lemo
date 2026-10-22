#!/usr/bin/env python3
"""Compile a query against the fixed P01 catalog mapping into public v1.

This first adapter supports p01.catalog_orders only. It is an explicit bridge,
not a generic live Catalog mirror. Backend source/snapshot validation is mandatory.
"""
import argparse
import importlib.util
import json
import os
import time
from pathlib import Path
import shutil
import signal
import subprocess
import tempfile
from adapt import adapt, ROOT

spec = importlib.util.spec_from_file_location('p01_runtime', ROOT/'experiments/pg_frontend/run.py')
# P01's driver imports its adjacent validator.
import sys
sys.path.insert(0, str(ROOT/'experiments/pg_frontend'))
p01 = importlib.util.module_from_spec(spec)
spec.loader.exec_module(p01)


def literal(value):
    return "'" + value.replace("'", "''") + "'"


class Planner:
    def __init__(self, deps, run):
        self.install = p01.prepare(Path(deps).resolve())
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
                shutil.copy2(ROOT/'experiments/pg_frontend'/name, extension/name)
            with (self.run/'extension.log').open('w') as log:
                subprocess.run(['make', 'PG_CONFIG='+str(self.install/'bin/pg_config')], cwd=extension,
                               stdout=log, stderr=subprocess.STDOUT, check=True)
            self.command([self.install/'bin/initdb', '-D', self.data, '-A', 'trust', '--no-locale', '--encoding=UTF8'], 'initdb.log')
            self.server_requested = True
            self.command([self.install/'bin/pg_ctl', '-D', self.data, '-l', self.run/'postgres.log', '-o',
                          "-k "+str(self.socket)+" -p 55439 -c listen_addresses=''", '-w', 'start'], 'start.log')
            self.sql("CREATE FUNCTION cspark_export(text) RETURNS text AS "+literal(str(extension/'pg_frontend'))+
                     ", 'cspark_export' LANGUAGE C STRICT")
            self.sql("CREATE SCHEMA p01; CREATE TABLE p01.catalog_orders(id integer, amount bigint, label text, active boolean, day date); "
                     "INSERT INTO p01.catalog_orders VALUES (1,10,'first',true,'2026-01-01'),(2,20,'second',NULL,'2026-01-02'),(3,NULL,NULL,false,NULL); "
                     "ANALYZE p01.catalog_orders")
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
        pg_plan = json.loads(self.sql('SELECT cspark_export('+literal(sql)+')'))
        return pg_plan, adapt(pg_plan, source, snapshot)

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
    p.add_argument('--source', required=True)
    p.add_argument('--output', required=True, type=Path)
    p.add_argument('--snapshot', type=Path)
    p.add_argument('--deps', type=Path, default=ROOT/'.deps/p01')
    p.add_argument('--run-dir', type=Path, help='Fresh private planner directory for caller-owned lifecycle')
    opts = p.parse_args()
    if opts.output.exists() or Path(str(opts.output)+'.pg.json').exists():
        raise ValueError('output must be new')
    base = ROOT/'runs'
    base.mkdir(exist_ok=True)
    run = opts.run_dir.resolve() if opts.run_dir else Path(tempfile.mkdtemp(prefix='bound-pg-', dir=base))/'planner'
    snapshot = json.loads(opts.snapshot.read_text()) if opts.snapshot else None
    with Planner(opts.deps, run) as planner:
        pg_plan, bound = planner.export(opts.sql, opts.source, snapshot)
    with opts.output.open('x') as out:
        out.write(bound)
    with Path(str(opts.output)+'.pg.json').open('x') as out:
        json.dump(pg_plan, out, indent=2)
    print(json.dumps({'plan': str(opts.output), 'pg_evidence': str(opts.output)+'.pg.json', 'logs': str(run), 'pg_stopped': True}))


if __name__ == '__main__':
    main()
