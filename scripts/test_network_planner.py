#!/usr/bin/env python3
"""Own one private PG compiler for a test command; never used by business queries."""
import argparse
import json
import os
from pathlib import Path
import signal
import socketserver
import subprocess
import sys
import tempfile
import threading

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / 'tools/pg_frontend'))
from compile import Planner, identifier, validate_mapping, PG_TYPES


class Session:
    def __init__(self, planner, deps):
        self.planner = planner
        self.deps = deps.resolve()
        self.schemas = {m['pg_schema'] for m in planner.mappings}
        self.requests = 0

    def compile(self, request):
        if Path(request['deps']).resolve() != self.deps:
            raise ValueError('test planner dependency mismatch')
        bindings = request['bindings']
        mappings = [validate_mapping(b['mapping']) for b in bindings.values()]
        if not 1 <= len(mappings) <= 2 or {m['pg_schema'] for m in mappings} != {'cspark'}:
            raise ValueError('invalid test planner mappings')
        # No schema, OID, cached plan or source identity is reused between requests.
        # export_multi opens a fresh psql backend and binds the current mapping.
        for schema in self.schemas:
            self.planner.sql('DROP SCHEMA ' + identifier(schema) + ' CASCADE')
        self.planner.sql('CREATE SCHEMA cspark')
        self.schemas = {'cspark'}
        for mapping in mappings:
            columns = ','.join(identifier(f['name']) + ' ' + PG_TYPES[f['type']] for f in mapping['fields'])
            self.planner.sql('CREATE TABLE cspark.' + identifier(mapping['pg_relation']) + ' (' + columns + ')')
        self.planner.mappings = mappings
        self.planner.mapping = mappings[0]
        self.requests += 1
        return self.planner.export_multi(request['sql'], bindings)[1]


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--deps', required=True, type=Path)
    parser.add_argument('command', nargs=argparse.REMAINDER)
    args = parser.parse_args()
    command = args.command[1:] if args.command[:1] == ['--'] else args.command
    if not command:
        parser.error('test command required')
    if os.environ.get('CSPARK_PRIVATE_PG_DEBUG') != '1':
        parser.error('requires CSPARK_PRIVATE_PG_DEBUG=1')
    child = None

    def interrupt(*_):
        if child is not None and child.poll() is None:
            child.terminate()
        raise SystemExit(143)

    signal.signal(signal.SIGTERM, interrupt)
    with tempfile.TemporaryDirectory(prefix='cspark-planner-') as directory:
        root = Path(directory)
        mapping = dict(pg_schema='cspark', pg_relation='session_seed',
                       fields=[dict(field_id=1, name='value', type='int64', nullable=True)])
        with Planner(args.deps, root / 'planner', mapping) as planner:
            session = Session(planner, args.deps)

            class Handler(socketserver.StreamRequestHandler):
                def handle(self):
                    try:
                        request = json.loads(self.rfile.readline(1024 * 1024))
                        response = dict(wire=session.compile(request))
                    except Exception as error:
                        detail = getattr(error, 'stderr', '') or ''
                        response = dict(error=str(error) + '\n' + detail)
                    self.wfile.write(json.dumps(response).encode() + b'\n')

            with socketserver.UnixStreamServer(str(root / 'compiler.sock'), Handler) as server:
                thread = threading.Thread(target=server.serve_forever, daemon=True)
                thread.start()
                env = dict(os.environ, CSPARK_PRIVATE_PG_TEST_SOCKET=str(root / 'compiler.sock'))
                try:
                    child = subprocess.Popen(command, env=env)
                    code = child.wait()
                finally:
                    if child is not None and child.poll() is None:
                        child.terminate()
                        try:
                            child.wait(timeout=5)
                        except subprocess.TimeoutExpired:
                            child.kill()
                            child.wait()
                    server.shutdown()
                    thread.join()
                print('PRIVATE_PLANNER_SESSION requests=' + str(session.requests), flush=True)
                return code


if __name__ == '__main__':
    raise SystemExit(main())
