#!/usr/bin/env python3
"""Demonstrate local Iceberg/Hudi metadata discovery; no SQL or test runner."""
import argparse
import json
from pathlib import Path
import selectors
import shlex
import subprocess
import tempfile

ROOT = Path(__file__).resolve().parents[1]


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--binary', type=Path, default=ROOT / 'build/cspark')
    parser.add_argument('--service', type=Path, default=ROOT / '.deps/metadata-build-final/cspark-metadata')
    parser.add_argument('--iceberg-publisher', type=Path, default=ROOT / '.deps/metadata-oracle/run')
    parser.add_argument('--hudi', type=Path, default=ROOT / '.deps/hudi/run')
    args = parser.parse_args()
    for path in (args.binary, args.service, args.iceberg_publisher, args.hudi):
        if not path.is_file():
            parser.error(f'missing prerequisite: {path}')
    (ROOT / 'runs').mkdir(exist_ok=True)
    directory = Path(tempfile.mkdtemp(prefix='external-catalog-demo-', dir=ROOT / 'runs'))
    print(f'Demo artifacts: {directory}', flush=True)
    counter = 0

    def run(command):
        nonlocal counter
        counter += 1
        result = subprocess.run([str(part) for part in command], capture_output=True,
                                text=True, timeout=60)
        log = directory / f'command-{counter:02d}.log'
        log.write_text(shlex.join([str(part) for part in command]) + '\n' + result.stdout + result.stderr)
        if result.returncode:
            raise RuntimeError(f'command failed ({result.returncode}); see {log}')
        return result.stdout.strip()

    ice = directory / 'iceberg warehouse'
    hudi = directory / 'hudi warehouse'
    for warehouse in (ice, hudi):
        (warehouse / 'analytics').mkdir(parents=True)
    run([args.iceberg_publisher, 'create', ice / 'analytics/orders'])
    schema = directory / 'schema.avsc'
    schema.write_text(json.dumps({'type': 'record', 'name': 'Order',
                                 'fields': [{'name': 'x', 'type': 'long'}]}))
    run([args.hudi, 'create', hudi / 'analytics/orders', schema, 'x'])
    print('Created native Iceberg and Hudi empty tables (column x: long).', flush=True)
    with (directory / 'service.log').open('w') as service_log:
        service = subprocess.Popen([str(args.service.resolve()), '127.0.0.1:0', str(directory / 'service')],
                                   stdout=subprocess.PIPE, stderr=service_log, text=True)
        try:
            with selectors.DefaultSelector() as ready:
                ready.register(service.stdout, selectors.EVENT_READ)
                if not ready.select(timeout=15):
                    raise RuntimeError(f'service startup timed out; see {directory / "service.log"}')
            line = service.stdout.readline().strip()
            if not line.startswith('metadata='):
                raise RuntimeError(f'service did not publish endpoint: {line}')
            endpoint = line.split('=', 1)[1]
            print(f'Metadata service: {endpoint}', flush=True)

            def cli(command, *values):
                return run([args.binary, command, endpoint, *values])

            transcript = []

            def show(label, command, *values):
                output = cli(command, *values)
                transcript.append({'step': label, 'command': [command, endpoint, *map(str, values)],
                                   'output': output})
                print(f'\n{label}\n{output}', flush=True)

            for alias, connector, warehouse in [('ice', 'iceberg-hadoop-local', ice),
                                                 ('hudi', 'hudi-cow-local', hudi)]:
                show(f'Attach {alias}', 'metadata-catalog', 'attach', alias, connector, warehouse, f'demo-attach-{alias}')
                show(f'Discover {alias} namespaces', 'metadata-namespace', 'list', alias)
                show(f'Discover {alias}.analytics tables', 'metadata-tables', alias, 'analytics')
                show(f'Describe {alias}.analytics.orders', 'metadata-describe-v2', f'{alias}.analytics.orders')
                show(f'Refresh {alias}', 'metadata-catalog', 'refresh', alias)
            run([args.iceberg_publisher, 'evolve', ice / 'analytics/orders'])
            show('Iceberg native schema/spec evolution: note column and bucket(x,32)',
                 'metadata-describe-v2', 'ice.analytics.orders')
            for alias in ('ice', 'hudi'):
                show(f'Detach {alias} (source table retained)', 'metadata-catalog', 'detach', alias, f'demo-detach-{alias}')
            (directory / 'transcript.json').write_text(json.dumps(transcript, indent=2) + '\n')
            print(f'\nMetadata demo complete. Source tables and transcript retained in {directory}.', flush=True)
        finally:
            service.terminate()
            try:
                service.wait(timeout=10)
            except subprocess.TimeoutExpired:
                service.kill()
                service.wait()
            service.stdout.close()


if __name__ == '__main__':
    main()
