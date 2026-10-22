#!/usr/bin/env python3
"""Fetch pinned, unchanged query texts and record syntax/structural probes.

This is not a schema binder test or a TPC-H performance benchmark.
"""
import argparse
import concurrent.futures
import hashlib
import json
from pathlib import Path
import subprocess
import urllib.request


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--probe', required=True, type=Path)
    parser.add_argument('--output', required=True, type=Path)
    parser.add_argument('--queries', type=Path, help='Offline directory of pinned q01.sql..q22.sql')
    args = parser.parse_args()
    probe = args.probe.resolve(strict=True)
    manifest_path = Path(__file__).with_name('query-manifest.json')
    manifest = json.loads(manifest_path.read_text())
    args.output.mkdir(parents=True, exist_ok=False)
    queries = args.output / 'queries'
    queries.mkdir()

    def fetch(item):
        name, pin = item
        if args.queries:
            data = (args.queries / name).read_bytes()
        else:
            with urllib.request.urlopen(pin['url'], timeout=30) as response:
                data = response.read()
        if hashlib.sha256(data).hexdigest() != pin['sha256']:
            raise ValueError(f'{name}: query checksum mismatch')
        path = queries / name
        path.write_bytes(data)
        return name, path

    with concurrent.futures.ThreadPoolExecutor(max_workers=6) as pool:
        downloaded = dict(pool.map(fetch, manifest['queries'].items()))
    rows = []
    for name, path in sorted(downloaded.items()):
        result = subprocess.run([str(probe), str(path)], check=True, capture_output=True, text=True)
        status, _, message = result.stdout.partition('\n')
        if status not in {'parse_error', 'bind_rejected_with_stubs', 'bind_passed_with_stubs', 'retired_stub_probe'}:
            raise ValueError(f'{name}: invalid probe result')
        rows.append({'query': name, 'parser': 'not_tested' if status == 'retired_stub_probe' else ('rejected' if status == 'parse_error' else 'accepted'),
                     'structural_probe': status, 'first_message': message.strip(),
                     'schema_binding': 'not_tested', 'physical_plan': 'not_tested', 'execution': 'not_tested'})
    report = {'source_commit': manifest['commit'], 'probe_sha256': hashlib.sha256(probe.read_bytes()).hexdigest(),
              'manifest_sha256': hashlib.sha256(manifest_path.read_bytes()).hexdigest(),
              'note': 'Original queries; relation stubs only. No schema or execution compatibility claim.', 'queries': rows}
    (args.output / 'report.json').write_text(json.dumps(report, indent=2) + '\n')
    for row in rows:
        print(row['query'], row['parser'], row['first_message'])


if __name__ == '__main__':
    main()
