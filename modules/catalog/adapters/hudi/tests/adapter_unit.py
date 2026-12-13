#!/usr/bin/env python3
"""CTest worker: compile only an isolated Java UT against the verified Hudi install."""
import argparse
from pathlib import Path
import shlex
import shutil
import subprocess
import tempfile
import sys


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--hudi', required=True, type=Path)
    args = parser.parse_args()
    # Environment preparation verifies this managed installation before CTest.
    launcher = shlex.split((args.hudi / 'run').read_text().splitlines()[1])
    if launcher[0] != 'exec':
        raise RuntimeError('unsupported managed Hudi launcher')
    java = Path(launcher[1])
    javac = java.with_name('javac')
    classpath = str(args.hudi / 'build/classes') + ':' + (args.hudi / 'classpath').read_text().strip()
    root = Path(tempfile.mkdtemp(prefix='lemo-hudi-unit-'))
    passed = False
    try:
        subprocess.run([str(javac), '-cp', classpath, '-d', str(root / 'classes'),
                        str(Path(__file__).with_name('AdapterUnit.java'))], check=True)
        failures = []
        scenarios = ('scalar', 'unions', 'schema-validation', 'schema-wire', 'fingerprint',
                     'durable-properties', 'seal-absent', 'seal-preserve', 'seal-lock')
        for scenario in scenarios:
            result = subprocess.run([str(java), '-Dfile.encoding=UTF-8', '-cp', str(root / 'classes') + ':' + classpath,
                                     'org.lemo.hudi.AdapterUnit', scenario, str(root / scenario)], check=False)
            if result.returncode:
                failures.append(scenario)
        if failures:
            raise RuntimeError('Hudi UT failures: ' + ', '.join(failures))
        passed = True
        print('9 Hudi adapter unit scenarios passed')
    finally:
        if passed:
            shutil.rmtree(root)
        else:
            print('Hudi UT fixture retained: ' + str(root), file=sys.stderr)


if __name__ == '__main__':
    main()
