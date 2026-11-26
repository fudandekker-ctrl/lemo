#!/usr/bin/env python3
"""Provision a test-only Iceberg 1.9.1 HadoopTables oracle; never called by queries."""
import argparse
import os
from pathlib import Path
import shlex
import subprocess
from bootstrap_provenance import ORACLE_SOURCES, ORACLE_OUTPUTS, write_receipt
ROOT = Path(__file__).resolve().parents[1]
parser = argparse.ArgumentParser()
parser.add_argument('--java-home', type=Path, required=True)
parser.add_argument('--maven', default='mvn')
parser.add_argument('--destination', type=Path, help='Independent installation/build directory')
args = parser.parse_args()
home = args.java_home.resolve()
java = home / 'bin/java'
version = subprocess.run([str(java), '-version'], capture_output=True, text=True, check=True)
if 'version "17.' not in version.stderr:
    raise SystemExit('Metadata oracle requires JDK 17')
directory = (args.destination or ROOT / '.deps/metadata-oracle').resolve()
directory.mkdir(parents=True, exist_ok=True)
subprocess.run([args.maven, '-B', '-s', str(ROOT / 'modules/catalog/adapters/hudi/settings.xml'), '-f',
                str(ROOT / 'modules/catalog/tests/oracle/iceberg/pom.xml'), '-Dcspark.oracle.directory=' + str(directory), 'compile', 'dependency:build-classpath',
                '-Dmdep.outputFile=' + str(directory / 'classpath')], env=dict(os.environ, JAVA_HOME=str(home)), check=True)
classpath = str(directory / 'build/classes') + os.pathsep + (directory / 'classpath').read_text().strip()
launcher = directory / 'run'
launcher.write_text('#!/bin/sh\nexec ' + shlex.quote(str(java)) + ' -cp ' + shlex.quote(classpath) +
                    ' org.cspark.metadata.IcebergOracle "$@"\n')
launcher.chmod(0o755)
write_receipt(ROOT, directory, ORACLE_SOURCES, ORACLE_OUTPUTS)
