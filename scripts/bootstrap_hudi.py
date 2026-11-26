#!/usr/bin/env python3
"""Provision the isolated Hudi 1.0.2 Java prototype; never called by queries."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import shlex
import shutil
import subprocess
from bootstrap_provenance import HUDI_SOURCES, HUDI_OUTPUTS, write_receipt

ROOT = Path(__file__).resolve().parents[1]


def verify_hudi(classpath):
    pinned = json.loads((ROOT / 'modules/catalog/adapters/hudi/artifacts.json').read_text())
    for filename in classpath.split(os.pathsep):
        if '/org/apache/hudi/' not in filename:
            continue
        artifact = 'org/apache/hudi/' + filename.split('/org/apache/hudi/', 1)[1]
        actual = hashlib.sha256(Path(filename).read_bytes()).hexdigest()
        if pinned.get(artifact) != actual:
            raise SystemExit('Unpinned or changed Hudi artifact: ' + artifact)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--java-home', type=Path, required=True)
    parser.add_argument('--maven', default='mvn')
    parser.add_argument('--with-oracle', action='store_true', help='Provision independent Spark 3.5.7/Hudi oracle')
    parser.add_argument('--destination', type=Path, help='Independent installation/build directory')
    args = parser.parse_args()
    home = args.java_home.resolve()
    java = home / 'bin/java'
    version = subprocess.run([str(java), '-version'], capture_output=True, text=True, check=True)
    if 'version "17.' not in version.stderr:
        raise SystemExit('Hudi prototype requires JDK 17')
    directory = (args.destination or ROOT / '.deps/hudi').resolve()
    directory.mkdir(parents=True, exist_ok=True)
    env = dict(os.environ, JAVA_HOME=str(home))
    subprocess.run([args.maven, '-B', '-s', str(ROOT / 'modules/catalog/adapters/hudi/settings.xml'),
                    '-f', str(ROOT / 'modules/catalog/adapters/hudi/pom.xml'), '-Dcspark.hudi.directory=' + str(directory), 'compile', 'dependency:build-classpath',
                    '-Dmdep.outputFile=' + str(directory / 'classpath')], env=env, check=True)
    classpath = str(directory / 'build/classes') + os.pathsep + (directory / 'classpath').read_text().strip()
    verify_hudi(classpath)
    launcher = directory / 'run'
    launcher.write_text('#!/bin/sh\nexec ' + shlex.quote(str(java)) +
                        ' -Dfile.encoding=UTF-8 -Djol.skipHotspotSAAttach=true --add-opens=java.base/java.lang=ALL-UNNAMED'
                        ' --add-opens=java.base/java.nio=ALL-UNNAMED'
                        ' --add-opens=java.base/sun.nio.ch=ALL-UNNAMED -cp ' + shlex.quote(classpath) +
                        ' org.cspark.hudi.Main "$@"\n')
    launcher.chmod(0o755)
    print('Hudi bridge=' + str(launcher))
    if args.with_oracle:
        subprocess.run([args.maven, '-B', '-s', str(ROOT / 'modules/catalog/adapters/hudi/settings.xml'),
                        '-f', str(ROOT / 'modules/catalog/tests/oracle/hudi/pom.xml'), '-Dcspark.hudi.directory=' + str(directory), 'compile', 'dependency:build-classpath',
                        '-Dmdep.outputFile=' + str(directory / 'oracle-classpath')], env=env, check=True)
        oracle_cp = str(directory / 'oracle-build/classes') + os.pathsep + (directory / 'oracle-classpath').read_text().strip()
        verify_hudi(oracle_cp)
        oracle = directory / 'oracle'
        oracle.write_text('#!/bin/sh\nexport SPARK_LOCAL_IP=127.0.0.1\nexec ' + shlex.quote(str(java)) +
                          ' -Xmx1g -Dfile.encoding=UTF-8 -Djol.skipHotspotSAAttach=true --add-opens=java.base/java.lang=ALL-UNNAMED'
                          ' --add-opens=java.base/java.lang.invoke=ALL-UNNAMED'
                          ' --add-opens=java.base/java.nio=ALL-UNNAMED'
                          ' --add-opens=java.base/java.util=ALL-UNNAMED'
                          ' --add-opens=java.base/sun.nio.ch=ALL-UNNAMED -cp ' + shlex.quote(oracle_cp) +
                          ' org.cspark.hudi.Oracle "$@"\n')
        oracle.chmod(0o755)
        buddy = next(Path(file) for file in oracle_cp.split(os.pathsep) if file.endswith('/byte-buddy-1.14.18.jar'))
        shutil.copyfile(buddy, directory / 'byte-buddy.jar')
        subprocess.run([str(home / 'bin/jar'), '--create', '--file', str(directory / 'probe.jar'),
                        '--manifest', str(ROOT / 'modules/catalog/tests/oracle/hudi/probe.mf'),
                        '-C', str(directory / 'oracle-build/classes'), 'org/cspark/hudi/Probe.class',
                        '-C', str(directory / 'oracle-build/classes'), 'org/cspark/hudi/Probe$Pause.class',
                        '-C', str(directory / 'oracle-build/classes'), 'org/cspark/hudi/Probe$AfterSchedule.class',
                        '-C', str(directory / 'oracle-build/classes'), 'org/cspark/hudi/Probe$AfterWrite.class'], check=True)
        print('Native oracle=' + str(oracle))
        write_receipt(ROOT, directory, HUDI_SOURCES, HUDI_OUTPUTS)


if __name__ == '__main__':
    main()
