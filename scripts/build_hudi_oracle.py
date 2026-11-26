#!/usr/bin/env python3
"""Build only the test Spark oracle into a new isolated directory; no Maven or shared writes."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import shlex
import subprocess
from bootstrap_hudi import verify_hudi

ROOT=Path(__file__).resolve().parents[1]


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--java-home',type=Path,required=True)
    parser.add_argument('--classpath-file',type=Path,default=ROOT/'.deps/hudi/oracle-classpath')
    parser.add_argument('--output',type=Path,required=True)
    args=parser.parse_args()
    java=args.java_home.resolve()/'bin/java'
    version=subprocess.run([str(java),'-version'],capture_output=True,text=True,check=True)
    if 'version "17.' not in version.stderr:raise ValueError('requires JDK 17')
    classpath=args.classpath_file.resolve().read_text().strip()
    jars=classpath.split(os.pathsep)
    if not any(Path(p).name=='spark-sql_2.12-3.5.7.jar' for p in jars):
        raise ValueError('requires the pinned Spark 3.5.7 oracle classpath')
    verify_hudi(classpath)
    output=args.output.resolve();output.mkdir(parents=True,exist_ok=False)
    classes=output/'classes';classes.mkdir()
    source=ROOT/'modules/catalog/tests/oracle/hudi/src/main/java/org/cspark/hudi/Oracle.java'
    subprocess.run([str(java.parent/'javac'),'--release','17','-cp',classpath,'-d',str(classes),str(source)],check=True)
    command=[str(java),'-Xmx1g','-Dfile.encoding=UTF-8','-Djol.skipHotspotSAAttach=true']
    for package in ['java.lang','java.lang.invoke','java.nio','java.util','sun.nio.ch']:
        command.append('--add-opens=java.base/'+package+'=ALL-UNNAMED')
    command+=['-cp',str(classes)+os.pathsep+classpath,'org.cspark.hudi.Oracle']
    launcher=output/'oracle'
    launcher.write_text('#!/bin/sh\nexport SPARK_LOCAL_IP=127.0.0.1\nexec '+shlex.join(command)+' "$@"\n')
    launcher.chmod(0o755)
    (output/'provenance.json').write_text(json.dumps({'java':str(java),'java_version':version.stderr,
        'source_sha256':hashlib.sha256(source.read_bytes()).hexdigest(),'classpath':classpath,
        'command':command},indent=2)+'\n')
    print('oracle='+str(launcher))


if __name__=='__main__':
    main()
