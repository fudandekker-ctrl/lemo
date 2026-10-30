#!/usr/bin/env python3
"""Run native cspark against a private Hadoop 3.4.2 NameNode/DataNode on Linux."""
import argparse
import getpass
import hashlib
import json
import os
from pathlib import Path
import platform
import shutil
import socket
import subprocess
import time
import urllib.request
from xml.sax.saxutils import escape


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--hadoop', type=Path, required=True)
    parser.add_argument('--java-home', type=Path, required=True)
    parser.add_argument('--binary', type=Path, default=Path('build/cspark'))
    parser.add_argument('--helper', type=Path, default=Path('build/hdfs_test'))
    parser.add_argument('--extensions', type=Path, default=Path('.deps/duckdb_extensions'))
    parser.add_argument('--output', type=Path, required=True, help='new private directory, retained after run')
    args = parser.parse_args()
    if platform.system() != 'Linux':
        parser.error('this private-cluster harness requires Linux')
    for key in ('hadoop', 'java_home', 'binary', 'helper', 'extensions', 'output'):
        setattr(args, key, getattr(args, key).resolve())
    for path in (args.hadoop / 'bin/hdfs', args.java_home / 'bin/java', args.binary, args.helper,
                 args.extensions / 'httpfs.duckdb_extension', args.extensions / 'avro.duckdb_extension'):
        if not path.is_file():
            parser.error(f'missing dependency: {path}')
    args.output.mkdir(parents=True, exist_ok=False)
    root = args.output
    conf = root / 'conf'
    conf.mkdir()
    shutil.copy(args.hadoop / 'etc/hadoop/log4j.properties', conf)
    env = {k: v for k, v in os.environ.items() if k.lower() not in ('http_proxy', 'https_proxy', 'all_proxy')}
    env.update(JAVA_HOME=str(args.java_home), HADOOP_CONF_DIR=str(conf), HADOOP_LOG_DIR=str(root / 'logs'),
               HADOOP_PID_DIR=str(root / 'pids'), HADOOP_HEAPSIZE_MAX='512')
    # Reserve distinct ports while choosing; no daemon is exposed beyond loopback.
    sockets = []
    for _ in range(5):
        sock = socket.socket()
        sock.bind(('127.0.0.1', 0))
        sockets.append(sock)
    rpc, nn_http, dn_data, dn_http, dn_ipc = [sock.getsockname()[1] for sock in sockets]
    for sock in sockets:
        sock.close()
    def config(name, values):
        text = '<configuration>' + ''.join('<property><name>' + escape(k) + '</name><value>' +
            escape(str(v)) + '</value></property>' for k, v in values.items()) + '</configuration>'
        (conf / name).write_text(text)
    config('core-site.xml', {'fs.defaultFS': f'hdfs://127.0.0.1:{rpc}', 'hadoop.tmp.dir': root / 'tmp',
                            'hadoop.security.authentication': 'simple'})
    config('hdfs-site.xml', {'dfs.namenode.name.dir': (root / 'name').as_uri(),
        'dfs.datanode.data.dir': (root / 'data').as_uri(), 'dfs.replication': 1,
        'dfs.namenode.rpc-address': f'127.0.0.1:{rpc}', 'dfs.namenode.http-address': f'127.0.0.1:{nn_http}',
        'dfs.datanode.address': f'127.0.0.1:{dn_data}', 'dfs.datanode.http.address': f'127.0.0.1:{dn_http}',
        'dfs.datanode.ipc.address': f'127.0.0.1:{dn_ipc}', 'dfs.datanode.hostname': '127.0.0.1',
        'dfs.client.use.datanode.hostname': 'true', 'dfs.webhdfs.enabled': 'true',
        'dfs.namenode.safemode.min.datanodes': 1, 'dfs.namenode.safemode.extension': 0})
    processes, handles = [], []
    report = {'status': 'failed', 'topology': 'single_linux_vm', 'platform': platform.platform(),
              'binary_sha256': hashlib.sha256(args.binary.read_bytes()).hexdigest(), 'checks': []}
    command_log = (root / 'commands.log').open('w')
    handles.append(command_log)
    def run(command, success=True, timeout=60):
        command = list(map(str, command))
        result = subprocess.run(command, env=env, capture_output=True, timeout=timeout)
        command_log.write(json.dumps({'command': command, 'returncode': result.returncode,
            'stdout': result.stdout.decode(errors='replace'), 'stderr': result.stderr.decode(errors='replace')}) + '\n')
        command_log.flush()
        if (result.returncode == 0) != success:
            raise RuntimeError(f'command returned {result.returncode}: {command}: {result.stderr.decode(errors="replace")}')
        return result.stdout
    hdfs = [args.hadoop / 'bin/hdfs', '--config', conf]
    def start(name, command, settings=None):
        log = (root / (name + '.log')).open('wb')
        handles.append(log)
        proc = subprocess.Popen(list(map(str, command)), env=settings or env, stdout=log, stderr=log)
        processes.append(proc)
        return proc
    def stop(proc):
        if proc.poll() is None:
            proc.terminate()
            try:
                proc.wait(timeout=15)
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait(timeout=5)
    def wait_ready(predicate, proc, label):
        deadline = time.monotonic() + 45
        while time.monotonic() < deadline:
            if proc.poll() is not None:
                raise RuntimeError(f'{label} exited: {proc.returncode}')
            try:
                if predicate():
                    return
            except (OSError, ValueError):
                pass
            time.sleep(.1)
        raise RuntimeError(f'{label} readiness timed out')
    endpoint = f'http://127.0.0.1:{nn_http}'
    user = getpass.getuser()
    env.update(CSPARK_HDFS_ENDPOINT=endpoint, CSPARK_HDFS_AUTHORITY='cluster', CSPARK_HDFS_USER=user,
               CSPARK_EXTENSION_DIRECTORY=str(args.extensions))
    def helper(uri, operation, arg6, arg7, success=True):
        return run([args.helper, endpoint, 'cluster', uri, user, operation, arg6, arg7], success)
    opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
    def live_datanode():
        with opener.open(endpoint + '/jmx?qry=Hadoop:service=NameNode,name=NameNodeInfo', timeout=2) as response:
            beans = json.load(response)['beans']
        return bool(beans and json.loads(beans[0]['LiveNodes']))
    try:
        version = run(hdfs + ['version']).decode()
        if not version.startswith('Hadoop 3.4.2\n'):
            raise RuntimeError('expected Hadoop 3.4.2')
        report['hadoop_version'] = version
        run(hdfs + ['namenode', '-format', '-nonInteractive'])
        nn = start('namenode', hdfs + ['namenode'])
        dn = start('datanode', hdfs + ['datanode'])
        wait_ready(live_datanode, nn, 'HDFS registration')
        run(hdfs + ['dfsadmin', '-safemode', 'wait'])
        payload = bytes(range(256)) * 32
        raw = root / 'raw'
        raw.write_bytes(payload)
        run(hdfs + ['dfs', '-put', raw, '/raw'])
        assert helper('hdfs://cluster/raw', 'read', 7, 1024) == payload[7:1031]
        assert helper('hdfs://cluster/raw', 'fileio-metadata', args.extensions, root) == payload
        status = json.loads(helper('hdfs://cluster/raw', 'status', 0, 1))
        assert status['FileStatus']['length'] == len(payload)
        (root / 'file-status.json').write_text(json.dumps(status, indent=2))
        report['checks'].append('real WebHDFS status, redirect, range and FileIO bytes')
        fixture = root / 'fixture.parquet'
        helper('hdfs://cluster/fixture.parquet', 'fixture', fixture, root)
        run(hdfs + ['dfs', '-put', fixture, '/fixture.parquet'])
        for operation in ('parquet', 'fileio-parquet', 'task'):
            helper('hdfs://cluster/fixture.parquet', operation, args.extensions, root / operation)
        report['checks'].append('100000-row Parquet bridge, FileIO and task match DuckDB including NULLs')
        metadata = {'format-version': 2, 'table-uuid': 'hdfs-table', 'current-schema-id': 0,
            'schemas': [{'schema-id': 0, 'type': 'struct', 'fields': [
                {'id': 1, 'name': 'user_id', 'type': 'long', 'required': False},
                {'id': 2, 'name': 'amount', 'type': 'long', 'required': False}]}], 'snapshots': []}
        uri = 'hdfs://cluster/table.metadata.json'
        (root / 'table.metadata.json').write_text(json.dumps(metadata))
        helper(uri, 'catalog-fixture', args.extensions, root)
        helper(uri, 'nonempty-fixture', args.extensions, root)
        metadata['current-snapshot-id'] = 42
        metadata['snapshots'] = [{'snapshot-id': 42, 'sequence-number': 1, 'timestamp-ms': 1700000000000,
                                  'manifest-list': 'hdfs://cluster/list.avro', 'schema-id': 0}]
        (root / 'table2.metadata.json').write_text(json.dumps(metadata))
        files = ['table.metadata.json', 'table2.metadata.json', 'data-0.parquet', 'data-1.parquet', 'manifest.avro', 'list.avro']
        run(hdfs + ['dfs', '-put'] + [root / name for name in files] + ['/'])
        for name, command in [('catalog', ['catalog-serve', '127.0.0.1:0', root / 'catalog.sqlite']),
                              ('worker', ['serve', '127.0.0.1', '0'])]:
            settings = dict(env, CSPARK_HDFS_USER='cspark-real-worker') if name == 'worker' else env
            proc = start(name, [args.binary] + command + [root / name], settings)
            wait_ready(lambda: (root / name / 'endpoint').is_file(), proc, name)
        catalog = (root / 'catalog/endpoint').read_text().split()[0]
        worker = (root / 'worker/endpoint').read_text().split()[0]
        bound = root / 'storage-source.bound'
        bound.write_bytes(run([args.binary, 'catalog-export', catalog, 'orders', 'hdfs', args.extensions, 'orders']))
        common = ['--catalog', catalog, '--catalog-table', 'orders', '--storage', 'hdfs',
                  '--extensions', args.extensions, '--historical-bound-plan', str(bound), '--worker', worker]
        run([args.binary, 'sql', root / 'nonempty'] + common)
        run([args.binary, 'catalog-backfill-references', catalog, 'orders', '2', args.extensions])
        helper(uri, 'check-nonempty-query', args.extensions, root)
        for log_name, response in [('namenode.log', '" 307 '), ('datanode.log', ' 200')]:
            access = (root / log_name).read_text()
            for name in ('data-0.parquet', 'data-1.parquet'):
                assert any('user.name=cspark-real-worker' in line and f'/webhdfs/v1/{name}?' in line
                           and 'op=OPEN' in line and response in line for line in access.splitlines()), \
                    f'no successful Worker OPEN in {log_name} for {name}'
        report['checks'].append('Catalog/CLI/Worker nonempty Iceberg query and reference identity; Worker NameNode redirect and DataNode response logged')
        stop(dn)
        helper('hdfs://cluster/fixture.parquet', 'task', args.extensions, root / 'failed-task', success=False)
        assert not (root / 'failed-task/output').exists()
        dn = start('datanode-restarted', hdfs + ['datanode'])
        # NameNode liveness alone can be stale after a stop; wait for DataNode HTTP too.
        def datanode_http():
            with opener.open(f'http://127.0.0.1:{dn_http}/jmx', timeout=2) as response:
                return response.status == 200
        wait_ready(datanode_http, dn, 'DataNode restart')
        helper('hdfs://cluster/fixture.parquet', 'task', args.extensions, root / 'recovered-task')
        run([args.binary, 'sql', root / 'recovered'] + common)
        helper(uri, 'check-recovered-query', args.extensions, root)
        report['checks'].append('DataNode stop fails task without output; restart permits task and distributed query')
        report['status'] = 'passed'
    finally:
        for proc in reversed(processes):
            stop(proc)
        for handle in handles:
            handle.close()
        (root / 'report.json').write_text(json.dumps(report, indent=2) + '\n')
    print(json.dumps(report, indent=2))


if __name__ == '__main__':
    main()
