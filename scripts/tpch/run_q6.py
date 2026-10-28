#!/usr/bin/env python3
"""Run unchanged, checksum-pinned Q6 on generated data and two local Workers."""
import argparse
import hashlib
import json
from pathlib import Path
import subprocess
import time
import duckdb


def quote(value):
    return "'" + str(value).replace("'", "''") + "'"


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--binary', type=Path, default=Path('build/cspark'))
    parser.add_argument('--extension', type=Path, required=True)
    parser.add_argument('--query', type=Path, required=True)
    parser.add_argument('--output', type=Path, required=True)
    parser.add_argument('--scale', choices=['0.01', '0.1', '1'], default='0.01')
    args = parser.parse_args()
    if duckdb.__version__ != '2.0.0':
        raise RuntimeError('Requires DuckDB 2.0.0')
    manifest = json.loads(Path(__file__).with_name('query-manifest.json').read_text())
    sql = args.query.read_text()
    if hashlib.sha256(args.query.read_bytes()).hexdigest() != manifest['queries']['q06.sql']['sha256']:
        raise RuntimeError('Q6 checksum mismatch')
    binary = args.binary.resolve(strict=True)
    extension = args.extension.resolve(strict=True)
    root = args.output.resolve()
    root.mkdir(parents=True, exist_ok=False)
    (root/'q06.sql').write_text(sql)
    report = {'status': 'running', 'topology': 'single_host_two_workers', 'scale': args.scale,
              'binary_sha256': hashlib.sha256(binary.read_bytes()).hexdigest(),
              'extension_sha256': hashlib.sha256(extension.read_bytes()).hexdigest(),
              'query_sha256': manifest['queries']['q06.sql']['sha256'], 'rounds': []}
    children, logs, workers = [], [], []
    def command(arguments, log=None):
        result = subprocess.run([str(binary)] + arguments, capture_output=True, text=True, timeout=120)
        if log:
            log.write_text(result.stdout + result.stderr)
        if result.returncode:
            raise RuntimeError(result.stderr)
        return result.stdout
    try:
        con = duckdb.connect()
        con.execute('SET autoinstall_known_extensions=false')
        con.execute('SET autoload_known_extensions=false')
        con.execute('LOAD ' + quote(extension))  # Signed extension; no unsigned loading.
        con.execute('CALL dbgen(sf=' + args.scale + ')')
        report['input_rows'] = con.execute('SELECT count(*) FROM lineitem').fetchone()[0]
        inputs = []
        for i in range(3):
            path = root / f'lineitem-{i}.parquet'
            con.execute(f'COPY (SELECT * FROM lineitem WHERE l_orderkey % 3 = {i}) TO {quote(path)} (FORMAT PARQUET)')
            inputs.append(path)
        report['source_bytes'] = sum(p.stat().st_size for p in inputs)
        con.execute('CREATE TABLE expected AS ' + sql)
        report['expected'] = str(con.execute('SELECT revenue FROM expected').fetchone()[0])
        for i in range(2):
            directory = root / f'worker-{i}'
            log = (root / f'worker-{i}.log').open('w'); logs.append(log)
            child = subprocess.Popen([str(binary),'serve','127.0.0.1','0',str(directory)],stdout=log,stderr=log)
            children.append(child)
            deadline = time.monotonic() + 15
            while not (directory / 'endpoint').exists():
                if child.poll() is not None or time.monotonic() > deadline:
                    raise RuntimeError('Worker startup failed')
                time.sleep(.02)
            workers.append((directory / 'endpoint').read_text().split()[0])
        for partitions in [1,4]:
            before = {w: json.loads(command(['worker-stats',w])) for w in workers}
            job = root / f'query-{partitions}'
            argv = ['sql',str(job),'--sql',sql,'--partitions',str(partitions)]
            for path in inputs: argv += ['--table','lineitem='+str(path)]
            for worker in workers: argv += ['--worker',worker]
            command(argv, root/f'query-{partitions}.log')
            actual = 'SELECT * FROM read_parquet(' + quote(job/'result.parquet') + ')'
            delta = con.execute(f'SELECT count(*) FROM ((SELECT * FROM expected EXCEPT ALL {actual}) UNION ALL ({actual} EXCEPT ALL SELECT * FROM expected))').fetchone()[0]
            assert delta == 0, 'Q6 result differs from DuckDB'
            assert con.execute('DESCRIBE '+actual).fetchone()[1] == 'DECIMAL(38,4)'
            after = {w: json.loads(command(['worker-stats',w])) for w in workers}
            for w in workers:
                assert after[w]['incarnation'] == before[w]['incarnation']
                assert after[w]['executions'] > before[w]['executions'], 'Worker unused'
            assert sum(after[w]['executions']-before[w]['executions'] for w in workers)==3+partitions
            assert sum(after[w]['source_bytes']-before[w]['source_bytes'] for w in workers)==report['source_bytes']
            assert sum(after[w]['exchange_bytes']-before[w]['exchange_bytes'] for w in workers)>0
            report['rounds'].append({'partitions':partitions,'correct':True,'worker_before':before,'worker_after':after})
        report['status']='passed'
    except Exception as error:
        report['status']='failed'; report['error']=str(error)
        raise
    finally:
        for child in children:
            if child.poll() is None: child.terminate()
        for child in children:
            try: child.wait(timeout=10)
            except subprocess.TimeoutExpired: child.kill(); child.wait()
        for log in logs: log.close()
        (root/'report.json').write_text(json.dumps(report,indent=2)+'\n')
    print(json.dumps({'status':report['status'],'rows':report['input_rows'],'revenue':report['expected']}))


if __name__ == '__main__':
    main()
