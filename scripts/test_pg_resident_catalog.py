#!/usr/bin/env python3
"""Resident PG with real Catalog snapshots and transport response-loss races."""
import argparse
from collections import Counter
import getpass
import json
import os
import shlex
from pathlib import Path
from contextlib import ExitStack
from hdfs_fixture import install_warehouse
from rpc_fixture import active_queries
import struct
import subprocess
import sys
import tempfile
import threading
import time
import pyarrow as pa
from pyiceberg.catalog.sql import SqlCatalog
from pyiceberg.schema import Schema
from pyiceberg.types import NestedField,IntegerType,LongType,StringType
import grpc
from grpc_transport import ProxyServer, forward
from test_pg_custom_scan import Client,packet
from test_worker_resources import rpc
from resident_shared_cases import SHARED_CATALOG_CASES
ROOT=Path(__file__).resolve().parents[1]

class Proxy:
    def __init__(self,target):
        self.lock=threading.Lock();self.requests=[];self.drops={};self.callback=None;self.callback_kind="read_context";self.errors=[]
        self.proxy=ProxyServer(target,self.handle)
        self.endpoint=self.proxy.endpoint
        self.proxy.start()
    def handle(self,request,context,upstream):
        body=request.message.SerializeToString(deterministic=True)
        assert len(body)<=1024*1024
        response=forward(upstream,request,timeout=5)
        if request.service=='Transport' or request.method=='ProjectFrontend':return response
        kinds={'SchemaControl':'schema_control','DescribeNative':'describe_native','ExplainPlan':'explain_plan','ReadContext':'read_context','SubmitCursorPlan':'submit_cursor_plan','SubmitWritePlan':'submit_write_plan','QueryStatus':'query_status','WaitQuery':'wait_query','OpenResult':'open_result','FetchBatch':'fetch_batch','CloseResult':'close_result','CancelQuery':'cancel','ReleaseQuery':'release','WriteResult':'write_result'}
        kind=kinds[request.method]
        pending=kind=='fetch_batch' and response.HasField('pending')
        payload=b'fixture-pending' if pending else response.SerializeToString(deterministic=True)
        with self.lock:
            self.requests.append((kind,body,payload))
            drop=self.drops.get(kind,0)>0 and not pending
            if drop:self.drops[kind]-=1
            callback=self.callback if kind==self.callback_kind and not pending else None
            if callback:self.callback=None
        if callback:
            try:callback()
            except BaseException as error:
                self.errors.append(repr(error));raise
        if drop:context.abort(grpc.StatusCode.UNAVAILABLE,'injected response loss')
        return response
    def arm(self,kind,n=1):
        with self.lock:self.drops[kind]=n;return len(self.requests)
    def matching(self,start,kind):
        with self.lock:return [entry for entry in self.requests[start:] if entry[0]==kind]
    def close(self):
        self.proxy.close()

# Master arguments, row groups, packing, target, open cost, before and after packing.
SCAN_POLICIES = {
    'scan_policy_defaults': ([], 'on', 'on', 128<<20, 4<<20, 2, 1),
    'scan_policy_groups': (['--query-source-partition-bytes','1'], 'on', 'on', 1, 4<<20, 4, 4),
    'scan_policy_whole': (['--query-source-partition-bytes','1','--query-source-row-group-splitting-enabled','off'],
                          'off', 'on', 1, 4<<20, 2, 2),
    'scan_policy_unpacked': (['--query-source-small-file-packing-enabled','off'], 'on', 'off', 128<<20, 4<<20, 2, 2),
    'scan_policy_cost': (['--query-source-file-open-cost-bytes',str(128<<20)], 'on', 'on', 128<<20, 128<<20, 2, 2),
}

# Task execution timeout override and the resulting remote cursor read timeout in ms.
RESULT_DEADLINES = {
    'remote_read_default': (None, 60000),
    'remote_read_disabled_task_timeout': (0, 60000),
    'remote_read_extended_task_timeout': (120000, 60000),
}

PARTITION_CASES = {f'{shape}_{aqe}': (shape, aqe)
                   for shape in ('uniform', 'skew', 'sparse', 'small_files', 'low_cardinality', 'high_cardinality',
                                 'noisy', 'count_only', 'single_key')
                   for aqe in ('off', 'on')}

GROUP_CASES = {f'{shape}_{name}': (shape, target)
               for shape in ('single', 'even', 'uneven')
               for name, target in [('default', 128 << 20), ('medium', 192 << 10), ('minimum', 1)]}

PACK_CASES = {f'{shape}_{name}': (shape, cost)
              for shape in ('few', 'many', 'mixed')
              for name, cost in [('low', 1 << 20), ('default', 4 << 20), ('high', 16 << 20)]}
PACK_CASES['few_off'] = ('few', None)
SCAN_EXPERIMENTS = GROUP_CASES.keys() | PACK_CASES.keys()

BROADCAST_CASES = {f'{size}_{workers}_{mode}': (rows, count, mode)
                   for size, rows in [('tiny', 256), ('larger', 32768)]
                   for workers, count in [('one', 1), ('two', 2)]
                   for mode in ('auto', 'disabled', 'forced')}

AGG_CASES = {f'{layout}_{width}_{mode}': (layout, width, mode)
             for layout in ('low', 'striped', 'clustered')
             for width in ('narrow', 'wide') for mode in ('on', 'off')}

FILTER_CASES = {f'{shape}_{mode}': (shape, mode)
                for shape in ('small_sparse', 'large_sparse', 'large_dense') for mode in ('on', 'off')}
ADAPTIVE_JOIN_CASES = {
    f'{prefix}{shape}_{mode}': (shape, mode, profile)
    for prefix, profile in [('', 'fixed'), ('merged_', 'merged'), ('default_', 'default')]
    for shape in (('two_buckets',) if profile == 'default' else ('dense_small', 'dense_large', 'sparse_probe', 'two_buckets'))
    for mode in ('on', 'off')
}
DIMENSION_CASES = BROADCAST_CASES.keys() | FILTER_CASES.keys() | ADAPTIVE_JOIN_CASES.keys()

COALESCE_CASES = {f'{name}_{mode}': (groups, mode)
                  for name, groups in [('compact', 256), ('medium', 16384), ('expanded', 65536)]
                  for mode in ('on', 'off')}

CATALOG_CASES = (
    *ADAPTIVE_JOIN_CASES,
    *COALESCE_CASES,
    *FILTER_CASES,
    *AGG_CASES,
    *BROADCAST_CASES,
    *PACK_CASES,
    *GROUP_CASES,
    *PARTITION_CASES,
    *RESULT_DEADLINES,
    *SCAN_POLICIES,
    'row_description',
    'projection_aliases',
    'bound_column_reads',
    'compiled_source_identity',
    'prepared_snapshot_advance',
    'prepared_schema_change_fence',
    'rename_and_move_mapping',
    'invalid_source_options',
    'lost_submit_reply',
    'lost_wait_reply',
    'lost_fetch_reply',
    'cancel_during_submit',
    'cancel_during_fetch',
    'invalid_text_datum',
    'row_exceeds_batch_bytes',
    'drop_and_rebind_mapping',
)


def main():
    p=argparse.ArgumentParser(description=__doc__);p.add_argument('binary',type=Path);p.add_argument('deps',type=Path);p.add_argument('module',type=Path);p.add_argument('extensions',type=Path)
    p.add_argument('metadata',type=Path)
    p.add_argument('--case', choices=CATALOG_CASES)
    p.add_argument('--shared-read-cases', action='store_true', help=argparse.SUPPRESS)
    p.add_argument('--shared-seed', choices=('original','advanced','renamed','nul','wide'), default='original', help=argparse.SUPPRESS)
    args=p.parse_args();case=args.case;assert os.environ.get('LEMO_PRIVATE_PG_DEBUG')!='1';binary=args.binary.resolve();install=args.deps.resolve()/'install'
    if args.shared_read_cases and case is not None:
        p.error('Shared Catalog fixture requires per-case requests')
    if not args.shared_read_cases and args.shared_seed != 'original':
        p.error('Seed selection is private to the shared host')
    root=Path(tempfile.mkdtemp(prefix='pg-resident-catalog-',dir=ROOT/'runs'));frontend=root/'frontend';sockets=Path(tempfile.mkdtemp(prefix='lemo-pg-catalog-'))
    processes=[];logs=[];clients=[];proxy=None;started=False;shared_workers=[]
    from e2e_shared_environment import FixtureTimings
    timings=FixtureTimings(root) if args.shared_read_cases else None
    def timing_phase(name):
        if timings:timings.switch(name)
    print('artifacts='+str(root),flush=True)
    if args.shared_read_cases:
        from e2e_shared_environment import announce_fixture_root
        announce_fixture_root(root)
    def run(argv):
        result=subprocess.run(list(map(str,argv)),text=True,capture_output=True,timeout=30)
        assert result.returncode==0,(argv,result.stdout,result.stderr);return result.stdout
    def start(argv,label,log_name=None):
        path=root/((log_name or label)+'.log');log=path.open('w');logs.append(log);process=subprocess.Popen(list(map(str,argv)),stdout=log,stderr=log);processes.append(process)
        deadline=time.monotonic()+15
        while time.monotonic()<deadline:
            assert process.poll() is None,path.read_text()
            for line in path.read_text().splitlines():
                if line.startswith(label+'='):
                    address=line.split()[0].split('=',1)[1]
                    if args.shared_read_cases and label=='worker':
                        incarnation=next(token.split('=',1)[1] for token in line.split() if token.startswith('incarnation='))
                        shared_workers.append((address,incarnation))
                    return address
            time.sleep(.02)
        raise RuntimeError('service startup deadline')
    try:
        storage = ExitStack()
        install_warehouse(storage, root)
        upstream=SqlCatalog('fixture',uri='sqlite:///'+str(root/'iceberg.sqlite'),warehouse=(root/'warehouse').as_uri());upstream.create_namespace('sales')
        properties = {'format-version':'2'}
        if case in SCAN_POLICIES:
            properties['write.parquet.row-group-limit'] = '2'
        if case in GROUP_CASES:
            shape, target = GROUP_CASES[case]
            properties['write.parquet.row-group-limit'] = '65536' if shape == 'single' else '8192'
        def create_table(name):
            table=upstream.create_table(name,location=(root/'warehouse'/name.replace('.', '/')).as_uri(),schema=Schema(NestedField(1,'discard',IntegerType(),required=False),NestedField(2,'amount',LongType(),required=False),NestedField(3,'key',IntegerType(),required=False),NestedField(4,'label',StringType(),required=True)),properties=properties)
            with table.update_schema() as update:update.delete_column('discard')
            return table
        table = create_table('sales.orders')
        arrow=pa.schema([pa.field('amount',pa.int64()),pa.field('key',pa.int32()),pa.field('label',pa.string(),nullable=False)])
        worker_count = 2 if case in PARTITION_CASES or case in SCAN_EXPERIMENTS else 1
        if case in AGG_CASES:
            from aggregate_stages import prepare_aggregate, measure_aggregate
            layout, width, mode = AGG_CASES[case]
            worker_count = 2
            dataset = prepare_aggregate(table, arrow, layout, width)
        elif case in FILTER_CASES:
            from scan_runtime_filter import prepare_filter, measure_filter
            shape, mode = FILTER_CASES[case]
            worker_count = 2
            dimension = create_table('sales.dimension')
            dataset = prepare_filter(table, dimension, arrow, shape)
        elif case in ADAPTIVE_JOIN_CASES:
            from adaptive_broadcast import prepare_adaptive_join, measure_adaptive_join
            shape, mode, profile = ADAPTIVE_JOIN_CASES[case]
            worker_count = 2
            dimension = create_table('sales.dimension')
            dataset = prepare_adaptive_join(table, dimension, arrow, shape)
        elif case in BROADCAST_CASES:
            from initial_broadcast import prepare_join, measure_join
            build_rows, worker_count, mode = BROADCAST_CASES[case]
            dimension = create_table('sales.dimension')
            dataset = prepare_join(table, dimension, arrow, build_rows)
        elif case in SCAN_EXPERIMENTS:
            from scan_experiments import prepare_groups, prepare_files, measure_scan
            cost = None
            if case in PACK_CASES:
                shape, cost = PACK_CASES[case]
                target = 128 << 20
                dataset = prepare_files(table, arrow, shape)
            else:
                dataset = prepare_groups(table, arrow, shape)
        elif case in COALESCE_CASES:
            from shuffle_coalescing import prepare_coalescing, measure_coalescing
            groups, mode = COALESCE_CASES[case]
            worker_count = 2
            dataset = prepare_coalescing(table, arrow, groups)
        elif case in PARTITION_CASES:
            from initial_shuffle_partitions import prepare_input, measure
            shape, aqe = PARTITION_CASES[case]
            dataset = prepare_input(table, arrow, shape)
        else:
            table.append(pa.Table.from_pylist([{'amount':10,'key':1,'label':'你好'},{'amount':20,'key':2,'label':'two'},{'amount':None,'key':None,'label':'null'}],schema=arrow))
        if case in SCAN_POLICIES:
            table.append(pa.Table.from_pylist([{'amount':40,'key':4,'label':'four'},
                {'amount':20,'key':2,'label':'two'}, {'amount':60,'key':6,'label':'six'}],schema=arrow))
        first_uri=table.metadata_location
        timing_phase('catalog_start')
        subprocess.run([args.metadata.resolve(), 'init', root / 'catalog'], check=True, timeout=30)
        catalog=start([args.metadata.resolve(),'127.0.0.1:0',root/'catalog'],'metadata')
        def commit(request, revision, uri, source=table, name='sales.orders'):
            from urllib.parse import unquote, urlsplit
            directory = root/'warehouse'/name.replace('.', '/')/'metadata'
            hint = directory/'version-hint.text'
            assert (int(hint.read_text()) if hint.exists() else 0) == revision, request
            assert source.metadata_location == uri
            metadata = directory/f'v{revision+1}.metadata.json'
            pending = directory/(request+'.pending')
            pending.write_bytes(Path(unquote(urlsplit(uri).path)).read_bytes())
            pending.replace(metadata)
            pending.write_text(str(revision+1))
            pending.replace(hint)
            return str(metadata)
        first_uri=commit('initial',0,first_uri)
        run([binary,'metadata-catalog',catalog,'attach','fixture','iceberg-hadoop-local',root/'warehouse','attach-fixture'])
        timing_phase('master_start')
        policy = []
        if case in AGG_CASES:
            policy = ['--query-aqe-enabled', 'off', '--query-source-small-file-packing-enabled', 'off',
                      '--query-state-aggregates-enabled', mode]
        if case in DIMENSION_CASES:
            commit('dimension', 0, dimension.metadata_location, dimension, 'sales.dimension')
            policy = ['--master-catalog-table', 'dimension=fixture.sales.dimension']
            if case in ADAPTIVE_JOIN_CASES:
                if profile != 'default':
                    policy += ['--query-aqe-enabled', 'on', '--query-source-small-file-packing-enabled', 'off',
                               '--query-auto-broadcast-enabled', 'off']
                if profile == 'fixed':
                    policy += ['--query-aqe-rule', 'coalesce=off']
                if profile != 'default' or mode == 'off':
                    policy += ['--query-aqe-rule', 'broadcast=' + mode]
            else:
                policy += ['--query-aqe-enabled', 'off', '--query-source-small-file-packing-enabled', 'off']
                if case in FILTER_CASES:
                    policy += ['--query-join-strategy', 'broadcast-right', '--query-optimizer-rule', 'runtime-filter=' + mode]
                elif mode == 'disabled':
                    policy += ['--query-broadcast-threshold-bytes', '-1']
                elif mode == 'forced':
                    policy += ['--query-join-strategy', 'broadcast-right']
        if case in SCAN_EXPERIMENTS:
            policy = ['--query-aqe-enabled', 'off', '--query-source-partition-bytes', str(target),
                      '--query-source-small-file-packing-enabled', 'off' if cost is None else 'on']
            if case in PACK_CASES:
                policy += ['--query-source-row-group-splitting-enabled', 'off']
                if cost is not None:
                    policy += ['--query-source-file-open-cost-bytes', str(cost)]
        if case in COALESCE_CASES:
            policy = ['--query-aqe-enabled', 'on', '--query-aqe-rule', 'coalesce=' + mode,
                      '--query-source-small-file-packing-enabled', 'off']
        if case in PARTITION_CASES:
            policy = ['--query-aqe-enabled', aqe, '--query-source-small-file-packing-enabled', 'off']
        if case in SCAN_POLICIES:
            policy = ['--query-aqe-enabled','off', *SCAN_POLICIES[case][0]]
        if case in RESULT_DEADLINES:
            task_timeout, expected_read = RESULT_DEADLINES[case]
            if task_timeout is not None:
                policy = ['--task-execution-timeout-ms', str(task_timeout)]
        master=start([binary,'master','127.0.0.1:0',root/'master','--master-metadata-endpoint',catalog,'--master-catalog-table','lake=fixture.sales.orders','--master-extension-directory',args.extensions.resolve(),'--master-frontend-role',getpass.getuser(),'--query-result-consumer-lease-ms','2500',*policy],'coordinator')
        timing_phase('worker_start')
        start([binary,'worker',master,'127.0.0.1:0',root/'worker'],'worker')
        if worker_count == 2:
            start([binary,'worker',master,'127.0.0.1:0',root/'worker-2'],'worker','worker-2')
        worker_pids = [process.pid for process in processes[-worker_count:]]
        # The response-loss proxy replays message bodies without query trace metadata.
        if not any(case in group for group in (SCAN_POLICIES, RESULT_DEADLINES, PARTITION_CASES, COALESCE_CASES, SCAN_EXPERIMENTS, DIMENSION_CASES, AGG_CASES)):
            proxy = Proxy(master)
        password=root/'password';password.write_text('catalog-test-password\n');password.chmod(0o600)
        timing_phase('frontend_init')
        run([sys.executable,ROOT/'modules/frontend/postgres/runtime/pg_frontend.py','init',frontend,'--frontend-pg-dependency-directory',args.deps,'--frontend-pg-module-path',args.module,'--frontend-pg-master-endpoint',proxy.endpoint if proxy else master,'--frontend-pg-socket-directory',sockets,'--frontend-pg-port','55439','--frontend-pg-listen-address','','--frontend-pg-password-file',password,'--frontend-pg-local-auth-method','trust'])
        timing_phase('frontend_start_bootstrap')
        run([sys.executable,ROOT/'modules/frontend/postgres/runtime/pg_frontend.py','start',frontend]);started=True
        timing_phase('source_binding')
        run([sys.executable,ROOT/'modules/frontend/postgres/runtime/pg_frontend.py','bind',frontend,'--frontend-pg-binding-schema','business','--frontend-pg-binding-relation','lake','--frontend-pg-binding-source','lake'])
        if case in DIMENSION_CASES:
            run([sys.executable,ROOT/'modules/frontend/postgres/runtime/pg_frontend.py','bind',frontend,'--frontend-pg-binding-schema','business','--frontend-pg-binding-relation','dimension','--frontend-pg-binding-source','dimension'])
        client=Client(sockets/'.s.PGSQL.55439');clients.append(client)
        def query(sql):
            rows,errors,_,_=client.query(sql);assert not errors,(sql,errors,(frontend/'logs/postgres.log').read_text());return rows
        def empty_registry(timeout=6):
            deadline=time.monotonic()+timeout
            while active_queries(rpc(master,6,'LEMO_CLUSTER 1 diagnostics')) != 0:
                assert time.monotonic()<deadline;time.sleep(.02)
        def records(name):
            # Ignore a trailing partial line, including any partial UTF-8 character.
            return [json.loads(line) for line in (root/name).read_bytes().split(b'\n')[:-1]
                    if line.startswith(b'{')]

        if case in AGG_CASES:
            measure_aggregate(root, query, records, case, width, mode, dataset)
            return
        if case in FILTER_CASES:
            measure_filter(root, query, records, case, mode, dataset)
            return
        if case in ADAPTIVE_JOIN_CASES:
            measure_adaptive_join(root, query, records, case, mode, dataset, shape, profile)
            return
        if case in BROADCAST_CASES:
            measure_join(root, query, records, case, mode, worker_pids, dataset)
            return
        if case in SCAN_EXPERIMENTS:
            measure_scan(root, query, records, case, target, dataset, cost)
            return
        if case in COALESCE_CASES:
            measure_coalescing(root, query, records, case, mode, dataset)
            return
        if case in PARTITION_CASES:
            measure(root, query, records, case, dataset, worker_pids)
            return
        if case in RESULT_DEADLINES:
            query('SET trace = on')
            rows = query('SELECT amount,key,label FROM business.lake')
            expected = [['10','1','你好'], ['20','2','two'], [None,None,'null']]
            assert Counter(map(tuple,rows)) == Counter(map(tuple,expected)), (case,rows)
            request = query('SHOW lemo.session_last_query_id')[0][0]
            deadline = time.monotonic() + 5
            while True:
                opened = [e for e in records('coordinator.log') if e.get('event') == 'result_cursor_opened'
                          and e.get('request_id') == request]
                if opened:
                    assert len(opened) == 1 and opened[0]['remote_result_read_timeout_ms'] == expected_read, (case,opened)
                    trace = opened[0]['trace_parent'].split('-')[1]
                    reads = [e for e in records('worker.log') if e.get('event') == 'rpc_span'
                             and e.get('trace_id') == trace and e.get('side') == 'SERVER'
                             and e.get('method') == '/lemo.wire.Worker/ReadResult']
                    if reads:
                        assert all(e['status_observed'] and e['grpc_status'] == 0 for e in reads), (case,reads)
                        return
                assert time.monotonic() < deadline, (case,request,opened)
                time.sleep(.02)
        if case in SCAN_POLICIES:
            from plan_description import source_stages, task_counts
            _, groups, packing, target, cost, before, after = SCAN_POLICIES[case]
            query('SET lemo.query_partitions=1')
            query('SET trace = on')
            sql = 'SELECT amount,key,label FROM business.lake'
            plan = '\n'.join(row[0] for row in query('EXPLAIN (ANALYZE FALSE) '+sql))
            (root/'scan-plan.txt').write_text(plan)
            counts = task_counts(plan)
            assert [counts[stage] for stage in source_stages(plan)] == [after], (case,plan)
            actual = query(sql)
            expected = [['10','1','你好'], ['20','2','two'], [None,None,'null'],
                        ['40','4','four'], ['20','2','two'], ['60','6','six']]
            assert Counter(map(tuple,actual)) == Counter(map(tuple,expected)), (case,actual)
            deadline = time.monotonic() + 5
            while True:
                master_events = records('coordinator.log')
                decisions = [e for e in master_events if e.get('event') == 'source_partitions']
                links = [e for e in master_events if e.get('event') == 'rpc_task_link']
                completed = [e for e in links if e['state'] == 'succeeded']
                executions = [e for e in records('worker.log') if e.get('event') == 'task_execution_timing']
                if len(decisions) >= 2 and len(completed) >= after and len(executions) >= after:
                    break
                assert time.monotonic() < deadline, (case, decisions, links, executions)
                time.sleep(.02)
            # Only SELECT should launch tasks in this isolated, single-stage fixture.
            traces = [e['trace_parent'].split('-')[1] for e in decisions]
            assert len(traces) == len(set(traces)) == 2, (case, decisions)
            assert all((e['query_source_row_group_splitting_enabled'], e['query_source_small_file_packing_enabled'],
                e['query_source_partition_bytes'], e['query_source_file_open_cost_bytes'], e['fixed_ranges'],
                e['before_packing'], e['scan_partitions']) == (groups, packing, target, cost, 2, before, after)
                for e in decisions), (case, decisions)
            assert {e['trace_id'] for e in links} == {traces[1]}, (case, links)

            def attempts(events):
                return Counter((e['query_id'], e['stage_id'], e['task_id'], e['attempt_id']) for e in events)
            assert len({(e['query_id'], e['stage_id']) for e in completed}) == 1, (case, completed)
            assert len(completed) == len({e['task_id'] for e in completed}) == after, (case, completed)
            assert attempts(completed) == attempts(executions), (case, completed, executions)
            return
        if args.shared_read_cases:
            from e2e_shared_environment import serve_shared_cases
            from pg_catalog_read_cases import run_catalog_read_case
            from e2e_shared_environment import catalog_fixture_snapshot
            from resident_fixture_state import snapshot as pg_snapshot
            from resident_shared_cases import SHARED_CATALOG_SEEDS
            from pg_catalog_extra_cases import run_catalog_extra_case
            if args.shared_seed != 'original':
                table.overwrite(pa.Table.from_pylist([{'amount':99,'key':9,'label':'new'}],schema=arrow))
                commit('advance',1,table.metadata_location)
            if args.shared_seed in ('renamed','nul','wide'):
                with table.update_schema() as update:update.rename_column('label','title')
                renamed=pa.schema([pa.field('amount',pa.int64()),pa.field('key',pa.int32()),pa.field('title',pa.string(),nullable=False)])
                table.overwrite(pa.Table.from_pylist([{'amount':7,'key':7,'title':'renamed'}],schema=renamed))
                commit('rename',2,table.metadata_location)
                query('ALTER FOREIGN TABLE business.lake RENAME COLUMN label TO title')
            if args.shared_seed in ('nul','wide'):
                table.overwrite(pa.Table.from_pylist([{'amount':8,'key':8,'title':'bad\0value'}],schema=renamed))
                commit('nul-value',3,table.metadata_location)
            if args.shared_seed == 'wide':
                table.overwrite(pa.Table.from_pylist([{'amount':9,'key':9,'title':'x'*600}],schema=renamed))
                commit('wide-value',4,table.metadata_location)
            shared_uri=table.metadata_location
            pg_baseline=pg_snapshot(client)
            def durable_state():
                return (catalog_fixture_snapshot(root/'catalog/data/catalog.db',root/'internal-hdfs/tables'),
                        catalog_fixture_snapshot(root/'iceberg.sqlite',root/'warehouse'))
            durable_baseline=durable_state()
            allowed=frozenset(c for c,g in SHARED_CATALOG_SEEDS.items() if g==args.shared_seed)
            client.close()
            def drain_shared():
                deadline=time.monotonic()+10
                while True:
                    assert all(process.poll() is None for process in processes), 'Shared Catalog service exited'
                    with proxy.lock:
                        assert not proxy.errors and not any(proxy.drops.values()) and proxy.callback is None, 'Catalog proxy fault state leaked'
                    status=rpc(master,6,'LEMO_CLUSTER 1 diagnostics')
                    capacities=[list(map(int,rpc(address,7,json.dumps(incarnation)).split())) for address,incarnation in shared_workers]
                    if active_queries(status) == 0 and all(running==queued==0 for _,running,queued in capacities):return
                    assert time.monotonic()<deadline,(status,capacities)
                    time.sleep(.02)
            def execute_read_case(selected):
                nonlocal client
                case_root=root/'shared-cases'/selected
                case_root.mkdir(parents=True,exist_ok=False)
                phases={};phase='case_preparation';phase_started=time.monotonic()
                peer=None;passed=False
                def mark(next_phase):
                    nonlocal phase,phase_started
                    now=time.monotonic();phases[phase]=phases.get(phase,0.0)+now-phase_started
                    phase,phase_started=next_phase,now
                try:
                    drain_shared()
                    table.refresh()
                    assert table.metadata_location==shared_uri, 'Shared Catalog snapshot changed'
                    peer=Client(sockets/'.s.PGSQL.55439');client=peer
                    query('SET lemo.query_result_batch_rows=1; SET lemo.query_result_batch_bytes=512')
                    assert pg_snapshot(peer)==pg_baseline and durable_state()==durable_baseline, 'Catalog baseline changed'
                    mark('case_execution')
                    if args.shared_seed=='original':
                        run_catalog_read_case(selected,peer,query,first_uri,case_root)
                    else:
                        run_catalog_extra_case(selected,client=peer,query=query,proxy=proxy,empty_registry=empty_registry)
                    mark('case_cleanup')
                    assert pg_snapshot(peer)==pg_baseline, 'Case changed PG mapping'
                    peer.close();peer=None
                    drain_shared()
                    table.refresh()
                    assert table.metadata_location==shared_uri, 'Read case changed Catalog snapshot'
                    assert durable_state()==durable_baseline, 'Case changed durable Catalog/source state'
                    with proxy.lock:proxy.callback_kind='read_context'
                    passed=True
                    return phases
                finally:
                    mark('finished')
                    if peer is not None:peer.close()
                    (case_root/'timing.json').write_text(json.dumps({
                        'case':selected,'status':'passed' if passed else 'failed','seconds_by_phase':phases,
                    },indent=2)+'\n')
            drain_shared()
            timing_phase('shared_environment')
            serve_shared_cases(root,execute_read_case,allowed)
            return
        timing_phase('scenario_execution')
        query('SET lemo.query_result_batch_rows=1; SET lemo.query_result_batch_bytes=512')
        from pg_catalog_read_cases import run_catalog_read_case
        if case is None or case in SHARED_CATALOG_CASES:
            run_catalog_read_case(case, client, query, first_uri, root)

        if case in (None, 'prepared_snapshot_advance'):
            def binding_calls(start):
                with proxy.lock:
                    return [kind for kind, _, _ in proxy.requests[start:]
                            if kind in ('read_context', 'describe_native', 'submit_cursor_plan')]

            # A fresh SELECT reuses analysis at planning, but execution still
            # refreshes the source before submitting the query exactly once.
            sql = 'SELECT SUM(amount) AS total FROM business.lake'
            with proxy.lock:
                mark = len(proxy.requests)
            assert query(sql) == [['30']]
            calls = binding_calls(mark)
            assert calls == ['read_context', 'describe_native', 'read_context', 'submit_cursor_plan'], calls

            # Read-only commands within one Simple Query message can have
            # identical command IDs and timestamps. PREPARE still owns a copy.
            query('BEGIN READ ONLY')
            try:
                with proxy.lock:
                    mark = len(proxy.requests)
                assert query('PREPARE same_message AS ' + sql + '; EXECUTE same_message') == [['30']]
                calls = binding_calls(mark)
                assert calls == ['read_context', 'describe_native', 'read_context', 'read_context',
                                 'submit_cursor_plan'], calls
            finally:
                query('ROLLBACK')
            query('DEALLOCATE same_message')

            # A later command planning a saved Query must obtain its own seed.
            query('PREPARE fixed AS ' + sql)
            with proxy.lock:
                mark = len(proxy.requests)
            assert query('EXECUTE fixed') == [['30']]
            calls = binding_calls(mark)
            assert calls == ['read_context', 'read_context', 'submit_cursor_plan'], calls
            table.overwrite(pa.Table.from_pylist([{'amount':99,'key':9,'label':'new'}],schema=arrow));second_uri=table.metadata_location
            # Freeze v1 in the actual Execute's ReadContext response, commit head v2
            # before forwarding that response, then verify Submit still executes v1.
            with proxy.lock:proxy.callback=lambda:commit('advance',1,second_uri)
            assert query('EXECUTE fixed')==[['30']]
            assert query('EXECUTE fixed')==[['99']]

        if case in ('prepared_schema_change_fence', 'rename_and_move_mapping', 'invalid_source_options', 'lost_submit_reply', 'lost_wait_reply', 'lost_fetch_reply', 'cancel_during_submit', 'cancel_during_fetch', 'invalid_text_datum', 'row_exceeds_batch_bytes', 'drop_and_rebind_mapping'):
            table.overwrite(pa.Table.from_pylist([{'amount':99,'key':9,'label':'new'}],schema=arrow));second_uri=table.metadata_location
            commit('advance', 1, second_uri)

        if case in (None, 'lost_submit_reply'):
            from pg_catalog_extra_cases import run_catalog_extra_case
            run_catalog_extra_case('lost_submit_reply', client=client, query=query, proxy=proxy, empty_registry=empty_registry)

        if case in (None, 'lost_wait_reply'):
            from pg_catalog_extra_cases import run_catalog_extra_case
            run_catalog_extra_case('lost_wait_reply', client=client, query=query, proxy=proxy, empty_registry=empty_registry)

        if case in (None, 'lost_fetch_reply'):
            from pg_catalog_extra_cases import run_catalog_extra_case
            run_catalog_extra_case('lost_fetch_reply', client=client, query=query, proxy=proxy, empty_registry=empty_registry)

        if case in (None, 'cancel_during_submit'):
            from pg_catalog_extra_cases import run_catalog_extra_case
            run_catalog_extra_case('cancel_during_submit', client=client, query=query, proxy=proxy, empty_registry=empty_registry)

        if case in (None, 'cancel_during_fetch'):
            from pg_catalog_extra_cases import run_catalog_extra_case
            run_catalog_extra_case('cancel_during_fetch', client=client, query=query, proxy=proxy, empty_registry=empty_registry)

        if case == 'prepared_schema_change_fence':
            query('PREPARE fixed AS SELECT SUM(amount) AS total FROM business.lake')
            assert query('EXECUTE fixed') == [['99']]

        if case is None or case in ('prepared_schema_change_fence', 'rename_and_move_mapping', 'invalid_source_options', 'invalid_text_datum', 'row_exceeds_batch_bytes', 'drop_and_rebind_mapping'):
            with table.update_schema() as update:update.rename_column('label','title')
            renamed=pa.schema([pa.field('amount',pa.int64()),pa.field('key',pa.int32()),pa.field('title',pa.string(),nullable=False)])
            table.overwrite(pa.Table.from_pylist([{'amount':7,'key':7,'title':'renamed'}],schema=renamed));commit('rename',2,table.metadata_location)

        if case in (None, 'prepared_schema_change_fence'):
            mark=len(proxy.requests);_,errors,_,_=client.query('EXECUTE fixed');assert errors and errors[0]['C']=='0A000',errors
            assert not proxy.matching(mark,'submit_cursor_plan');empty_registry()
            query('ALTER FOREIGN TABLE business.lake RENAME COLUMN label TO title; DEALLOCATE fixed')
            assert query('SELECT SUM(amount) AS total FROM business.lake')==[['7']]
            assert query('SELECT key,title FROM business.lake')==[['7','renamed']]

        if case in ('rename_and_move_mapping', 'invalid_source_options', 'invalid_text_datum', 'row_exceeds_batch_bytes', 'drop_and_rebind_mapping'):
            query('ALTER FOREIGN TABLE business.lake RENAME COLUMN label TO title')

        if case in (None, 'rename_and_move_mapping'):
            from pg_catalog_extra_cases import run_catalog_extra_case
            run_catalog_extra_case('rename_and_move_mapping', client=client, query=query, proxy=proxy, empty_registry=empty_registry)

        if case in (None, 'invalid_source_options'):
            from pg_catalog_extra_cases import run_catalog_extra_case
            run_catalog_extra_case('invalid_source_options', client=client, query=query, proxy=proxy, empty_registry=empty_registry)

        if case in (None, 'invalid_text_datum', 'row_exceeds_batch_bytes', 'drop_and_rebind_mapping'):
            table.overwrite(pa.Table.from_pylist([{'amount':8,'key':8,'title':'bad\0value'}],schema=renamed));commit('nul-value',3,table.metadata_location)

        if case in (None, 'invalid_text_datum'):
            from pg_catalog_extra_cases import run_catalog_extra_case
            run_catalog_extra_case('invalid_text_datum', client=client, query=query, proxy=proxy, empty_registry=empty_registry)

        if case in (None, 'row_exceeds_batch_bytes', 'drop_and_rebind_mapping'):
            table.overwrite(pa.Table.from_pylist([{'amount':9,'key':9,'title':'x'*600}],schema=renamed));commit('wide-value',4,table.metadata_location)

        if case in (None, 'row_exceeds_batch_bytes'):
            from pg_catalog_extra_cases import run_catalog_extra_case
            run_catalog_extra_case('row_exceeds_batch_bytes', client=client, query=query, proxy=proxy, empty_registry=empty_registry)

        if case == 'drop_and_rebind_mapping':
            query('SET lemo.query_result_batch_bytes=2048')

        if case in (None, 'drop_and_rebind_mapping'):
            for sql in (
                'DROP FOREIGN TABLE business.lake RESTRICT',
                'DROP FOREIGN TABLE IF EXISTS business.lake',
            ):
                tags = []
                rows, errors, description, _ = client.query(sql, command_tags=tags)
                assert not errors and rows == [] and description is None, (sql, rows, errors, description)
                assert tags == ['DROP FOREIGN TABLE'], (sql, tags)
                assert query("SELECT to_regclass('business.lake')") == [[None]], sql
            for sql, sqlstate in (
                ('SELECT title FROM business.lake', '42P01'),
                ('DROP FOREIGN TABLE business.lake', '42704'),
            ):
                tags = []
                rows, errors, description, _ = client.query(sql, command_tags=tags)
                assert [error['C'] for error in errors] == [sqlstate], (sql, errors)
                assert rows == [] and description is None and tags == [], (sql, rows, description, tags)
            binding_sql = "SELECT pg_catalog.lemo_source_ddl('business','lake','lake')"
            binding_ddl = query(binding_sql)[0][0]
            conditional_ddl = binding_ddl.replace('CREATE FOREIGN TABLE ', 'CREATE FOREIGN TABLE IF NOT EXISTS ', 1)
            assert conditional_ddl != binding_ddl, binding_ddl
            lookup_oid = "SELECT 'business.lake'::regclass::oid"
            rebound_oid = None
            for attempt in ('create', 'repeat'):
                tags = []
                rows, errors, description, _ = client.query(conditional_ddl, command_tags=tags)
                assert not errors and rows == [] and description is None, (attempt, rows, errors, description)
                assert tags == ['CREATE FOREIGN TABLE'], (attempt, tags)
                assert query('SELECT key,title FROM business.lake') == [['9', 'x' * 600]], attempt
                oid = query(lookup_oid)
                if rebound_oid is None:
                    rebound_oid = oid
                else:
                    assert oid == rebound_oid, (oid, rebound_oid)
            tags = []
            rows, errors, description, _ = client.query(binding_ddl, command_tags=tags)
            assert [error['C'] for error in errors] == ['42P07'], errors
            assert rows == [] and description is None and tags == [], (rows, description, tags)
            assert query(lookup_oid) == rebound_oid
            assert query('SELECT key,title FROM business.lake') == [['9', 'x' * 600]]

        empty_registry();assert not proxy.errors,proxy.errors

        if case is None:
            (root/'result.json').write_text(json.dumps({'status':'passed','pg':'17.4','catalog_revisions':[1,2,3,4,5],'stable_field_ids':[2,3,4],'fixed_context_during_head_advance':True,'cached_plan_snapshot_refresh':True,'schema_change_fenced_before_submit':True,'fetch_response_replay':True,'unknown_submit_not_replayed_and_lease_cleanup':True,'cancel_submit_unknown_and_completion_race':True,'pg_datum_error_cleanup':True,'negotiated_oversized_row_reassembled':True,'artifacts':str(root)},indent=2)+'\n')
            print('PASS resident PG real Catalog fixed context/head race, stable IDs, cached snapshot/schema policy and Submit/Fetch response loss',root)

        else:
            (root/'result.json').write_text(json.dumps({
                'status': 'passed', 'case': case, 'artifacts': str(root),
            }, indent=2)+'\n')
            print('PASS resident PG Catalog', case, root)
    finally:
        body_ok = sys.exc_info()[0] is None
        timing_phase('environment_cleanup')
        cleanup_ok=False
        try:
            for client in clients:
                try:client.close()
                except Exception:pass
            if started:run([sys.executable,ROOT/'modules/frontend/postgres/runtime/pg_frontend.py','stop',frontend])
            if proxy:
                with proxy.lock:
                    (root/'proxy-requests.json').write_text(json.dumps([{'kind':kind,'request_hex':body.hex(),'response_hex':reply.hex()} for kind,body,reply in proxy.requests],indent=2)+'\n')
                    (root/'proxy-errors.json').write_text(json.dumps(proxy.errors,indent=2)+'\n')
                proxy.close()
            for process in reversed(processes):
                if process.poll() is None:process.terminate()
                try:process.wait(timeout=5)
                except subprocess.TimeoutExpired:process.kill();process.wait(timeout=5)
            for log in logs:log.close()
            if started:
                assert not (frontend/'tmp/data').exists() and not (frontend/'tmp/modules').exists()
            cleanup_ok=True
        finally:
            storage.close()
            if args.shared_read_cases:
                (root/'environment-cleanup.json').write_text(json.dumps({
                    'cleanup_confirmed':cleanup_ok,'body_passed':body_ok})+'\n')
            if timings:timings.finish('passed' if body_ok and cleanup_ok else 'failed')
if __name__=='__main__':main()
